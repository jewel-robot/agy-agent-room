/**
 * Pure per-conversation Agent Room snapshot reader for the Antigravity Sidecar.
 *
 * Strictly scoped to a single `conversationId` — NEVER falls back to other
 * conversations or global history. Performs fast incremental JSONL tailing with
 * byte-budgeted forward pagination matching `src/events.py`.
 */
import { existsSync, lstatSync, openSync, closeSync, readSync, readFileSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const SAFE_ROOM_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{1,63}$/;
const MAX_EVENTS = 600;
const DEFAULT_MAX_BYTES = 300 * 1024;

export function resolveDataDir(explicitDir) {
  const candidates = [explicitDir, process.env.AGENT_ROOM_DATA_DIR, process.env.PLUGIN_DATA];
  for (const raw of candidates) {
    if (typeof raw === 'string' && raw.trim() && !raw.includes('${')) {
      return raw.trim();
    }
  }
  const antigravityDir = join(homedir(), '.gemini', 'antigravity', 'plugin_data');
  if (existsSync(antigravityDir)) {
    return join(antigravityDir, 'agent-room');
  }
  const uid = typeof process.getuid === 'function' ? String(process.getuid()) : 'user';
  return join(tmpdir(), `agent-room-${uid}`);
}

export function parseFirstWorkspacePath(raw) {
  let list = [];
  if (Array.isArray(raw)) {
    list = raw.filter((v) => typeof v === 'string' && v.trim());
  } else if (typeof raw === 'string' && raw.trim()) {
    const trimmed = raw.trim();
    if (trimmed.startsWith('[')) {
      try {
        const parsed = JSON.parse(trimmed);
        if (Array.isArray(parsed)) list = parsed.filter((v) => typeof v === 'string' && v.trim());
      } catch {}
    } else {
      list = trimmed.split('|').map((s) => s.trim()).filter(Boolean);
    }
  }
  for (const entry of list) {
    try {
      if (entry.startsWith('file://')) return fileURLToPath(entry);
      return entry;
    } catch {}
  }
  return '';
}

function readJsonSafe(filePath) {
  try {
    if (!existsSync(filePath)) return {};
    const st = lstatSync(filePath);
    if (st.isSymbolicLink() || !st.isFile()) return {};
    const parsed = JSON.parse(readFileSync(filePath, 'utf-8'));
    return parsed && typeof parsed === 'object' ? parsed : {};
  } catch {
    return {};
  }
}

function isPidAlive(pid) {
  if (typeof pid !== 'number' || !Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err && err.code === 'EPERM';
  }
}

function normalizeRunningTurn(turn, nowMs) {
  if (!turn || typeof turn !== 'object' || turn.status !== 'running') return null;
  const copy = { ...turn };
  if (typeof copy.started_epoch_ms === 'number' && copy.started_epoch_ms > 0) {
    copy.elapsed_seconds = Math.round(Math.max(0, (nowMs - copy.started_epoch_ms) / 100)) / 10;
  }
  return copy;
}

function readLiveState(dataDir) {
  const raw = readJsonSafe(join(dataDir, 'live_state.json'));
  const pid = raw.pid;
  const updatedAt = Number(raw.updated_at || 0);
  const nowSec = Date.now() / 1000;
  if (!isPidAlive(pid) && nowSec - updatedAt > 90) {
    return { activeByRoom: {}, activeTurnsByRoom: {}, recentByRoom: {} };
  }
  const activeByRoom = {};
  const activeTurnsByRoom = {};
  const nowMs = Date.now();

  const rawMulti =
    raw.active_turns_by_room && typeof raw.active_turns_by_room === 'object' ? raw.active_turns_by_room : {};
  for (const [rid, turns] of Object.entries(rawMulti)) {
    if (!Array.isArray(turns)) continue;
    const running = turns.map((t) => normalizeRunningTurn(t, nowMs)).filter(Boolean);
    if (running.length > 0) {
      activeTurnsByRoom[rid] = running;
      activeByRoom[rid] = running[running.length - 1];
    }
  }

  const rawActive = raw.active_by_room && typeof raw.active_by_room === 'object' ? raw.active_by_room : {};
  for (const [rid, turn] of Object.entries(rawActive)) {
    if (activeTurnsByRoom[rid] && activeTurnsByRoom[rid].length > 0) continue;
    const copy = normalizeRunningTurn(turn, nowMs);
    if (copy) {
      activeByRoom[rid] = copy;
      activeTurnsByRoom[rid] = [copy];
    }
  }

  const recentByRoom = raw.recent_by_room && typeof raw.recent_by_room === 'object' ? raw.recent_by_room : {};
  return { activeByRoom, activeTurnsByRoom, recentByRoom };
}

class RoomTailCache {
  constructor() {
    this.events = [];
    this.byKey = new Map();
    this.byUid = new Map();
    this.nextId = 0;
    this.rev = 0;
    this.epoch = 1;
    this.fileOffset = 0;
    this.fileInode = null;
    this.initialized = false;
  }

  reset(bumpEpoch) {
    this.events = [];
    this.byKey.clear();
    this.byUid.clear();
    this.nextId = 0;
    this.rev = 0;
    this.fileOffset = 0;
    this.fileInode = null;
    if (bumpEpoch) this.epoch += 1;
  }

  ingestRaw(obj) {
    if (!obj || typeof obj !== 'object') return;
    const uid = typeof obj.uid === 'string' && obj.uid ? obj.uid : null;
    const itemKey = typeof obj.item_key === 'string' && obj.item_key ? obj.item_key : null;
    let existing = (uid && this.byUid.get(uid)) || (itemKey && this.byKey.get(itemKey)) || null;

    if (existing) {
      const wasShared = Boolean(existing.meta && existing.meta.shared);
      this.rev += 1;
      existing.title = String(obj.title ?? existing.title ?? '');
      existing.detail = String(obj.detail ?? existing.detail ?? '');
      existing.status = String(obj.status ?? existing.status ?? '');
      existing.updated_at = String(obj.updated_at || obj.time || existing.updated_at || '');
      if (obj.meta && typeof obj.meta === 'object') {
        existing.meta = existing.meta && typeof existing.meta === 'object' ? { ...existing.meta, ...obj.meta } : { ...obj.meta };
      }
      const nowShared = Boolean(existing.meta && existing.meta.shared);
      existing.rev = this.rev;
      if (uid) this.byUid.set(uid, existing);
      if (itemKey) this.byKey.set(itemKey, existing);
      if (!wasShared && nowShared) {
        const curIdx = this.events.indexOf(existing);
        if (curIdx >= 0) {
          this.events.splice(curIdx, 1);
          this.events.push(existing);
        }
      }
      return;
    }

    this.nextId += 1;
    this.rev += 1;
    const rec = {
      id: this.nextId,
      uid: uid || `s-${this.nextId}`,
      rev: this.rev,
      turn: String(obj.turn || '对话'),
      actor: String(obj.actor || '插件'),
      kind: String(obj.kind || '消息'),
      title: String(obj.title || ''),
      detail: String(obj.detail || ''),
      status: String(obj.status || ''),
      item_key: itemKey,
      time: String(obj.time || ''),
      updated_at: String(obj.updated_at || obj.time || ''),
    };
    if (obj.meta && typeof obj.meta === 'object') {
      rec.meta = obj.meta;
    }
    this.events.push(rec);
    if (uid) this.byUid.set(uid, rec);
    if (itemKey) this.byKey.set(itemKey, rec);
    const sharedReserve = Math.min(200, Math.floor(MAX_EVENTS / 2));
    while (this.events.length > MAX_EVENTS) {
      let evictIdx = 0;
      if (Boolean(this.events[0].meta && this.events[0].meta.shared)) {
        let sharedCount = 0;
        for (const e of this.events) {
          if (e.meta && e.meta.shared) sharedCount += 1;
        }
        if (sharedCount <= sharedReserve) {
          const nonSharedIdx = this.events.findIndex((e) => !(e.meta && e.meta.shared));
          if (nonSharedIdx >= 0) evictIdx = nonSharedIdx;
        }
      }
      const [evicted] = this.events.splice(evictIdx, 1);
      if (evicted.item_key && this.byKey.get(evicted.item_key) === evicted) {
        this.byKey.delete(evicted.item_key);
      }
      if (evicted.uid && this.byUid.get(evicted.uid) === evicted) {
        this.byUid.delete(evicted.uid);
      }
    }
  }

  sync(filePath) {
    if (!existsSync(filePath)) {
      if (this.initialized && this.events.length > 0) {
        this.reset(true);
      }
      this.initialized = true;
      return;
    }
    let st;
    try {
      st = lstatSync(filePath);
    } catch {
      return;
    }
    if (st.isSymbolicLink() || !st.isFile()) return;
    const inodeKey = `${st.dev}:${st.ino}`;
    const replaced =
      this.initialized &&
      ((this.fileInode !== null && inodeKey !== this.fileInode) || st.size < this.fileOffset);
    if (replaced) {
      this.reset(true);
    }
    if (st.size === this.fileOffset && this.fileInode === inodeKey) {
      this.initialized = true;
      return;
    }
    const delta = st.size - this.fileOffset;
    if (delta <= 0) {
      this.fileInode = inodeKey;
      this.initialized = true;
      return;
    }

    const buf = Buffer.allocUnsafe(delta);
    let bytesRead = 0;
    let fd = -1;
    try {
      fd = openSync(filePath, 'r');
      bytesRead = readSync(fd, buf, 0, delta, this.fileOffset);
    } catch {
      return;
    } finally {
      if (fd >= 0) {
        try { closeSync(fd); } catch {}
      }
    }
    if (bytesRead <= 0) return;

    const slice = buf.subarray(0, bytesRead);
    const lastNl = slice.lastIndexOf(0x0a);
    if (lastNl < 0) return;
    const complete = slice.subarray(0, lastNl + 1);
    this.fileOffset += complete.length;
    this.fileInode = inodeKey;
    this.initialized = true;

    const lines = complete.toString('utf-8').split('\n');
    for (const rawLine of lines) {
      const line = rawLine.trim();
      if (!line) continue;
      try {
        this.ingestRaw(JSON.parse(line));
      } catch {}
    }
  }

  snapshot({ afterRev = 0, epoch = null, maxBytes = DEFAULT_MAX_BYTES } = {}) {
    const reqEpoch = typeof epoch === 'number' && Number.isInteger(epoch) ? epoch : null;
    const reqAfter = typeof afterRev === 'number' && Number.isInteger(afterRev) && afterRev >= 0 ? afterRev : 0;
    const needReset = reqAfter <= 0 || (reqEpoch !== null && reqEpoch !== this.epoch);
    const candidates = (needReset ? this.events.slice() : this.events.filter((e) => e.rev > reqAfter)).sort(
      (a, b) => a.rev - b.rev
    );

    const budget = Math.max(4096, maxBytes);
    const page = [];
    let used = 256;
    let hasMore = false;
    for (const rec of candidates) {
      const sz = Buffer.byteLength(JSON.stringify(rec), 'utf-8') + 2;
      if (page.length > 0 && used + sz > budget) {
        hasMore = true;
        break;
      }
      page.push(rec);
      used += sz;
    }
    const cursorRev =
      hasMore && page.length > 0
        ? page[page.length - 1].rev
        : needReset
          ? this.rev
          : Math.max(reqAfter, this.rev);
    return {
      epoch: this.epoch,
      rev: cursorRev,
      latest_rev: this.rev,
      has_more: hasMore,
      total: this.events.length,
      reset: needReset,
      events: page,
    };
  }
}

export class SidecarRoomStore {
  constructor(dataDir) {
    this.dataDir = resolveDataDir(dataDir);
    this.caches = new Map();
  }

  getSnapshot({ conversationId, roomId = null, afterRev = 0, epoch = null, maxBytes = DEFAULT_MAX_BYTES } = {}) {
    const conv = typeof conversationId === 'string' ? conversationId.trim() : '';
    const emptyBase = {
      room_id: null,
      room_title: null,
      default_agent: null,
      thread_id: null,
      threads: {},
      share_context: false,
      last_seen_uid: {},
      conversation_id: conv,
      rooms: [],
      epoch: 1,
      rev: 0,
      latest_rev: 0,
      has_more: false,
      total: 0,
      reset: afterRev <= 0,
      events: [],
      active_turn: null,
      active_turns: [],
      recent_turns: [],
    };
    // Strictly require exact conversationId — NEVER show other conversations!
    if (!conv) return emptyBase;

    const reg = readJsonSafe(join(this.dataDir, 'rooms.json'));
    const allRooms = reg.rooms && typeof reg.rooms === 'object' ? reg.rooms : {};
    const activeByConv =
      reg.active_by_conversation && typeof reg.active_by_conversation === 'object'
        ? reg.active_by_conversation
        : {};
    const live = readLiveState(this.dataDir);

    const visible = Object.values(allRooms)
      .filter((m) => m && typeof m === 'object' && m.conversation_id === conv && SAFE_ROOM_ID_RE.test(String(m.room_id || '')))
      .sort((a, b) => {
        const ca = String(a.created_at || '');
        const cb = String(b.created_at || '');
        if (ca !== cb) return ca < cb ? -1 : 1;
        return String(a.room_id || '').localeCompare(String(b.room_id || ''));
      })
      .map(({ thread_history, ...m }) => {
        const roomTurns = Array.isArray(live.activeTurnsByRoom[m.room_id]) ? live.activeTurnsByRoom[m.room_id] : [];
        return {
          ...m,
          share_context: Boolean(m.share_context),
          running: roomTurns.length > 0 || Boolean(live.activeByRoom[m.room_id]),
          running_agents: roomTurns.map((t) => t.agent_display_name || t.agent || 'Agent'),
        };
      });

    if (visible.length === 0) return emptyBase;

    const cleanRoomId = typeof roomId === 'string' && SAFE_ROOM_ID_RE.test(roomId.trim()) ? roomId.trim() : null;
    let selected = null;
    if (cleanRoomId) {
      selected = visible.find((r) => r.room_id === cleanRoomId) || null;
    }
    if (!selected) {
      const activeId = activeByConv[conv];
      if (typeof activeId === 'string') {
        selected = visible.find((r) => r.room_id === activeId) || null;
      }
    }
    if (!selected) {
      selected = visible[visible.length - 1];
    }

    const selId = selected.room_id;
    let cache = this.caches.get(selId);
    if (!cache) {
      cache = new RoomTailCache();
      this.caches.set(selId, cache);
    }
    cache.sync(join(this.dataDir, 'rooms', `${selId}.jsonl`));
    const snap = cache.snapshot({ afterRev, epoch, maxBytes });
    const activeTurns = Array.isArray(live.activeTurnsByRoom[selId]) ? live.activeTurnsByRoom[selId] : [];
    return {
      ...snap,
      room_id: selId,
      room_title: selected.title || selId,
      default_agent: selected.default_agent || null,
      thread_id: selected.thread_id || null,
      threads: selected.threads && typeof selected.threads === 'object' ? selected.threads : {},
      share_context: Boolean(selected.share_context),
      last_seen_uid: selected.last_seen_uid && typeof selected.last_seen_uid === 'object' ? selected.last_seen_uid : {},
      conversation_id: conv,
      rooms: visible,
      active_turn: activeTurns.length > 0 ? activeTurns[activeTurns.length - 1] : (live.activeByRoom[selId] || null),
      active_turns: activeTurns,
      recent_turns: Array.isArray(live.recentByRoom[selId]) ? live.recentByRoom[selId] : [],
    };
  }
}
