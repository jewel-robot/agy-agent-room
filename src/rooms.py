"""Per-room isolated event stores, room registry, and Antigravity session context routing."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import threading
import time
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple
import uuid

from .events import (
    DEFAULT_MAX_EVENTS,
    EventStore,
    _ensure_private_dir,
    cross_process_lock,
    open_private_file,
)


SAFE_ROOM_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{1,63}$")
SESSION_CONTEXT_TTL_SECONDS = 1800.0
PENDING_CALL_TTL_SECONDS = 30.0
MAX_ROOMS = 80
HOOK_CALL_ID = "_agent_room_call_id"
TOOL_DEFAULTS = {
    "agent_turn": {"mode": "review", "new_room": False},
    "agent_status": {"wait_seconds": 0},
    "agent_rooms": {"scope": "session"},
    "agent_panel": {"open_http": False},
    "room_report": {"new_room": False},
}


def normalize_tool_arguments(tool_name: str, arguments: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Use the same top-level defaults for hook matching and execution."""
    args = dict(TOOL_DEFAULTS.get(tool_name.strip(), {}))
    if arguments:
        args.update((key, value) for key, value in arguments.items() if value is not None)
    return args


def hash_tool_call(tool_name: str, arguments: Optional[Dict[str, Any]] = None) -> str:
    """Deterministic fingerprint for correlating PreToolUse hook calls with MCP tools/call."""
    name = tool_name.strip()
    args = normalize_tool_arguments(name, arguments)
    args.pop(HOOK_CALL_ID, None)
    payload = {"tool": name, "args": args}
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


def record_pending_call(
    data_dir: Path,
    *,
    tool_name: str,
    arguments: Optional[Dict[str, Any]],
    conversation_id: str,
    call_id: Optional[str] = None,
    workspace_paths: Optional[List[str]] = None,
    cwd: str = "",
) -> None:
    """Record exact conversationId immediately before an MCP tool executes (from PreToolUse)."""
    tool_name = tool_name.strip()
    conv = (conversation_id or "").strip()
    if not conv or not tool_name:
        return
    safe_dir = _ensure_private_dir(data_dir)
    lock_path = safe_dir / "rooms.lock"
    pending_path = safe_dir / "pending_calls.json"
    now = time.time()
    sig = hash_tool_call(tool_name, arguments)
    norm_ws: List[str] = []
    for raw_ws in list(workspace_paths or []) + ([cwd] if cwd else []):
        if isinstance(raw_ws, str) and raw_ws.strip():
            try:
                norm_ws.append(str(Path(raw_ws).expanduser().resolve()))
            except OSError:
                norm_ws.append(raw_ws.strip())

    with cross_process_lock(lock_path):
        state = _read_json_safe(pending_path)
        entries = state.get("entries")
        if not isinstance(entries, list):
            entries = []
        fresh = [
            e for e in entries
            if isinstance(e, dict) and (now - float(e.get("ts") or 0)) <= PENDING_CALL_TTL_SECONDS
        ][-30:]
        fresh.append(
            {
                "sig": sig,
                "tool": tool_name,
                "call_id": call_id,
                "conversation_id": conv,
                "workspace_paths": norm_ws,
                "ts": now,
            }
        )
        _write_json_atomic(pending_path, {"entries": fresh})


def pop_pending_call_context(
    data_dir: Path,
    *,
    tool_name: str,
    arguments: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    """Pop the exact conversationId recorded by PreToolUse for this MCP tool call."""
    tool_name = tool_name.strip()
    if not tool_name:
        return None
    call_id = (arguments or {}).get(HOOK_CALL_ID)
    if call_id is not None and (not isinstance(call_id, str) or not call_id.strip()):
        raise ValueError("Invalid Agent Room hook call ID.")
    safe_dir = _ensure_private_dir(data_dir)
    lock_path = safe_dir / "rooms.lock"
    pending_path = safe_dir / "pending_calls.json"
    if call_id is None and not pending_path.exists():
        return None
    now = time.time()
    sig = hash_tool_call(tool_name, arguments)

    with cross_process_lock(lock_path):
        state = _read_json_safe(pending_path)
        entries = state.get("entries")
        if not isinstance(entries, list):
            entries = []
        fresh = [
            e for e in entries
            if isinstance(e, dict) and (now - float(e.get("ts") or 0)) <= PENDING_CALL_TTL_SECONDS
        ]
        if call_id is not None:
            matches = [e for e in fresh if e.get("call_id") == call_id]
            if len(matches) != 1 or matches[0].get("sig") != sig:
                raise ValueError("Unknown, expired or mismatched Agent Room hook call ID.")
            fresh.remove(matches[0])
            _write_json_atomic(pending_path, {"entries": fresh})
            return matches[0]

        # Old hosts have no per-call ID. Never consume a tagged request by signature.
        pending = [e for e in fresh if e.get("tool") == tool_name and not e.get("call_id")]
        matches = [entry for entry in pending if entry.get("sig") == sig]
        if tool_name == "agent_rooms" and (arguments or {}).get("scope") == "all":
            # Global listing is independent of conversation selection.
            if matches:
                fresh.remove(matches[0])
                _write_json_atomic(pending_path, {"entries": fresh})
            return None
        if not matches:
            if len(fresh) != len(entries):
                _write_json_atomic(pending_path, {"entries": fresh})
            if any(e.get("sig") == sig for e in fresh):
                raise ValueError("Missing Agent Room hook call ID. Retry the tool call.")
            if pending:
                raise ValueError("Tool arguments differ from the pending hook. Retry with the original arguments.")
            return None

        # Identical calls can arrive in either order. Reject every affected request,
        # including the last one, instead of assigning it the remaining conversation.
        if len({entry.get("conversation_id") for entry in matches}) > 1:
            for entry in matches:
                entry["ambiguous"] = True
        matched = matches[0]
        fresh.remove(matched)
        _write_json_atomic(pending_path, {"entries": fresh})
        if matched.get("ambiguous"):
            raise ValueError("Ambiguous conversation for this tool call. Retry with a distinct room_id or turn_id.")
        # A cancelled approval can leave an unused, untagged hook behind.
        ctx = _read_json_safe(safe_dir / "session_context.json")
        current = ctx.get("last_conversation_id")
        updated = ctx.get("updated_at")
        workspace = (arguments or {}).get("workspace")
        if isinstance(workspace, str) and workspace.strip():
            raw_ws = workspace.strip()
            try:
                ws_key = str(Path(raw_ws).expanduser().resolve())
            except OSError:
                ws_key = raw_ws
            by_workspace = ctx.get("by_workspace") or {}
            entry = by_workspace.get(ws_key)
            if not isinstance(entry, dict) and ws_key != raw_ws:
                entry = by_workspace.get(raw_ws)
            if isinstance(entry, dict):
                current = entry.get("conversation_id")
                updated = entry.get("updated_at")
        if current and current != matched["conversation_id"] and float(updated or 0) >= matched["ts"]:
            raise ValueError("Ambiguous conversation after a context change. Retry from the original conversation.")
        return matched


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write_json_atomic(path: Path, data: Dict[str, Any]) -> None:
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    fd = open_private_file(tmp_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
    fh = None
    try:
        fh = os.fdopen(fd, "w", encoding="utf-8")
    except Exception:
        os.close(fd)
        raise
    try:
        with fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
            fh.flush()
        os.replace(str(tmp_path), str(path))
    except Exception:
        try:
            if tmp_path.exists() or tmp_path.is_symlink():
                tmp_path.unlink()
        except OSError:
            pass
        raise


def _read_json_safe(path: Path) -> Dict[str, Any]:
    if not path.exists() or path.is_symlink():
        return {}
    try:
        fd = open_private_file(path, os.O_RDONLY, 0o600)
        with os.fdopen(fd, "r", encoding="utf-8") as fh:
            data = json.load(fh)
            return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def write_session_context(
    data_dir: Path,
    *,
    conversation_id: str,
    workspace_paths: Optional[List[str]] = None,
    cwd: str = "",
) -> None:
    """Record the latest Antigravity conversation context (called by PreInvocation hook)."""
    conv = (conversation_id or "").strip()
    if not conv:
        return
    safe_dir = _ensure_private_dir(data_dir)
    lock_path = safe_dir / "rooms.lock"
    ctx_path = safe_dir / "session_context.json"
    now = time.time()

    with cross_process_lock(lock_path):
        state = _read_json_safe(ctx_path)
        by_workspace = state.get("by_workspace")
        if not isinstance(by_workspace, dict):
            by_workspace = {}
        norm_workspaces: List[str] = []
        for raw_ws in list(workspace_paths or []) + ([cwd] if cwd else []):
            if isinstance(raw_ws, str) and raw_ws.strip():
                try:
                    norm = str(Path(raw_ws).expanduser().resolve())
                except OSError:
                    norm = raw_ws.strip()
                norm_workspaces.append(norm)

        # Debounce redundant disk writes within 2s when the active conversation & workspaces are unchanged
        prev_conv = state.get("last_conversation_id")
        prev_ts = float(state.get("updated_at") or 0)
        if (
            prev_conv == conv
            and (now - prev_ts) < 2.0
            and all(
                isinstance(by_workspace.get(w), dict) and by_workspace[w].get("conversation_id") == conv
                for w in norm_workspaces
            )
        ):
            return

        entry = {"conversation_id": conv, "updated_at": now}
        for norm in norm_workspaces:
            by_workspace[norm] = entry
        # Bound map size
        if len(by_workspace) > 40:
            sorted_items = sorted(
                by_workspace.items(),
                key=lambda kv: float(kv[1].get("updated_at", 0)) if isinstance(kv[1], dict) else 0.0,
                reverse=True,
            )
            by_workspace = dict(sorted_items[:30])

        _write_json_atomic(
            ctx_path,
            {
                "last_conversation_id": conv,
                "updated_at": now,
                "by_workspace": by_workspace,
            },
        )


def lookup_active_room_for_conversation(data_dir: Path, conversation_id: str) -> Optional[str]:
    """Fast cross-process lookup used by PostToolUse hook to route events to the bound started room."""
    conv = (conversation_id or "").strip()
    if not conv:
        return None
    safe_dir = _ensure_private_dir(data_dir)
    lock_path = safe_dir / "rooms.lock"
    reg_path = safe_dir / "rooms.json"
    with cross_process_lock(lock_path):
        reg = _read_json_safe(reg_path)
        by_conv = reg.get("active_by_conversation")
        if not isinstance(by_conv, dict):
            return None
        room_id = by_conv.get(conv)
        if not isinstance(room_id, str) or not SAFE_ROOM_ID_RE.match(room_id):
            return None
        rooms = reg.get("rooms")
        if not isinstance(rooms, dict):
            return None
        room = rooms.get(room_id)
        if not isinstance(room, dict):
            return None
        if room.get("conversation_id") != conv:
            return None
        # Only capture Antigravity tool calls into a room where agent collaboration actually started
        if not (room.get("started") or room.get("thread_id") or bool(room.get("threads"))):
            return None
        return room_id


def _normalize_room_meta(raw: Dict[str, Any]) -> Dict[str, Any]:
    """Ensure room metadata carries backward-compatible `threads` map and `default_agent`."""
    meta = dict(raw)
    raw_threads = meta.get("threads")
    threads: Dict[str, str] = {}
    if isinstance(raw_threads, dict):
        for k, v in raw_threads.items():
            if isinstance(k, str) and k.strip() and isinstance(v, str) and v.strip():
                threads[k.strip().lower()] = v.strip()
    raw_tid = meta.get("thread_id")
    tid = raw_tid.strip() if isinstance(raw_tid, str) and raw_tid.strip() else None
    raw_default = meta.get("default_agent")
    default_agent = raw_default.strip().lower() if isinstance(raw_default, str) and raw_default.strip() else None

    if tid and not threads:
        threads[default_agent or "codex"] = tid
    if default_agent is None and threads:
        default_agent = next(iter(threads.keys()))
    if tid is None and threads:
        tid = threads.get(default_agent or "") or next(iter(threads.values()))

    meta["threads"] = threads
    meta["thread_id"] = tid
    meta["default_agent"] = default_agent
    meta["share_context"] = bool(meta.get("share_context", False))
    raw_seen = meta.get("last_seen_uid")
    last_seen: Dict[str, str] = {}
    if isinstance(raw_seen, dict):
        for k, v in raw_seen.items():
            if isinstance(k, str) and k.strip() and isinstance(v, str) and v.strip():
                last_seen[k.strip().lower()] = v.strip()
    meta["last_seen_uid"] = last_seen
    raw_history = meta.get("thread_history")
    history = {}
    if isinstance(raw_history, dict):
        for thread_id, entry in raw_history.items():
            if not isinstance(thread_id, str) or not thread_id.strip() or not isinstance(entry, dict):
                continue
            owner = entry.get("agent")
            if not isinstance(owner, str) or not owner.strip():
                continue
            cursor = entry.get("last_seen_uid")
            history[thread_id.strip()] = {
                "agent": owner.strip().lower(),
                "last_seen_uid": cursor.strip() if isinstance(cursor, str) and cursor.strip() else None,
            }
    meta["thread_history"] = history
    return meta


def room_thread_info(meta: Dict[str, Any], thread_id: str) -> Tuple[Optional[str], Optional[str]]:
    """Return the owner and cursor for an active or previously selected CLI session."""
    for agent, active_id in meta["threads"].items():
        if thread_id == active_id:
            return agent, meta["last_seen_uid"].get(agent)
    previous = meta["thread_history"].get(thread_id, {})
    return previous.get("agent"), previous.get("last_seen_uid")


def _select_thread(meta: Dict[str, Any], agent: str, thread_id: str) -> None:
    current = meta["threads"].get(agent)
    if current != thread_id:
        history = meta["thread_history"]
        seen = meta["last_seen_uid"]
        if current:
            history[current] = {"agent": agent, "last_seen_uid": seen.pop(agent, None)}
        previous = history.pop(thread_id, None)
        if previous and previous.get("last_seen_uid"):
            seen[agent] = previous["last_seen_uid"]
        meta["threads"][agent] = thread_id
    meta["thread_id"] = thread_id


def validate_room_id(raw: Optional[str]) -> Optional[str]:
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("room_id must be a non-empty string.")
    val = raw.strip()
    if not SAFE_ROOM_ID_RE.match(val):
        raise ValueError("room_id contains invalid characters.")
    return val


class RoomManager:
    """Manages isolated Agent Room instances, their EventStores, and session bindings."""

    def __init__(self, data_dir: Path, *, maxlen: int = DEFAULT_MAX_EVENTS) -> None:
        self.data_dir = _ensure_private_dir(data_dir)
        self.rooms_dir = _ensure_private_dir(self.data_dir / "rooms")
        self.registry_path = self.data_dir / "rooms.json"
        self.context_path = self.data_dir / "session_context.json"
        self.lock_path = self.data_dir / "rooms.lock"
        self.maxlen = maxlen
        self._lock = threading.Lock()
        self._stores: Dict[str, EventStore] = {}
        self._maybe_migrate_legacy_events()

    def _maybe_migrate_legacy_events(self) -> None:
        """One-time migration of pre-v0.3 single-file events.jsonl into a proper Room."""
        legacy_path = self.data_dir / "events.jsonl"
        if self.registry_path.exists() or not legacy_path.exists() or legacy_path.is_symlink():
            return
        with cross_process_lock(self.lock_path):
            if self.registry_path.exists() or not legacy_path.exists() or legacy_path.is_symlink():
                return
            try:
                st = legacy_path.lstat()
                if st.st_size == 0:
                    return
                fd = open_private_file(legacy_path, os.O_RDONLY, 0o600)
                with os.fdopen(fd, "r", encoding="utf-8", errors="replace") as fh:
                    raw_lines = fh.read().splitlines()
            except OSError:
                return

            kept: List[Dict[str, Any]] = []
            thread_id: Optional[str] = None
            workspace_str = ""
            conv_prefixes = set()
            for line in raw_lines:
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(ev, dict):
                    continue
                if not ev.get("uid"):
                    ev["uid"] = "leg-" + uuid.uuid4().hex[:12]
                turn_str = str(ev.get("turn") or "")
                m_conv = re.match(r"^对话\s+([0-9a-fA-F-]{6,12})", turn_str)
                if m_conv:
                    conv_prefixes.add(m_conv.group(1).lower())
                meta = ev.get("meta") if isinstance(ev.get("meta"), dict) else {}
                if isinstance(meta.get("thread_id"), str) and meta["thread_id"]:
                    thread_id = meta["thread_id"]
                detail_str = str(ev.get("detail") or "")
                if ev.get("kind") == "状态" and "已连接" in str(ev.get("title") or ""):
                    for dline in detail_str.splitlines():
                        if dline.startswith("thread_id:"):
                            thread_id = dline.split(":", 1)[1].strip() or thread_id
                        elif dline.startswith("workspace:"):
                            workspace_str = dline.split(":", 1)[1].strip() or workspace_str
                kept.append(ev)

            if not kept:
                return

            # Bind migrated room to the matching conversation_id from session_context if available
            ctx = _read_json_safe(self.context_path)
            conv_id = ""
            last_cid = str(ctx.get("last_conversation_id") or "").strip()
            if last_cid:
                if not conv_prefixes or any(last_cid.lower().startswith(p) for p in conv_prefixes):
                    conv_id = last_cid

            room_id = "rm-legacy"
            title = Path(workspace_str).name if workspace_str else "历史协作记录"
            now = _now_iso()

            dest_path = self.rooms_dir / f"{room_id}.jsonl"
            dest_fd = open_private_file(dest_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
            fh_dest = None
            try:
                fh_dest = os.fdopen(dest_fd, "w", encoding="utf-8")
            except Exception:
                os.close(dest_fd)
                raise
            with fh_dest:
                for ev in kept[-self.maxlen :]:
                    fh_dest.write(json.dumps(ev, ensure_ascii=False) + "\n")
                fh_dest.flush()

            reg = {
                "rooms": {
                    room_id: {
                        "room_id": room_id,
                        "title": title,
                        "workspace": workspace_str,
                        "conversation_id": conv_id,
                        "default_agent": "codex",
                        "thread_id": thread_id,
                        "threads": ({"codex": thread_id} if thread_id else {}),
                        "share_context": False,
                        "last_seen_uid": {},
                        "started": True,
                        "created_at": str(kept[0].get("time") or now),
                        "updated_at": str(kept[-1].get("time") or now),
                    }
                },
                "active_by_conversation": ({conv_id: room_id} if conv_id else {}),
                "focused_room_id": room_id,
            }
            self._save_registry_locked(reg)
            try:
                os.replace(str(legacy_path), str(self.data_dir / "events.jsonl.migrated"))
            except OSError:
                pass

    def _load_registry_locked(self) -> Dict[str, Any]:
        reg = _read_json_safe(self.registry_path)
        raw_rooms = reg.get("rooms")
        rooms: Dict[str, Dict[str, Any]] = {}
        if isinstance(raw_rooms, dict):
            for rid, meta in raw_rooms.items():
                if isinstance(rid, str) and isinstance(meta, dict):
                    rooms[rid] = _normalize_room_meta(meta)
        active_by_conv = reg.get("active_by_conversation")
        if not isinstance(active_by_conv, dict):
            active_by_conv = {}
        focused = reg.get("focused_room_id")
        if not isinstance(focused, str) or focused not in rooms:
            focused = None
        return {
            "rooms": rooms,
            "active_by_conversation": active_by_conv,
            "focused_room_id": focused,
        }

    def _save_registry_locked(self, reg: Dict[str, Any]) -> None:
        # Prune oldest rooms if above MAX_ROOMS
        rooms = reg["rooms"]
        if len(rooms) > MAX_ROOMS:
            ordered = sorted(
                rooms.items(),
                key=lambda kv: str(kv[1].get("updated_at", "")),
                reverse=True,
            )
            keep_ids = {k for k, _ in ordered[:MAX_ROOMS]}
            for rid in list(rooms.keys()):
                if rid not in keep_ids:
                    del rooms[rid]
                    self._remove_room_files(rid)
                    self._stores.pop(rid, None)
            reg["active_by_conversation"] = {
                c: r for c, r in reg["active_by_conversation"].items() if r in keep_ids
            }
            if reg.get("focused_room_id") not in keep_ids:
                reg["focused_room_id"] = ordered[0][0] if ordered else None
        _write_json_atomic(self.registry_path, reg)

    def _remove_room_files(self, room_id: str) -> None:
        for suffix in (".jsonl", ".lock"):
            path = self.rooms_dir / f"{room_id}{suffix}"
            try:
                if path.exists() or path.is_symlink():
                    path.unlink()
            except OSError:
                pass

    def resolve_conversation_id(self, workspace: Optional[Path] = None) -> str:
        """Read current Antigravity conversationId captured by PreInvocation hook."""
        with cross_process_lock(self.lock_path):
            ctx = _read_json_safe(self.context_path)
        now = time.time()
        by_ws = ctx.get("by_workspace")
        ws_str = str(workspace) if workspace is not None else ""
        if ws_str and isinstance(by_ws, dict):
            entry = by_ws.get(ws_str)
            if isinstance(entry, dict):
                ts = float(entry.get("updated_at") or 0)
                cid = entry.get("conversation_id")
                if isinstance(cid, str) and cid and (now - ts) <= SESSION_CONTEXT_TTL_SECONDS:
                    return cid
        ts = float(ctx.get("updated_at") or 0)
        last_cid = ctx.get("last_conversation_id")
        if isinstance(last_cid, str) and last_cid and (now - ts) <= SESSION_CONTEXT_TTL_SECONDS:
            # Never borrow another workspace's active conversation when an explicit workspace didn't match
            if ws_str and isinstance(by_ws, dict) and by_ws:
                last_belongs_elsewhere = any(
                    k != ws_str and isinstance(v, dict) and v.get("conversation_id") == last_cid
                    for k, v in by_ws.items()
                )
                if last_belongs_elsewhere:
                    return ""
            return last_cid
        return ""

    def pop_pending_call_context(
        self,
        tool_name: str,
        arguments: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        return pop_pending_call_context(self.data_dir, tool_name=tool_name, arguments=arguments)

    def get_store(self, room_id: str) -> EventStore:
        rid = validate_room_id(room_id)
        assert rid is not None
        with self._lock:
            store = self._stores.get(rid)
            if store is None:
                store = EventStore(
                    data_dir=self.rooms_dir,
                    maxlen=self.maxlen,
                    file_name=f"{rid}.jsonl",
                    lock_name=f"{rid}.lock",
                )
                self._stores[rid] = store
            return store

    def get_room(self, room_id: str) -> Optional[Dict[str, Any]]:
        rid = validate_room_id(room_id)
        assert rid is not None
        with cross_process_lock(self.lock_path):
            reg = self._load_registry_locked()
            room = reg["rooms"].get(rid)
            return dict(room) if isinstance(room, dict) else None

    def bind_workspace(self, room_id: str, conversation_id: str, workspace: Path) -> None:
        """Bind an unassigned room without changing the active room or starting a turn."""
        with cross_process_lock(self.lock_path):
            reg = self._load_registry_locked()
            room = reg["rooms"].get(room_id)
            if room is None or (room.get("conversation_id") or "") != conversation_id:
                raise ValueError(f"Room `{room_id}` does not belong to the current conversation.")
            if room.get("workspace"):
                if room["workspace"] != str(workspace):
                    raise ValueError("This room belongs to another workspace.")
                return
            room["workspace"] = str(workspace)
            self._save_registry_locked(reg)

    def count_rooms(self) -> int:
        with cross_process_lock(self.lock_path):
            reg = self._load_registry_locked()
            return len(reg["rooms"])

    def resolve_workspace_for_conversation(self, conversation_id: Optional[str] = None) -> Optional[Path]:
        """Find the most recent workspace path associated with a conversation."""
        conv = (conversation_id or "").strip()
        with cross_process_lock(self.lock_path):
            ctx = _read_json_safe(self.context_path)
            reg = self._load_registry_locked()

        best_ws = ""
        best_ts = -1.0
        by_ws = ctx.get("by_workspace")
        if isinstance(by_ws, dict):
            for ws_key, entry in by_ws.items():
                if not isinstance(ws_key, str) or not ws_key.strip() or not isinstance(entry, dict):
                    continue
                if (entry.get("conversation_id") or "") != conv:
                    continue
                ts = float(entry.get("updated_at") or 0)
                if ts > best_ts:
                    best_ts = ts
                    best_ws = ws_key.strip()

        if not best_ws:
            candidates = [m for m in reg["rooms"].values() if (m.get("conversation_id") or "") == conv]
            candidates.sort(key=lambda m: str(m.get("updated_at", "")), reverse=True)
            for m in candidates:
                ws_val = str(m.get("workspace") or "").strip()
                if ws_val:
                    best_ws = ws_val
                    break

        if not best_ws:
            return None
        try:
            p = Path(best_ws).expanduser().resolve(strict=True)
            return p if p.is_dir() else None
        except OSError:
            return None

    @staticmethod
    def _room_accessible_for_conv(meta: Dict[str, Any], conv: str) -> bool:
        """Return True if a room belongs to `conv` (or is an unbound legacy room when `conv` is set)."""
        room_conv = str(meta.get("conversation_id") or "").strip()
        if not room_conv:
            return True
        return bool(conv) and room_conv == conv

    @staticmethod
    def _generate_room_title_locked(
        rooms: Dict[str, Dict[str, Any]],
        conv: str,
        workspace: Optional[Path],
        clean_title: str,
    ) -> str:
        if clean_title:
            return clean_title
        scope_rooms = [
            m for m in rooms.values()
            if (not conv or m.get("conversation_id") == conv)
        ]
        existing_titles = {str(m.get("title") or "") for m in scope_rooms}
        base_name = (workspace.name if workspace is not None and workspace.name else "") or "Agent Room"
        if base_name not in existing_titles:
            return base_name
        idx = 2
        while f"{base_name} #{idx}" in existing_titles:
            idx += 1
        return f"{base_name} #{idx}"

    def resolve_or_create_room(
        self,
        *,
        workspace: Optional[Path] = None,
        room_id: Optional[str] = None,
        room_title: Optional[str] = None,
        thread_id: Optional[str] = None,
        agent: Optional[str] = None,
        conversation_id: Optional[str] = None,
        new_room: bool = False,
        mode: str = "review",
        started: bool = True,
        share_context: Optional[bool] = None,
    ) -> Tuple[Dict[str, Any], EventStore]:
        """Create or select a room outside of an agent launch."""
        with self.prepare_room(
            workspace=workspace, room_id=room_id, room_title=room_title, thread_id=thread_id,
            agent=agent, conversation_id=conversation_id, new_room=new_room, started=started,
            share_context=share_context,
        ) as (meta, store, commit):
            commit(None)
            return meta, store

    @contextmanager
    def prepare_room(
        self,
        *,
        workspace: Optional[Path],
        room_id: Optional[str],
        room_title: Optional[str],
        thread_id: Optional[str],
        agent: Optional[str],
        conversation_id: Optional[str],
        new_room: bool,
        started: bool = True,
        share_context: Optional[bool] = None,
        bind_thread_on_commit: bool = True,
    ) -> Iterator[Tuple[Dict[str, Any], EventStore, Callable[[Optional[str]], None]]]:
        """Keep selection and admission under the same registry lock until the CLI starts."""
        explicit_rid = validate_room_id(room_id)
        if explicit_rid and new_room:
            raise ValueError("Cannot pass both room_id and new_room=true.")
        clean_title = (room_title or "").strip()[:80]
        clean_agent = agent.strip().lower() if isinstance(agent, str) and agent.strip() else None
        conv = (conversation_id or "").strip()
        ws_str = str(workspace) if workspace is not None else ""
        now = _now_iso()

        with cross_process_lock(self.lock_path):
            reg = self._load_registry_locked()
            rooms = reg["rooms"]
            active_by_conv = reg["active_by_conversation"]
            chosen_id = explicit_rid
            if explicit_rid:
                if explicit_rid not in rooms:
                    raise ValueError(f"Unknown room_id: {explicit_rid}")
                if not self._room_accessible_for_conv(rooms[explicit_rid], conv):
                    raise ValueError(f"Room `{explicit_rid}` does not belong to the current conversation.")

            # Check ownership even when the caller explicitly selects or creates a room.
            if thread_id:
                for rid, rmeta in rooms.items():
                    owner, _ = room_thread_info(rmeta, thread_id)
                    if not owner:
                        continue
                    if not self._room_accessible_for_conv(rmeta, conv):
                        raise ValueError("This thread_id belongs to another conversation.")
                    if clean_agent and owner != clean_agent:
                        raise ValueError(f"This thread_id belongs to agent `{owner}`, not `{clean_agent}`.")
                    if new_room or (chosen_id and chosen_id != rid):
                        raise ValueError("This thread_id belongs to another room.")
                    chosen_id = rid
                    clean_agent = owner

            if not chosen_id and not new_room and conv:
                active = active_by_conv.get(conv)
                candidate = rooms.get(active)
                if (
                    candidate
                    and self._room_accessible_for_conv(candidate, conv)
                    and (not clean_title or candidate.get("title") == clean_title)
                    and (not ws_str or not candidate.get("workspace") or candidate["workspace"] == ws_str)
                ):
                    chosen_id = active
                elif clean_title:
                    for rid, rmeta in rooms.items():
                        if rmeta.get("conversation_id") != conv or rmeta.get("title") != clean_title:
                            continue
                        if ws_str and rmeta.get("workspace") and rmeta["workspace"] != ws_str:
                            continue
                        chosen_id = rid
                        break

            creating = chosen_id is None
            if chosen_id is None:
                chosen_id = "rm-" + uuid.uuid4().hex[:8]
                title = self._generate_room_title_locked(rooms, conv, workspace, clean_title)

                rooms[chosen_id] = {
                    "room_id": chosen_id,
                    "title": title,
                    "default_agent": None,
                    "thread_id": None,
                    "threads": {},
                    "thread_history": {},
                    "share_context": bool(share_context) if share_context is not None else False,
                    "last_seen_uid": {},
                    "created_at": now,
                }
            meta = rooms[chosen_id]
            if not creating and share_context is not None and bool(share_context) != bool(meta.get("share_context", False)):
                existing_flag = bool(meta.get("share_context", False))
                raise ValueError(
                    f"Room `{chosen_id}` already has share_context={existing_flag}; "
                    f"pass new_room=true to create a room with a different sharing scope."
                )
            if ws_str and meta.get("workspace") and meta["workspace"] != ws_str:
                raise ValueError("This room belongs to another workspace.")
            meta["updated_at"] = now
            meta["title"] = clean_title or meta["title"]
            meta["workspace"] = ws_str or meta.get("workspace", "")
            meta["conversation_id"] = conv
            meta["started"] = bool(started or thread_id or meta.get("started"))
            if conv:
                active_by_conv[conv] = chosen_id
            reg["focused_room_id"] = chosen_id

            def commit(agent_id: Optional[str]) -> None:
                owner = agent_id or clean_agent or meta.get("default_agent")
                if thread_id and bind_thread_on_commit:
                    owner = owner or "codex"
                    _select_thread(meta, owner, thread_id)
                if not meta.get("default_agent"):
                    meta["default_agent"] = owner
                self._save_registry_locked(reg)

            store = self.get_store(chosen_id)
            try:
                yield meta, store, commit
            except Exception:
                if creating:
                    with self._lock:
                        self._stores.pop(chosen_id, None)
                raise

    @contextmanager
    def commit_turn_success(
        self,
        room_id: str,
        agent: str,
        *,
        thread_id: Optional[str] = None,
        last_seen_uid: Optional[str] = None,
        update_last_seen: bool = False,
    ) -> Iterator[None]:
        """Keep dispatch blocked until the new session cursor and its reply are both visible."""
        rid = validate_room_id(room_id)
        if not rid:
            raise ValueError("Missing room_id for turn completion.")
        agent_key = (agent or "codex").strip().lower() or "codex"
        with cross_process_lock(self.lock_path):
            reg = self._load_registry_locked()
            previous = reg["rooms"].get(rid)
            if previous is None:
                raise ValueError(f"Unknown room_id: {rid}")
            meta = dict(previous)
            for field in ("threads", "thread_history", "last_seen_uid"):
                meta[field] = previous[field].copy()
            if thread_id:
                _select_thread(meta, agent_key, thread_id)
            if not meta.get("default_agent"):
                meta["default_agent"] = agent_key
            if update_last_seen:
                seen_map = meta["last_seen_uid"]
                if last_seen_uid:
                    seen_map[agent_key] = last_seen_uid
                else:
                    seen_map.pop(agent_key, None)
            meta["started"] = True
            meta["updated_at"] = _now_iso()
            reg["rooms"][rid] = meta
            self._save_registry_locked(reg)
            try:
                yield
            except Exception:
                reg["rooms"][rid] = previous
                self._save_registry_locked(reg)
                raise

    def bind_thread(self, room_id: str, thread_id: str, agent: str = "codex") -> None:
        rid = validate_room_id(room_id)
        if not rid or not thread_id:
            return
        agent_key = (agent or "codex").strip().lower() or "codex"
        with cross_process_lock(self.lock_path):
            reg = self._load_registry_locked()
            meta = reg["rooms"].get(rid)
            if isinstance(meta, dict):
                _select_thread(meta, agent_key, thread_id)
                if not meta.get("default_agent"):
                    meta["default_agent"] = agent_key
                meta["started"] = True
                meta["updated_at"] = _now_iso()
                self._save_registry_locked(reg)

    def touch_room(self, room_id: str, conversation_id: Optional[str] = None) -> None:
        rid = validate_room_id(room_id)
        if not rid:
            return
        with cross_process_lock(self.lock_path):
            reg = self._load_registry_locked()
            meta = reg["rooms"].get(rid)
            if isinstance(meta, dict):
                meta["updated_at"] = _now_iso()
                reg["focused_room_id"] = rid
                if conversation_id:
                    reg["active_by_conversation"][conversation_id] = rid
                self._save_registry_locked(reg)

    def resolve_panel_view(
        self,
        *,
        room_id: Optional[str] = None,
        conversation_id: Optional[str] = None,
        scope: str = "session",
    ) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
        """Determine the focused room and stably ordered visible room list for a given scope."""
        explicit_rid = validate_room_id(room_id) if room_id else None
        conv = (conversation_id or "").strip()

        with cross_process_lock(self.lock_path):
            reg = self._load_registry_locked()
            rooms = reg["rooms"]
            active_by_conv = reg["active_by_conversation"]

            if scope == "all":
                # Explicit all-rooms view (used only by explicit CLI/API queries, never by sidecar pane)
                visible = sorted(
                    (dict(m) for m in rooms.values()),
                    key=lambda m: (str(m.get("created_at", "")), str(m.get("room_id", ""))),
                    reverse=True,
                )
            else:
                visible = sorted(
                    (dict(m) for m in rooms.values() if (m.get("conversation_id") or "") == conv),
                    key=lambda m: (str(m.get("created_at", "")), str(m.get("room_id", ""))),
                )

            selected = next((m for m in visible if m["room_id"] == explicit_rid), None)
            if selected is None and conv and scope != "all":
                active_id = active_by_conv.get(conv)
                if active_id and active_id in rooms and rooms[active_id].get("conversation_id") == conv:
                    selected = dict(rooms[active_id])
                elif visible:
                    selected = visible[-1]
            elif selected is None and scope == "all":
                focused_id = reg.get("focused_room_id")
                if focused_id and focused_id in rooms:
                    selected = dict(rooms[focused_id])
                elif visible:
                    selected = visible[0]
            elif selected is None and visible:
                selected = visible[-1]

            return selected, visible

    def list_rooms(self, *, conversation_id: Optional[str] = None, scope: str = "session") -> List[Dict[str, Any]]:
        _, visible = self.resolve_panel_view(conversation_id=conversation_id, scope=scope)
        return visible

    def delete_room(self, room_id: str) -> bool:
        rid = validate_room_id(room_id)
        if not rid:
            return False
        with cross_process_lock(self.lock_path):
            reg = self._load_registry_locked()
            if rid not in reg["rooms"]:
                return False
            del reg["rooms"][rid]
            reg["active_by_conversation"] = {
                c: r for c, r in reg["active_by_conversation"].items() if r != rid
            }
            if reg.get("focused_room_id") == rid:
                remaining = sorted(
                    reg["rooms"].values(),
                    key=lambda m: str(m.get("updated_at", "")),
                    reverse=True,
                )
                reg["focused_room_id"] = remaining[0]["room_id"] if remaining else None
            self._save_registry_locked(reg)
        with self._lock:
            self._stores.pop(rid, None)
        self._remove_room_files(rid)
        return True
