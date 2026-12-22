/**
 * Antigravity Sidecar backend for Agent Room (`SIDECAR_UI_ENTRYPOINT_AUX_PANE` only).
 *
 * Strictly scoped to each conversation's authoritative `window.sidecar.conversationId`.
 * Serves the single-file `ui/panel.html`, tails per-room JSONL stores in-process (<1ms),
 * and delegates room mutations (`create`/`focus`/`cancel`) to `scripts/panel_api.py`
 * for shared cross-process file locking and private permissions.
 */
import { execFile } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { SidecarRoomStore, parseFirstWorkspacePath, resolveDataDir } from './store.mjs';

const execFileAsync = promisify(execFile);
const { SidecarApp, Response } = await import('sidecar_sdk');

const __dirname = dirname(fileURLToPath(import.meta.url));
const PLUGIN_ROOT = resolve(__dirname, '..', '..');
const PANEL_HTML_PATH = join(PLUGIN_ROOT, 'ui', 'panel.html');
const PANEL_API_SCRIPT = join(PLUGIN_ROOT, 'scripts', 'panel_api.py');
const DATA_DIR = resolveDataDir();
const NO_STORE = { 'Cache-Control': 'no-store' };

const store = new SidecarRoomStore(DATA_DIR);
const app = new SidecarApp();

async function runPanelApi(action, args) {
  const argv = [PANEL_API_SCRIPT, action, '--data-dir', DATA_DIR, ...args];
  const { stdout } = await execFileAsync('python3', argv, {
    timeout: 8000,
    maxBuffer: 1024 * 1024,
  });
  return JSON.parse(stdout.trim() || '{}');
}

function getConversationId(data) {
  const fromQuery = typeof data?.conversationId === 'string' ? data.conversationId.trim() : '';
  const fromConfig = typeof app.config?.conversationId === 'string' ? app.config.conversationId.trim() : '';
  return fromQuery || fromConfig || '';
}

const PRELOAD_TAG_RE = /<script\b[^>]*\bsrc=["']\/preload\.js["'][^>]*>\s*<\/script>/i;
const PRELOAD_TAG = '<script src="/preload.js"></script>';

function injectSidecarPreload(html) {
  if (PRELOAD_TAG_RE.test(html)) return html;
  if (/<\/head>/i.test(html)) {
    return html.replace(/<\/head>/i, (closing) => `${PRELOAD_TAG}\n${closing}`);
  }
  return `${PRELOAD_TAG}\n${html}`;
}

app.page('/', () => {
  const html = injectSidecarPreload(readFileSync(PANEL_HTML_PATH, 'utf-8'));
  return new Response(html, {
    contentType: 'text/html; charset=utf-8',
    headers: NO_STORE,
  });
});

app.api(
  '/api/snapshot',
  async (data = {}) => {
    const conversationId = getConversationId(data);
    const roomId = typeof data.room_id === 'string' ? data.room_id.trim() : null;
    const afterRev = Number.isFinite(Number(data.after_rev)) ? Math.max(0, Math.trunc(Number(data.after_rev))) : 0;
    const epoch = data.epoch !== undefined && data.epoch !== '' && Number.isFinite(Number(data.epoch))
      ? Math.trunc(Number(data.epoch))
      : null;
    return store.getSnapshot({ conversationId, roomId, afterRev, epoch });
  },
  'GET'
);

app.api(
  '/api/rooms',
  async (data = {}) => {
    const conversationId = getConversationId(data);
    if (!conversationId) return { ok: false, error: 'Missing conversationId' };
    const ws = parseFirstWorkspacePath(data.workspaces || app.config?.workspaceUris);
    const cliArgs = ['--conversation-id', conversationId];
    if (ws) cliArgs.push('--workspace', ws);
    if (typeof data.title === 'string' && data.title.trim()) {
      cliArgs.push('--title', data.title.trim().slice(0, 80));
    }
    if (Boolean(data.share_context)) {
      cliArgs.push('--share-context');
    }
    const created = await runPanelApi('create', cliArgs);
    if (!created.ok) return created;
    return store.getSnapshot({ conversationId, roomId: created.room_id, afterRev: 0 });
  },
  'POST'
);

app.api(
  '/api/focus',
  async (data = {}) => {
    const conversationId = getConversationId(data);
    const roomId = typeof data.room_id === 'string' ? data.room_id.trim() : '';
    if (!conversationId || !roomId) return { ok: false, focused: false };
    return runPanelApi('focus', ['--conversation-id', conversationId, '--room-id', roomId]);
  },
  'POST'
);

app.api(
  '/api/cancel',
  async (data = {}) => {
    const conversationId = getConversationId(data);
    const roomId = typeof data.room_id === 'string' ? data.room_id.trim() : '';
    if (!conversationId || !roomId) return { ok: false, cancelled: false };
    const cliArgs = ['--conversation-id', conversationId, '--room-id', roomId];
    if (typeof data.agent === 'string' && data.agent.trim()) {
      cliArgs.push('--agent', data.agent.trim());
    }
    return runPanelApi('cancel', cliArgs);
  },
  'POST'
);

app.run();
