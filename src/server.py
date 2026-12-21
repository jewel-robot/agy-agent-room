"""Antigravity stdio MCP server for Agent Room (multi-room, session isolation, MCP App UI)."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import signal
import sys
import threading
from typing import Any, Callable, ContextManager, Dict, List, Optional
from urllib.parse import unquote, urlparse

from .agent_runner import (
    DEFAULT_MAX_CONCURRENT,
    DEFAULT_TIMEOUT_SECONDS,
    TurnCancelledError,
    TurnManager,
    TurnRecord,
    resolve_workspace,
    validate_thread_id,
)
from .events import EventStore, resolve_data_dir
from .group_context import build_shared_context
from .http_panel import HttpPanelServer
from .rooms import HOOK_CALL_ID, RoomManager, normalize_tool_arguments, room_thread_info, validate_room_id


SERVER_NAME = "agent-room"
SERVER_VERSION = "0.4.0"
APP_RESOURCE_URI = "ui://agent-room/panel.html"
APP_MIME_TYPE = "text/html;profile=mcp-app"
SUPPORTED_PROTOCOL_VERSIONS = ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25")
INITIAL_PANEL_MAX_BYTES = 180 * 1024
POLL_PAGE_MAX_BYTES = 300 * 1024


def _is_valid_jsonrpc_id(value: Any) -> bool:
    if value is None or isinstance(value, str):
        return True
    if isinstance(value, int) and not isinstance(value, bool):
        return True
    return False


def _parse_bool_env(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    lowered = raw.strip().lower()
    if lowered in ("1", "true", "yes", "on"):
        return True
    if lowered in ("0", "false", "no", "off"):
        return False
    return default


def _file_uri_to_path(uri: str) -> Optional[Path]:
    if not isinstance(uri, str) or not uri.startswith("file://"):
        return None
    parsed = urlparse(uri)
    raw_path = unquote(parsed.path or "")
    if parsed.netloc and parsed.netloc not in ("", "localhost"):
        raw_path = f"//{parsed.netloc}{raw_path}"
    if os.name == "nt" and len(raw_path) >= 3 and raw_path[0] == "/" and raw_path[2] == ":":
        raw_path = raw_path[1:]
    try:
        resolved = Path(raw_path).resolve(strict=True)
        return resolved if resolved.is_dir() else None
    except OSError:
        return None


def _build_tools(agent_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    supported = list(agent_ids) if agent_ids else ["codex", "claude", "opencode", "pi"]
    agent_enum_desc = ", ".join(supported)
    tools = [
        {
            "name": "agent_turn",
            "description": (
                "Send one collaborative turn to a local Coding Agent CLI ("
                + agent_enum_desc
                + ") in an isolated Agent Room. "
                "Each Antigravity conversation defaults to its own dedicated Room; pass `agent` to choose "
                "which CLI agent replies (different agents can run concurrently in `review` mode inside the same Room!). "
                "Each agent's CLI session in a room is resumed automatically unless a different `thread_id` is passed. "
                "Create a room with `share_context=true` to incrementally share public messages (up to 24 messages / 12,000 chars) "
                "with other members; pass `context_until_uid` (e.g. a `room_report` `uid`) so parallel reviews share the same baseline. "
                "Pass `new_room=true` (optionally with `room_title`) to open an additional room in the same conversation, "
                "or `room_id` to target a specific room. Multiple `review` turns run in parallel; `work` turns in the "
                "same workspace are mutually exclusive across all agents."
            ),
            "inputSchema": {
                "type": "object",
                "required": ["message"],
                "additionalProperties": False,
                "properties": {
                    "message": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Prompt, context, proposal, or review request for the agent.",
                    },
                    "agent": {
                        "type": "string",
                        "enum": supported,
                        "description": (
                            f"Optional Coding Agent CLI to invoke ({agent_enum_desc}). "
                            "Defaults to room's default_agent -> AGENT_ROOM_DEFAULT_AGENT -> first installed CLI."
                        ),
                    },
                    "workspace": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Absolute path to the project workspace directory.",
                    },
                    "thread_id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Existing local CLI session / thread ID to resume.",
                    },
                    "room_id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional target Agent Room ID.",
                    },
                    "room_title": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional human-readable title for the Room (e.g. '安全审查').",
                    },
                    "new_room": {
                        "type": "boolean",
                        "default": False,
                        "description": "Set true to create an additional fresh Room inside this conversation.",
                    },
                    "share_context": {
                        "type": "boolean",
                        "description": (
                            "Enable (true) or disable (false) incremental sharing of public messages when creating a room. "
                            "Defaults to false on creation; omit when reusing an existing room."
                        ),
                    },
                    "context_until_uid": {
                        "type": "string",
                        "minLength": 1,
                        "description": (
                            "Optional public message `uid` cutoff for a shared room (share_context=true). "
                            "Use the same `uid` across parallel independent reviews; omit to use the latest public message."
                        ),
                    },
                    "mode": {
                        "type": "string",
                        "enum": ["review", "work"],
                        "default": "review",
                        "description": (
                            "review = read-only mode (enforcement varies by CLI: Codex OS filesystem sandbox, "
                            "Pi read-only tool allowlist, Claude plan mode + edit-tool denylist, OpenCode plan agent policy); "
                            "work = edit/execution mode controlled by each CLI (Codex workspace-write OS sandbox, "
                            "Claude acceptEdits, configurable OpenCode --auto, Pi full toolset). "
                            "Inspect `agent_providers` for per-CLI permission details."
                        ),
                    },
                    "model": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional model override passed to the selected CLI agent.",
                    },
                    "timeout_seconds": {
                        "type": "integer",
                        "minimum": 10,
                        "maximum": 3600,
                        "description": "Maximum execution time before terminating the agent (default 600s).",
                    },
                    "wait_seconds": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": 3600,
                        "description": (
                            "Optional maximum seconds to wait in this call before returning a running "
                            "status handle (use agent_status to continue waiting). Omit to wait until done."
                        ),
                    },
                },
            },
        },
        {
            "name": "agent_providers",
            "description": (
                "Probe and list locally installed Coding Agent CLIs (Codex, Claude Code, OpenCode, Pi) "
                "with availability, binary path, version, capabilities, and active default."
            ),
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "include_version": {
                        "type": "boolean",
                        "default": True,
                        "description": "Run `<cli> --version` to report installed CLI versions (default true).",
                    },
                },
            },
        },
        {
            "name": "agent_status",
            "description": (
                "Check status and progress of a running or recent agent turn in the current conversation "
                "(filter by `turn_id`, `room_id`, or `agent`), or long-poll until it finishes."
            ),
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "turn_id": {
                        "type": "string",
                        "description": "Optional turn label (e.g. '轮次 a1b2c3d4').",
                    },
                    "room_id": {
                        "type": "string",
                        "description": "Optional Agent Room ID within the current conversation.",
                    },
                    "agent": {
                        "type": "string",
                        "enum": supported,
                        "description": "Optional Coding Agent ID filter.",
                    },
                    "workspace": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional workspace path to disambiguate the current conversation.",
                    },
                    "wait_seconds": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": 120,
                        "default": 0,
                        "description": "Seconds to wait for a running turn to finish before returning (0 = immediate).",
                    },
                },
            },
        },
        {
            "name": "agent_cancel",
            "description": (
                "Cancel a running agent turn in the current conversation "
                "(specify `room_id`, `agent`, or `turn_id` if multiple turns are running)."
            ),
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "turn_id": {
                        "type": "string",
                        "description": "Optional turn label to cancel.",
                    },
                    "room_id": {
                        "type": "string",
                        "description": "Optional Agent Room ID to cancel.",
                    },
                    "agent": {
                        "type": "string",
                        "enum": supported,
                        "description": "Optional Coding Agent ID to cancel inside the room.",
                    },
                    "workspace": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional workspace path to disambiguate the current conversation.",
                    },
                },
            },
        },
        {
            "name": "agent_rooms",
            "description": (
                "List Agent Rooms for the current conversation (`scope='session'`) or across all sessions (`scope='all'`), "
                "including their `room_id`, title, `thread_id`, and running status."
            ),
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "scope": {
                        "type": "string",
                        "enum": ["session", "all"],
                        "default": "session",
                        "description": "session = rooms in current conversation; all = all saved rooms.",
                    },
                    "workspace": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional workspace path to disambiguate the current window when multiple windows are open.",
                    },
                },
            },
        },
        {
            "name": "agent_panel",
            "title": "Agent Room",
            "description": (
                "Return the current conversation's Agent Room status and one-click Sidecar panel link. "
                "Optionally pass `open_http=true` to start a loopback browser fallback URL."
            ),
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "room_id": {
                        "type": "string",
                        "description": "Optional Agent Room ID within the current conversation.",
                    },
                    "workspace": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional workspace path to disambiguate the current conversation.",
                    },
                    "open_http": {
                        "type": "boolean",
                        "default": False,
                        "description": "Also start the loopback HTTP viewer and return its local browser URL.",
                    },
                },
            },
        },
        {
            "name": "room_report",
            "description": (
                "Record a high-level Antigravity milestone (design proposal, revision, or final review "
                "verdict) in the active Agent Room. When `kind='消息'`, the message is marked public and "
                "returns its `uid` so it can serve as a shared-room baseline (`context_until_uid`). "
                "Omit secrets and private reasoning."
            ),
            "inputSchema": {
                "type": "object",
                "required": ["kind", "title", "detail"],
                "additionalProperties": False,
                "properties": {
                    "kind": {"type": "string", "enum": ["消息", "工具", "状态"]},
                    "title": {"type": "string", "minLength": 1},
                    "detail": {"type": "string"},
                    "turn": {"type": "string"},
                    "room_id": {"type": "string"},
                    "room_title": {"type": "string", "minLength": 1},
                    "workspace": {"type": "string", "minLength": 1},
                    "new_room": {"type": "boolean", "default": False},
                    "share_context": {"type": "boolean"},
                },
            },
        },
    ]
    for tool in tools:
        if tool["name"] != "agent_providers":
            tool["inputSchema"]["properties"][HOOK_CALL_ID] = {
                "type": "string",
                "description": "Reserved for the Antigravity PreToolUse hook. Omit when calling this tool.",
            }
    return tools


class McpServer:
    """Line-delimited JSON-RPC 2.0 MCP stdio server."""

    def __init__(
        self,
        *,
        rooms: Optional[RoomManager] = None,
        events: Optional[EventStore] = None,
        turns: TurnManager,
        panel_html_path: Path,
        stdin: Any = None,
        stdout: Any = None,
    ) -> None:
        if rooms is None:
            base_dir = events.file_path.parent if (events is not None and events.file_path is not None) else resolve_data_dir(None)
            rooms = RoomManager(data_dir=base_dir)
        self.rooms = rooms
        self.events = events
        self.turns = turns
        if self.turns.state_dir is None:
            self.turns.set_state_dir(self.rooms.data_dir)
        self.panel_html_path = panel_html_path
        self.stdin = stdin if stdin is not None else sys.stdin.buffer
        self.stdout = stdout if stdout is not None else sys.stdout.buffer
        self._write_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._cancelled_requests = set()
        self._inflight: Dict[Any, Dict[str, Any]] = {}
        self._client_supports_roots = False
        self._cached_roots: Optional[List[Path]] = None
        self._next_server_req_id = 1
        self._pending_responses: Dict[Any, Dict[str, Any]] = {}
        self._tools = _build_tools(list(self.turns.registry.supported_ids()))
        self._http_panel = HttpPanelServer(
            html_loader=self._load_panel_html_bytes,
            snapshot_provider=self._http_snapshot,
            cancel_handler=self._ui_cancel,
            clear_handler=self._ui_clear,
            create_room_handler=self._ui_create_room,
        )

    def _load_panel_html_bytes(self) -> bytes:
        override = os.environ.get("AGENT_ROOM_PANEL_HTML")
        target = Path(override).expanduser() if override else self.panel_html_path
        return target.read_bytes()

    def _decorate_rooms(self, room_list: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        decorated: List[Dict[str, Any]] = []
        for meta in room_list:
            item = dict(meta)
            item.pop("thread_history", None)
            active_in_room = self.turns.active_summaries(room_id=meta["room_id"])
            item["running"] = len(active_in_room) > 0
            item["running_agents"] = [a["agent"] for a in active_in_room]
            decorated.append(item)
        return decorated

    def _resolve_session_conversation_id(self, workspace: Optional[Path] = None) -> str:
        """Resolve active conversation_id, preferring workspace-matched context when known."""
        if workspace is not None:
            return self.rooms.resolve_conversation_id(workspace=workspace)
        if self.turns.default_workspace is not None:
            return self.rooms.resolve_conversation_id(workspace=self.turns.default_workspace)
        with self._state_lock:
            cached_roots = list(self._cached_roots) if self._cached_roots else []
        for root in cached_roots:
            cid = self.rooms.resolve_conversation_id(workspace=root)
            if cid:
                return cid
        return self.rooms.resolve_conversation_id()

    def _resolve_tool_conversation_id(
        self,
        tool_name: str,
        arguments: Dict[str, Any],
        *,
        workspace: Optional[Path] = None,
    ) -> str:
        """Consume exact PreToolUse conversation context or fall back to session context."""
        pending_ctx = self.rooms.pop_pending_call_context(tool_name, arguments)
        pending_conv = str(pending_ctx.get("conversation_id") or "").strip() if isinstance(pending_ctx, dict) else ""
        if pending_conv:
            return pending_conv
        ws = workspace if workspace is not None else self._parse_optional_workspace(arguments.get("workspace"))
        return self._resolve_session_conversation_id(workspace=ws)

    def _build_panel_snapshot(
        self,
        *,
        room_id: Optional[str] = None,
        scope: str = "session",
        conversation_id: Optional[str] = None,
        after_rev: int = 0,
        epoch: Optional[int] = None,
        max_bytes: int = POLL_PAGE_MAX_BYTES,
    ) -> Dict[str, Any]:
        conv = conversation_id if conversation_id is not None else (
            self._resolve_session_conversation_id() if scope != "all" else ""
        )
        selected, visible = self.rooms.resolve_panel_view(
            room_id=room_id,
            conversation_id=conv,
            scope=scope,
        )
        decorated_rooms = self._decorate_rooms(visible)
        total_rooms = self.rooms.count_rooms()
        has_other_rooms = (total_rooms > len(visible)) if scope != "all" else False

        if selected is None:
            # Backward compatibility: if legacy single-store `self.events` has events and no rooms exist yet
            if self.events is not None and scope == "all":
                snap = self.events.snapshot(after_rev=after_rev, epoch=epoch, max_bytes=max_bytes)
                active_list = self.turns.active_summaries()
                snap.update(
                    {
                        "room_id": None,
                        "room_title": None,
                        "scope": scope,
                        "conversation_id": conv,
                        "rooms": decorated_rooms,
                        "has_other_rooms": False,
                        "share_context": False,
                        "last_seen_uid": {},
                        "active_turn": active_list[-1] if active_list else None,
                        "active_turns": active_list,
                        "recent_turns": self.turns.recent_turns(limit=8),
                        "allow_edits": self.turns.allow_edits,
                        "server_version": SERVER_VERSION,
                    }
                )
                return snap
            return {
                "room_id": None,
                "room_title": None,
                "scope": scope,
                "conversation_id": conv,
                "rooms": decorated_rooms,
                "has_other_rooms": has_other_rooms,
                "share_context": False,
                "last_seen_uid": {},
                "epoch": 1,
                "rev": 0,
                "latest_rev": 0,
                "has_more": False,
                "total": 0,
                "reset": after_rev <= 0,
                "events": [],
                "active_turn": None,
                "active_turns": [],
                "recent_turns": [],
                "allow_edits": self.turns.allow_edits,
                "server_version": SERVER_VERSION,
            }

        sel_id = selected["room_id"]
        store = self.rooms.get_store(sel_id)
        snap = store.snapshot(after_rev=after_rev, epoch=epoch, max_bytes=max_bytes)
        room_active = self.turns.active_summaries(room_id=sel_id)
        snap.update(
            {
                "room_id": sel_id,
                "room_title": selected.get("title"),
                "default_agent": selected.get("default_agent"),
                "thread_id": selected.get("thread_id"),
                "threads": selected.get("threads") or {},
                "share_context": bool(selected.get("share_context", False)),
                "last_seen_uid": dict(selected.get("last_seen_uid") or {}),
                "scope": scope,
                "conversation_id": conv,
                "rooms": decorated_rooms,
                "has_other_rooms": has_other_rooms,
                "active_turn": room_active[-1] if room_active else None,
                "active_turns": room_active,
                "recent_turns": self.turns.recent_turns(limit=8, room_id=sel_id),
                "allow_edits": self.turns.allow_edits,
                "server_version": SERVER_VERSION,
            }
        )
        return snap

    def _http_snapshot(
        self,
        room_id: Optional[str],
        conversation_id: str,
        after_rev: int,
        epoch: Optional[int],
    ) -> Dict[str, Any]:
        return self._build_panel_snapshot(
            room_id=room_id,
            conversation_id=conversation_id,
            after_rev=after_rev,
            epoch=epoch,
        )

    def _ui_create_room(
        self,
        title: Optional[str],
        conversation_id: str,
        share_context: Optional[bool] = None,
    ) -> Dict[str, Any]:
        workspace = self.rooms.resolve_workspace_for_conversation(conversation_id) or self.turns.default_workspace
        meta, _ = self.rooms.resolve_or_create_room(
            workspace=workspace,
            room_title=title,
            conversation_id=conversation_id,
            new_room=True,
            started=False,
            share_context=share_context,
        )
        return self._build_panel_snapshot(
            room_id=meta["room_id"],
            conversation_id=conversation_id,
            max_bytes=INITIAL_PANEL_MAX_BYTES,
        )

    def _ui_focus_room(self, room_id: Optional[str], conversation_id: str) -> Dict[str, Any]:
        try:
            rid = validate_room_id(room_id) if room_id else None
        except ValueError:
            return {"focused": False, "room_id": None}
        if not rid:
            return {"focused": False, "room_id": None}
        meta = self.rooms.get_room(rid)
        if meta is None:
            return {"focused": False, "room_id": rid}
        conv = conversation_id
        # Only update active_by_conversation when switching within the same conversation while idle
        if not conv or meta.get("conversation_id") != conv:
            return {"focused": False, "room_id": rid}
        session_rooms = self.rooms.list_rooms(conversation_id=conv, scope="session")
        if any(self.turns.is_room_running(r["room_id"]) for r in session_rooms):
            return {"focused": False, "room_id": rid}
        self.rooms.touch_room(rid, conversation_id=conv)
        return {"focused": True, "room_id": rid}

    def _ui_cancel(
        self,
        room_id: Optional[str],
        conversation_id: str,
        agent: Optional[str] = None,
    ) -> Dict[str, Any]:
        try:
            rid = validate_room_id(room_id) if room_id else None
            if rid:
                cancelled_list = self.turns.cancel_room(
                    rid,
                    agent=agent,
                    reason="在面板中手动取消",
                    conversation_id=conversation_id,
                )
                if not cancelled_list:
                    return {"cancelled": False, "message": "当前房间没有运行中的 Agent 任务。"}
                return {
                    "cancelled": True,
                    "room_id": rid,
                    "turn_id": cancelled_list[0].turn_id,
                    "cancelled_turns": [c.turn_id for c in cancelled_list],
                }
            cancelled = self.turns.cancel(
                agent=agent,
                reason="在面板中手动取消",
                conversation_id=conversation_id,
            )
        except ValueError as exc:
            return {"cancelled": False, "message": str(exc)}
        if cancelled is None:
            return {"cancelled": False, "message": "当前房间没有运行中的 Agent 任务。"}
        return {"cancelled": True, "turn_id": cancelled.turn_id, "room_id": cancelled.room_id}

    def _ui_clear(self, room_id: Optional[str], conversation_id: str) -> Dict[str, Any]:
        rid = validate_room_id(room_id) if room_id else None
        selected, _ = self.rooms.resolve_panel_view(room_id=rid, conversation_id=conversation_id)
        if selected is None or (rid and selected["room_id"] != rid):
            return {"cleared": False, "room_id": rid, "rev": 0}
        rid = selected["room_id"]
        rev = self.rooms.get_store(rid).clear()
        return {"cleared": True, "room_id": rid, "rev": rev}

    def send(self, message: Dict[str, Any]) -> None:
        encoded = json.dumps(message, ensure_ascii=True).encode("utf-8") + b"\n"
        with self._write_lock:
            try:
                self.stdout.write(encoded)
                self.stdout.flush()
            except OSError:
                pass

    def reply(self, request_id: Any, result: Dict[str, Any]) -> None:
        if _is_valid_jsonrpc_id(request_id) and request_id is not None:
            with self._state_lock:
                if request_id in self._cancelled_requests:
                    self._cancelled_requests.discard(request_id)
                    return
        self.send({"jsonrpc": "2.0", "id": request_id, "result": result})

    def error(self, request_id: Any, code: int, message: str) -> None:
        safe_id = request_id if _is_valid_jsonrpc_id(request_id) else None
        if safe_id is not None:
            with self._state_lock:
                if safe_id in self._cancelled_requests:
                    self._cancelled_requests.discard(safe_id)
                    return
        self.send({"jsonrpc": "2.0", "id": safe_id, "error": {"code": code, "message": message}})

    def notify(self, method: str, params: Dict[str, Any]) -> None:
        self.send({"jsonrpc": "2.0", "method": method, "params": params})

    def _is_request_cancelled(self, request_id: Any) -> bool:
        if not _is_valid_jsonrpc_id(request_id) or request_id is None:
            return False
        with self._state_lock:
            if request_id in self._cancelled_requests:
                return True
            entry = self._inflight.get(request_id)
            return bool(entry and entry["cancel_event"].is_set())

    def _request_client(
        self,
        method: str,
        params: Optional[Dict[str, Any]] = None,
        timeout: float = 2.0,
        owner_request_id: Any = None,
    ) -> Optional[Dict[str, Any]]:
        if owner_request_id is not None and self._is_request_cancelled(owner_request_id):
            return None
        with self._state_lock:
            req_id = f"srv-{self._next_server_req_id}"
            self._next_server_req_id += 1
            waiter = {"event": threading.Event(), "response": None}
            self._pending_responses[req_id] = waiter
            if owner_request_id is not None and owner_request_id in self._inflight:
                self._inflight[owner_request_id]["pending_waiters"].append(waiter)
        payload: Dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            payload["params"] = params
        self.send(payload)
        signaled = waiter["event"].wait(timeout=timeout)
        with self._state_lock:
            self._pending_responses.pop(req_id, None)
            if owner_request_id is not None and owner_request_id in self._inflight:
                try:
                    self._inflight[owner_request_id]["pending_waiters"].remove(waiter)
                except ValueError:
                    pass
        if not signaled or (owner_request_id is not None and self._is_request_cancelled(owner_request_id)):
            return None
        resp = waiter["response"]
        if isinstance(resp, dict) and "result" in resp and isinstance(resp["result"], dict):
            return resp["result"]
        return None

    def _get_client_roots(self, owner_request_id: Any = None) -> List[Path]:
        with self._state_lock:
            if not self._client_supports_roots:
                return []
            if self._cached_roots is not None:
                return list(self._cached_roots)
        result = self._request_client("roots/list", {}, owner_request_id=owner_request_id)
        if not isinstance(result, dict):
            return []
        raw_roots = result.get("roots")
        if not isinstance(raw_roots, list):
            return []
        paths: List[Path] = []
        for entry in raw_roots:
            if isinstance(entry, dict):
                path = _file_uri_to_path(entry.get("uri", ""))
                if path is not None:
                    paths.append(path)
        with self._state_lock:
            self._cached_roots = paths
        return list(paths)

    def handle_message(self, message: Any) -> None:
        if not isinstance(message, dict):
            self.error(None, -32600, "Invalid request: expected JSON object")
            return

        has_id = "id" in message
        raw_id = message.get("id")
        if has_id and not _is_valid_jsonrpc_id(raw_id):
            self.error(None, -32600, "Invalid request: id must be string, integer, or null")
            return

        if "method" not in message and has_id:
            with self._state_lock:
                waiter = self._pending_responses.get(raw_id)
            if waiter is not None:
                waiter["response"] = message
                waiter["event"].set()
            return

        method = message.get("method")
        if not isinstance(method, str):
            self.error(raw_id if has_id else None, -32600, "Invalid request: missing method")
            return

        raw_params = message.get("params")
        if raw_params is None:
            params: Dict[str, Any] = {}
        elif isinstance(raw_params, dict):
            params = raw_params
        else:
            if has_id:
                self.error(raw_id, -32602, "Invalid params: expected JSON object")
            return

        if not has_id:
            self._handle_notification(method, params)
            return

        request_id = raw_id
        if method == "initialize":
            client_caps = params.get("capabilities")
            if isinstance(client_caps, dict) and client_caps.get("roots") is not None:
                with self._state_lock:
                    self._client_supports_roots = True
            version = params.get("protocolVersion")
            negotiated = version if version in SUPPORTED_PROTOCOL_VERSIONS else SUPPORTED_PROTOCOL_VERSIONS[-1]
            self.reply(
                request_id,
                {
                    "protocolVersion": negotiated,
                    "capabilities": {"tools": {}, "resources": {}},
                    "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
                },
            )
        elif method == "ping":
            self.reply(request_id, {})
        elif method == "tools/list":
            self.reply(request_id, {"tools": self._tools})
        elif method == "resources/list":
            self.reply(
                request_id,
                {
                    "resources": [
                        {
                            "uri": APP_RESOURCE_URI,
                            "name": "Agent Room Panel",
                            "description": "Live multi-room, multi-agent group-chat viewer for Antigravity + local Coding Agent CLIs.",
                            "mimeType": APP_MIME_TYPE,
                            "_meta": {"ui": {"prefersBorder": False}},
                        }
                    ]
                },
            )
        elif method == "resources/read":
            uri = params.get("uri")
            if uri != APP_RESOURCE_URI:
                self.error(request_id, -32002, f"Resource not found: {uri}")
                return
            try:
                html_text = self._load_panel_html_bytes().decode("utf-8")
            except OSError as exc:
                self.error(request_id, -32603, f"Failed to read UI resource: {exc}")
                return
            self.reply(
                request_id,
                {
                    "contents": [
                        {
                            "uri": APP_RESOURCE_URI,
                            "mimeType": APP_MIME_TYPE,
                            "text": html_text,
                            "_meta": {"ui": {"prefersBorder": False}},
                        }
                    ]
                },
            )
        elif method == "tools/call":
            try:
                self._handle_tool_call(request_id, params)
            except ValueError as exc:
                self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": str(exc)}]})
        else:
            self.error(request_id, -32601, f"Unknown method: {method}")

    def _handle_notification(self, method: str, params: Dict[str, Any]) -> None:
        if method == "notifications/cancelled":
            req_id = params.get("requestId")
            if not _is_valid_jsonrpc_id(req_id) or req_id is None:
                return
            waiters_to_wake: List[Dict[str, Any]] = []
            with self._state_lock:
                self._cancelled_requests.add(req_id)
                inflight = self._inflight.get(req_id)
                if inflight is not None:
                    inflight["cancel_event"].set()
                    inflight["progress_active"].clear()
                    waiters_to_wake = list(inflight["pending_waiters"])
            for waiter in waiters_to_wake:
                waiter["event"].set()
            self.turns.cancel_by_request_id(req_id)
        elif method == "notifications/initialized":
            with self._state_lock:
                should_warm = self._client_supports_roots and self._cached_roots is None
            if should_warm:
                threading.Thread(
                    target=self._get_client_roots,
                    daemon=True,
                    name="agent-room-warm-roots",
                ).start()
        elif method == "notifications/roots/list_changed":
            with self._state_lock:
                self._cached_roots = None
                should_warm = self._client_supports_roots
            if should_warm:
                threading.Thread(
                    target=self._get_client_roots,
                    daemon=True,
                    name="agent-room-warm-roots",
                ).start()

    def _handle_tool_call(self, request_id: Any, params: Dict[str, Any]) -> None:
        name = params.get("name")
        if not isinstance(name, str):
            self.error(request_id, -32602, "Tool name must be a string")
            return
        name = name.strip()
        raw_args = params.get("arguments")
        if raw_args is not None and not isinstance(raw_args, dict):
            self.error(request_id, -32602, "Tool arguments must be a JSON object")
            return
        arguments = normalize_tool_arguments(name, raw_args)

        meta = params.get("_meta")
        progress_token = meta.get("progressToken") if isinstance(meta, dict) else None
        if progress_token is not None and not _is_valid_jsonrpc_id(progress_token):
            progress_token = None

        if name in ("agent_room_poll", "agent_room_cancel", "agent_room_clear", "agent_room_create", "agent_room_focus"):
            conv_val = self._resolve_tool_conversation_id(name, arguments)
            supplied = arguments.get("conversation_id")
            if supplied is not None and supplied != conv_val:
                raise ValueError("Panel conversation does not match the current conversation.")

        if name == "agent_turn":
            self._call_agent_turn(request_id, arguments, progress_token)
        elif name == "agent_providers":
            self._call_agent_providers(request_id, arguments)
        elif name == "agent_status":
            self._call_agent_status(request_id, arguments)
        elif name == "agent_cancel":
            self._call_agent_cancel(request_id, arguments)
        elif name == "agent_rooms":
            self._call_agent_rooms(request_id, arguments)
        elif name == "agent_panel":
            self._call_agent_panel(request_id, arguments)
        elif name == "room_report":
            self._call_room_report(request_id, arguments)
        elif name == "agent_room_poll":
            self._call_ui_poll(request_id, arguments, conv_val)
        elif name == "agent_room_cancel":
            res = self._ui_cancel(arguments.get("room_id"), agent=arguments.get("agent"), conversation_id=conv_val)
            self.reply(
                request_id,
                {"content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False)}], "structuredContent": res},
            )
        elif name == "agent_room_clear":
            res = self._ui_clear(arguments.get("room_id"), conversation_id=conv_val)
            self.reply(
                request_id,
                {"content": [{"type": "text", "text": json.dumps(res)}], "structuredContent": res},
            )
        elif name == "agent_room_create":
            raw_title = arguments.get("title")
            title_val = raw_title if isinstance(raw_title, str) and raw_title.strip() else None
            raw_share = arguments.get("share_context")
            if raw_share is not None and not isinstance(raw_share, bool):
                raise ValueError("share_context must be a boolean.")
            snap = self._ui_create_room(title=title_val, conversation_id=conv_val, share_context=raw_share)
            self.reply(
                request_id,
                {
                    "content": [{"type": "text", "text": f"created room={snap['room_id']} title={snap['room_title']}"}],
                    "structuredContent": snap,
                },
            )
        elif name == "agent_room_focus":
            res = self._ui_focus_room(arguments.get("room_id"), conversation_id=conv_val)
            self.reply(
                request_id,
                {"content": [{"type": "text", "text": json.dumps(res)}], "structuredContent": res},
            )
        else:
            self.error(request_id, -32601, f"Unknown tool: {name}")

    def _call_agent_turn(self, request_id: Any, arguments: Dict[str, Any], progress_token: Any) -> None:
        raw_wait = arguments.get("wait_seconds")
        wait_seconds: Optional[float] = None
        if raw_wait is not None:
            if isinstance(raw_wait, bool) or not isinstance(raw_wait, (int, float)) or raw_wait < 0:
                self.reply(
                    request_id,
                    {"isError": True, "content": [{"type": "text", "text": "wait_seconds must be a non-negative number."}]},
                )
                return
            wait_seconds = float(min(3600, raw_wait))

        cancel_event = threading.Event()
        progress_active = threading.Event()
        progress_active.set()
        progress_send_lock = threading.Lock()
        pending_ctx = self.rooms.pop_pending_call_context("agent_turn", arguments)
        pending_conv_id = str(pending_ctx.get("conversation_id") or "").strip() if isinstance(pending_ctx, dict) else ""

        with self._state_lock:
            if request_id is not None and request_id in self._cancelled_requests:
                self._cancelled_requests.discard(request_id)
                return
            if request_id is not None:
                self._inflight[request_id] = {
                    "cancel_event": cancel_event,
                    "progress_active": progress_active,
                    "pending_waiters": [],
                }

        progress_cb: Optional[Callable[[int, str], None]] = None
        if progress_token is not None:
            def _send_progress(step: int, msg: str) -> None:
                with progress_send_lock:
                    if not progress_active.is_set() or cancel_event.is_set():
                        return
                    self.notify(
                        "notifications/progress",
                        {"progressToken": progress_token, "progress": step, "message": msg},
                    )
            progress_cb = _send_progress

        def _is_cancelled() -> bool:
            return cancel_event.is_set() or self._is_request_cancelled(request_id)

        def runner() -> None:
            try:
                if _is_cancelled():
                    return
                try:
                    raw_agent = arguments.get("agent")
                    explicit_agent = self.turns.registry.normalize_id(raw_agent) if raw_agent is not None else None
                    thread_id = validate_thread_id(arguments.get("thread_id"))
                    room_title = arguments.get("room_title")
                    if room_title is not None and not isinstance(room_title, str):
                        raise ValueError("room_title must be a string.")
                    raw_new_room = arguments.get("new_room", False)
                    if not isinstance(raw_new_room, bool):
                        raise ValueError("new_room must be a boolean.")
                    raw_share = arguments.get("share_context")
                    if raw_share is not None and not isinstance(raw_share, bool):
                        raise ValueError("share_context must be a boolean.")
                    raw_cutoff = arguments.get("context_until_uid")
                    context_until_uid: Optional[str] = None
                    if raw_cutoff is not None:
                        if not isinstance(raw_cutoff, str) or not raw_cutoff.strip():
                            raise ValueError("context_until_uid must be a non-empty string.")
                        context_until_uid = raw_cutoff.strip()
                    workspace = resolve_workspace(
                        arguments.get("workspace"),
                        self.turns.default_workspace,
                        self.turns.allowed_roots,
                        roots_provider=lambda: self._get_client_roots(owner_request_id=request_id),
                    )
                    if _is_cancelled():
                        return

                    conv_id = pending_conv_id or self.rooms.resolve_conversation_id(workspace=workspace)
                    with self.rooms.prepare_room(
                        workspace=workspace,
                        room_id=arguments.get("room_id"),
                        room_title=room_title,
                        thread_id=thread_id,
                        agent=explicit_agent,
                        conversation_id=conv_id,
                        new_room=raw_new_room,
                        share_context=raw_share,
                        bind_thread_on_commit=False,
                    ) as (meta, store, commit):
                        owner, last_seen = room_thread_info(meta, thread_id) if thread_id else (None, None)
                        default_agent = owner or meta.get("default_agent")
                        adapter = self.turns.resolve_agent(explicit_agent, room_default=default_agent)
                        agent_id = adapter.meta.id
                        bound_thread_id = meta["threads"].get(agent_id)
                        effective_thread_id = thread_id
                        if not thread_id and bound_thread_id and adapter.meta.supports_resume:
                            effective_thread_id = bound_thread_id
                            owner = agent_id
                            last_seen = meta["last_seen_uid"].get(agent_id)

                        room_share_context = meta["share_context"]
                        if not room_share_context:
                            if context_until_uid is not None:
                                raise ValueError("context_until_uid can only be used in a room with share_context=true.")
                            ctx_bundle = None
                        else:
                            ctx_bundle = build_shared_context(
                                public_messages=store.public_messages(),
                                room_id=meta["room_id"],
                                agent_id=agent_id,
                                mode=str(arguments.get("mode", "review")),
                                current_message=str(arguments.get("message") or ""),
                                effective_thread_id=effective_thread_id,
                                last_seen_uid=last_seen,
                                context_until_uid=context_until_uid,
                                is_fresh_or_switched_session=owner is None,
                            )

                        turn_params = dict(arguments)
                        turn_params["agent"] = agent_id
                        if effective_thread_id:
                            turn_params["thread_id"] = effective_thread_id
                        defer_binding = (thread_id is not None) or (bound_thread_id is not None)

                        def _completion_context(done_rec: TurnRecord) -> ContextManager[None]:
                            return self.rooms.commit_turn_success(
                                done_rec.room_id,
                                done_rec.agent,
                                thread_id=done_rec.thread_id,
                                last_seen_uid=done_rec.context_until_uid,
                                update_last_seen=room_share_context,
                            )

                        record = self.turns.start_turn(
                            turn_params,
                            room_id=meta["room_id"],
                            room_title=meta["title"],
                            room_default_agent=default_agent,
                            conversation_id=conv_id,
                            event_store=store,
                            resolved_workspace=workspace,
                            request_id=request_id,
                            progress_cb=progress_cb,
                            is_cancelled_cb=_is_cancelled,
                            on_thread_started=self.rooms.bind_thread,
                            on_process_started=commit,
                            shared_context=(ctx_bundle.stdin_block if ctx_bundle is not None else None),
                            share_context=room_share_context,
                            context_until_uid=(ctx_bundle.cutoff_uid if ctx_bundle is not None else None),
                            shared_messages_delivered=(len(ctx_bundle.delivered_uids) if ctx_bundle is not None else 0),
                            defer_thread_binding=defer_binding,
                            completion_context=_completion_context,
                        )

                except TurnCancelledError:
                    return
                except Exception as exc:
                    with progress_send_lock:
                        progress_active.clear()
                    self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": str(exc)}]})
                    return

                if wait_seconds is None:
                    record.done_event.wait()
                elif wait_seconds > 0:
                    record.done_event.wait(timeout=wait_seconds)

                with progress_send_lock:
                    progress_active.clear()

                if _is_cancelled():
                    return

                summary = record.to_summary(include_answer=True)
                is_error = record.status in ("failed", "cancelled", "timed_out")
                self.reply(
                    request_id,
                    {
                        "isError": is_error,
                        "content": [{"type": "text", "text": record.format_result_text()}],
                        "structuredContent": summary,
                    },
                )
            finally:
                with progress_send_lock:
                    progress_active.clear()
                if request_id is not None:
                    with self._state_lock:
                        self._inflight.pop(request_id, None)

        threading.Thread(target=runner, daemon=True, name="mcp-agent-turn").start()

    def _call_agent_providers(self, request_id: Any, arguments: Dict[str, Any]) -> None:
        include_version = bool(arguments.get("include_version", True))
        providers = self.turns.registry.probe_all(include_version=include_version)
        default_id = self.turns.registry.default_agent_id()
        lines = []
        for p in providers:
            status = "可用" if p["available"] else "未安装"
            default_tag = " [默认]" if p.get("default") else ""
            ver = f" · {p['version']}" if p.get("version") else ""
            bpath = f" · `{p['binary_path']}`" if p.get("binary_path") else ""
            perms = p.get("permissions") if isinstance(p.get("permissions"), dict) else {}
            perm_parts = []
            if perms.get("readonly_summary"):
                perm_parts.append(f"review: {perms['readonly_summary']}")
            if perms.get("work_summary"):
                perm_parts.append(f"work: {perms['work_summary']}")
            perm_suffix = (" · " + " | ".join(perm_parts)) if perm_parts else ""
            lines.append(f"- {p['display_name']} (`{p['id']}`){default_tag}: {status}{ver}{bpath}{perm_suffix}")
        self.reply(
            request_id,
            {
                "content": [{"type": "text", "text": "\n".join(lines)}],
                "structuredContent": {"default_agent": default_id, "providers": providers},
            },
        )

    def _call_agent_status(self, request_id: Any, arguments: Dict[str, Any]) -> None:
        # Resolve conversation ownership synchronously before any background waiter starts
        conv_id = self._resolve_tool_conversation_id("agent_status", arguments)
        turn_id = arguments.get("turn_id")
        raw_room_id = arguments.get("room_id")
        agent = arguments.get("agent")
        if turn_id is not None and not isinstance(turn_id, str):
            self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": "turn_id must be a string."}]})
            return
        try:
            room_id = validate_room_id(raw_room_id) if raw_room_id is not None else None
        except ValueError as exc:
            self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": str(exc)}]})
            return
        if agent is not None:
            if not isinstance(agent, str):
                self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": "agent must be a string."}]})
                return
            try:
                agent = self.turns.registry.normalize_id(agent)
            except ValueError as exc:
                self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": str(exc)}]})
                return
        raw_wait = arguments.get("wait_seconds", 0)
        if isinstance(raw_wait, bool) or not isinstance(raw_wait, (int, float)) or raw_wait < 0:
            self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": "wait_seconds must be >= 0."}]})
            return
        wait_seconds = float(min(120, raw_wait))

        def waiter() -> None:
            record = self.turns.get_turn(
                turn_id=turn_id,
                room_id=room_id,
                agent=agent,
                conversation_id=conv_id,
            )
            if record is None:
                active_list = self.turns.active_summaries(conversation_id=conv_id)
                filter_desc = turn_id or room_id or agent
                msg = f"未找到轮次 {filter_desc}。" if filter_desc else "当前对话没有运行中或历史 Agent 轮次。"
                self.reply(
                    request_id,
                    {"content": [{"type": "text", "text": msg}], "structuredContent": {"found": False, "active_turns": active_list}},
                )
                return
            if wait_seconds > 0 and record.status == "running":
                record.done_event.wait(timeout=wait_seconds)
            summary = record.to_summary(include_answer=True)
            summary["found"] = True
            summary["active_turns"] = self.turns.active_summaries(conversation_id=conv_id)
            is_error = record.status in ("failed", "cancelled", "timed_out")
            self.reply(
                request_id,
                {
                    "isError": is_error,
                    "content": [{"type": "text", "text": record.format_result_text()}],
                    "structuredContent": summary,
                },
            )

        if wait_seconds > 0:
            threading.Thread(target=waiter, daemon=True, name="mcp-agent-status").start()
        else:
            waiter()

    def _call_agent_cancel(self, request_id: Any, arguments: Dict[str, Any]) -> None:
        conv_id = self._resolve_tool_conversation_id("agent_cancel", arguments)
        turn_id = arguments.get("turn_id")
        raw_room_id = arguments.get("room_id")
        agent = arguments.get("agent")
        if turn_id is not None and not isinstance(turn_id, str):
            self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": "turn_id must be a string."}]})
            return
        try:
            room_id = validate_room_id(raw_room_id) if raw_room_id is not None else None
        except ValueError as exc:
            self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": str(exc)}]})
            return
        if agent is not None and not isinstance(agent, str):
            self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": "agent must be a string."}]})
            return
        try:
            record = self.turns.cancel(
                turn_id=turn_id,
                room_id=room_id,
                agent=agent,
                conversation_id=conv_id,
            )
        except ValueError as exc:
            self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": str(exc)}]})
            return
        if record is None:
            self.reply(
                request_id,
                {
                    "content": [{"type": "text", "text": "当前对话没有匹配的运行中 Agent 轮次。"}],
                    "structuredContent": {"cancelled": False},
                },
            )
            return
        record.done_event.wait(timeout=5.0)
        self.reply(
            request_id,
            {
                "content": [
                    {
                        "type": "text",
                        "text": f"已取消 {record.agent_display_name} {record.turn_id}（room: {record.room_id}, thread: {record.thread_id or 'unknown'}）。",
                    }
                ],
                "structuredContent": {"cancelled": True, "turn": record.to_summary(include_answer=False)},
            },
        )

    def _parse_optional_workspace(self, raw: Any) -> Optional[Path]:
        if not isinstance(raw, str) or not raw.strip():
            return None
        try:
            p = Path(raw.strip()).expanduser().resolve(strict=True)
            return p if p.is_dir() else None
        except OSError:
            return None

    def _call_agent_rooms(self, request_id: Any, arguments: Dict[str, Any]) -> None:
        scope = arguments.get("scope", "session")
        if scope not in ("session", "all"):
            scope = "session"
        pending_ctx = self.rooms.pop_pending_call_context("agent_rooms", arguments)
        pending_conv = str(pending_ctx.get("conversation_id") or "").strip() if isinstance(pending_ctx, dict) else ""
        ws = self._parse_optional_workspace(arguments.get("workspace"))
        conv_id = (pending_conv or self._resolve_session_conversation_id(workspace=ws)) if scope != "all" else ""
        room_list = self._decorate_rooms(self.rooms.list_rooms(conversation_id=conv_id, scope=scope))
        if not room_list:
            text = "当前会话暂无 Agent Room。" if scope == "session" else "暂无任何 Agent Room。"
        else:
            lines = []
            for r in room_list:
                status = " [运行中]" if r["running"] else ""
                share_tag = " [共享上下文]" if r.get("share_context") else ""
                threads_map = r.get("threads") if isinstance(r.get("threads"), dict) else {}
                if threads_map:
                    thread_desc = ", ".join(f"{k}:{v}" for k, v in threads_map.items())
                else:
                    thread_desc = str(r.get("thread_id") or "pending")
                lines.append(
                    f"- {r['title']} (`{r['room_id']}`){status}{share_tag} · threads: {thread_desc} · {r.get('workspace') or ''}"
                )
            text = "\n".join(lines)
        self.reply(
            request_id,
            {
                "content": [{"type": "text", "text": text}],
                "structuredContent": {"scope": scope, "conversation_id": conv_id, "rooms": room_list},
            },
        )

    def _call_agent_panel(self, request_id: Any, arguments: Dict[str, Any]) -> None:
        open_http = bool(arguments.get("open_http", False))
        raw_room_id = arguments.get("room_id")
        try:
            room_id = validate_room_id(raw_room_id) if raw_room_id else None
        except ValueError as exc:
            self.reply(request_id, {"isError": True, "content": [{"type": "text", "text": str(exc)}]})
            return

        pending_ctx = self.rooms.pop_pending_call_context("agent_panel", arguments)
        pending_conv = str(pending_ctx.get("conversation_id") or "").strip() if isinstance(pending_ctx, dict) else ""
        ws = self._parse_optional_workspace(arguments.get("workspace"))
        conv_id = pending_conv or self._resolve_session_conversation_id(workspace=ws)
        if room_id:
            target = self.rooms.get_room(room_id)
            if target and (target.get("conversation_id") or "") == conv_id:
                self.rooms.touch_room(room_id, conversation_id=conv_id or None)

        snap = self._build_panel_snapshot(
            room_id=room_id,
            scope="session",
            conversation_id=conv_id,
            after_rev=0,
            max_bytes=INITIAL_PANEL_MAX_BYTES,
        )

        lines = []
        if snap["room_id"]:
            lines.append(f"Agent Room「{snap['room_title']}」（`{snap['room_id']}`）已就绪，共 {snap['total']} 条记录。")
        else:
            lines.append("当前对话暂无 Agent Room 记录。")
        active_turns = snap.get("active_turns") or ([snap["active_turn"]] if snap.get("active_turn") else [])
        if active_turns:
            for act in active_turns:
                aname = act.get("agent_display_name") or act.get("agent") or "Agent"
                lines.append(
                    f"当前运行中：{aname} · {act['turn_id']} ({act['mode']})，已耗时 {act['elapsed_seconds']}s，"
                    f"thread: {act['thread_id'] or 'pending'}。"
                )
        if open_http:
            url = self._http_panel.open(room_id=snap["room_id"], conversation_id=conv_id)
            snap["http_url"] = url
            lines.append(f"本地浏览器备用地址（仅限本机）：{url}")
        else:
            lines.append("可在当前对话右侧栏打开 [Agent Room](sidecar://agent-room/agent_panel/) 查看实时协作面板。")

        self.reply(
            request_id,
            {
                "content": [{"type": "text", "text": "\n".join(lines)}],
                "structuredContent": snap,
            },
        )

    def _call_room_report(self, request_id: Any, arguments: Dict[str, Any]) -> None:
        kind = arguments.get("kind")
        title = arguments.get("title")
        detail = arguments.get("detail")
        turn = arguments.get("turn")
        raw_room_id = arguments.get("room_id")
        raw_room_title = arguments.get("room_title")
        raw_workspace = arguments.get("workspace")
        raw_new_room = arguments.get("new_room", False)
        raw_share = arguments.get("share_context")
        if (
            kind not in ("消息", "工具", "状态")
            or not isinstance(title, str)
            or not title.strip()
            or not isinstance(detail, str)
            or (turn is not None and not isinstance(turn, str))
            or (raw_room_id is not None and not isinstance(raw_room_id, str))
            or (raw_room_title is not None and not isinstance(raw_room_title, str))
            or (raw_workspace is not None and not isinstance(raw_workspace, str))
            or not isinstance(raw_new_room, bool)
            or (raw_share is not None and not isinstance(raw_share, bool))
        ):
            self.error(request_id, -32602, "Invalid room_report arguments")
            return
        if raw_room_id is not None and raw_new_room:
            raise ValueError("Cannot pass both room_id and new_room=true.")

        turn_label = (turn or "").strip() or "桌面对话"
        workspace = None
        if raw_workspace is not None:
            workspace = resolve_workspace(raw_workspace, None, self.turns.allowed_roots)
        conv_id = self._resolve_tool_conversation_id("room_report", arguments, workspace=workspace)
        room_title = (raw_room_title or "").strip() or None
        selected = None
        if raw_room_id is not None:
            selected = self.rooms.get_room(raw_room_id)
            if selected is None or (selected.get("conversation_id") or "") != conv_id:
                raise ValueError(f"Room `{raw_room_id}` does not belong to the current conversation.")
        elif not raw_new_room:
            selected, _ = self.rooms.resolve_panel_view(conversation_id=conv_id)

        if selected is not None:
            if raw_share is not None and raw_share != selected["share_context"]:
                raise ValueError(
                    f"Room `{selected['room_id']}` already has share_context={selected['share_context']}; "
                    f"pass new_room=true to create a room with a different sharing scope."
                )
            if workspace is not None and selected.get("workspace") != str(workspace):
                self.rooms.bind_workspace(selected["room_id"], conv_id, workspace)
            store = self.rooms.get_store(selected["room_id"])
        elif (
            self.events is not None and not conv_id and not raw_new_room
            and raw_share is None and not room_title and workspace is None
        ):
            store = self.events
        else:
            selected, store = self.rooms.resolve_or_create_room(
                workspace=(
                    workspace or self.rooms.resolve_workspace_for_conversation(conv_id)
                    or self.turns.default_workspace or Path.cwd()
                ),
                room_title=room_title,
                conversation_id=conv_id,
                new_room=raw_new_room,
                started=False,
                share_context=raw_share,
            )

        room_id = selected["room_id"] if selected else None
        report_meta: Dict[str, Any] = {"milestone": True}
        if room_id:
            report_meta["room_id"] = room_id
        if kind == "消息":
            report_meta["shared"] = True
        rec = store.add(turn_label[:80], "Antigravity", kind, "里程碑 · " + title.strip(), detail, meta=report_meta)
        text = f"已记录 · uid: {rec['uid']} · room: {room_id}" if room_id else "已记录"
        self.reply(
            request_id,
            {
                "content": [{"type": "text", "text": text}],
                "structuredContent": {
                    "uid": rec["uid"],
                    "room_id": room_id,
                    "shared": kind == "消息",
                    "share_context": selected["share_context"] if selected else False,
                },
            },
        )

    def _call_ui_poll(self, request_id: Any, arguments: Dict[str, Any], conv_id: str) -> None:
        after_rev = arguments.get("after_rev", 0)
        epoch = arguments.get("epoch")
        raw_room_id = arguments.get("room_id")
        try:
            room_id = validate_room_id(raw_room_id) if raw_room_id else None
        except ValueError:
            room_id = None
        if not isinstance(after_rev, int) or isinstance(after_rev, bool) or after_rev < 0:
            after_rev = 0
        if epoch is not None and (not isinstance(epoch, int) or isinstance(epoch, bool)):
            epoch = None

        snap = self._build_panel_snapshot(
            room_id=room_id,
            scope="session",
            conversation_id=conv_id,
            after_rev=after_rev,
            epoch=epoch,
            max_bytes=POLL_PAGE_MAX_BYTES,
        )
        self.reply(
            request_id,
            {
                "content": [
                    {
                        "type": "text",
                        "text": f"room={snap['room_id']} rev={snap['rev']} total={snap['total']} has_more={snap['has_more']}",
                    }
                ],
                "structuredContent": snap,
            },
        )

    def serve_forever(self) -> None:
        try:
            for raw in self.stdin:
                if not raw or not raw.strip():
                    continue
                try:
                    decoded = json.loads(raw.decode("utf-8", "replace"))
                except ValueError:
                    self.error(None, -32700, "Parse error")
                    continue
                try:
                    self.handle_message(decoded)
                except Exception as exc:
                    req_id = decoded.get("id") if isinstance(decoded, dict) else None
                    self.error(req_id, -32603, f"Internal error: {exc}")
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        self.turns.shutdown()
        self._http_panel.close()


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Agent Room Antigravity MCP server")
    parser.add_argument("--workspace", type=Path, help="Optional default workspace directory")
    parser.add_argument(
        "--allowed-roots",
        action="append",
        type=Path,
        default=[],
        help="Restrict Codex turns to workspaces inside these directories (repeatable)",
    )
    parser.add_argument("--codex", help="Path to the native Codex executable")
    parser.add_argument("--claude", help="Path to the Claude Code CLI executable")
    parser.add_argument("--opencode", help="Path to the OpenCode CLI executable")
    parser.add_argument("--pi", help="Path to the Pi Coding Agent CLI executable")
    parser.add_argument("--default-agent", help="Default Coding Agent ID (codex, claude, opencode, pi)")
    edits_group = parser.add_mutually_exclusive_group()
    edits_group.add_argument("--allow-edits", action="store_true", default=None, help="Allow mode='work' edits")
    edits_group.add_argument("--read-only", action="store_true", default=None, help="Disable mode='work' edits")
    parser.add_argument("--timeout", type=int, default=None, help="Default per-turn timeout in seconds")
    parser.add_argument("--max-concurrent", type=int, default=None, help="Maximum concurrent Codex rooms (default 3)")
    parser.add_argument("--data-dir", help="Persistent data directory (e.g. ${PLUGIN_DATA})")
    parser.add_argument("--panel-html", type=Path, help="Path to panel.html")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> None:
    args = parse_args(argv)

    default_workspace: Optional[Path] = None
    if args.workspace is not None:
        default_workspace = args.workspace.expanduser().resolve(strict=True)
        if not default_workspace.is_dir():
            raise SystemExit("--workspace must name an existing directory")

    allowed_roots: List[Path] = []
    for root in args.allowed_roots:
        resolved = root.expanduser().resolve(strict=True)
        if not resolved.is_dir():
            raise SystemExit(f"--allowed-roots entry is not a directory: {root}")
        allowed_roots.append(resolved)
    env_roots = os.environ.get("AGENT_ROOM_ALLOWED_ROOTS", "").strip()
    if env_roots:
        for item in env_roots.split(os.pathsep):
            item = item.strip()
            if item:
                resolved = Path(item).expanduser().resolve(strict=True)
                if resolved.is_dir():
                    allowed_roots.append(resolved)

    if args.read_only:
        allow_edits = False
    elif args.allow_edits:
        allow_edits = True
    else:
        allow_edits = _parse_bool_env("AGENT_ROOM_ALLOW_EDITS", False)

    timeout = args.timeout
    if timeout is None:
        raw_timeout = os.environ.get("AGENT_ROOM_TIMEOUT", "").strip()
        try:
            timeout = int(raw_timeout) if raw_timeout else DEFAULT_TIMEOUT_SECONDS
        except ValueError:
            timeout = DEFAULT_TIMEOUT_SECONDS

    max_concurrent = args.max_concurrent
    if max_concurrent is None:
        raw_mc = os.environ.get("AGENT_ROOM_MAX_CONCURRENT", "").strip()
        try:
            max_concurrent = int(raw_mc) if raw_mc else DEFAULT_MAX_CONCURRENT
        except ValueError:
            max_concurrent = DEFAULT_MAX_CONCURRENT

    plugin_root = Path(__file__).resolve().parent.parent
    panel_html = args.panel_html or (plugin_root / "ui" / "panel.html")
    data_dir = resolve_data_dir(args.data_dir)

    agent_paths = {
        "codex": args.codex,
        "claude": args.claude,
        "opencode": args.opencode,
        "pi": args.pi,
    }
    rooms = RoomManager(data_dir=data_dir)
    turns = TurnManager(
        default_workspace=default_workspace,
        allowed_roots=allowed_roots,
        codex_path=args.codex,
        agent_paths=agent_paths,
        default_agent=args.default_agent,
        allow_edits=allow_edits,
        default_timeout=timeout,
        max_concurrent=max_concurrent,
        state_dir=data_dir,
    )
    server = McpServer(rooms=rooms, turns=turns, panel_html_path=panel_html)

    def _on_signal(signum: int, frame: Any) -> None:
        server.shutdown()
        raise SystemExit(0)

    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _on_signal)
            except (OSError, ValueError):
                pass

    server.serve_forever()


if __name__ == "__main__":
    main()
