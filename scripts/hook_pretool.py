#!/usr/bin/env python3
"""Bind Agent Room requests to their conversation before normal host approval."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
from typing import Any, Dict, Optional, Tuple
import uuid

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.events import resolve_data_dir
from src.rooms import HOOK_CALL_ID, record_pending_call, write_session_context

AGENT_ROOM_TOOLS = {
    "agent_turn",
    "agent_room_cancel",
    "agent_room_clear",
    "agent_room_create",
    "agent_room_focus",
    "agent_room_poll",
    "agent_status",
    "agent_cancel",
    "agent_rooms",
    "agent_panel",
    "room_report",
}


def _extract_agent_room_call(tool_name: str, args: Dict[str, Any]) -> Tuple[Optional[str], Dict[str, Any]]:
    lowered = tool_name.lower()
    if lowered == "call_mcp_tool":
        srv = str(args.get("ServerName") or args.get("serverName") or "").strip().lower()
        inner = str(args.get("ToolName") or args.get("toolName") or "").strip()
        if inner in AGENT_ROOM_TOOLS and srv in ("agent-room", "agent-room_agent-room", "agent_room"):
            inner_args = args.get("Arguments", args.get("arguments"))
            if inner_args is None:
                return inner, {}
            if isinstance(inner_args, dict):
                return inner, inner_args
        return None, {}

    if lowered in AGENT_ROOM_TOOLS:
        return lowered, args
    if lowered.startswith(("agent-room_", "agent_room_", "mcp__agent-room__", "mcp__agent_room__")):
        for canonical in AGENT_ROOM_TOOLS:
            if lowered.endswith("_" + canonical):
                return canonical, args
    return None, {}


def main() -> None:
    try:
        if os.environ.get("AGENT_ROOM_HOOK_DISABLED") == "1":
            return
        raw = sys.stdin.read()
        if not raw.strip():
            return
        payload = json.loads(raw)
        if not isinstance(payload, dict):
            return
        tool_call = payload.get("toolCall")
        if not isinstance(tool_call, dict):
            return
        raw_name = str(tool_call.get("name") or "").strip()
        raw_args = tool_call.get("args")
        if not isinstance(raw_args, dict):
            raw_args = {}

        canonical_tool, tool_args = _extract_agent_room_call(raw_name, raw_args)
        if not canonical_tool:
            return

        conv_id = str(payload.get("conversationId") or "").strip()
        if not conv_id:
            return
        ws_paths = payload.get("workspacePaths")
        if not isinstance(ws_paths, list):
            ws_paths = []
        ws_list = [str(p) for p in ws_paths if isinstance(p, str)]
        cwd = str(payload.get("cwd") or "").strip()
        data_dir = resolve_data_dir(None)
        # A host toolCall.id is not an MCP request ID. Forward a single-use
        # reference instead of exposing the conversation ID in tool arguments.
        call_id = uuid.uuid4().hex if tool_call.get("id") else None
        record_pending_call(
            data_dir,
            tool_name=canonical_tool,
            arguments=tool_args,
            conversation_id=conv_id,
            call_id=call_id,
            workspace_paths=ws_list,
            cwd=cwd,
        )
        write_session_context(
            data_dir,
            conversation_id=conv_id,
            workspace_paths=ws_list,
            cwd=cwd,
        )
        if call_id:
            overwrite = {HOOK_CALL_ID: call_id}
            if raw_name.lower() == "call_mcp_tool":
                key = "arguments" if "arguments" in raw_args and "Arguments" not in raw_args else "Arguments"
                overwrite = {key: {**tool_args, **overwrite}}
            print(json.dumps({"decision": "allow", "overwrite": overwrite}))
    except Exception:
        pass
    finally:
        sys.stdout.flush()


if __name__ == "__main__":
    main()
