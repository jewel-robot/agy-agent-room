#!/usr/bin/env python3
"""Antigravity PreToolUse hook: record exact conversationId right before agent-room MCP tools execute.

This guarantees 100% exact per-conversation isolation even when multiple Antigravity
conversations or windows run concurrently against the shared MCP server.
Leaves stdout empty so PreToolUse acts as a pure passive observer without altering permissions.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
from typing import Any, Dict, Optional, Tuple

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.events import resolve_data_dir
from src.rooms import record_pending_call, write_session_context

AGENT_ROOM_TOOLS = {
    "agent_turn",
    "agent_providers",
    "agent_status",
    "agent_cancel",
    "agent_rooms",
    "agent_panel",
    "room_report",
}


def _extract_agent_room_call(tool_name: str, args: Dict[str, Any]) -> Tuple[Optional[str], Dict[str, Any]]:
    lowered = tool_name.lower()
    if lowered == "call_mcp_tool":
        srv = str(args.get("ServerName") or args.get("serverName") or "").lower()
        inner = str(args.get("ToolName") or args.get("toolName") or "").strip()
        if "agent-room" in srv or "agent_room" in srv or inner in AGENT_ROOM_TOOLS:
            inner_args = args.get("Arguments")
            if not isinstance(inner_args, dict):
                inner_args = args.get("arguments")
            return inner, inner_args if isinstance(inner_args, dict) else {}
        return None, {}

    for canonical in AGENT_ROOM_TOOLS:
        if lowered == canonical or lowered.endswith("_" + canonical) or lowered.endswith("__" + canonical):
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
        record_pending_call(
            data_dir,
            tool_name=canonical_tool,
            arguments=tool_args,
            conversation_id=conv_id,
            workspace_paths=ws_list,
            cwd=cwd,
        )
        write_session_context(
            data_dir,
            conversation_id=conv_id,
            workspace_paths=ws_list,
            cwd=cwd,
        )
    except Exception:
        pass
    finally:
        # Leave stdout empty so PreToolUse acts as a pure passive observer without altering permissions.
        sys.stdout.flush()


if __name__ == "__main__":
    main()
