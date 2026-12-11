#!/usr/bin/env python3
"""Antigravity PreInvocation hook: record active conversationId for session-scoped Agent Rooms.

Records the active conversationId and workspace paths into `${PLUGIN_DATA}/session_context.json`
so multi-window / multi-conversation sessions stay cleanly isolated, and always outputs `{}` on
stdout so it never injects steps or affects permissions.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.events import resolve_data_dir
from src.rooms import write_session_context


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
        conv_id = str(payload.get("conversationId") or "").strip()
        if not conv_id:
            return
        ws_paths = payload.get("workspacePaths")
        if not isinstance(ws_paths, list):
            ws_paths = []
        cwd = str(payload.get("cwd") or "").strip()
        write_session_context(
            resolve_data_dir(None),
            conversation_id=conv_id,
            workspace_paths=[str(p) for p in ws_paths if isinstance(p, str)],
            cwd=cwd,
        )
    except Exception:
        pass
    finally:
        sys.stdout.write("{}\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
