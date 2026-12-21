#!/usr/bin/env python3
"""Safe cross-process write helper invoked by the Agent Room Sidecar for room mutations.

All writes reuse RoomManager + cross_process_lock + 0o600 private files so the Sidecar
and MCP server share identical locking, symlink guards, and strict conversation scoping.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import time
from typing import Any, Dict, Optional

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.events import _ensure_private_dir, open_private_file, resolve_data_dir
from src.rooms import RoomManager, validate_room_id


def _load_live_state(data_dir: Path) -> Dict[str, Any]:
    path = data_dir / "live_state.json"
    if not path.exists() or path.is_symlink():
        return {}
    try:
        fd = open_private_file(path, os.O_RDONLY, 0o600)
        with os.fdopen(fd, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict):
            return {}
        pid = data.get("pid")
        updated = float(data.get("updated_at") or 0)
        alive = False
        if isinstance(pid, int) and pid > 0:
            try:
                os.kill(pid, 0)
                alive = True
            except OSError:
                alive = False
        if not alive and (time.time() - updated) > 90.0:
            return {}
        return data
    except (OSError, ValueError):
        return {}


def _parse_workspace(raw: Optional[str]) -> Optional[Path]:
    if not raw or not raw.strip():
        return None
    val = raw.strip()
    if val.startswith("file://"):
        from urllib.parse import unquote, urlparse
        parsed = urlparse(val)
        val = unquote(parsed.path or "")
        if os.name == "nt" and len(val) >= 3 and val[0] == "/" and val[2] == ":":
            val = val[1:]
    try:
        p = Path(val).expanduser().resolve(strict=True)
        return p if p.is_dir() else None
    except OSError:
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Agent Room Sidecar write helper")
    parser.add_argument("action", choices=("create", "focus", "cancel"))
    parser.add_argument("--data-dir", help="Plugin data directory")
    parser.add_argument("--conversation-id", required=True, help="Exact Antigravity conversationId")
    parser.add_argument("--room-id", help="Target room ID")
    parser.add_argument("--agent", help="Optional target agent ID for targeted cancellation")
    parser.add_argument("--workspace", help="Workspace path or file:// URI")
    parser.add_argument("--title", help="Optional room title")
    parser.add_argument("--share-context", action="store_true", help="Enable shared public messages in the new room")
    args = parser.parse_args()

    conv = (args.conversation_id or "").strip()
    if not conv:
        print(json.dumps({"ok": False, "error": "Missing conversation_id"}))
        return

    data_dir = resolve_data_dir(args.data_dir)
    rm = RoomManager(data_dir=data_dir)

    if args.action == "create":
        ws = _parse_workspace(args.workspace) or rm.resolve_workspace_for_conversation(conv)
        meta, _ = rm.resolve_or_create_room(
            workspace=ws,
            room_title=args.title,
            conversation_id=conv,
            new_room=True,
            started=False,
            share_context=bool(args.share_context),
        )
        print(json.dumps({"ok": True, "room_id": meta["room_id"], "room": meta}, ensure_ascii=False))
        return

    rid = validate_room_id(args.room_id)
    if not rid:
        print(json.dumps({"ok": False, "error": "Missing room_id"}))
        return
    meta = rm.get_room(rid)
    if not meta or meta.get("conversation_id") != conv:
        print(json.dumps({"ok": False, "error": "Room does not belong to this conversation"}))
        return

    if args.action == "focus":
        live = _load_live_state(data_dir)
        active_by_room = live.get("active_by_room") if isinstance(live.get("active_by_room"), dict) else {}
        active_turns_by_room = (
            live.get("active_turns_by_room") if isinstance(live.get("active_turns_by_room"), dict) else {}
        )
        session_rooms = rm.list_rooms(conversation_id=conv, scope="session")
        if any(
            r["room_id"] in active_by_room or bool(active_turns_by_room.get(r["room_id"]))
            for r in session_rooms
        ):
            print(json.dumps({"ok": True, "focused": False, "room_id": rid}))
            return
        rm.touch_room(rid, conversation_id=conv)
        print(json.dumps({"ok": True, "focused": True, "room_id": rid}))
        return

    if args.action == "cancel":
        cancel_dir = _ensure_private_dir(data_dir / "cancel_requests")
        raw_agent = (args.agent or "").strip().lower()
        clean_agent = "".join(ch for ch in raw_agent if ch.isalnum() or ch in ("-", "_")) if raw_agent else ""
        if clean_agent:
            cancel_path = cancel_dir / f"{rid}__{clean_agent}.cancel"
            tmp_path = cancel_dir / f".{rid}__{clean_agent}.{os.getpid()}.tmp"
        else:
            cancel_path = cancel_dir / f"{rid}.cancel"
            tmp_path = cancel_dir / f".{rid}.{os.getpid()}.tmp"
        fd = open_private_file(tmp_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        fh = None
        try:
            fh = os.fdopen(fd, "w", encoding="utf-8")
        except Exception:
            os.close(fd)
            raise
        payload: Dict[str, Any] = {"room_id": rid, "reason": "在面板中手动取消", "ts": time.time()}
        if clean_agent:
            payload["agent"] = clean_agent
        with fh:
            json.dump(payload, fh, ensure_ascii=False)
            fh.flush()
        os.replace(str(tmp_path), str(cancel_path))
        print(json.dumps({"ok": True, "cancelled": True, "room_id": rid, "agent": clean_agent or None}))
        return


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False))
        sys.exit(1)
