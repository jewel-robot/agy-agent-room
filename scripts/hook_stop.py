#!/usr/bin/env python3
"""Antigravity Stop hook: capture Antigravity's final reply into the active Agent Room.

Reads the camelCase Stop JSON payload from stdin, inspects `transcriptPath` (and sibling
`transcript_full.jsonl` when `content` is truncated) for the latest visible
`PLANNER_RESPONSE.content` in the current turn (never reading `thinking`), redacts secrets,
and appends a single idempotent JSONL message event using the same `turn` label as
`scripts/hook_report.py`. Always outputs `{}` on stdout so it never blocks stopping.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
from typing import Any, Dict, Optional, Tuple

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.hook_report import build_turn_label, redact_text
from src.events import MAX_DETAIL_LEN, _ensure_private_dir, cross_process_lock, open_private_file, resolve_data_dir
from src.rooms import lookup_active_room_for_conversation


ALLOWED_TERMINATION_REASONS = {"", "NO_TOOL_CALL", "INJECTED_RESPONSE"}


def _read_untruncated_content(transcript_path: Path, step_index: int) -> Optional[str]:
    """Read full untruncated `content` for `step_index` from sibling `transcript_full.jsonl`."""
    full_path = transcript_path.with_name("transcript_full.jsonl")
    if not full_path.exists() or full_path.is_symlink() or not full_path.is_file():
        return None
    needle_spaced = f'"step_index": {step_index}'
    needle_compact = f'"step_index":{step_index}'
    found: Optional[str] = None
    try:
        with full_path.open("r", encoding="utf-8", errors="replace") as fh:
            for raw_line in fh:
                if needle_spaced not in raw_line and needle_compact not in raw_line:
                    continue
                try:
                    entry = json.loads(raw_line)
                except ValueError:
                    continue
                if not isinstance(entry, dict):
                    continue
                if entry.get("step_index") == step_index and isinstance(entry.get("content"), str):
                    found = entry["content"]
    except OSError:
        return None
    return found


def extract_latest_reply(transcript_path: Path) -> Optional[Tuple[int, str, str]]:
    """Return `(step_index, content, created_at)` for the latest visible reply in the current turn."""
    if not transcript_path.exists() or transcript_path.is_symlink() or not transcript_path.is_file():
        return None
    latest_reply: Optional[Dict[str, Any]] = None
    try:
        with transcript_path.open("r", encoding="utf-8", errors="replace") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(entry, dict):
                    continue
                step_type = str(entry.get("type") or "").upper()
                if step_type in ("USER_INPUT", "SYSTEM_MESSAGE"):
                    latest_reply = None
                    continue
                if step_type == "PLANNER_RESPONSE":
                    content = entry.get("content")
                    if isinstance(content, str) and content.strip():
                        latest_reply = entry
    except OSError:
        return None

    if latest_reply is None:
        return None

    raw_step = latest_reply.get("step_index")
    step_index = int(raw_step) if isinstance(raw_step, int) else -1
    content = str(latest_reply.get("content") or "")
    truncated = latest_reply.get("truncated_fields")
    if isinstance(truncated, list) and "content" in truncated and step_index >= 0:
        full_content = _read_untruncated_content(transcript_path, step_index)
        if isinstance(full_content, str) and full_content.strip():
            content = full_content
    content = content.strip()
    if not content:
        return None
    created_at = str(latest_reply.get("created_at") or "").strip()
    return step_index, content, created_at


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

        reason = str(payload.get("terminationReason") or "").strip().upper()
        if reason not in ALLOWED_TERMINATION_REASONS:
            return
        if payload.get("error"):
            return

        full_conv_id = str(payload.get("conversationId") or "").strip()
        if not full_conv_id:
            return

        data_dir = resolve_data_dir(None)
        room_id = lookup_active_room_for_conversation(data_dir, full_conv_id)
        if not room_id:
            return

        raw_transcript = str(payload.get("transcriptPath") or "").strip()
        if not raw_transcript:
            return
        extracted = extract_latest_reply(Path(raw_transcript).expanduser())
        if extracted is None:
            return
        step_index, content, created_at = extracted
        redacted = redact_text(content, limit=MAX_DETAIL_LEN).strip()
        if not redacted:
            return

        turn_label = build_turn_label(full_conv_id, str(payload.get("lastUserInput") or ""))
        step_tag = str(step_index) if step_index >= 0 else hashlib.sha1(redacted.encode("utf-8", "replace")).hexdigest()[:10]
        item_key = f"antigravity:stop:{full_conv_id}:{step_tag}"
        uid = hashlib.sha1(item_key.encode("utf-8")).hexdigest()[:20]

        event = {
            "uid": uid,
            "item_key": item_key,
            "turn": turn_label,
            "actor": "Antigravity",
            "kind": "消息",
            "title": "回复",
            "detail": redacted,
            "status": "completed",
            "meta": {
                "auto_captured": True,
                "room_id": room_id,
                "step_index": step_index,
            },
            "time": created_at or datetime.now(timezone.utc).isoformat(),
        }

        rooms_dir = _ensure_private_dir(data_dir / "rooms")
        events_path = rooms_dir / f"{room_id}.jsonl"
        lock_path = rooms_dir / f"{room_id}.lock"
        encoded = (json.dumps(event, ensure_ascii=False) + "\n").encode("utf-8")

        with cross_process_lock(lock_path):
            fd = open_private_file(events_path, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
            try:
                os.write(fd, encoded)
            finally:
                os.close(fd)
    except Exception:
        # Fail-open: hooks must never disrupt the agent loop.
        pass
    finally:
        sys.stdout.write("{}\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
