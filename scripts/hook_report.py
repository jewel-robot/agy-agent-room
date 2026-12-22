#!/usr/bin/env python3
"""Antigravity PostToolUse hook: automatically log redacted Antigravity tool calls to Agent Room.

Reads the camelCase PostToolUse JSON payload from stdin, writes a single redacted
JSONL event into ${PLUGIN_DATA}/events.jsonl under the shared cross-process lock,
and always outputs `{}` on stdout so it never blocks or alters tool execution.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from typing import Any, Dict, Optional

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.events import _ensure_private_dir, cross_process_lock, open_private_file, resolve_data_dir
from src.rooms import lookup_active_room_for_conversation


OWN_TOOL_SUFFIXES = (
    "agent_turn",
    "agent_providers",
    "agent_status",
    "agent_cancel",
    "agent_rooms",
    "agent_panel",
    "room_report",
    "agent_room_poll",
    "agent_room_cancel",
    "agent_room_clear",
)

NOISE_TOOLS = {
    "update_focus",
    "update_steps",
    "manage_task",
    "schedule",
    "ask_question",
    "list_plugin_accounts",
    "manage_subagents",
    "send_message",
    "list_resources",
}

MCP_WRAPPER_TOOLS = {"call_mcp_tool", "call_tool", "mcp_call"}

SENSITIVE_KEY_RE = re.compile(
    r"(token|secret|password|passwd|api[_-]?key|auth|cookie|credential|private[_-]?key|bearer|csrf)",
    re.IGNORECASE,
)

# Multi-pattern credential scrubber applied to commands, errors, titles, and values.
REDACT_PATTERNS = (
    # URLs with embedded user:pass@
    (re.compile(r"([a-z][a-z0-9+.-]*://)([^/\s:@]+):([^/\s@]+)@", re.IGNORECASE), r"\1[REDACTED]:[REDACTED]@"),
    # Known token prefixes & Authorization schemes
    (
        re.compile(
            r"\b(?:Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{6,}"
            r"|\bsk-[A-Za-z0-9_-]{12,}"
            r"|\bgh[pousr]_[A-Za-z0-9]{16,}"
            r"|\bgithub_pat_[A-Za-z0-9_]{20,}"
            r"|\bAIza[A-Za-z0-9_-]{20,}"
            r"|\bxox[baprs]-[A-Za-z0-9-]{10,}"
            r"|\bAKIA[0-9A-Z]{16}\b",
            re.IGNORECASE,
        ),
        "[REDACTED]",
    ),
    # HTTP headers like `X-API-Key: secret` or `Authorization: ...`
    (
        re.compile(
            r"(\b(?:Authorization|Proxy-Authorization|X-API-Key|X-Auth-Token|X-Codeium-Csrf-Token|Cookie|Set-Cookie)\s*:\s*)([^'\"\r\n;]+)",
            re.IGNORECASE,
        ),
        r"\1[REDACTED]",
    ),
    # CLI flags like `curl -u user:pass`, `--user user:pass`, `--password foo`, `--token bar`, `--api-key baz`
    (
        re.compile(
            r"((?:^|\s)(?:-u|--user|--password|--passwd|--pass|--token|--api-key|--apikey|--secret)(?:=|\s+))(?:'[^']*'|\"[^\"]*\"|\S+)",
            re.IGNORECASE,
        ),
        r"\1[REDACTED]",
    ),
    # Environment / key=value assignments like `DB_PASSWORD=secret`, `API_KEY="xyz"`
    (
        re.compile(
            r"(\b[A-Z0-9_]*(?:PASSWORD|PASSWD|SECRET|TOKEN|API_KEY|APIKEY|AUTH|PRIVATE_KEY|ACCESS_KEY|CREDENTIAL)[A-Z0-9_]*\s*=\s*)(?:'[^']*'|\"[^\"]*\"|\S+)",
            re.IGNORECASE,
        ),
        r"\1[REDACTED]",
    ),
)

BULK_CONTENT_KEYS = {"content", "replacement", "target", "edits", "script", "prompt", "message"}
EXIT_CODE_RE = re.compile(r"exit(?:ed)?(?:\s+with)?\s+(?:status|code)\s+(\d+)", re.IGNORECASE)


def _is_own_tool(name: str) -> bool:
    lowered = name.lower()
    return any(
        lowered == suffix or lowered.endswith("_" + suffix) or lowered.endswith(":" + suffix)
        for suffix in OWN_TOOL_SUFFIXES
    )


def _should_skip_tool(tool_name: str, raw_args: Any) -> bool:
    """Filter out agent-room's own calls (direct or via call_mcp_tool) and Antigravity UI plumbing."""
    lowered = tool_name.lower()
    if lowered in NOISE_TOOLS or _is_own_tool(lowered):
        return True

    args = raw_args if isinstance(raw_args, dict) else {}

    # Lazy MCP wrapper calls targeting agent-room (e.g. call_mcp_tool -> agent_status/agent_turn/agent_panel)
    if lowered in MCP_WRAPPER_TOOLS:
        server_name = str(args.get("ServerName") or args.get("serverName") or args.get("server") or "").lower()
        inner_tool = str(args.get("ToolName") or args.get("toolName") or args.get("tool") or "").lower()
        if "agent-room" in server_name or "agent_room" in server_name or _is_own_tool(inner_tool):
            return True

    # Reading agent-room's own generated MCP schema files or bundled SKILL.md
    if lowered in ("read_file", "view_file"):
        raw_path = str(args.get("Path") or args.get("path") or "").replace("\\", "/").lower()
        if "/mcp/agent-room" in raw_path or "/plugins/agent-room/skills/" in raw_path:
            return True

    return False


def redact_text(text: str, limit: int = 400) -> str:
    cleaned = text
    for pattern, repl in REDACT_PATTERNS:
        cleaned = pattern.sub(repl, cleaned)
    if len(cleaned) > limit:
        return cleaned[: limit - 1] + "…"
    return cleaned


def _summarize_args(args: Any) -> Dict[str, Any]:
    if not isinstance(args, dict):
        return {}
    summary: Dict[str, Any] = {}
    for key, value in list(args.items())[:12]:
        key_str = str(key)
        if SENSITIVE_KEY_RE.search(key_str):
            summary[key_str] = "[REDACTED]"
            continue
        if key_str.lower() in BULK_CONTENT_KEYS:
            if isinstance(value, str):
                summary[key_str] = f"<{len(value)} chars>"
            elif isinstance(value, list):
                summary[key_str] = f"<{len(value)} items>"
            else:
                summary[key_str] = "<omitted>"
            continue
        if isinstance(value, str):
            summary[key_str] = redact_text(value, limit=300)
        elif isinstance(value, (int, float, bool)) or value is None:
            summary[key_str] = value
        elif isinstance(value, list):
            summary[key_str] = f"<list:{len(value)}>"
        elif isinstance(value, dict):
            summary[key_str] = f"<dict:{len(value)} keys>"
        else:
            summary[key_str] = redact_text(str(value), limit=120)
    return summary


def _extract_exit_code(err_text: str) -> Optional[int]:
    if not err_text:
        return None
    m = EXIT_CODE_RE.search(err_text)
    if m:
        try:
            return int(m.group(1))
        except ValueError:
            return None
    return None


def _build_meta_and_title(tool_name: str, args: Dict[str, Any], cwd_raw: str, err_text: str) -> tuple:
    cwd_name = Path(cwd_raw).name if cwd_raw else ""
    exit_code = _extract_exit_code(err_text)
    lower = tool_name.lower()

    meta: Dict[str, Any] = {"tool_kind": tool_name, "cwd": cwd_name}
    if exit_code is not None:
        meta["exit_code"] = exit_code

    if lower in ("run_command", "bash", "shell", "exec"):
        cmd = str(args.get("CommandLine") or args.get("command") or "")
        summary_hint = str(args.get("toolSummary") or "").strip()
        label = summary_hint or cmd.splitlines()[0][:70] if (summary_hint or cmd) else tool_name
        meta["tool_kind"] = "command_execution"
        meta["command"] = cmd[:400]
        if re.match(r"^ran\b", label, re.IGNORECASE):
            pretty = label
        elif re.match(r"^run\s+", label, re.IGNORECASE):
            pretty = "Ran " + re.sub(r"^run\s+", "", label, count=1, flags=re.IGNORECASE)
        else:
            pretty = f"Ran {label}"
        meta["summary"] = redact_text(pretty, limit=110)
        hint = redact_text(label, limit=70)
    elif lower in ("read_file", "view_file", "edit_file", "write_file", "replace_file_content", "multi_replace_file_content"):
        raw_path = str(args.get("Path") or args.get("path") or args.get("TargetFile") or "")
        short_path = Path(raw_path).name if raw_path else ""
        verb = "Read" if "read" in lower or "view" in lower else ("Wrote" if "write" in lower else "Edited")
        meta["tool_kind"] = "file_change" if verb != "Read" else "file_read"
        if raw_path:
            meta["path"] = raw_path[:300]
        meta["summary"] = redact_text(f"{verb} {short_path or raw_path or tool_name}", limit=110)
        hint = redact_text(short_path or raw_path, limit=70)
    else:
        raw_hint = ""
        for key in ("toolSummary", "Path", "path", "query", "ToolName"):
            if isinstance(args.get(key), str) and args[key]:
                raw_hint = args[key]
                break
        hint = redact_text(raw_hint, limit=70)
        meta["summary"] = redact_text(f"{tool_name} · {hint}" if hint else tool_name, limit=110)

    phase = "失败" if err_text else "完成"
    title = redact_text(f"自动捕获 · {phase} · {tool_name}" + (f" · {hint}" if hint else ""), limit=180)
    return meta, title


def build_turn_label(full_conv_id: str, last_input: str) -> str:
    """Build a stable per-user-turn label shared by PostToolUse and Stop hooks."""
    conv_short = (full_conv_id or "").strip()[:8]
    clean_input = (last_input or "").strip()
    if conv_short and clean_input:
        turn_hash = hashlib.sha1(clean_input.encode("utf-8", "replace")).hexdigest()[:6]
        return f"对话 {conv_short}#{turn_hash}"
    if conv_short:
        return f"对话 {conv_short}"
    return "桌面对话"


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
        tool_name = str(tool_call.get("name") or "").strip()
        raw_args = tool_call.get("args")
        if not tool_name or _should_skip_tool(tool_name, raw_args):
            return

        args = _summarize_args(raw_args)
        err = payload.get("error")
        err_text = redact_text(str(err), limit=400) if err else ""
        full_conv_id = str(payload.get("conversationId") or "").strip()
        data_dir = resolve_data_dir(None)
        room_id = lookup_active_room_for_conversation(data_dir, full_conv_id)
        if not room_id:
            # Skip conversations that have not opened a Agent Room (prevents cross-session noise!)
            return

        turn_label = build_turn_label(full_conv_id, str(payload.get("lastUserInput") or ""))
        cwd_raw = str(payload.get("cwd") or "")

        meta, title = _build_meta_and_title(tool_name, args, cwd_raw, err_text)
        meta["room_id"] = room_id

        detail_obj: Dict[str, Any] = {"tool": tool_name}
        if args:
            detail_obj["args"] = args
        if err_text:
            detail_obj["error"] = err_text

        status = "failed" if err_text else "completed"
        event = {
            "uid": os.urandom(10).hex(),
            "turn": turn_label,
            "actor": "Antigravity",
            "kind": "工具",
            "title": title,
            "detail": json.dumps(detail_obj, ensure_ascii=False, indent=2)[:2000],
            "status": status,
            "meta": meta,
            "time": datetime.now(timezone.utc).isoformat(),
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
