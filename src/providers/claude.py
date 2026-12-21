"""Anthropic Claude Code CLI adapter (`claude -p --output-format stream-json --verbose`)."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .base import (
    AgentAdapter,
    AgentMeta,
    StreamParser,
    UnifiedEvent,
    build_child_env,
    extract_error_message,
    extract_text_blocks,
    format_cmd_summary,
    normalize_tool_kind,
)


def _extract_file_paths(tool_input: Dict[str, Any]) -> List[str]:
    paths: List[str] = []
    for key in ("file_path", "path", "notebook_path", "target_file"):
        val = tool_input.get(key)
        if isinstance(val, str) and val.strip() and val.strip() not in paths:
            paths.append(val.strip())
    edits = tool_input.get("edits")
    if isinstance(edits, list):
        for item in edits:
            if isinstance(item, dict):
                fp = item.get("file_path") or item.get("path")
                if isinstance(fp, str) and fp.strip() and fp.strip() not in paths:
                    paths.append(fp.strip())
    return paths


def _summarize_tool_use(raw_name: str, tool_kind: str, tool_input: Dict[str, Any], cwd_name: str) -> Tuple[str, str, Dict[str, Any], List[str]]:
    meta: Dict[str, Any] = {"tool_kind": tool_kind, "cwd": cwd_name, "tool_name": raw_name}
    paths = _extract_file_paths(tool_input)
    summary_suffix = ""

    if tool_kind == "command_execution":
        raw_cmd = str(tool_input.get("command") or tool_input.get("cmd") or "")
        clean_cmd = format_cmd_summary(raw_cmd)
        if clean_cmd:
            meta["command"] = clean_cmd[:400]
            meta["summary"] = f"Ran {clean_cmd[:72]}"
            summary_suffix = " · " + clean_cmd[:80]
        else:
            meta["summary"] = f"Ran {raw_name}"
    elif tool_kind == "file_change":
        verb = "Wrote" if raw_name.strip().lower() == "write" else "Edited"
        short_names = [Path(p).name for p in paths[:3]]
        if short_names:
            meta["summary"] = f"{verb} {', '.join(short_names)}"
            meta["paths"] = paths[:12]
            summary_suffix = f" · {', '.join(short_names)}"
        else:
            meta["summary"] = f"{verb} file"
    elif tool_kind == "file_read":
        lower = raw_name.strip().lower()
        pattern = str(tool_input.get("pattern") or tool_input.get("query") or "").strip()
        if paths:
            short = Path(paths[0]).name
            meta["path"] = paths[0][:300]
            meta["summary"] = f"Read {short}"
            summary_suffix = f" · {short}"
        elif pattern:
            verb = "Searched" if "grep" in lower else "Found"
            meta["summary"] = f"{verb} {pattern[:72]}"
            summary_suffix = f" · {pattern[:80]}"
        else:
            meta["summary"] = f"Read ({raw_name})"
    elif tool_kind == "web_search":
        q = str(tool_input.get("query") or tool_input.get("url") or "").strip()
        if q:
            meta["summary"] = f"Searched {q[:72]}"
            summary_suffix = f" · {q[:80]}"
        else:
            meta["summary"] = f"Called {raw_name}"
    else:
        meta["summary"] = f"Called {raw_name}"
        summary_suffix = f" · {raw_name}"

    return summary_suffix, meta["summary"], meta, paths


class ClaudeStreamParser(StreamParser):
    """Parses `claude -p --output-format stream-json --verbose` JSONL events."""

    def __init__(self, workspace: Path) -> None:
        super().__init__(workspace)
        self._session_id: Optional[str] = None
        self._tools: Dict[str, Dict[str, Any]] = {}
        self._last_text = ""
        self._tool_seq = 0

    def _maybe_session(self, event: Dict[str, Any], out: List[UnifiedEvent]) -> None:
        if self._session_id:
            return
        sid = event.get("session_id")
        if isinstance(sid, str) and sid.strip():
            self._session_id = sid.strip()
            out.append(UnifiedEvent(kind="thread_started", thread_id=self._session_id))

    def feed_line(self, line: str) -> List[UnifiedEvent]:
        try:
            event = json.loads(line)
        except ValueError:
            return []
        if not isinstance(event, dict):
            return []

        out: List[UnifiedEvent] = []
        self._maybe_session(event, out)
        event_type = str(event.get("type") or "")

        if event_type == "assistant":
            msg = event.get("message")
            content = msg.get("content") if isinstance(msg, dict) else None
            if isinstance(content, list):
                for block in content:
                    if not isinstance(block, dict):
                        continue
                    btype = block.get("type")
                    if btype == "text":
                        text = block.get("text")
                        if isinstance(text, str) and text.strip():
                            self._last_text = text.strip()
                            out.append(UnifiedEvent(kind="message", text=text, is_final=True))
                    elif btype == "tool_use":
                        self._last_text = ""
                        self._handle_tool_use(block, out)

        elif event_type == "user":
            msg = event.get("message")
            content = msg.get("content") if isinstance(msg, dict) else None
            if isinstance(content, list):
                for block in content:
                    if isinstance(block, dict) and block.get("type") == "tool_result":
                        self._last_text = ""
                        self._handle_tool_result(block, out)

        elif event_type == "result":
            subtype = str(event.get("subtype") or "")
            is_error = bool(event.get("is_error")) or subtype.startswith("error")
            usage = self._extract_usage(event)
            if is_error:
                err_msg = self._extract_result_error(event)
                out.append(UnifiedEvent(kind="turn_failed", error=err_msg))
            else:
                res_text = event.get("result")
                has_result = isinstance(res_text, str) and bool(res_text.strip())
                if has_result and res_text.strip() != self._last_text:
                    out.append(UnifiedEvent(kind="message", text=res_text, is_final=True))
                out.append(UnifiedEvent(kind="turn_completed", usage=usage, is_final=has_result))

        elif event_type == "error":
            msg = extract_error_message(event, "Claude CLI error")
            low = msg.lower()
            if "reconnect" in low or "retry" in low or "overloaded" in low:
                out.append(
                    UnifiedEvent(
                        kind="warning",
                        error=msg,
                        title="Claude 自动重试中",
                        detail=msg,
                        status="warning",
                        is_retry=True,
                    )
                )
            else:
                out.append(UnifiedEvent(kind="turn_failed", error=msg))

        return out

    def _handle_tool_use(self, block: Dict[str, Any], out: List[UnifiedEvent]) -> None:
        raw_id = block.get("id")
        if isinstance(raw_id, str) and raw_id.strip():
            tool_id = raw_id.strip()
        else:
            tool_id = f"claude-tool-{self._tool_seq}"
            self._tool_seq += 1

        raw_name = str(block.get("name") or "tool")
        tool_input = block.get("input") if isinstance(block.get("input"), dict) else {}
        tool_kind = normalize_tool_kind(raw_name)
        suffix, _summary, meta, paths = _summarize_tool_use(raw_name, tool_kind, tool_input, self.workspace.name)

        self._tools[tool_id] = {
            "name": raw_name,
            "tool_kind": tool_kind,
            "input": tool_input,
            "meta": dict(meta),
            "suffix": suffix,
            "paths": paths,
        }

        detail_obj: Dict[str, Any] = {"tool": raw_name, "status": "running"}
        if tool_kind == "command_execution" and meta.get("command"):
            detail_obj["command"] = meta["command"]
        elif tool_input:
            detail_obj["args"] = tool_input

        out.append(
            UnifiedEvent(
                kind="tool_started",
                item_key=tool_id,
                tool_kind=tool_kind,
                title=f"运行中 · {tool_kind}{suffix}",
                detail=json.dumps(detail_obj, ensure_ascii=False, indent=2),
                status="running",
                meta=meta,
            )
        )

    def _handle_tool_result(self, block: Dict[str, Any], out: List[UnifiedEvent]) -> None:
        tool_id = str(block.get("tool_use_id") or "")
        info = self._tools.pop(tool_id, None)
        if info is None:
            raw_name = "tool"
            tool_kind = "mcp_tool_call"
            meta: Dict[str, Any] = {"tool_kind": tool_kind, "cwd": self.workspace.name, "summary": "Called tool"}
            suffix = ""
            paths: List[str] = []
            if not tool_id:
                tool_id = f"claude-tool-{self._tool_seq}"
                self._tool_seq += 1
        else:
            raw_name = info["name"]
            tool_kind = info["tool_kind"]
            meta = dict(info["meta"])
            suffix = info["suffix"]
            paths = list(info["paths"])

        is_error = bool(block.get("is_error"))
        result_text = extract_text_blocks(block.get("content"))
        status = "failed" if is_error else "completed"
        phase = "失败" if is_error else "完成"

        changed_files: List[str] = []
        if tool_kind == "file_change" and not is_error:
            changed_files = list(paths)

        detail_obj: Dict[str, Any] = {"tool": raw_name, "status": status}
        if tool_kind == "command_execution":
            if meta.get("command"):
                detail_obj["command"] = meta["command"]
            detail_obj["aggregated_output"] = result_text[:4000]
            if result_text:
                meta["output_preview"] = result_text[:400]
        elif tool_kind == "file_change" and paths:
            detail_obj["changes"] = [{"path": p, "kind": "update"} for p in paths]
            if result_text:
                detail_obj["result"] = result_text[:2000]
        elif is_error:
            detail_obj["error"] = result_text or "Tool execution failed"
        else:
            detail_obj["result"] = result_text[:4000]

        out.append(
            UnifiedEvent(
                kind="tool_completed",
                item_key=tool_id,
                tool_kind=tool_kind,
                title=f"{phase} · {tool_kind}{suffix}",
                detail=json.dumps(detail_obj, ensure_ascii=False, indent=2),
                status=status,
                meta=meta,
                changed_files=changed_files,
            )
        )

    @staticmethod
    def _extract_usage(event: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        usage: Dict[str, Any] = {}
        raw_usage = event.get("usage")
        if isinstance(raw_usage, dict):
            usage.update(raw_usage)
        cost = event.get("total_cost_usd")
        if cost is None:
            cost = event.get("cost_usd")
        if isinstance(cost, (int, float)):
            usage["cost_usd"] = round(float(cost), 6)
        dur = event.get("duration_ms")
        if isinstance(dur, (int, float)):
            usage["duration_ms"] = int(dur)
        return usage or None

    @staticmethod
    def _extract_result_error(event: Dict[str, Any]) -> str:
        errors = event.get("errors")
        if isinstance(errors, list) and errors:
            first = errors[0]
            if isinstance(first, str) and first.strip():
                return first.strip()
            if isinstance(first, dict) and first.get("message"):
                return str(first["message"])
        res = event.get("result")
        if isinstance(res, str) and res.strip():
            return res.strip()
        return extract_error_message(event, "Claude turn failed")


class ClaudeAdapter(AgentAdapter):
    """Adapter for Anthropic Claude Code CLI (`claude -p --output-format stream-json --verbose`)."""

    meta = AgentMeta(
        id="claude",
        display_name="Claude",
        aliases=("claude-code", "claude_code", "cc"),
        binary_names=("claude",),
        env_path_var="AGENT_ROOM_CLAUDE_PATH",
        icon_id="claude",
        supports_resume=True,
        supports_readonly=True,
        readonly_mechanism="permission_mode_and_tool_denylist",
        readonly_summary="权限模式 + 写工具黑名单 (--permission-mode plan --disallowedTools Edit,Write,NotebookEdit，非 OS 沙箱)",
        work_permission_scope="auto_accept_edits",
        work_summary="自动批准文件编辑 (--permission-mode acceptEdits)，其余操作遵循本机 Claude 权限配置，无插件层工作区 OS 沙箱",
    )
    requires_thread_id_for_success = False

    def build_env(self, binary_path: str, *, mode: str = "review") -> Dict[str, str]:
        env = build_child_env(binary_path)
        # Prevent nested Claude Code session guard from blocking non-interactive subprocess runs
        env.pop("CLAUDECODE", None)
        env.pop("CLAUDE_CODE_ENTRYPOINT", None)
        return env

    def build_command(
        self,
        binary_path: str,
        *,
        mode: str,
        model: Optional[str] = None,
        thread_id: Optional[str] = None,
        workspace: Optional[Path] = None,
    ) -> List[str]:
        cmd = [binary_path, "-p", "--output-format", "stream-json", "--verbose"]
        if mode == "work":
            cmd += ["--permission-mode", "acceptEdits"]
        else:
            cmd += ["--permission-mode", "plan", "--disallowedTools", "Edit,Write,NotebookEdit"]
        if model:
            cmd += ["--model", model]
        if thread_id:
            cmd += ["--resume", thread_id]
        return cmd

    def format_resume_command(self, thread_id: Optional[str]) -> Optional[str]:
        if not thread_id:
            return None
        return f"claude --resume {thread_id}"

    def create_parser(self, workspace: Path) -> StreamParser:
        return ClaudeStreamParser(workspace)
