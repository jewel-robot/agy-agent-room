"""Pi Coding Agent CLI adapter (`pi --mode json -p`)."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from .base import (
    AgentAdapter,
    AgentMeta,
    StreamParser,
    UnifiedEvent,
    extract_error_message,
    extract_text_blocks,
    format_cmd_summary,
    normalize_tool_kind,
)


def _extract_pi_paths(args: Dict[str, Any]) -> List[str]:
    paths: List[str] = []
    for key in ("path", "file_path", "filePath", "file"):
        val = args.get(key)
        if isinstance(val, str) and val.strip() and val.strip() not in paths:
            paths.append(val.strip())
    return paths


def _extract_pi_result_text(result: Any) -> str:
    if isinstance(result, str):
        return result
    if isinstance(result, dict):
        if "content" in result:
            text = extract_text_blocks(result.get("content"))
            if text:
                return text
        if isinstance(result.get("output"), str):
            return result["output"]
        return json.dumps(result, ensure_ascii=False)
    if isinstance(result, list):
        return extract_text_blocks(result)
    return ""


class PiStreamParser(StreamParser):
    """Parses `pi --mode json -p` JSONL events into UnifiedEvents."""

    def __init__(self, workspace: Path) -> None:
        super().__init__(workspace)
        self._session_id: Optional[str] = None
        self._tools: Dict[str, Dict[str, Any]] = {}
        self._emitted_texts: List[str] = []
        self._usage: Dict[str, Any] = {}
        self._tool_seq = 0

    def feed_line(self, line: str) -> List[UnifiedEvent]:
        try:
            event = json.loads(line)
        except ValueError:
            return []
        if not isinstance(event, dict):
            return []

        out: List[UnifiedEvent] = []
        ev_type = str(event.get("type") or "")

        if ev_type == "session":
            sid = event.get("id") or event.get("sessionId") or event.get("session_id")
            if isinstance(sid, str) and sid.strip() and not self._session_id:
                self._session_id = sid.strip()
                out.append(UnifiedEvent(kind="thread_started", thread_id=self._session_id))

        elif ev_type == "tool_execution_start":
            self._handle_tool_start(event, out)

        elif ev_type == "tool_execution_update":
            self._handle_tool_update(event, out)

        elif ev_type == "tool_execution_end":
            self._handle_tool_end(event, out)

        elif ev_type == "message_end":
            msg = event.get("message")
            if isinstance(msg, dict) and msg.get("role") == "assistant":
                usage = msg.get("usage")
                if isinstance(usage, dict):
                    self._usage.update(usage)
                stop_reason = str(msg.get("stopReason") or "").lower()
                err_msg = msg.get("errorMessage")
                if stop_reason == "error" or (isinstance(err_msg, str) and err_msg.strip()):
                    out.append(UnifiedEvent(kind="turn_failed", error=str(err_msg or "Pi assistant error")))
                else:
                    text = extract_text_blocks(msg.get("content"))
                    if text.strip():
                        self._emitted_texts.append(text.strip())
                        out.append(UnifiedEvent(kind="message", text=text, is_final=True))

        elif ev_type == "agent_end":
            if not self._emitted_texts:
                messages = event.get("messages")
                if isinstance(messages, list):
                    for msg in reversed(messages):
                        if isinstance(msg, dict) and msg.get("role") == "assistant":
                            text = extract_text_blocks(msg.get("content"))
                            if text.strip():
                                self._emitted_texts.append(text.strip())
                                out.append(UnifiedEvent(kind="message", text=text, is_final=True))
                                break
            out.append(UnifiedEvent(kind="turn_completed", usage=dict(self._usage) or None))

        elif ev_type == "error":
            out.append(UnifiedEvent(kind="turn_failed", error=extract_error_message(event, "Pi CLI error")))

        return out

    def _handle_tool_start(self, event: Dict[str, Any], out: List[UnifiedEvent]) -> None:
        raw_id = event.get("toolCallId") or event.get("id")
        if isinstance(raw_id, str) and raw_id.strip():
            tool_id = raw_id.strip()
        else:
            tool_id = f"pi-tool-{self._tool_seq}"
            self._tool_seq += 1

        raw_name = str(event.get("toolName") or "tool")
        args = event.get("args") if isinstance(event.get("args"), dict) else {}
        tool_kind = normalize_tool_kind(raw_name)
        paths = _extract_pi_paths(args)
        meta: Dict[str, Any] = {"tool_kind": tool_kind, "cwd": self.workspace.name, "tool_name": raw_name}
        suffix = ""

        if tool_kind == "command_execution":
            clean_cmd = format_cmd_summary(str(args.get("command") or ""))
            if clean_cmd:
                meta["command"] = clean_cmd[:400]
                meta["summary"] = f"Ran {clean_cmd[:72]}"
                suffix = " · " + clean_cmd[:80]
            else:
                meta["summary"] = f"Ran {raw_name}"
        elif tool_kind == "file_change":
            verb = "Wrote" if raw_name.lower() == "write" else "Edited"
            short = [Path(p).name for p in paths[:3]]
            meta["summary"] = f"{verb} {', '.join(short)}" if short else f"{verb} file"
            if paths:
                meta["paths"] = paths[:12]
                suffix = f" · {', '.join(short)}"
        elif tool_kind == "file_read":
            pattern = str(args.get("pattern") or args.get("query") or "").strip()
            if paths:
                short_name = Path(paths[0]).name
                meta["path"] = paths[0][:300]
                meta["summary"] = f"Read {short_name}"
                suffix = f" · {short_name}"
            elif pattern:
                meta["summary"] = f"Searched {pattern[:72]}"
                suffix = f" · {pattern[:80]}"
            else:
                meta["summary"] = f"Read ({raw_name})"
        else:
            meta["summary"] = f"Called {raw_name}"
            suffix = f" · {raw_name}"

        self._tools[tool_id] = {
            "name": raw_name,
            "tool_kind": tool_kind,
            "args": args,
            "meta": dict(meta),
            "suffix": suffix,
            "paths": paths,
        }

        detail_obj: Dict[str, Any] = {"tool": raw_name, "status": "running"}
        if tool_kind == "command_execution" and meta.get("command"):
            detail_obj["command"] = meta["command"]
        elif args:
            detail_obj["args"] = args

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

    def _handle_tool_update(self, event: Dict[str, Any], out: List[UnifiedEvent]) -> None:
        tool_id = str(event.get("toolCallId") or "")
        info = self._tools.get(tool_id)
        if not info:
            return
        partial = _extract_pi_result_text(event.get("partialResult"))
        meta = dict(info["meta"])
        detail_obj: Dict[str, Any] = {"tool": info["name"], "status": "running"}
        if info["tool_kind"] == "command_execution":
            if meta.get("command"):
                detail_obj["command"] = meta["command"]
            detail_obj["aggregated_output"] = partial[:4000]
            if partial:
                meta["output_preview"] = partial[:400]
        elif partial:
            detail_obj["result"] = partial[:4000]

        out.append(
            UnifiedEvent(
                kind="tool_updated",
                item_key=tool_id,
                tool_kind=info["tool_kind"],
                title=f"运行中 · {info['tool_kind']}{info['suffix']}",
                detail=json.dumps(detail_obj, ensure_ascii=False, indent=2),
                status="running",
                meta=meta,
            )
        )

    def _handle_tool_end(self, event: Dict[str, Any], out: List[UnifiedEvent]) -> None:
        tool_id = str(event.get("toolCallId") or "")
        info = self._tools.pop(tool_id, None)
        if info is None:
            raw_name = str(event.get("toolName") or "tool")
            tool_kind = normalize_tool_kind(raw_name)
            meta: Dict[str, Any] = {"tool_kind": tool_kind, "cwd": self.workspace.name, "summary": f"Called {raw_name}"}
            suffix = f" · {raw_name}"
            paths: List[str] = []
            if not tool_id:
                tool_id = f"pi-tool-{self._tool_seq}"
                self._tool_seq += 1
        else:
            raw_name = info["name"]
            tool_kind = info["tool_kind"]
            meta = dict(info["meta"])
            suffix = info["suffix"]
            paths = list(info["paths"])

        is_error = bool(event.get("isError"))
        dur_ms = event.get("durationMs")
        if isinstance(dur_ms, (int, float)) and dur_ms >= 0:
            meta["duration_seconds"] = round(float(dur_ms) / 1000.0, 1)

        result_text = _extract_pi_result_text(event.get("result"))
        status = "failed" if is_error else "completed"
        phase = "失败" if is_error else "完成"
        changed_files: List[str] = list(paths) if (tool_kind == "file_change" and not is_error) else []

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


class PiAdapter(AgentAdapter):
    """Adapter for Pi Coding Agent CLI (`pi --mode json -p`)."""

    meta = AgentMeta(
        id="pi",
        display_name="Pi",
        aliases=("pi-coding-agent", "pi-agent"),
        binary_names=("pi",),
        env_path_var="AGENT_ROOM_PI_PATH",
        icon_id="pi",
        supports_resume=True,
        supports_readonly=True,
        readonly_mechanism="tool_allowlist",
        readonly_summary="只读工具白名单 (--tools read,grep,find,ls，无写/执行工具，非 OS 路径沙箱)",
        work_permission_scope="cli_default_full_tools",
        work_summary="Pi 默认完整工具集（含编辑与命令执行，无插件层额外工作区 OS 沙箱）",
    )
    requires_thread_id_for_success = False

    def build_command(
        self,
        binary_path: str,
        *,
        mode: str,
        model: Optional[str] = None,
        thread_id: Optional[str] = None,
        workspace: Optional[Path] = None,
    ) -> List[str]:
        cmd = [binary_path, "--mode", "json", "-p"]
        if mode != "work":
            cmd += ["--tools", "read,grep,find,ls"]
        if model:
            cmd += ["--model", model]
        if thread_id:
            cmd += ["--session", thread_id]
        return cmd

    def format_resume_command(self, thread_id: Optional[str]) -> Optional[str]:
        if not thread_id:
            return None
        return f"pi --session {thread_id}"

    def create_parser(self, workspace: Path) -> StreamParser:
        return PiStreamParser(workspace)
