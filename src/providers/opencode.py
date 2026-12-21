"""OpenCode CLI adapter (`opencode run --format json`)."""
from __future__ import annotations

from dataclasses import replace
import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

from .base import (
    AgentAdapter,
    AgentMeta,
    StreamParser,
    UnifiedEvent,
    extract_error_message,
    format_cmd_summary,
    normalize_tool_kind,
)


def _extract_opencode_paths(tool_input: Dict[str, Any]) -> List[str]:
    paths: List[str] = []
    for key in ("filePath", "file_path", "path", "target"):
        val = tool_input.get(key)
        if isinstance(val, str) and val.strip() and val.strip() not in paths:
            paths.append(val.strip())
    return paths


class OpenCodeStreamParser(StreamParser):
    """Parses `opencode run --format json` JSONL events into UnifiedEvents."""

    def __init__(self, workspace: Path) -> None:
        super().__init__(workspace)
        self._session_id: Optional[str] = None
        self._tool_seq = 0
        self._usage: Dict[str, Any] = {}
        self._seen_text_parts: Dict[str, str] = {}

    def _maybe_session(self, event: Dict[str, Any], out: List[UnifiedEvent]) -> None:
        if self._session_id:
            return
        part = event.get("part") if isinstance(event.get("part"), dict) else {}
        for candidate in (event.get("sessionID"), event.get("session_id"), part.get("sessionID"), part.get("session_id")):
            if isinstance(candidate, str) and candidate.strip():
                self._session_id = candidate.strip()
                out.append(UnifiedEvent(kind="thread_started", thread_id=self._session_id))
                return

    def feed_line(self, line: str) -> List[UnifiedEvent]:
        try:
            event = json.loads(line)
        except ValueError:
            return []
        if not isinstance(event, dict):
            return []

        out: List[UnifiedEvent] = []
        self._maybe_session(event, out)

        ev_type = str(event.get("type") or "")
        part = event.get("part") if isinstance(event.get("part"), dict) else {}
        part_type = str(part.get("type") or "")

        if ev_type == "text" or part_type == "text":
            text = part.get("text") if isinstance(part.get("text"), str) else event.get("text")
            if isinstance(text, str) and text.strip():
                part_id = str(part.get("id") or "")
                if not part_id or self._seen_text_parts.get(part_id) != text:
                    if part_id:
                        self._seen_text_parts[part_id] = text
                    out.append(UnifiedEvent(kind="message", text=text, is_final=True))

        elif ev_type == "tool_use" or part_type in ("tool", "tool-use"):
            tool_ev = self._parse_tool_part(part)
            if tool_ev is not None:
                out.append(tool_ev)

        elif ev_type == "step_finish" or part_type == "step-finish":
            tokens = part.get("tokens")
            if isinstance(tokens, dict):
                for key in ("input", "output", "reasoning", "total"):
                    val = tokens.get(key)
                    if isinstance(val, (int, float)):
                        self._usage[key + "_tokens" if not key.endswith("tokens") else key] = (
                            self._usage.get(key + "_tokens" if not key.endswith("tokens") else key, 0) + int(val)
                        )
            cost = part.get("cost")
            if isinstance(cost, (int, float)):
                self._usage["cost_usd"] = round(float(self._usage.get("cost_usd", 0.0)) + float(cost), 6)
            reason = str(part.get("reason") or "").lower()
            if reason in ("stop", "end_turn", "completed"):
                out.append(UnifiedEvent(kind="turn_completed", usage=dict(self._usage) or None))

        elif ev_type == "error":
            msg = extract_error_message(event, "OpenCode error")
            out.append(UnifiedEvent(kind="turn_failed", error=msg))

        return out

    def _parse_tool_part(self, part: Dict[str, Any]) -> Optional[UnifiedEvent]:
        if not part:
            return None
        raw_id = part.get("callID") or part.get("id")
        if isinstance(raw_id, str) and raw_id.strip():
            item_key = raw_id.strip()
        else:
            item_key = f"oc-tool-{self._tool_seq}"
            self._tool_seq += 1

        raw_tool = str(part.get("tool") or "tool")
        tool_kind = normalize_tool_kind(raw_tool)
        state = part.get("state") if isinstance(part.get("state"), dict) else {}
        raw_status = str(state.get("status") or "completed").lower()
        tool_input = state.get("input") if isinstance(state.get("input"), dict) else {}
        metadata = state.get("metadata") if isinstance(state.get("metadata"), dict) else {}
        output = state.get("output")
        output_str = output if isinstance(output, str) else (json.dumps(output, ensure_ascii=False) if output is not None else "")
        err_val = state.get("error")
        err_str = err_val if isinstance(err_val, str) else (json.dumps(err_val, ensure_ascii=False) if err_val else "")

        exit_code: Optional[int] = None
        for k in ("exit", "exitCode", "exit_code"):
            if isinstance(metadata.get(k), int):
                exit_code = metadata[k]
                break

        meta: Dict[str, Any] = {"tool_kind": tool_kind, "cwd": self.workspace.name, "tool_name": raw_tool}
        time_info = state.get("time")
        if isinstance(time_info, dict):
            t_start = time_info.get("start")
            t_end = time_info.get("end")
            if isinstance(t_start, (int, float)) and isinstance(t_end, (int, float)) and t_end >= t_start:
                meta["duration_seconds"] = round((float(t_end) - float(t_start)) / 1000.0, 1)

        paths = _extract_opencode_paths(tool_input)
        suffix = ""
        if tool_kind == "command_execution":
            clean_cmd = format_cmd_summary(str(tool_input.get("command") or ""))
            if clean_cmd:
                meta["command"] = clean_cmd[:400]
                meta["summary"] = f"Ran {clean_cmd[:72]}"
                suffix = " · " + clean_cmd[:80]
            else:
                meta["summary"] = str(state.get("title") or f"Ran {raw_tool}")
            if exit_code is not None:
                meta["exit_code"] = exit_code
            if output_str:
                meta["output_preview"] = output_str[:400]
        elif tool_kind == "file_change":
            verb = "Wrote" if raw_tool.lower() == "write" else "Edited"
            short = [Path(p).name for p in paths[:3]]
            meta["summary"] = f"{verb} {', '.join(short)}" if short else (str(state.get("title") or f"{verb} file"))
            if paths:
                meta["paths"] = paths[:12]
                suffix = f" · {', '.join(short)}"
        elif tool_kind == "file_read":
            pattern = str(tool_input.get("pattern") or "").strip()
            if paths:
                short_name = Path(paths[0]).name
                meta["path"] = paths[0][:300]
                meta["summary"] = f"Read {short_name}"
                suffix = f" · {short_name}"
            elif pattern:
                meta["summary"] = f"Searched {pattern[:72]}"
                suffix = f" · {pattern[:80]}"
            else:
                meta["summary"] = str(state.get("title") or f"Read ({raw_tool})")
        elif tool_kind == "web_search":
            q = str(tool_input.get("query") or tool_input.get("url") or "").strip()
            meta["summary"] = f"Searched {q[:72]}" if q else f"Called {raw_tool}"
            if q:
                suffix = f" · {q[:80]}"
        else:
            meta["summary"] = str(state.get("title") or f"Called {raw_tool}")
            suffix = f" · {raw_tool}"

        is_running = raw_status in ("pending", "running")
        is_failed = (not is_running) and (
            raw_status in ("error", "failed") or bool(err_str) or (exit_code is not None and exit_code != 0)
        )
        ev_kind = "tool_started" if is_running else "tool_completed"
        status = "running" if is_running else ("failed" if is_failed else "completed")
        phase = "运行中" if is_running else ("失败" if is_failed else "完成")

        changed_files: List[str] = list(paths) if (tool_kind == "file_change" and status == "completed") else []

        detail_obj: Dict[str, Any] = {"tool": raw_tool, "status": status}
        if tool_kind == "command_execution":
            if meta.get("command"):
                detail_obj["command"] = meta["command"]
            if exit_code is not None:
                detail_obj["exit_code"] = exit_code
            if output_str:
                detail_obj["aggregated_output"] = output_str[:4000]
            if err_str:
                detail_obj["error"] = err_str[:2000]
        elif tool_kind == "file_change" and paths:
            detail_obj["changes"] = [{"path": p, "kind": "update"} for p in paths]
            if output_str:
                detail_obj["result"] = output_str[:2000]
        else:
            if tool_input:
                detail_obj["args"] = tool_input
            if err_str:
                detail_obj["error"] = err_str[:2000]
            elif output_str:
                detail_obj["result"] = output_str[:4000]

        return UnifiedEvent(
            kind=ev_kind,
            item_key=item_key,
            tool_kind=tool_kind,
            title=f"{phase} · {tool_kind}{suffix}",
            detail=json.dumps(detail_obj, ensure_ascii=False, indent=2),
            status=status,
            meta=meta,
            changed_files=changed_files,
        )


class OpenCodeAdapter(AgentAdapter):
    """Adapter for OpenCode CLI (`opencode run --format json`)."""

    _meta = AgentMeta(
        id="opencode",
        display_name="OpenCode",
        aliases=("open-code", "oc"),
        binary_names=("opencode",),
        env_path_var="AGENT_ROOM_OPENCODE_PATH",
        icon_id="opencode",
        supports_resume=True,
        supports_readonly=True,
        readonly_mechanism="agent_policy",
        readonly_summary="使用 --agent plan，权限由本机 opencode.json 中的计划模式策略决定",
        work_permission_scope="auto_approve_not_denied",
        work_summary="已启用 --auto，自动批准所有未被明确拒绝的权限，包括命令执行",
    )
    requires_thread_id_for_success = False

    @property
    def auto_approve(self) -> bool:
        return os.environ.get("AGENT_ROOM_OPENCODE_AUTO", "").strip().lower() not in ("0", "false", "no", "off")

    @property
    def meta(self) -> AgentMeta:
        if self.auto_approve:
            return self._meta
        return replace(
            self._meta,
            work_permission_scope="cli_controlled",
            work_summary="已关闭 --auto，操作权限由本机 OpenCode 配置决定",
        )

    def build_command(
        self,
        binary_path: str,
        *,
        mode: str,
        model: Optional[str] = None,
        thread_id: Optional[str] = None,
        workspace: Optional[Path] = None,
    ) -> List[str]:
        cmd = [binary_path, "run", "--format", "json"]
        standalone_env = (os.environ.get("AGENT_ROOM_OPENCODE_STANDALONE") or "true").strip().lower()
        if standalone_env not in ("0", "false", "no", "off"):
            cmd.append("--standalone")
        if mode == "work":
            if self.auto_approve:
                cmd.append("--auto")
        else:
            cmd += ["--agent", "plan"]
        if model:
            cmd += ["-m", model]
        if thread_id:
            cmd += ["--session", thread_id]
        return cmd

    def format_resume_command(self, thread_id: Optional[str]) -> Optional[str]:
        if not thread_id:
            return None
        return f"opencode -s {thread_id}"

    def create_parser(self, workspace: Path) -> StreamParser:
        return OpenCodeStreamParser(workspace)
