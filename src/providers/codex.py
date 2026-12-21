"""OpenAI Codex CLI adapter migrated from the original single-agent TurnManager."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
from typing import Any, Dict, List, Optional

from .base import (
    AgentAdapter,
    AgentMeta,
    StreamParser,
    UnifiedEvent,
    common_posix_bin_dirs,
    extract_error_message,
    format_cmd_summary,
)


CODEX_TOOL_FIELDS = {
    "command_execution": ("command", "exit_code", "status", "aggregated_output"),
    "file_change": ("changes", "status"),
    "mcp_tool_call": ("server", "tool", "arguments", "status", "error", "result"),
    "web_search": ("query",),
    "collab_tool_call": ("tool", "receiver_thread_ids", "status"),
    "todo_list": ("items",),
}


class CodexStreamParser(StreamParser):
    """Parses `codex exec --json` JSONL events into UnifiedEvents."""

    def __init__(self, workspace: Path) -> None:
        super().__init__(workspace)
        self._tool_seq = 0

    def feed_line(self, line: str) -> List[UnifiedEvent]:
        try:
            event = json.loads(line)
        except ValueError:
            return []
        if not isinstance(event, dict):
            return []

        out: List[UnifiedEvent] = []
        event_type = event.get("type") or ""

        if event_type == "thread.started":
            raw_tid = event.get("thread_id")
            if isinstance(raw_tid, str) and raw_tid.strip():
                out.append(UnifiedEvent(kind="thread_started", thread_id=raw_tid.strip()))

        item = event.get("item")
        if isinstance(item, dict):
            item_type = item.get("type")
            if event_type == "item.completed" and item_type == "agent_message":
                text = item.get("text")
                if isinstance(text, str) and text.strip():
                    out.append(UnifiedEvent(kind="message", text=text, is_final=item.get("phase") != "commentary"))
            elif event_type in ("item.started", "item.updated", "item.completed"):
                tool_ev = self._parse_tool_item(event_type, item)
                if tool_ev is not None:
                    out.append(tool_ev)

        if event_type == "turn.completed":
            usage = event.get("usage")
            out.append(UnifiedEvent(kind="turn_completed", usage=usage if isinstance(usage, dict) else None))
        elif event_type == "turn.failed":
            out.append(UnifiedEvent(kind="turn_failed", error=extract_error_message(event, "turn.failed")))
        elif event_type == "error":
            msg = extract_error_message(event, "error")
            is_retry = "reconnect" in msg.lower() or "retry" in msg.lower()
            out.append(
                UnifiedEvent(
                    kind="warning",
                    error=msg,
                    title="Codex 自动重连中" if is_retry else "Codex 错误事件",
                    detail=msg,
                    status="warning",
                    is_retry=is_retry,
                )
            )

        return out

    def _parse_tool_item(self, event_type: str, item: Dict[str, Any]) -> Optional[UnifiedEvent]:
        kind = item.get("type")
        if kind not in CODEX_TOOL_FIELDS:
            return None

        raw_id = item.get("id")
        if raw_id:
            item_key = str(raw_id)
        else:
            item_key = f"{kind}-{self._tool_seq}"
            self._tool_seq += 1

        changed_files: List[str] = []
        if kind == "file_change" and event_type == "item.completed":
            changes = item.get("changes")
            if isinstance(changes, list):
                for entry in changes:
                    if isinstance(entry, dict):
                        fpath = entry.get("path")
                        if isinstance(fpath, str) and fpath and fpath not in changed_files:
                            changed_files.append(fpath)

        phase_map = {"item.started": "运行中", "item.updated": "运行中", "item.completed": "完成"}
        phase = phase_map[event_type]
        status = "running" if event_type != "item.completed" else "completed"
        exit_code = item.get("exit_code") if isinstance(item.get("exit_code"), int) else None
        if event_type == "item.completed":
            if item.get("error") or (exit_code is not None and exit_code != 0):
                phase = "失败"
                status = "failed"

        meta: Dict[str, Any] = {"tool_kind": kind, "cwd": self.workspace.name}
        summary_label = ""
        if kind == "command_execution" and isinstance(item.get("command"), str):
            clean_cmd = format_cmd_summary(item["command"])
            summary_label = " · " + clean_cmd[:80]
            meta["command"] = clean_cmd[:400]
            meta["summary"] = f"Ran {clean_cmd[:72]}"
            if exit_code is not None:
                meta["exit_code"] = exit_code
            if isinstance(item.get("aggregated_output"), str):
                meta["output_preview"] = item["aggregated_output"][:400]
        elif kind == "mcp_tool_call" and item.get("tool"):
            srv = str(item.get("server") or "")
            tname = str(item.get("tool") or "")
            summary_label = f" · {srv}/{tname}" if srv else f" · {tname}"
            meta["summary"] = f"Called {srv}/{tname}" if srv else f"Called {tname}"
        elif kind == "web_search" and isinstance(item.get("query"), str):
            q = item["query"][:80]
            summary_label = " · " + q
            meta["summary"] = f"Searched {q}"
        elif kind == "file_change" and isinstance(item.get("changes"), list):
            paths = [
                str(e.get("path"))
                for e in item["changes"]
                if isinstance(e, dict) and e.get("path")
            ]
            summary_label = f" · {len(item['changes'])} 个文件"
            meta["summary"] = f"Edited {', '.join(paths[:3])}" if paths else f"Edited {len(item['changes'])} files"
            meta["paths"] = paths[:12]

        details = {name: item[name] for name in CODEX_TOOL_FIELDS[kind] if name in item}
        title = f"{phase} · {kind}{summary_label}"

        ev_kind = {
            "item.started": "tool_started",
            "item.updated": "tool_updated",
            "item.completed": "tool_completed",
        }[event_type]

        return UnifiedEvent(
            kind=ev_kind,
            item_key=item_key,
            tool_kind=kind,
            title=title,
            detail=json.dumps(details, ensure_ascii=False, indent=2),
            status=status,
            meta=meta,
            changed_files=changed_files,
        )


class CodexAdapter(AgentAdapter):
    """Adapter for OpenAI Codex CLI (`codex exec --json`)."""

    meta = AgentMeta(
        id="codex",
        display_name="Codex",
        aliases=("openai-codex", "codex-cli"),
        binary_names=("codex",),
        env_path_var="AGENT_ROOM_CODEX_PATH",
        icon_id="codex",
        supports_resume=True,
        supports_readonly=True,
        readonly_mechanism="filesystem_sandbox",
        readonly_summary="OS 文件系统只读沙箱 (-a never -s read-only)",
        work_permission_scope="workspace_filesystem_sandbox",
        work_summary="工作区级文件系统写沙箱 (-a never -s workspace-write)，无交互审批",
    )
    requires_thread_id_for_success = True

    def find_binary(self, explicit_path: Optional[str] = None) -> str:
        """Locate the native Codex CLI executable across Windows, macOS, and Linux."""
        candidate = explicit_path or os.environ.get(self.meta.env_path_var)
        if candidate:
            resolved = Path(candidate).expanduser()
            if not resolved.exists() or not resolved.is_file():
                raise ValueError(f"Configured Codex executable not found: {candidate}")
            if os.name == "nt" and resolved.suffix.lower() != ".exe":
                raise ValueError("--codex must point to codex.exe on Windows.")
            if os.name != "nt" and not os.access(str(resolved), os.X_OK):
                raise ValueError(f"Configured Codex executable is not executable: {candidate}")
            return str(resolved)

        found = shutil.which("codex.exe" if os.name == "nt" else "codex")
        if found:
            if os.name != "nt" or Path(found).suffix.lower() == ".exe":
                return found

        if os.name == "nt":
            shim = shutil.which("codex.cmd")
            if shim:
                package = Path(shim).parent / "node_modules" / "@openai" / "codex"
                arch_hint = (os.environ.get("PROCESSOR_ARCHITECTURE") or "").lower()
                for folder in (package / "node_modules" / "@openai", package / "vendor"):
                    if not folder.exists():
                        continue
                    matches = sorted(folder.glob("**/codex/codex.exe"))
                    if len(matches) == 1:
                        return str(matches[0])
                    if len(matches) > 1:
                        if "arm" in arch_hint:
                            preferred = [
                                m for m in matches if "arm" in str(m).lower() or "aarch64" in str(m).lower()
                            ]
                        else:
                            preferred = [
                                m for m in matches if "x86_64" in str(m).lower() or "x64" in str(m).lower()
                            ]
                        if preferred:
                            return str(preferred[0])
                        return str(matches[0])
        else:
            for directory in common_posix_bin_dirs():
                exe = directory / "codex"
                if exe.is_file() and os.access(str(exe), os.X_OK):
                    return str(exe)

        raise ValueError(
            "Native Codex executable not found. Ensure `codex` is installed and on PATH, "
            "or set --codex / AGENT_ROOM_CODEX_PATH."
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
        sandbox = "workspace-write" if mode == "work" else "read-only"
        cmd = [binary_path, "-a", "never", "-s", sandbox]
        if model:
            cmd += ["-m", model]
        cmd += ["exec"]
        if thread_id:
            cmd += ["resume", thread_id]
        cmd += ["--json", "--skip-git-repo-check", "-"]
        return cmd

    def format_resume_command(self, thread_id: Optional[str]) -> Optional[str]:
        if not thread_id:
            return None
        return f"codex resume {thread_id}"

    def create_parser(self, workspace: Path) -> StreamParser:
        return CodexStreamParser(workspace)
