"""Base abstractions for local Coding Agent CLI adapters and unified streaming events."""
from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
from typing import Any, Dict, List, Optional, Sequence, Tuple


def build_child_env(binary_path: str) -> Dict[str, str]:
    """Ensure the directory containing the CLI binary (e.g. nvm node bin) is on child PATH."""
    env = dict(os.environ)
    bin_dirs: List[str] = []
    raw_path = Path(binary_path)
    for candidate in (raw_path.parent, raw_path.resolve().parent):
        text = str(candidate)
        if text and text not in bin_dirs:
            bin_dirs.append(text)
    current_path = env.get("PATH") or ""
    parts = [p for p in current_path.split(os.pathsep) if p]
    prepend = [d for d in bin_dirs if d not in parts]
    if prepend:
        env["PATH"] = os.pathsep.join(prepend + parts)
    return env


def format_cmd_summary(command: str) -> str:
    first = command.strip().splitlines()[0] if command.strip() else ""
    m = re.match(r"^(?:/\S+/)?(?:ba|z|da)?sh\s+-[a-zA-Z]*c\s+(['\"])(.*)\1$", first)
    if m:
        first = m.group(2).strip()
    return first[:90]


def extract_error_message(event: Dict[str, Any], default: str) -> str:
    err = event.get("error")
    if isinstance(err, dict):
        data = err.get("data")
        if isinstance(data, dict):
            dmsg = data.get("message") or data.get("detail")
            if dmsg:
                return str(dmsg)
        msg = err.get("message") or err.get("detail") or err.get("name") or err.get("code")
        if msg:
            return str(msg)
    elif isinstance(err, str) and err.strip():
        return err.strip()
    msg = event.get("message")
    if isinstance(msg, str) and msg.strip():
        return msg.strip()
    return default


def extract_text_blocks(content: Any) -> str:
    """Extract readable text from a string or Anthropic/Pi-style content block list."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: List[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                if item.get("type") == "text" and isinstance(item.get("text"), str):
                    parts.append(item["text"])
                elif isinstance(item.get("content"), str):
                    parts.append(item["content"])
        return "\n".join(p for p in parts if p)
    if isinstance(content, dict):
        if isinstance(content.get("text"), str):
            return content["text"]
    return ""


def normalize_tool_kind(raw_name: str) -> str:
    """Map heterogeneous CLI tool names into Agent Room's canonical tool_kind buckets."""
    lower = (raw_name or "").strip().lower()
    if lower in ("bash", "shell", "command_execution", "run_command", "exec", "powershell", "terminal"):
        return "command_execution"
    if lower in (
        "file_change",
        "edit",
        "write",
        "multiedit",
        "multi_edit",
        "notebookedit",
        "notebook_edit",
        "patch",
        "apply_patch",
        "edit_file",
        "write_file",
    ):
        return "file_change"
    if lower in ("file_read", "read", "read_file", "view_file", "glob", "grep", "find", "ls", "list", "search"):
        return "file_read"
    if lower in ("web_search", "websearch", "webfetch", "web_fetch", "search_web"):
        return "web_search"
    if lower in ("collab_tool_call", "todo_list", "mcp_tool_call"):
        return lower
    return "mcp_tool_call"


def common_posix_bin_dirs() -> List[Path]:
    """Return common user/node CLI installation directories checked when GUI PATH is stripped."""
    home = Path.home()
    dirs: List[Path] = [
        home / ".local" / "bin",
        Path("/opt/homebrew/bin"),
        Path("/usr/local/bin"),
        home / ".volta" / "bin",
        home / ".npm-global" / "bin",
        home / ".opencode" / "bin",
        home / ".bun" / "bin",
        home / ".cargo" / "bin",
    ]
    nvm_versions = home / ".nvm" / "versions" / "node"
    if nvm_versions.is_dir():
        try:
            for node_dir in sorted(nvm_versions.iterdir(), reverse=True):
                dirs.append(node_dir / "bin")
        except OSError:
            pass
    return dirs


@dataclass(frozen=True)
class AgentMeta:
    """Static declarative metadata for a Coding Agent CLI provider."""

    id: str
    display_name: str
    aliases: Tuple[str, ...]
    binary_names: Tuple[str, ...]
    env_path_var: str
    icon_id: str
    supports_resume: bool = True
    supports_readonly: bool = True
    readonly_mechanism: str = "tool_restriction"
    readonly_summary: str = ""
    work_permission_scope: str = "cli_controlled"
    work_summary: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "display_name": self.display_name,
            "aliases": list(self.aliases),
            "icon_id": self.icon_id,
            "supports_resume": self.supports_resume,
            "supports_readonly": self.supports_readonly,
            "permissions": {
                "readonly_mechanism": self.readonly_mechanism,
                "readonly_summary": self.readonly_summary,
                "work_permission_scope": self.work_permission_scope,
                "work_summary": self.work_summary,
            },
        }


@dataclass
class UnifiedEvent:
    """Normalized streaming event produced by any Coding Agent adapter."""

    kind: str  # thread_started | tool_started | tool_updated | tool_completed | message | warning | turn_completed | turn_failed
    thread_id: Optional[str] = None
    item_key: Optional[str] = None
    tool_kind: Optional[str] = None
    title: str = ""
    detail: str = ""
    status: str = ""
    text: str = ""
    is_final: bool = True
    usage: Optional[Dict[str, Any]] = None
    error: str = ""
    meta: Dict[str, Any] = field(default_factory=dict)
    changed_files: List[str] = field(default_factory=list)
    is_retry: bool = False


class StreamParser:
    """Stateful per-turn JSONL line parser translating raw CLI stdout into UnifiedEvents."""

    def __init__(self, workspace: Path) -> None:
        self.workspace = workspace

    def feed_line(self, line: str) -> List[UnifiedEvent]:
        raise NotImplementedError

    def finish(self) -> List[UnifiedEvent]:
        return []


class AgentAdapter:
    """Abstract base class for local Coding Agent CLI adapters."""

    meta: AgentMeta
    requires_thread_id_for_success: bool = False

    def find_binary(self, explicit_path: Optional[str] = None) -> str:
        """Locate the CLI executable via explicit path, env override, PATH, or common install dirs."""
        candidate = explicit_path or os.environ.get(self.meta.env_path_var)
        if candidate:
            resolved = Path(candidate).expanduser()
            if not resolved.exists() or not resolved.is_file():
                raise ValueError(f"Configured {self.meta.display_name} executable not found: {candidate}")
            if os.name != "nt" and not os.access(str(resolved), os.X_OK):
                raise ValueError(f"Configured {self.meta.display_name} executable is not executable: {candidate}")
            return str(resolved)

        names = self._platform_binary_names()
        for name in names:
            found = shutil.which(name)
            if found:
                return found

        if os.name != "nt":
            for directory in common_posix_bin_dirs():
                for name in names:
                    exe = directory / name
                    if exe.is_file() and os.access(str(exe), os.X_OK):
                        return str(exe)

        primary = self.meta.binary_names[0] if self.meta.binary_names else self.meta.id
        raise ValueError(
            f"{self.meta.display_name} executable not found. Ensure `{primary}` is installed and on PATH, "
            f"or set {self.meta.env_path_var}."
        )

    def _platform_binary_names(self) -> Sequence[str]:
        if os.name == "nt":
            result: List[str] = []
            for name in self.meta.binary_names:
                if name.lower().endswith((".exe", ".cmd", ".bat")):
                    result.append(name)
                else:
                    result.append(name + ".exe")
                    result.append(name + ".cmd")
                    result.append(name)
            return result
        return self.meta.binary_names

    def probe_version(self, binary_path: str, timeout: float = 4.0) -> str:
        """Run `<cli> --version` safely and return the first non-warning version line."""
        env = self.build_env(binary_path, mode="review")
        try:
            proc = subprocess.run(
                [binary_path, "--version"],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=env,
                timeout=timeout,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return ""
        if proc.returncode == 0:
            text = self._extract_version_line(proc.stdout or "", proc.stderr or "")
            if text:
                return text
        # Retry with isolated temporary XDG dirs if CLI tried writing logs to a read-only home dir
        if proc.returncode != 0:
            try:
                with tempfile.TemporaryDirectory() as tmp_xdg:
                    retry_env = dict(env)
                    for key in ("XDG_DATA_HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME"):
                        retry_env[key] = tmp_xdg
                    proc2 = subprocess.run(
                        [binary_path, "--version"],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        env=retry_env,
                        timeout=timeout,
                        check=False,
                    )
                    if proc2.returncode == 0:
                        return self._extract_version_line(proc2.stdout or "", proc2.stderr or "")
            except (OSError, subprocess.SubprocessError):
                return ""
        return ""

    @staticmethod
    def _extract_version_line(stdout: str, stderr: str) -> str:
        for stream in (stdout, stderr):
            for raw_line in stream.splitlines():
                line = raw_line.strip()
                if not line:
                    continue
                low = line.lower()
                if low.startswith("warning:") or low.startswith("error:") or "platformerror" in low:
                    continue
                return line[:120]
        return ""

    def build_env(self, binary_path: str, *, mode: str = "review") -> Dict[str, str]:
        return build_child_env(binary_path)

    def build_command(
        self,
        binary_path: str,
        *,
        mode: str,
        model: Optional[str] = None,
        thread_id: Optional[str] = None,
        workspace: Optional[Path] = None,
    ) -> List[str]:
        raise NotImplementedError

    def build_stdin_payload(
        self,
        message: str,
        *,
        mode: str,
        thread_id: Optional[str] = None,
        shared_context: Optional[str] = None,
    ) -> str:
        instruction = (
            "Review the supplied material and relevant workspace files. Report findings with evidence."
            if mode == "review"
            else "Carry out the requested task in the workspace and verify your changes."
        )
        if shared_context:
            return f"{instruction}\n\n{shared_context}\n\nCurrent task:\n{message}"
        return instruction + "\n\n" + message

    def format_resume_command(self, thread_id: Optional[str]) -> Optional[str]:
        return None

    def create_parser(self, workspace: Path) -> StreamParser:
        raise NotImplementedError
