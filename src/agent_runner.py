"""Codex CLI discovery, process-tree cleanup, JSONL parsing, and multi-room turn management."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import queue
import re
import shutil
import signal
import subprocess
import tempfile
import threading
import time
from typing import Any, Callable, Dict, List, Optional
import uuid

from .events import EventStore, _ensure_private_dir, open_private_file


DEFAULT_TIMEOUT_SECONDS = 600
MAX_TIMEOUT_SECONDS = 3600
MIN_TIMEOUT_SECONDS = 10
DEFAULT_MAX_CONCURRENT = 3
MAX_CONCURRENT_LIMIT = 8
SAFE_THREAD_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{2,127}$")
SAFE_MODEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")

TOOL_FIELDS = {
    "command_execution": ("command", "exit_code", "status", "aggregated_output"),
    "file_change": ("changes", "status"),
    "mcp_tool_call": ("server", "tool", "arguments", "status", "error", "result"),
    "web_search": ("query",),
    "collab_tool_call": ("tool", "receiver_thread_ids", "status"),
    "todo_list": ("items",),
}


class TurnCancelledError(RuntimeError):
    """Raised when a turn request is cancelled before Codex starts."""


def find_native_codex(explicit_path: Optional[str] = None) -> str:
    """Locate the native Codex CLI executable across Windows, macOS, and Linux."""
    candidate = explicit_path or os.environ.get("AGENT_ROOM_CODEX_PATH")
    if candidate:
        resolved = Path(candidate).expanduser()
        if not resolved.exists():
            raise ValueError(f"Configured Codex executable not found: {candidate}")
        if os.name == "nt" and resolved.suffix.lower() != ".exe":
            raise ValueError("--codex must point to codex.exe on Windows.")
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
                        preferred = [m for m in matches if "arm" in str(m).lower() or "aarch64" in str(m).lower()]
                    else:
                        preferred = [m for m in matches if "x86_64" in str(m).lower() or "x64" in str(m).lower()]
                    if preferred:
                        return str(preferred[0])
                    return str(matches[0])
    else:
        home = Path.home()
        extra_dirs = [
            home / ".local" / "bin",
            Path("/opt/homebrew/bin"),
            Path("/usr/local/bin"),
            home / ".volta" / "bin",
            home / ".npm-global" / "bin",
        ]
        nvm_versions = home / ".nvm" / "versions" / "node"
        if nvm_versions.is_dir():
            for node_dir in sorted(nvm_versions.iterdir(), reverse=True):
                extra_dirs.append(node_dir / "bin")
        for directory in extra_dirs:
            exe = directory / "codex"
            if exe.is_file() and os.access(str(exe), os.X_OK):
                return str(exe)

    raise ValueError(
        "Native Codex executable not found. Ensure `codex` is installed and on PATH, "
        "or set --codex / AGENT_ROOM_CODEX_PATH."
    )


def build_child_env(codex_bin: str) -> Dict[str, str]:
    """Ensure the directory containing `codex` (e.g. nvm node bin) is on child PATH."""
    env = dict(os.environ)
    bin_dirs: List[str] = []
    raw_path = Path(codex_bin)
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


def validate_thread_id(raw: Optional[str]) -> Optional[str]:
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("thread_id must be a non-empty string.")
    value = raw.strip()
    try:
        return str(uuid.UUID(value))
    except ValueError:
        if SAFE_THREAD_RE.match(value):
            return value
        raise ValueError("thread_id must be a valid Codex session UUID.")


def validate_model(raw: Optional[str]) -> Optional[str]:
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("model must be a non-empty string.")
    value = raw.strip()
    if not SAFE_MODEL_RE.match(value):
        raise ValueError("model contains unsupported characters.")
    return value


def _is_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def resolve_workspace(
    requested: Optional[str],
    default_workspace: Optional[Path],
    allowed_roots: List[Path],
    roots_provider: Optional[Callable[[], List[Path]]] = None,
) -> Path:
    """Resolve and validate the workspace directory for a Codex turn."""
    chosen: Optional[Path] = None
    if requested is not None:
        if not isinstance(requested, str) or not requested.strip():
            raise ValueError("workspace must be a non-empty directory path.")
        try:
            chosen = Path(requested).expanduser().resolve(strict=True)
        except OSError:
            raise ValueError(f"workspace directory does not exist: {requested}")
    elif default_workspace is not None:
        chosen = default_workspace
    elif roots_provider is not None:
        client_roots = roots_provider()
        for root in client_roots:
            if root.is_dir():
                chosen = root
                break

    if chosen is None:
        raise ValueError(
            "workspace is required (no default --workspace configured and client reported no roots). "
            "Pass the project directory path in `workspace`."
        )
    if not chosen.is_dir():
        raise ValueError(f"workspace is not a directory: {chosen}")
    if allowed_roots and not any(_is_within(chosen, root) for root in allowed_roots):
        roots_text = ", ".join(str(r) for r in allowed_roots)
        raise ValueError(f"workspace {chosen} is outside allowed roots: {roots_text}")
    return chosen


def _pgroup_alive(pgid: int) -> bool:
    """Return True if any non-zombie process in POSIX process group `pgid` is still running."""
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False

    proc_root = Path("/proc")
    if proc_root.is_dir():
        found_any = False
        try:
            for entry in os.listdir("/proc"):
                if not entry.isdigit():
                    continue
                try:
                    stat_text = (proc_root / entry / "stat").read_text(encoding="ascii", errors="ignore")
                except OSError:
                    continue
                rparen = stat_text.rfind(")")
                if rparen == -1:
                    continue
                fields = stat_text[rparen + 2 :].split()
                if len(fields) < 3:
                    continue
                state = fields[0]
                try:
                    pgrp = int(fields[2])
                except ValueError:
                    continue
                if pgrp == pgid:
                    found_any = True
                    if state != "Z":
                        return True
            if found_any:
                return False
        except OSError:
            pass
    return True


def terminate_process(process: subprocess.Popen, grace_seconds: float = 1.5) -> None:
    """Terminate a child process AND its entire process tree reliably."""
    pid = process.pid
    if os.name == "nt":
        try:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=5,
                check=False,
            )
        except Exception:
            pass
        if process.poll() is None:
            try:
                process.terminate()
                process.wait(timeout=grace_seconds)
            except Exception:
                try:
                    process.kill()
                    process.wait(timeout=2.0)
                except Exception:
                    pass
        return

    try:
        os.killpg(pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    except OSError:
        if process.poll() is None:
            try:
                process.terminate()
            except OSError:
                pass

    deadline = time.monotonic() + max(0.2, grace_seconds)
    while time.monotonic() < deadline:
        if process.poll() is not None and not _pgroup_alive(pid):
            return
        time.sleep(0.05)

    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except OSError:
        if process.poll() is None:
            try:
                process.kill()
            except OSError:
                pass

    kill_deadline = time.monotonic() + 2.0
    while time.monotonic() < kill_deadline:
        if process.poll() is not None and not _pgroup_alive(pid):
            return
        time.sleep(0.05)


def _extract_error_message(event: Dict[str, Any], default: str) -> str:
    err = event.get("error")
    if isinstance(err, dict):
        msg = err.get("message") or err.get("detail") or err.get("code")
        if msg:
            return str(msg)
    elif isinstance(err, str) and err.strip():
        return err.strip()
    msg = event.get("message")
    if isinstance(msg, str) and msg.strip():
        return msg.strip()
    return default


def _format_cmd_summary(command: str) -> str:
    first = command.strip().splitlines()[0] if command.strip() else ""
    m = re.match(r"^(?:/\S+/)?(?:ba|z|da)?sh\s+-[a-zA-Z]*c\s+(['\"])(.*)\1$", first)
    if m:
        first = m.group(2).strip()
    return first[:90]


@dataclass
class TurnRecord:
    turn_id: str
    room_id: str
    room_title: str
    mode: str
    workspace: str
    started_at: float
    timeout_seconds: int
    started_epoch_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    thread_id: Optional[str] = None
    model: Optional[str] = None
    status: str = "running"  # running | completed | failed | cancelled | timed_out
    finished_at: Optional[float] = None
    answers: List[str] = field(default_factory=list)
    changed_files: List[str] = field(default_factory=list)
    tool_count: int = 0
    last_activity: str = "正在启动 Codex…"
    error: str = ""
    usage: Optional[Dict[str, Any]] = None
    done_event: threading.Event = field(default_factory=threading.Event, repr=False)
    cancel_requested: bool = False
    timed_out: bool = False
    terminated: bool = False
    process: Optional[subprocess.Popen] = field(default=None, repr=False)
    request_id: Any = None

    def elapsed_seconds(self) -> float:
        end = self.finished_at if self.finished_at is not None else time.monotonic()
        return round(max(0.0, end - self.started_at), 1)

    def to_summary(self, include_answer: bool = True) -> Dict[str, Any]:
        data: Dict[str, Any] = {
            "turn_id": self.turn_id,
            "room_id": self.room_id,
            "room_title": self.room_title,
            "status": self.status,
            "mode": self.mode,
            "workspace": self.workspace,
            "thread_id": self.thread_id,
            "model": self.model,
            "elapsed_seconds": self.elapsed_seconds(),
            "started_epoch_ms": self.started_epoch_ms,
            "timeout_seconds": self.timeout_seconds,
            "tool_count": self.tool_count,
            "last_activity": self.last_activity,
            "changed_files": list(self.changed_files),
        }
        if self.usage:
            data["usage"] = self.usage
        if self.error:
            data["error"] = self.error
        if include_answer and self.answers:
            data["answer"] = "\n\n".join(self.answers)
        return data

    def format_result_text(self) -> str:
        header = f"Codex · {self.thread_id or 'unknown'} · {self.turn_id} · room:{self.room_id}"
        if self.status == "completed":
            parts = [header, "\n\n".join(self.answers)]
            if self.changed_files:
                parts.append("已变更文件: " + ", ".join(self.changed_files[:20]))
            return "\n\n".join(parts)
        if self.status == "running":
            return (
                f"{header}\n\n"
                f"任务仍在后台运行中（已耗时 {self.elapsed_seconds()}s，最近动态：{self.last_activity}）。\n"
                f"请调用 `agent_status`（传入 `turn_id=\"{self.turn_id}\"` 或 `room_id=\"{self.room_id}\"` 与 `wait_seconds`）"
                f"继续等待结果，或调用 `agent_cancel` 终止本轮。"
            )
        notes = [f"Codex turn {self.status} ({header}): {self.error or 'No completed agent response.'}"]
        if self.changed_files:
            notes.append(
                "注意：失败/中止前工作区已记录文件变更，请检查 git diff："
                + ", ".join(self.changed_files[:20])
            )
        if self.answers:
            notes.append("已收到的部分回复：\n" + "\n\n".join(self.answers))
        return "\n\n".join(notes)


class TurnManager:
    """Manages multi-room Codex turn execution with tiered concurrency locks.

    Locking rules:
    - Same `room_id`: strictly exclusive.
    - Same `thread_id`: strictly exclusive (prevents corrupting a Codex session).
    - Same `workspace` with `mode='work'`: strictly exclusive (prevents write conflicts).
    - Different rooms in `mode='review'` (or different workspaces): run concurrently up to
      `max_concurrent`.
    """

    def __init__(
        self,
        events: Optional[EventStore] = None,
        *,
        default_workspace: Optional[Path] = None,
        allowed_roots: Optional[List[Path]] = None,
        codex_path: Optional[str] = None,
        allow_edits: bool = True,
        default_timeout: int = DEFAULT_TIMEOUT_SECONDS,
        max_concurrent: int = DEFAULT_MAX_CONCURRENT,
        state_dir: Optional[Path] = None,
    ) -> None:
        self.events = events
        self.default_workspace = default_workspace
        self.allowed_roots = list(allowed_roots or [])
        self.codex_path = codex_path
        self.allow_edits = allow_edits
        self.default_timeout = max(MIN_TIMEOUT_SECONDS, min(MAX_TIMEOUT_SECONDS, int(default_timeout)))
        self.max_concurrent = max(1, min(MAX_CONCURRENT_LIMIT, int(max_concurrent)))
        self.state_dir: Optional[Path] = _ensure_private_dir(state_dir) if state_dir is not None else None
        self._lock = threading.Lock()
        self._active_by_room: Dict[str, TurnRecord] = {}
        self._history: deque = deque(maxlen=60)
        self._by_id: Dict[str, TurnRecord] = {}

    def set_state_dir(self, state_dir: Optional[Path]) -> None:
        self.state_dir = _ensure_private_dir(state_dir) if state_dir is not None else None

    def _persist_live_state(self) -> None:
        if self.state_dir is None:
            return
        with self._lock:
            active_by_room = {
                rid: rec.to_summary(include_answer=False)
                for rid, rec in self._active_by_room.items()
                if rec.status == "running"
            }
            recent_by_room: Dict[str, List[Dict[str, Any]]] = {}
            for rec in reversed(self._history):
                bucket = recent_by_room.setdefault(rec.room_id, [])
                if len(bucket) < 5:
                    bucket.append(rec.to_summary(include_answer=False))
        payload = {
            "pid": os.getpid(),
            "updated_at": time.time(),
            "active_by_room": active_by_room,
            "recent_by_room": recent_by_room,
        }
        try:
            state_path = self.state_dir / "live_state.json"
            tmp_path = self.state_dir / f".live_state.{os.getpid()}.tmp"
            fd = open_private_file(tmp_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
            fh = None
            try:
                fh = os.fdopen(fd, "w", encoding="utf-8")
            except Exception:
                os.close(fd)
                raise
            with fh:
                json.dump(payload, fh, ensure_ascii=False)
                fh.flush()
            os.replace(str(tmp_path), str(state_path))
        except OSError:
            pass

    def _consume_cancel_signal(self, room_id: str) -> Optional[str]:
        if self.state_dir is None or not room_id:
            return None
        cancel_file = self.state_dir / "cancel_requests" / f"{room_id}.cancel"
        if not cancel_file.exists() or cancel_file.is_symlink():
            return None
        reason = "在面板中手动取消"
        try:
            fd = open_private_file(cancel_file, os.O_RDONLY, 0o600)
            with os.fdopen(fd, "r", encoding="utf-8", errors="replace") as fh:
                raw = fh.read().strip()
            if raw:
                try:
                    data = json.loads(raw)
                    if isinstance(data, dict) and isinstance(data.get("reason"), str) and data["reason"].strip():
                        reason = data["reason"].strip()
                except ValueError:
                    pass
        except OSError:
            pass
        try:
            cancel_file.unlink()
        except OSError:
            pass
        return reason

    def start_turn(
        self,
        params: Dict[str, Any],
        *,
        room_id: str = "default",
        room_title: str = "Agent Room",
        event_store: Optional[EventStore] = None,
        resolved_workspace: Optional[Path] = None,
        request_id: Any = None,
        progress_cb: Optional[Callable[[int, str], None]] = None,
        roots_provider: Optional[Callable[[], List[Path]]] = None,
        is_cancelled_cb: Optional[Callable[[], bool]] = None,
        on_thread_started: Optional[Callable[[str, str], None]] = None,
    ) -> TurnRecord:
        """Validate arguments, enforce tiered locks, and launch Codex on a daemon thread."""
        if not isinstance(params, dict):
            raise ValueError("Tool arguments must be a JSON object.")
        if is_cancelled_cb is not None and is_cancelled_cb():
            raise TurnCancelledError("Request cancelled before starting turn.")

        store = event_store or self.events
        if store is None:
            raise ValueError("No EventStore provided for Codex turn.")

        message = params.get("message")
        if not isinstance(message, str) or not message.strip():
            raise ValueError("message must contain the request and relevant conversation context.")

        mode = params.get("mode", "review")
        if mode not in ("review", "work"):
            raise ValueError("mode must be 'review' or 'work'.")
        if mode == "work" and not self.allow_edits:
            raise ValueError(
                "Workspace edits are disabled. Enable AGENT_ROOM_ALLOW_EDITS=true or pass --allow-edits."
            )

        thread_id = validate_thread_id(params.get("thread_id"))
        model = validate_model(params.get("model"))
        workspace = (
            resolved_workspace
            if resolved_workspace is not None
            else resolve_workspace(
                params.get("workspace"),
                self.default_workspace,
                self.allowed_roots,
                roots_provider=roots_provider,
            )
        )

        if is_cancelled_cb is not None and is_cancelled_cb():
            raise TurnCancelledError("Request cancelled during workspace resolution.")

        raw_timeout = params.get("timeout_seconds", self.default_timeout)
        if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, (int, float)):
            raise ValueError("timeout_seconds must be a number.")
        timeout_seconds = max(MIN_TIMEOUT_SECONDS, min(MAX_TIMEOUT_SECONDS, int(raw_timeout)))

        codex_bin = find_native_codex(self.codex_path)
        ws_str = str(workspace)

        with self._lock:
            if is_cancelled_cb is not None and is_cancelled_cb():
                raise TurnCancelledError("Request cancelled before registering active turn.")

            # Tier 1: Same room_id strictly exclusive
            running_same_room = self._active_by_room.get(room_id)
            if running_same_room is not None and running_same_room.status == "running":
                raise RuntimeError(
                    f"Room `{room_id}` already has a running Codex turn "
                    f"({running_same_room.turn_id}, {running_same_room.elapsed_seconds()}s elapsed). "
                    f"Use `agent_status` to monitor it, `agent_cancel` to stop it, or pass `new_room=true` to start a parallel room."
                )

            # Tier 2: Same thread_id strictly exclusive across all rooms
            if thread_id:
                for active in self._active_by_room.values():
                    if active.status == "running" and active.thread_id == thread_id:
                        raise RuntimeError(
                            f"Codex thread `{thread_id}` is already running in room `{active.room_id}` ({active.turn_id}). "
                            f"Wait for it to finish before resuming the same thread."
                        )

            # Tier 3: Same workspace with mode='work' strictly exclusive
            if mode == "work":
                for active in self._active_by_room.values():
                    if active.status == "running" and active.mode == "work" and active.workspace == ws_str:
                        raise RuntimeError(
                            f"Workspace `{workspace}` already has a running `work` turn in room `{active.room_id}` "
                            f"({active.turn_id}). Parallel `work` edits in the same directory are blocked to prevent file conflicts; "
                            f"use `mode='review'` or wait until it finishes."
                        )

            # Tier 4: Global concurrency ceiling
            running_count = sum(1 for r in self._active_by_room.values() if r.status == "running")
            if running_count >= self.max_concurrent:
                running_desc = ", ".join(
                    f"{r.room_id}({r.turn_id})" for r in self._active_by_room.values() if r.status == "running"
                )
                raise RuntimeError(
                    f"Reached max concurrent Codex turns ({self.max_concurrent}): {running_desc}. "
                    f"Wait for one to finish or cancel it via `agent_cancel`."
                )

            turn_id = "轮次 " + uuid.uuid4().hex[:8]
            record = TurnRecord(
                turn_id=turn_id,
                room_id=room_id,
                room_title=room_title,
                mode=mode,
                workspace=ws_str,
                started_at=time.monotonic(),
                timeout_seconds=timeout_seconds,
                thread_id=thread_id,
                model=model,
                request_id=request_id,
            )
            self._active_by_room[room_id] = record
            self._history.append(record)
            self._by_id[turn_id] = record
            while len(self._by_id) > 100:
                oldest_key = next(iter(self._by_id))
                if oldest_key != turn_id:
                    del self._by_id[oldest_key]
                else:
                    break

        # Clear any stale cancel request from before this turn started
        self._consume_cancel_signal(record.room_id)
        self._persist_live_state()

        worker = threading.Thread(
            target=self._run_turn,
            args=(record, store, codex_bin, workspace, message, progress_cb, is_cancelled_cb, on_thread_started),
            daemon=True,
            name=f"agent-turn-{record.room_id}-{record.turn_id}",
        )
        worker.start()
        return record

    def get_turn(self, turn_id: Optional[str] = None, room_id: Optional[str] = None) -> Optional[TurnRecord]:
        with self._lock:
            if turn_id:
                return self._by_id.get(turn_id)
            if room_id:
                active = self._active_by_room.get(room_id)
                if active is not None:
                    return active
                for rec in reversed(self._history):
                    if rec.room_id == room_id:
                        return rec
                return None
            # No filter: return single active turn or most recent overall
            running = [r for r in self._active_by_room.values() if r.status == "running"]
            if running:
                return running[-1]
            return self._history[-1] if self._history else None

    def active_summary(self, room_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
        with self._lock:
            if room_id is not None:
                rec = self._active_by_room.get(room_id)
                return rec.to_summary(include_answer=False) if rec and rec.status == "running" else None
            running = [r for r in self._active_by_room.values() if r.status == "running"]
            return running[-1].to_summary(include_answer=False) if running else None

    def active_summaries(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [
                r.to_summary(include_answer=False)
                for r in self._active_by_room.values()
                if r.status == "running"
            ]

    def is_room_running(self, room_id: str) -> bool:
        with self._lock:
            rec = self._active_by_room.get(room_id)
            return bool(rec and rec.status == "running")

    def recent_turns(self, limit: int = 8, room_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            if room_id is not None:
                items = [r for r in self._history if r.room_id == room_id][-limit:]
            else:
                items = list(self._history)[-limit:]
            return [r.to_summary(include_answer=False) for r in reversed(items)]

    def _terminate_record_process(self, record: TurnRecord, grace_seconds: float = 1.5) -> None:
        with self._lock:
            if record.terminated:
                return
            proc = record.process
            if proc is None:
                return
            record.terminated = True
        terminate_process(proc, grace_seconds=grace_seconds)

    def cancel(
        self,
        turn_id: Optional[str] = None,
        room_id: Optional[str] = None,
        reason: str = "用户请求中止",
    ) -> Optional[TurnRecord]:
        target: Optional[TurnRecord] = None
        with self._lock:
            candidates = [r for r in self._active_by_room.values() if r.status == "running"]
            if turn_id:
                matches = [r for r in candidates if r.turn_id == turn_id]
                target = matches[0] if matches else None
            elif room_id:
                rec = self._active_by_room.get(room_id)
                target = rec if (rec and rec.status == "running") else None
            elif len(candidates) == 1:
                target = candidates[0]
            elif len(candidates) > 1:
                desc = ", ".join(f"{r.room_id} ({r.turn_id})" for r in candidates)
                raise ValueError(
                    f"Multiple Codex turns are running ({desc}). Specify `room_id` or `turn_id` to cancel one."
                )

            if target is None:
                return None
            target.cancel_requested = True
            target.error = reason
            target.last_activity = reason
        self._terminate_record_process(target)
        return target

    def cancel_by_request_id(self, request_id: Any) -> Optional[TurnRecord]:
        target_turn_id: Optional[str] = None
        with self._lock:
            for active in self._active_by_room.values():
                if active.status == "running" and active.request_id == request_id:
                    target_turn_id = active.turn_id
                    break
        if target_turn_id is None:
            return None
        return self.cancel(turn_id=target_turn_id, reason="MCP 客户端取消了请求")

    def shutdown(self) -> None:
        with self._lock:
            running = [r for r in self._active_by_room.values() if r.status == "running"]
            for rec in running:
                rec.cancel_requested = True
                rec.error = "MCP 服务器正在退出"
                rec.last_activity = rec.error
        for rec in running:
            self._terminate_record_process(rec, grace_seconds=1.0)
        for rec in running:
            rec.done_event.wait(timeout=2.0)
        self._persist_live_state()

    def _run_turn(
        self,
        record: TurnRecord,
        store: EventStore,
        codex_bin: str,
        workspace: Path,
        message: str,
        progress_cb: Optional[Callable[[int, str], None]],
        is_cancelled_cb: Optional[Callable[[], bool]],
        on_thread_started: Optional[Callable[[str, str], None]],
    ) -> None:
        sandbox = "workspace-write" if record.mode == "work" else "read-only"
        cmd = [codex_bin, "-a", "never", "-s", sandbox]
        if record.model:
            cmd += ["-m", record.model]
        cmd += ["exec"]
        if record.thread_id:
            cmd += ["resume", record.thread_id]
        cmd += ["--json", "--skip-git-repo-check", "-"]

        instruction = (
            "Review the supplied material and relevant workspace files. Report findings with evidence."
            if record.mode == "review"
            else "Carry out the requested task in the workspace and verify your changes."
        )
        store.add(
            record.turn_id,
            "Antigravity",
            "消息",
            f"交给 Codex · {record.mode} ({workspace.name})",
            message,
            status="running",
            meta={
                "mode": record.mode,
                "workspace_name": workspace.name,
                "thread_id": record.thread_id,
                "room_id": record.room_id,
            },
        )

        turn_failed = ""
        last_error = ""
        stderr_tail = ""
        step_counter = 0
        progress_lock = threading.Lock()
        tool_throttle: Dict[str, float] = {}
        tool_started_at: Dict[str, float] = {}
        seen_tools = set()
        stop_heartbeat = threading.Event()
        watchdog: Optional[threading.Timer] = None

        def emit_progress(msg: str, *, update_activity: bool = True) -> None:
            nonlocal step_counter
            if update_activity:
                record.last_activity = msg
                self._persist_live_state()
            if progress_cb is not None:
                with progress_lock:
                    step_counter += 1
                    current_step = step_counter
                try:
                    progress_cb(current_step, msg)
                except Exception:
                    pass

        def on_timeout() -> None:
            with self._lock:
                if record.status != "running":
                    return
                record.timed_out = True
                record.error = f"执行超过 {record.timeout_seconds} 秒超时限制"
                record.last_activity = record.error
            self._terminate_record_process(record)

        def heartbeat() -> None:
            while not stop_heartbeat.wait(15.0):
                if record.status != "running" or record.cancel_requested or record.timed_out:
                    break
                emit_progress(
                    f"Codex 运行中（{record.elapsed_seconds()}s）· {record.last_activity}",
                    update_activity=False,
                )

        process: Optional[subprocess.Popen] = None
        try:
            if record.cancel_requested or (is_cancelled_cb is not None and is_cancelled_cb()):
                record.cancel_requested = True
                record.status = "cancelled"
                record.error = record.error or "启动前已取消"
                store.add(record.turn_id, "插件", "状态", "本轮已取消", record.error, status="cancelled")
                return

            with tempfile.TemporaryFile() as prompt_file, tempfile.TemporaryFile() as diag_file:
                prompt_file.write((instruction + "\n\n" + message).encode("utf-8"))
                prompt_file.seek(0)

                popen_kwargs: Dict[str, Any] = dict(
                    stdin=prompt_file,
                    stdout=subprocess.PIPE,
                    stderr=diag_file,
                    cwd=str(workspace),
                    env=build_child_env(codex_bin),
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                )
                if os.name != "nt":
                    popen_kwargs["start_new_session"] = True

                process = subprocess.Popen(cmd, **popen_kwargs)
                with self._lock:
                    record.process = process
                    cancel_now = record.cancel_requested or (is_cancelled_cb is not None and is_cancelled_cb())
                    if cancel_now:
                        record.cancel_requested = True
                if cancel_now:
                    self._terminate_record_process(record)

                watchdog = threading.Timer(record.timeout_seconds, on_timeout)
                watchdog.daemon = True
                watchdog.start()

                if progress_cb is not None:
                    hb_thread = threading.Thread(target=heartbeat, daemon=True)
                    hb_thread.start()

                emit_progress(f"已启动 Codex ({record.mode})")

                line_queue: "queue.Queue[Optional[str]]" = queue.Queue()

                def _stdout_reader(stream: Any) -> None:
                    try:
                        for raw_line in stream:
                            line_queue.put(raw_line)
                    except (OSError, ValueError):
                        pass
                    finally:
                        line_queue.put(None)

                assert process.stdout is not None
                reader = threading.Thread(
                    target=_stdout_reader,
                    args=(process.stdout,),
                    daemon=True,
                    name=f"agent-stdout-{record.room_id}-{record.turn_id}",
                )
                reader.start()

                while True:
                    if record.cancel_requested or record.timed_out:
                        break
                    ext_reason = self._consume_cancel_signal(record.room_id)
                    if ext_reason is not None:
                        with self._lock:
                            record.cancel_requested = True
                            record.error = ext_reason
                            record.last_activity = ext_reason
                        self._terminate_record_process(record)
                        break
                    try:
                        line = line_queue.get(timeout=0.2)
                    except queue.Empty:
                        if process.poll() is not None and not reader.is_alive():
                            break
                        continue
                    if line is None:
                        break
                    try:
                        event = json.loads(line)
                    except ValueError:
                        continue
                    if not isinstance(event, dict):
                        continue

                    event_type = event.get("type") or ""
                    if event_type == "thread.started":
                        raw_tid = event.get("thread_id")
                        if isinstance(raw_tid, str) and raw_tid.strip():
                            try:
                                record.thread_id = validate_thread_id(raw_tid)
                            except ValueError:
                                record.thread_id = raw_tid.strip()
                            if on_thread_started is not None and record.thread_id:
                                try:
                                    on_thread_started(record.room_id, record.thread_id)
                                except Exception:
                                    pass
                            store.add(
                                record.turn_id,
                                "插件",
                                "状态",
                                "已连接 Codex 会话",
                                f"thread_id: {record.thread_id}\nworkspace: {workspace}",
                                status="running",
                                item_key=f"{record.turn_id}:thread",
                                meta={"thread_id": record.thread_id, "workspace_name": workspace.name, "mode": record.mode},
                            )
                            emit_progress(f"已连接会话 {record.thread_id}")

                    item = event.get("item")
                    if isinstance(item, dict):
                        item_type = item.get("type")
                        if event_type == "item.completed" and item_type == "agent_message":
                            text = item.get("text")
                            if isinstance(text, str) and text.strip():
                                record.answers.append(text)
                                store.add(
                                    record.turn_id,
                                    "Codex",
                                    "消息",
                                    "回复",
                                    text,
                                    status="completed",
                                    meta={
                                        "thread_id": record.thread_id,
                                        "mode": record.mode,
                                        "workspace_name": workspace.name,
                                    },
                                )
                                emit_progress("已收到 Codex 回复")
                        elif event_type in ("item.started", "item.updated", "item.completed"):
                            self._record_tool(
                                record, store, workspace, event_type, item, tool_throttle, tool_started_at, seen_tools, emit_progress
                            )

                    if event_type == "turn.completed":
                        usage = event.get("usage")
                        if isinstance(usage, dict):
                            record.usage = usage
                    elif event_type == "turn.failed":
                        turn_failed = _extract_error_message(event, "turn.failed")
                    elif event_type == "error":
                        msg = _extract_error_message(event, "error")
                        last_error = msg
                        is_retry = "reconnect" in msg.lower() or "retry" in msg.lower()
                        store.add(
                            record.turn_id,
                            "插件",
                            "状态",
                            "Codex 自动重连中" if is_retry else "Codex 错误事件",
                            msg,
                            status="warning",
                            item_key=f"{record.turn_id}:transient_error" if is_retry else None,
                        )
                        if is_retry:
                            emit_progress(msg)

                if record.cancel_requested or record.timed_out:
                    self._terminate_record_process(record)
                try:
                    returncode = process.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    terminate_process(process, grace_seconds=1.0)
                    returncode = process.poll() if process.poll() is not None else -1

                if os.name != "nt" and _pgroup_alive(process.pid):
                    terminate_process(process, grace_seconds=1.0)

                diag_file.seek(0, os.SEEK_END)
                size = diag_file.tell()
                diag_file.seek(max(0, size - 3000))
                stderr_tail = diag_file.read().decode("utf-8", "replace").strip()

            if record.cancel_requested:
                record.status = "cancelled"
                record.error = record.error or "已取消"
                store.add(
                    record.turn_id,
                    "插件",
                    "状态",
                    "本轮已取消",
                    record.error,
                    status="cancelled",
                    meta={"elapsed_seconds": record.elapsed_seconds(), "thread_id": record.thread_id},
                )
            elif record.timed_out:
                record.status = "timed_out"
                store.add(
                    record.turn_id,
                    "插件",
                    "状态",
                    "本轮超时",
                    record.error,
                    status="failed",
                    meta={"elapsed_seconds": record.elapsed_seconds(), "thread_id": record.thread_id},
                )
            elif returncode == 0 and not turn_failed and record.thread_id and record.answers:
                record.status = "completed"
                usage_text = json.dumps(record.usage, ensure_ascii=False) if record.usage else ""
                store.add(
                    record.turn_id,
                    "插件",
                    "状态",
                    f"本轮完成 · {record.elapsed_seconds()}s",
                    usage_text,
                    status="completed",
                    meta={
                        "elapsed_seconds": record.elapsed_seconds(),
                        "thread_id": record.thread_id,
                        "usage": record.usage,
                        "changed_files": record.changed_files[:20],
                    },
                )
            else:
                record.status = "failed"
                record.error = turn_failed or last_error or stderr_tail or "No completed agent response."
                store.add(
                    record.turn_id,
                    "插件",
                    "状态",
                    "本轮失败",
                    record.error,
                    status="failed",
                    meta={"elapsed_seconds": record.elapsed_seconds(), "thread_id": record.thread_id},
                )
        except Exception as exc:
            if process is not None:
                terminate_process(process)
            record.status = "cancelled" if record.cancel_requested else "failed"
            record.error = str(exc)
            store.add(record.turn_id, "插件", "状态", "本轮异常终止", record.error, status="failed")
        finally:
            stop_heartbeat.set()
            if watchdog is not None:
                watchdog.cancel()
            if process is not None:
                if process.poll() is None or (os.name != "nt" and _pgroup_alive(process.pid)):
                    terminate_process(process, grace_seconds=1.0)
                if process.stdout is not None:
                    try:
                        process.stdout.close()
                    except OSError:
                        pass
            with self._lock:
                record.finished_at = time.monotonic()
                record.process = None
                if self._active_by_room.get(record.room_id) is record:
                    del self._active_by_room[record.room_id]
            self._persist_live_state()
            record.done_event.set()

    def _record_tool(
        self,
        record: TurnRecord,
        store: EventStore,
        workspace: Path,
        event_type: str,
        item: Dict[str, Any],
        throttle: Dict[str, float],
        started_at_map: Dict[str, float],
        seen_tools: set,
        emit_progress: Callable[[str], None],
    ) -> None:
        kind = item.get("type")
        if kind not in TOOL_FIELDS:
            return

        item_id = str(item.get("id") or f"{kind}-{record.tool_count}")
        item_key = f"{record.turn_id}:tool:{item_id}"

        now = time.monotonic()
        if item_key not in seen_tools:
            seen_tools.add(item_key)
            started_at_map[item_key] = now
            record.tool_count += 1
        if event_type == "item.updated":
            prev = throttle.get(item_key, 0.0)
            if now - prev < 0.5:
                return
            throttle[item_key] = now
        elif event_type == "item.started":
            throttle[item_key] = now

        if kind == "file_change" and event_type == "item.completed":
            changes = item.get("changes")
            if isinstance(changes, list):
                for entry in changes:
                    if isinstance(entry, dict):
                        fpath = entry.get("path")
                        if isinstance(fpath, str) and fpath and fpath not in record.changed_files:
                            record.changed_files.append(fpath)

        phase_map = {"item.started": "运行中", "item.updated": "运行中", "item.completed": "完成"}
        phase = phase_map[event_type]
        status = "running" if event_type != "item.completed" else "completed"
        exit_code = item.get("exit_code") if isinstance(item.get("exit_code"), int) else None
        if event_type == "item.completed":
            if item.get("error") or (exit_code is not None and exit_code != 0):
                phase = "失败"
                status = "failed"

        meta: Dict[str, Any] = {"tool_kind": kind, "cwd": workspace.name}
        if event_type == "item.completed" and item_key in started_at_map:
            meta["duration_seconds"] = round(max(0.0, now - started_at_map[item_key]), 1)
        summary_label = ""
        if kind == "command_execution" and isinstance(item.get("command"), str):
            clean_cmd = _format_cmd_summary(item["command"])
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

        details = {name: item[name] for name in TOOL_FIELDS[kind] if name in item}
        title = f"{phase} · {kind}{summary_label}"
        store.add(
            record.turn_id,
            "Codex",
            "工具",
            title,
            json.dumps(details, ensure_ascii=False, indent=2),
            status=status,
            item_key=item_key,
            meta=meta,
        )
        if event_type in ("item.started", "item.completed"):
            emit_progress(title)
