"""Multi-agent CLI runner, process-tree cleanup, unified streaming, and tiered concurrency locks."""
from __future__ import annotations

from collections import deque
from contextlib import nullcontext
from dataclasses import dataclass, field
import inspect
import json
import logging
import os
from pathlib import Path
import queue
import re
import signal
import subprocess
import tempfile
import threading
import time
from typing import IO, Any, BinaryIO, Callable, ContextManager, Dict, List, Optional, Tuple
import uuid

from .events import EventStore, _ensure_private_dir, open_private_file
from .providers import AgentAdapter, AgentRegistry, CodexAdapter, StreamParser, UnifiedEvent, build_child_env


DEFAULT_TIMEOUT_SECONDS = 600
MAX_TIMEOUT_SECONDS = 3600
MIN_TIMEOUT_SECONDS = 10
DEFAULT_MAX_CONCURRENT = 3
MAX_CONCURRENT_LIMIT = 8
SAFE_THREAD_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{2,127}$")
SAFE_MODEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/#-]{0,127}$")


class TurnCancelledError(RuntimeError):
    """Raised when a turn request is cancelled before the CLI starts."""


def find_native_codex(explicit_path: Optional[str] = None) -> str:
    """Backward-compatible helper to locate the native Codex CLI executable."""
    return CodexAdapter().find_binary(explicit_path)


def validate_thread_id(raw: Optional[str]) -> Optional[str]:
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("thread_id must be a non-empty string.")
    value = raw.strip()
    try:
        return str(uuid.UUID(value))
    except ValueError:
        if SAFE_THREAD_RE.match(value) and ".." not in value:
            return value
        raise ValueError("thread_id must be a valid session ID.")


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
    """Resolve and validate the workspace directory for an agent turn."""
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


def _close_turn_stream(stream: IO[Any], turn_id: str) -> None:
    try:
        stream.close()
    except OSError as exc:
        logging.getLogger(__name__).warning("Failed to close stream for %s: %s", turn_id, exc)


def _invoke_thread_callback(
    cb: Optional[Callable[..., None]],
    room_id: str,
    thread_id: str,
    agent_id: str,
) -> None:
    if cb is None:
        return
    try:
        sig = inspect.signature(cb)
        params = list(sig.parameters.values())
        accepts_three = any(
            p.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD) for p in params
        ) or len(params) >= 3
        if accepts_three:
            cb(room_id, thread_id, agent_id)
        else:
            cb(room_id, thread_id)
    except Exception:
        try:
            cb(room_id, thread_id)
        except Exception:
            pass


@dataclass
class TurnRecord:
    turn_id: str
    room_id: str
    room_title: str
    mode: str
    workspace: str
    started_at: float
    timeout_seconds: int
    agent: str = "codex"
    agent_display_name: str = "Codex"
    resume_command: Optional[str] = None
    started_epoch_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    thread_id: Optional[str] = None
    model: Optional[str] = None
    status: str = "running"  # running | completed | failed | cancelled | timed_out
    finished_at: Optional[float] = None
    answers: List[str] = field(default_factory=list)
    changed_files: List[str] = field(default_factory=list)
    tool_count: int = 0
    last_activity: str = ""
    error: str = ""
    usage: Optional[Dict[str, Any]] = None
    done_event: threading.Event = field(default_factory=threading.Event, repr=False)
    cancel_requested: bool = False
    finalizing: bool = False
    timed_out: bool = False
    terminated: bool = False
    process: Optional[subprocess.Popen] = field(default=None, repr=False)
    request_id: Any = None
    conversation_id: str = ""
    share_context: bool = False
    context_until_uid: Optional[str] = None
    shared_messages_delivered: int = 0
    public_message_uid: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.last_activity:
            self.last_activity = f"正在启动 {self.agent_display_name}…"

    def elapsed_seconds(self) -> float:
        end = self.finished_at if self.finished_at is not None else time.monotonic()
        return round(max(0.0, end - self.started_at), 1)

    def to_summary(self, include_answer: bool = True) -> Dict[str, Any]:
        data: Dict[str, Any] = {
            "turn_id": self.turn_id,
            "room_id": self.room_id,
            "room_title": self.room_title,
            "agent": self.agent,
            "agent_display_name": self.agent_display_name,
            "status": self.status,
            "mode": self.mode,
            "workspace": self.workspace,
            "thread_id": self.thread_id,
            "resume_command": self.resume_command,
            "model": self.model,
            "elapsed_seconds": self.elapsed_seconds(),
            "started_epoch_ms": self.started_epoch_ms,
            "timeout_seconds": self.timeout_seconds,
            "tool_count": self.tool_count,
            "last_activity": self.last_activity,
            "changed_files": list(self.changed_files),
            "share_context": self.share_context,
            "context_until_uid": self.context_until_uid,
        }
        if self.share_context:
            data["shared_messages_delivered"] = self.shared_messages_delivered
        if self.public_message_uid:
            data["public_message_uid"] = self.public_message_uid
        if self.usage:
            data["usage"] = self.usage
        if self.error:
            data["error"] = self.error
        if include_answer and self.answers:
            data["answer"] = "\n\n".join(self.answers)
        return data

    def format_result_text(self) -> str:
        header = f"{self.agent_display_name} · {self.thread_id or 'unknown'} · {self.turn_id} · room:{self.room_id}"
        if self.status == "completed":
            parts = [header, "\n\n".join(self.answers)]
            if self.changed_files:
                parts.append("已变更文件: " + ", ".join(self.changed_files[:20]))
            meta_lines: List[str] = []
            if self.public_message_uid:
                meta_lines.append(f"公开消息: {self.public_message_uid}")
            if self.context_until_uid:
                meta_lines.append(f"context_until_uid: {self.context_until_uid}")
            if self.resume_command:
                meta_lines.append(f"终端续接: `{self.resume_command}`")
            if meta_lines:
                parts.append("\n".join(meta_lines))
            return "\n\n".join(parts)
        if self.status == "running":
            return (
                f"{header}\n\n"
                f"任务仍在后台运行中（已耗时 {self.elapsed_seconds()}s，最近动态：{self.last_activity}）。\n"
                f"请调用 `agent_status`（传入 `turn_id=\"{self.turn_id}\"` 或 `room_id=\"{self.room_id}\"` 与 `wait_seconds`）"
                f"继续等待结果，或调用 `agent_cancel` 终止本轮。"
            )
        notes = [f"{self.agent_display_name} turn {self.status} ({header}): {self.error or 'No completed agent response.'}"]
        if self.changed_files:
            notes.append(
                "注意：失败/中止前工作区已记录文件变更，请检查 git diff："
                + ", ".join(self.changed_files[:20])
            )
        if self.answers:
            notes.append("已收到的部分回复：\n" + "\n\n".join(self.answers))
        return "\n\n".join(notes)


class TurnManager:
    """Manages multi-room, multi-agent turn execution with 4-tier concurrency locks.

    Locking rules:
    - Tier 1: Same `(room_id, agent)` strictly exclusive.
    - Tier 2: Same `(agent, thread_id)` strictly exclusive across all rooms.
    - Tier 3: Same `workspace` with `mode='work'` strictly exclusive across ALL agents & rooms.
    - Tier 4: Global concurrency ceiling `max_concurrent`.
    Different agents in the SAME room in `mode='review'` run concurrently!
    """

    def __init__(
        self,
        events: Optional[EventStore] = None,
        *,
        default_workspace: Optional[Path] = None,
        allowed_roots: Optional[List[Path]] = None,
        codex_path: Optional[str] = None,
        agent_paths: Optional[Dict[str, Optional[str]]] = None,
        default_agent: Optional[str] = None,
        registry: Optional[AgentRegistry] = None,
        allow_edits: bool = True,
        default_timeout: int = DEFAULT_TIMEOUT_SECONDS,
        max_concurrent: int = DEFAULT_MAX_CONCURRENT,
        state_dir: Optional[Path] = None,
    ) -> None:
        self.events = events
        self.default_workspace = default_workspace
        self.allowed_roots = list(allowed_roots or [])
        self.codex_path = codex_path
        overrides: Dict[str, Optional[str]] = dict(agent_paths or {})
        if codex_path and "codex" not in overrides:
            overrides["codex"] = codex_path
        if registry is not None:
            self.registry = registry
            for aid, bpath in overrides.items():
                if bpath:
                    self.registry.set_path_override(aid, bpath)
        else:
            self.registry = AgentRegistry(path_overrides=overrides, default_agent=default_agent)
        self.allow_edits = allow_edits
        self.default_timeout = max(MIN_TIMEOUT_SECONDS, min(MAX_TIMEOUT_SECONDS, int(default_timeout)))
        self.max_concurrent = max(1, min(MAX_CONCURRENT_LIMIT, int(max_concurrent)))
        self.state_dir: Optional[Path] = _ensure_private_dir(state_dir) if state_dir is not None else None
        self._lock = threading.Lock()
        self._active_turns: Dict[Tuple[str, str], TurnRecord] = {}
        self._history: deque = deque(maxlen=80)
        self._by_id: Dict[str, TurnRecord] = {}

    def set_state_dir(self, state_dir: Optional[Path]) -> None:
        self.state_dir = _ensure_private_dir(state_dir) if state_dir is not None else None

    def resolve_agent(self, raw_agent: Optional[str] = None, *, room_default: Optional[str] = None) -> AgentAdapter:
        return self.registry.resolve(raw_agent, room_default=room_default)

    def _persist_live_state(self) -> None:
        if self.state_dir is None:
            return
        with self._lock:
            active_by_room: Dict[str, Dict[str, Any]] = {}
            active_turns_by_room: Dict[str, List[Dict[str, Any]]] = {}
            for (rid, _agent), rec in self._active_turns.items():
                if rec.status != "running":
                    continue
                summary = rec.to_summary(include_answer=False)
                active_by_room[rid] = summary
                active_turns_by_room.setdefault(rid, []).append(summary)
            recent_by_room: Dict[str, List[Dict[str, Any]]] = {}
            for rec in reversed(self._history):
                bucket = recent_by_room.setdefault(rec.room_id, [])
                if len(bucket) < 8:
                    bucket.append(rec.to_summary(include_answer=False))
        payload = {
            "pid": os.getpid(),
            "updated_at": time.time(),
            "active_by_room": active_by_room,
            "active_turns_by_room": active_turns_by_room,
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

    def _read_cancel_file(self, cancel_file: Path) -> Optional[Dict[str, Any]]:
        if not cancel_file.exists() or cancel_file.is_symlink():
            return None
        reason = "在面板中手动取消"
        agent: Optional[str] = None
        ts: Optional[float] = None
        try:
            fd = open_private_file(cancel_file, os.O_RDONLY, 0o600)
            with os.fdopen(fd, "r", encoding="utf-8", errors="replace") as fh:
                raw = fh.read().strip()
            if raw:
                try:
                    data = json.loads(raw)
                    if isinstance(data, dict):
                        if isinstance(data.get("reason"), str) and data["reason"].strip():
                            reason = data["reason"].strip()
                        if isinstance(data.get("agent"), str) and data["agent"].strip():
                            agent = data["agent"].strip().lower()
                        if isinstance(data.get("ts"), (int, float)):
                            ts = float(data["ts"])
                except ValueError:
                    pass
        except OSError:
            return None
        return {"reason": reason, "agent": agent, "ts": ts}

    def _clear_stale_cancel_signals(self, room_id: str, agent: str) -> None:
        if self.state_dir is None or not room_id:
            return
        cancel_dir = self.state_dir / "cancel_requests"
        agent_file = cancel_dir / f"{room_id}__{agent}.cancel"
        try:
            if agent_file.exists() and not agent_file.is_symlink():
                agent_file.unlink()
        except OSError:
            pass
        # Only remove room-wide cancel file if no other turn in this room is already running
        with self._lock:
            other_running = any(
                r.status == "running" and r.room_id == room_id and r.agent != agent
                for r in self._active_turns.values()
            )
        if not other_running:
            room_file = cancel_dir / f"{room_id}.cancel"
            try:
                if room_file.exists() and not room_file.is_symlink():
                    room_file.unlink()
            except OSError:
                pass

    def _poll_cancel_signal(self, record: TurnRecord) -> Optional[str]:
        """Check for per-(room, agent) or room-wide external cancel signals without multi-bot races."""
        if self.state_dir is None or not record.room_id:
            return None
        cancel_dir = self.state_dir / "cancel_requests"

        # 1. Exact per-agent cancel signal
        agent_file = cancel_dir / f"{record.room_id}__{record.agent}.cancel"
        agent_sig = self._read_cancel_file(agent_file)
        if agent_sig is not None:
            try:
                agent_file.unlink()
            except OSError:
                pass
            return agent_sig["reason"]

        # 2. Room-wide cancel signal (may optionally specify target `agent`)
        room_file = cancel_dir / f"{record.room_id}.cancel"
        room_sig = self._read_cancel_file(room_file)
        if room_sig is None:
            return None

        target_agent = room_sig.get("agent")
        if target_agent and target_agent != record.agent:
            # Intended for a sibling agent in the same room — leave it for that sibling
            return None

        try:
            room_file.unlink()
        except OSError:
            pass

        reason = room_sig["reason"]
        if not target_agent:
            # Broadcast cancellation to ALL running turns in this room atomically!
            self.cancel_room(record.room_id, reason=reason)
        return reason

    def start_turn(
        self,
        params: Dict[str, Any],
        *,
        room_id: str = "default",
        room_title: str = "Agent Room",
        room_default_agent: Optional[str] = None,
        conversation_id: str = "",
        event_store: Optional[EventStore] = None,
        resolved_workspace: Optional[Path] = None,
        request_id: Any = None,
        progress_cb: Optional[Callable[[int, str], None]] = None,
        roots_provider: Optional[Callable[[], List[Path]]] = None,
        is_cancelled_cb: Optional[Callable[[], bool]] = None,
        on_thread_started: Optional[Callable[..., None]] = None,
        on_process_started: Optional[Callable[[str], None]] = None,
        shared_context: Optional[str] = None,
        share_context: bool = False,
        context_until_uid: Optional[str] = None,
        shared_messages_delivered: int = 0,
        defer_thread_binding: bool = False,
        completion_context: Optional[Callable[[TurnRecord], ContextManager[None]]] = None,
    ) -> TurnRecord:
        """Validate arguments, enforce 4-tier concurrency locks, and launch the selected CLI agent."""
        if not isinstance(params, dict):
            raise ValueError("Tool arguments must be a JSON object.")
        if is_cancelled_cb is not None and is_cancelled_cb():
            raise TurnCancelledError("Request cancelled before starting turn.")

        store = event_store or self.events
        if store is None:
            raise ValueError("No EventStore provided for agent turn.")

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

        raw_agent = params.get("agent")
        adapter = self.resolve_agent(raw_agent, room_default=room_default_agent)
        agent_id = adapter.meta.id
        agent_display = adapter.meta.display_name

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

        binary_path = self.registry.find_binary(agent_id)
        ws_str = str(workspace)
        slot_key = (room_id, agent_id)

        with self._lock:
            if is_cancelled_cb is not None and is_cancelled_cb():
                raise TurnCancelledError("Request cancelled before registering active turn.")

            # Tier 1: Same (room_id, agent) strictly exclusive
            running_same_slot = self._active_turns.get(slot_key)
            if running_same_slot is not None and running_same_slot.status == "running":
                raise RuntimeError(
                    f"Room `{room_id}` already has a running {agent_display} turn "
                    f"({running_same_slot.turn_id}, {running_same_slot.elapsed_seconds()}s elapsed). "
                    f"Use `agent_status` to monitor it, `agent_cancel` to stop it, call a different `agent`, "
                    f"or pass `new_room=true` to start a parallel room."
                )

            # Tier 2: Same (agent, thread_id) strictly exclusive across all rooms
            if thread_id:
                for active in self._active_turns.values():
                    if active.status == "running" and active.agent == agent_id and active.thread_id == thread_id:
                        raise RuntimeError(
                            f"{agent_display} thread `{thread_id}` is already running in room `{active.room_id}` "
                            f"({active.turn_id}). Wait for it to finish before resuming the same thread."
                        )

            # Tier 3: Same workspace with mode='work' strictly exclusive across ALL agents
            if mode == "work":
                for active in self._active_turns.values():
                    if active.status == "running" and active.mode == "work" and active.workspace == ws_str:
                        raise RuntimeError(
                            f"Workspace `{workspace}` already has a running `work` turn "
                            f"({active.agent_display_name} in room `{active.room_id}`, {active.turn_id}). "
                            f"Parallel `work` edits in the same directory are blocked to prevent file conflicts; "
                            f"use `mode='review'` or wait until it finishes."
                        )

            # Tier 4: Global concurrency ceiling
            running_list = [r for r in self._active_turns.values() if r.status == "running"]
            if len(running_list) >= self.max_concurrent:
                running_desc = ", ".join(f"{r.room_id}/{r.agent}({r.turn_id})" for r in running_list)
                raise RuntimeError(
                    f"Reached max concurrent agent turns ({self.max_concurrent}): {running_desc}. "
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
                agent=agent_id,
                agent_display_name=agent_display,
                resume_command=adapter.format_resume_command(thread_id),
                thread_id=thread_id,
                model=model,
                request_id=request_id,
                conversation_id=(conversation_id or "").strip(),
                share_context=bool(share_context),
                context_until_uid=context_until_uid,
                shared_messages_delivered=int(shared_messages_delivered or 0),
            )
            self._active_turns[slot_key] = record
            self._history.append(record)
            self._by_id[turn_id] = record
            while len(self._by_id) > 120:
                oldest_key = next(iter(self._by_id))
                if oldest_key != turn_id:
                    del self._by_id[oldest_key]
                else:
                    break

        # Launch on the request thread so admission and room activation finish
        # before a second caller selects a room, even with wait_seconds=0.
        diag_file = None
        process = None
        try:
            cmd = adapter.build_command(
                binary_path, mode=mode, model=model, thread_id=thread_id, workspace=workspace,
            )
            payload = adapter.build_stdin_payload(
                message, mode=mode, thread_id=thread_id, shared_context=shared_context,
            )
            child_env = adapter.build_env(binary_path, mode=mode)
            child_env["PWD"] = ws_str
            parser = adapter.create_parser(workspace)
            diag_file = tempfile.TemporaryFile()
            with tempfile.TemporaryFile() as prompt_file:
                prompt_file.write(payload.encode("utf-8"))
                prompt_file.seek(0)
                if record.cancel_requested or (is_cancelled_cb and is_cancelled_cb()):
                    raise TurnCancelledError("Request cancelled before process launch.")
                process = subprocess.Popen(
                    cmd, stdin=prompt_file, stdout=subprocess.PIPE, stderr=diag_file,
                    cwd=ws_str, env=child_env, text=True, encoding="utf-8", errors="replace",
                    start_new_session=os.name != "nt",
                )
            with self._lock:
                record.process = process
                if record.cancel_requested or (is_cancelled_cb and is_cancelled_cb()):
                    raise TurnCancelledError("Request cancelled during process launch.")
            if on_process_started:
                on_process_started(agent_id)
            self._clear_stale_cancel_signals(record.room_id, record.agent)
            self._persist_live_state()
            worker = threading.Thread(
                target=self._run_turn,
                args=(
                    record,
                    adapter,
                    parser,
                    store,
                    process,
                    diag_file,
                    workspace,
                    message,
                    progress_cb,
                    on_thread_started,
                    defer_thread_binding,
                    completion_context,
                ),
                daemon=True,
                name=f"agent-turn-{record.room_id}-{record.agent}-{record.turn_id}",
            )
            worker.start()
        except Exception as exc:
            try:
                if process is not None:
                    # Room admission still holds rooms.lock, shared with the host hooks.
                    terminate_process(process, grace_seconds=0.3)
            finally:
                if process is not None:
                    _close_turn_stream(process.stdout, turn_id)
                if diag_file is not None:
                    _close_turn_stream(diag_file, turn_id)
                with self._lock:
                    record.status = "cancelled" if record.cancel_requested else "failed"
                    record.error = str(exc)
                    record.finished_at = time.monotonic()
                    record.process = None
                    self._active_turns.pop(slot_key, None)
                    self._by_id.pop(turn_id, None)
                    if record in self._history:
                        self._history.remove(record)
                record.done_event.set()
            raise
        return record

    def _normalize_optional_agent(self, raw_agent: Optional[str]) -> Optional[str]:
        if raw_agent is None or not str(raw_agent).strip():
            return None
        return self.registry.normalize_id(str(raw_agent))

    @staticmethod
    def _matches_conversation(record: TurnRecord, conversation_id: Optional[str]) -> bool:
        if conversation_id is None:
            return True
        return record.conversation_id == conversation_id.strip()

    def get_turn(
        self,
        turn_id: Optional[str] = None,
        room_id: Optional[str] = None,
        agent: Optional[str] = None,
        *,
        conversation_id: Optional[str] = None,
    ) -> Optional[TurnRecord]:
        agent_id = self._normalize_optional_agent(agent) if agent is not None else None
        with self._lock:
            if turn_id:
                rec = self._by_id.get(turn_id)
                if rec is None or not self._matches_conversation(rec, conversation_id):
                    return None
                if room_id and rec.room_id != room_id:
                    return None
                if agent_id and rec.agent != agent_id:
                    return None
                return rec
            if room_id and agent_id:
                active = self._active_turns.get((room_id, agent_id))
                if active is not None and self._matches_conversation(active, conversation_id):
                    return active
                for rec in reversed(self._history):
                    if (
                        rec.room_id == room_id
                        and rec.agent == agent_id
                        and self._matches_conversation(rec, conversation_id)
                    ):
                        return rec
                return None
            if room_id:
                running_in_room = [
                    r
                    for r in self._active_turns.values()
                    if r.room_id == room_id
                    and r.status == "running"
                    and self._matches_conversation(r, conversation_id)
                ]
                if running_in_room:
                    return running_in_room[-1]
                for rec in reversed(self._history):
                    if rec.room_id == room_id and self._matches_conversation(rec, conversation_id):
                        return rec
                return None
            if agent_id:
                running_agent = [
                    r
                    for r in self._active_turns.values()
                    if r.agent == agent_id
                    and r.status == "running"
                    and self._matches_conversation(r, conversation_id)
                ]
                if running_agent:
                    return running_agent[-1]
                for rec in reversed(self._history):
                    if rec.agent == agent_id and self._matches_conversation(rec, conversation_id):
                        return rec
                return None
            running = [
                r
                for r in self._active_turns.values()
                if r.status == "running" and self._matches_conversation(r, conversation_id)
            ]
            if running:
                return running[-1]
            for rec in reversed(self._history):
                if self._matches_conversation(rec, conversation_id):
                    return rec
            return None

    def active_summary(
        self,
        room_id: Optional[str] = None,
        agent: Optional[str] = None,
        *,
        conversation_id: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        items = self.active_summaries(room_id=room_id, agent=agent, conversation_id=conversation_id)
        return items[-1] if items else None

    def active_summaries(
        self,
        room_id: Optional[str] = None,
        agent: Optional[str] = None,
        *,
        conversation_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        agent_id = self._normalize_optional_agent(agent) if agent is not None else None
        with self._lock:
            out: List[Dict[str, Any]] = []
            for r in self._active_turns.values():
                if r.status != "running":
                    continue
                if not self._matches_conversation(r, conversation_id):
                    continue
                if room_id is not None and r.room_id != room_id:
                    continue
                if agent_id is not None and r.agent != agent_id:
                    continue
                out.append(r.to_summary(include_answer=False))
            return out

    def is_room_running(self, room_id: str) -> bool:
        with self._lock:
            return any(r.room_id == room_id and r.status == "running" for r in self._active_turns.values())

    def recent_turns(
        self,
        limit: int = 8,
        room_id: Optional[str] = None,
        agent: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        agent_id = self._normalize_optional_agent(agent) if agent is not None else None
        with self._lock:
            items = list(self._history)
            if room_id is not None:
                items = [r for r in items if r.room_id == room_id]
            if agent_id is not None:
                items = [r for r in items if r.agent == agent_id]
            return [r.to_summary(include_answer=False) for r in reversed(items[-limit:])]

    def _terminate_record_process(self, record: TurnRecord, grace_seconds: float = 1.5) -> None:
        with self._lock:
            if record.terminated:
                return
            proc = record.process
            if proc is None:
                return
            record.terminated = True
        terminate_process(proc, grace_seconds=grace_seconds)

    def cancel_room(
        self,
        room_id: str,
        *,
        agent: Optional[str] = None,
        reason: str = "在面板中手动取消",
        conversation_id: Optional[str] = None,
    ) -> List[TurnRecord]:
        """Cancel all matching running turns in a room (used by UI panel / cross-process cancel)."""
        agent_id = self._normalize_optional_agent(agent) if agent is not None else None
        targets: List[TurnRecord] = []
        with self._lock:
            for rec in self._active_turns.values():
                if rec.status != "running" or rec.finalizing or rec.room_id != room_id:
                    continue
                if not self._matches_conversation(rec, conversation_id):
                    continue
                if agent_id is not None and rec.agent != agent_id:
                    continue
                rec.cancel_requested = True
                rec.error = reason
                rec.last_activity = reason
                targets.append(rec)
        for rec in targets:
            self._terminate_record_process(rec)
        return targets

    def cancel(
        self,
        turn_id: Optional[str] = None,
        room_id: Optional[str] = None,
        agent: Optional[str] = None,
        reason: str = "用户请求中止",
        *,
        conversation_id: Optional[str] = None,
    ) -> Optional[TurnRecord]:
        agent_id = self._normalize_optional_agent(agent) if agent is not None else None
        target: Optional[TurnRecord] = None
        with self._lock:
            candidates = [
                r
                for r in self._active_turns.values()
                if r.status == "running" and self._matches_conversation(r, conversation_id)
            ]
            if turn_id:
                matches = [
                    r
                    for r in candidates
                    if r.turn_id == turn_id
                    and (not room_id or r.room_id == room_id)
                    and (not agent_id or r.agent == agent_id)
                ]
                target = matches[0] if matches else None
            elif room_id and agent_id:
                rec = self._active_turns.get((room_id, agent_id))
                target = (
                    rec
                    if (rec and rec.status == "running" and self._matches_conversation(rec, conversation_id))
                    else None
                )
            elif room_id:
                room_matches = [r for r in candidates if r.room_id == room_id]
                if len(room_matches) == 1:
                    target = room_matches[0]
                elif len(room_matches) > 1:
                    desc = ", ".join(f"{r.agent} ({r.turn_id})" for r in room_matches)
                    raise ValueError(
                        f"Multiple agents are running in room `{room_id}` ({desc}). "
                        f"Specify `agent` or `turn_id` to cancel a specific one."
                    )
            elif agent_id:
                agent_matches = [r for r in candidates if r.agent == agent_id]
                if len(agent_matches) == 1:
                    target = agent_matches[0]
                elif len(agent_matches) > 1:
                    desc = ", ".join(f"{r.room_id} ({r.turn_id})" for r in agent_matches)
                    raise ValueError(
                        f"Multiple {agent_id} turns are running ({desc}). Specify `room_id` or `turn_id`."
                    )
            elif len(candidates) == 1:
                target = candidates[0]
            elif len(candidates) > 1:
                desc = ", ".join(f"{r.room_id}/{r.agent} ({r.turn_id})" for r in candidates)
                raise ValueError(
                    f"Multiple agent turns are running ({desc}). Specify `room_id`, `agent`, or `turn_id` to cancel one."
                )

            if target is None or target.finalizing:
                return None
            target.cancel_requested = True
            target.error = reason
            target.last_activity = reason
        self._terminate_record_process(target)
        return target

    def cancel_by_request_id(self, request_id: Any) -> Optional[TurnRecord]:
        target_turn_id: Optional[str] = None
        with self._lock:
            for active in self._active_turns.values():
                if active.status == "running" and active.request_id == request_id:
                    target_turn_id = active.turn_id
                    break
        if target_turn_id is None:
            return None
        return self.cancel(turn_id=target_turn_id, reason="MCP 客户端取消了请求")

    def shutdown(self) -> None:
        with self._lock:
            running = [r for r in self._active_turns.values() if r.status == "running"]
            for rec in running:
                if rec.finalizing:
                    continue
                rec.cancel_requested = True
                rec.error = "MCP 服务器正在退出"
                rec.last_activity = rec.error
        for rec in running:
            if rec.cancel_requested:
                self._terminate_record_process(rec, grace_seconds=1.0)
        for rec in running:
            rec.done_event.wait(timeout=2.0)
        self._persist_live_state()

    def _run_turn(
        self,
        record: TurnRecord,
        adapter: AgentAdapter,
        parser: StreamParser,
        store: EventStore,
        process: subprocess.Popen,
        diag_file: BinaryIO,
        workspace: Path,
        message: str,
        progress_cb: Optional[Callable[[int, str], None]],
        on_thread_started: Optional[Callable[..., None]],
        defer_thread_binding: bool = False,
        completion_context: Optional[Callable[[TurnRecord], ContextManager[None]]] = None,
    ) -> None:
        turn_failed = ""
        last_error = ""
        stderr_tail = ""
        step_counter = 0
        candidate_uid: Optional[str] = None
        final_uid: Optional[str] = None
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
                if record.status != "running" or record.finalizing:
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
                    f"{record.agent_display_name} 运行中（{record.elapsed_seconds()}s）· {record.last_activity}",
                    update_activity=False,
                )

        def handle_event(uev: UnifiedEvent) -> None:
            nonlocal turn_failed, last_error, candidate_uid, final_uid
            if uev.kind == "thread_started" and uev.thread_id:
                try:
                    valid_tid = validate_thread_id(uev.thread_id)
                except ValueError:
                    valid_tid = uev.thread_id.strip()
                if valid_tid and valid_tid != record.thread_id:
                    record.thread_id = valid_tid
                    record.resume_command = adapter.format_resume_command(valid_tid)
                    if not defer_thread_binding:
                        _invoke_thread_callback(on_thread_started, record.room_id, valid_tid, record.agent)
                    store.add(
                        record.turn_id,
                        "插件",
                        "状态",
                        f"已连接 {record.agent_display_name} 会话",
                        f"thread_id: {valid_tid}\nworkspace: {workspace}",
                        status="running",
                        item_key=f"{record.turn_id}:{record.agent}:thread",
                        meta={
                            "thread_id": valid_tid,
                            "workspace_name": workspace.name,
                            "mode": record.mode,
                            "agent": record.agent,
                            "agent_display_name": record.agent_display_name,
                        },
                    )
                    emit_progress(f"已连接会话 {valid_tid}")
            elif uev.kind == "message":
                text = (uev.text or "").strip()
                if text:
                    msg_key = f"{record.turn_id}:{record.agent}:msg:{len(record.answers)}"
                    record.answers.append(uev.text)
                    msg_meta = dict(uev.meta)
                    msg_meta.update(
                        {
                            "turn_id": record.turn_id,
                            "thread_id": record.thread_id,
                            "mode": record.mode,
                            "workspace_name": workspace.name,
                            "agent": record.agent,
                            "agent_display_name": record.agent_display_name,
                        }
                    )
                    ev_rec = store.add(
                        record.turn_id,
                        record.agent_display_name,
                        "消息",
                        "回复",
                        uev.text,
                        status="completed",
                        item_key=msg_key,
                        meta=msg_meta,
                    )
                    candidate_uid = ev_rec["uid"] if uev.is_final else None
                    final_uid = None
                    emit_progress(f"已收到 {record.agent_display_name} 回复")
            elif uev.kind in ("tool_started", "tool_updated", "tool_completed"):
                candidate_uid = final_uid = None
                self._record_unified_tool(
                    record, store, workspace, uev, tool_throttle, tool_started_at, seen_tools, emit_progress
                )
            elif uev.kind == "turn_completed":
                final_uid = candidate_uid if uev.is_final else None
                if isinstance(uev.usage, dict) and uev.usage:
                    record.usage = uev.usage
            elif uev.kind == "turn_failed":
                turn_failed = uev.error or "turn.failed"
            elif uev.kind == "warning":
                msg = uev.error or uev.detail or "warning"
                last_error = msg
                store.add(
                    record.turn_id,
                    "插件",
                    "状态",
                    uev.title or f"{record.agent_display_name} 提示",
                    msg,
                    status="warning",
                    item_key=f"{record.turn_id}:{record.agent}:transient_error" if uev.is_retry else None,
                    meta={"agent": record.agent, "agent_display_name": record.agent_display_name},
                )
                if uev.is_retry:
                    emit_progress(msg)

        try:
            with diag_file:
                dispatch_meta: Dict[str, Any] = {
                    "mode": record.mode,
                    "workspace_name": workspace.name,
                    "thread_id": record.thread_id,
                    "room_id": record.room_id,
                    "target_agent": record.agent,
                    "target_agent_display_name": record.agent_display_name,
                }
                if record.context_until_uid is not None:
                    dispatch_meta["context_until_uid"] = record.context_until_uid
                if record.share_context:
                    dispatch_meta["shared_messages_delivered"] = record.shared_messages_delivered
                store.add(
                    record.turn_id,
                    "Antigravity",
                    "消息",
                    f"交给 {record.agent_display_name} · {record.mode} ({workspace.name})",
                    message,
                    status="running",
                    meta=dispatch_meta,
                )

                watchdog = threading.Timer(record.timeout_seconds, on_timeout)
                watchdog.daemon = True
                watchdog.start()

                if progress_cb is not None:
                    hb_thread = threading.Thread(target=heartbeat, daemon=True)
                    hb_thread.start()

                emit_progress(f"已启动 {record.agent_display_name} ({record.mode})")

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
                    name=f"agent-stdout-{record.room_id}-{record.agent}-{record.turn_id}",
                )
                reader.start()

                while True:
                    if record.cancel_requested or record.timed_out:
                        break
                    ext_reason = self._poll_cancel_signal(record)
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
                    for uev in parser.feed_line(line):
                        handle_event(uev)

                if not record.cancel_requested and not record.timed_out:
                    for uev in parser.finish():
                        handle_event(uev)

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

            # The CLI has exited. Keep the slot until publication finishes, but close cancellation.
            watchdog.cancel()
            with self._lock:
                record.finalizing = True
            base_status_meta = {
                "elapsed_seconds": record.elapsed_seconds(),
                "thread_id": record.thread_id,
                "agent": record.agent,
                "agent_display_name": record.agent_display_name,
            }
            thread_ok = bool(record.thread_id) if adapter.requires_thread_id_for_success else True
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
                    meta=base_status_meta,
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
                    meta=base_status_meta,
                )
            elif returncode == 0 and not turn_failed and thread_ok and final_uid:
                with completion_context(record) if completion_context else nullcontext():
                    published = store.mark_shared([final_uid], extra_meta={"thread_id": record.thread_id})
                    if not published:
                        raise RuntimeError("Final response is no longer available for publication.")
                record.public_message_uid = final_uid
                record.answers = [record.answers[-1]]
                usage_text = json.dumps(record.usage, ensure_ascii=False) if record.usage else ""
                done_meta = dict(base_status_meta)
                done_meta["usage"] = record.usage
                done_meta["changed_files"] = record.changed_files[:20]
                done_meta["public_message_uid"] = final_uid
                if record.context_until_uid:
                    done_meta["context_until_uid"] = record.context_until_uid
                store.add(
                    record.turn_id,
                    "插件",
                    "状态",
                    f"本轮完成 · {record.elapsed_seconds()}s",
                    usage_text,
                    status="completed",
                    meta=done_meta,
                )
                record.status = "completed"
            else:
                record.status = "failed"
                if turn_failed or last_error or stderr_tail:
                    record.error = turn_failed or last_error or stderr_tail
                elif returncode != 0:
                    record.error = f"Process exited with code {returncode} without a completed response."
                elif candidate_uid:
                    record.error = "Received reply text without a completion event from CLI."
                else:
                    record.error = "No completed agent response."
                store.add(
                    record.turn_id,
                    "插件",
                    "状态",
                    "本轮失败",
                    record.error,
                    status="failed",
                    meta=base_status_meta,
                )
        except Exception as exc:
            terminate_process(process)
            record.status = "cancelled" if record.cancel_requested else "failed"
            record.error = str(exc)
            store.add(
                record.turn_id,
                "插件",
                "状态",
                "本轮异常终止",
                record.error,
                status="failed",
                meta={"agent": record.agent, "agent_display_name": record.agent_display_name},
            )
        finally:
            stop_heartbeat.set()
            if watchdog is not None:
                watchdog.cancel()
            try:
                if process.poll() is None or (os.name != "nt" and _pgroup_alive(process.pid)):
                    terminate_process(process, grace_seconds=1.0)
            finally:
                _close_turn_stream(process.stdout, record.turn_id)
                with self._lock:
                    record.finished_at = time.monotonic()
                    record.process = None
                    slot_key = (record.room_id, record.agent)
                    if self._active_turns.get(slot_key) is record:
                        del self._active_turns[slot_key]
                try:
                    self._persist_live_state()
                finally:
                    record.done_event.set()

    def _record_unified_tool(
        self,
        record: TurnRecord,
        store: EventStore,
        workspace: Path,
        uev: UnifiedEvent,
        throttle: Dict[str, float],
        started_at_map: Dict[str, float],
        seen_tools: set,
        emit_progress: Callable[[str], None],
    ) -> None:
        raw_key = uev.item_key or f"{uev.tool_kind or 'tool'}-{record.tool_count}"
        item_key = f"{record.turn_id}:{record.agent}:tool:{raw_key}"

        now = time.monotonic()
        if item_key not in seen_tools:
            seen_tools.add(item_key)
            started_at_map[item_key] = now
            record.tool_count += 1

        if uev.kind == "tool_updated":
            prev = throttle.get(item_key, 0.0)
            if now - prev < 0.5:
                return
            throttle[item_key] = now
        elif uev.kind == "tool_started":
            throttle[item_key] = now

        if uev.changed_files:
            for fpath in uev.changed_files:
                if isinstance(fpath, str) and fpath and fpath not in record.changed_files:
                    record.changed_files.append(fpath)

        meta: Dict[str, Any] = dict(uev.meta)
        meta.setdefault("tool_kind", uev.tool_kind or "mcp_tool_call")
        meta.setdefault("cwd", workspace.name)
        meta["agent"] = record.agent
        meta["agent_display_name"] = record.agent_display_name
        if uev.kind == "tool_completed" and "duration_seconds" not in meta and item_key in started_at_map:
            meta["duration_seconds"] = round(max(0.0, now - started_at_map[item_key]), 1)

        status = uev.status or ("running" if uev.kind != "tool_completed" else "completed")
        title = uev.title or f"{'运行中' if status == 'running' else '完成'} · {meta['tool_kind']}"

        store.add(
            record.turn_id,
            record.agent_display_name,
            "工具",
            title,
            uev.detail,
            status=status,
            item_key=item_key,
            meta=meta,
        )
        if uev.kind in ("tool_started", "tool_completed"):
            emit_progress(title)
