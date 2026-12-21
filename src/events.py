"""Thread-safe, cross-process-safe, bounded event store backed by JSONL.

Key guarantees:
- Cross-process locking (`fcntl.flock` on POSIX, `msvcrt.locking` on Windows)
  shared between the MCP server and `scripts/hook_report.py` so append, clear,
  and compaction never drop or corrupt events.
- User-scoped, symlink-checked fallback directory (`0o700` dir / `0o600` files on POSIX).
- Stable `uid` preserved across disk compaction so external reloads never duplicate events.
- Bounded disk compaction triggered by BOTH server writes AND external hook writes.
- Byte-budgeted forward cursor pagination (`after_rev` + `has_more` + `latest_rev`)
  so neither initial snapshots nor incremental polls ever miss history or exceed 1 MiB.
"""
from __future__ import annotations

from collections import deque
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
import getpass
import json
import logging
import os
from pathlib import Path
import stat
import tempfile
import threading
from typing import Any, Dict, Iterator, List, Optional, Tuple


DEFAULT_MAX_EVENTS = 600
MAX_TITLE_LEN = 300
MAX_DETAIL_LEN = 8000
MAX_META_JSON_LEN = 2400
COMPACT_THRESHOLD_LINES = 1200
COMPACT_THRESHOLD_BYTES = 2 * 1024 * 1024
DEFAULT_PAGE_MAX_BYTES = 300 * 1024


def _ensure_private_dir(path: Path) -> Path:
    """Create directory safely, rejecting symlinks and enforcing owner-only perms on POSIX."""
    if path.is_symlink():
        raise ValueError(f"Refusing symlink data directory: {path}")
    path.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise ValueError(f"Refusing symlink data directory: {path}")
    if os.name != "nt":
        st = path.lstat()
        if not stat.S_ISDIR(st.st_mode):
            raise ValueError(f"Data directory path is not a directory: {path}")
        if hasattr(os, "geteuid") and st.st_uid != os.geteuid():
            raise ValueError(f"Data directory not owned by current user: {path}")
        try:
            os.chmod(str(path), 0o700)
        except OSError:
            pass
    return path


def _safe_user_tag() -> str:
    if hasattr(os, "geteuid"):
        return f"uid-{os.geteuid()}"
    try:
        user = getpass.getuser()
        cleaned = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in user)
        return cleaned or "user"
    except Exception:
        return "user"


def resolve_data_dir(raw_dir: Optional[str]) -> Path:
    """Resolve a private writable data directory, ignoring unexpanded template strings."""
    candidate = (raw_dir or "").strip()
    if candidate and not (candidate.startswith("${") and candidate.endswith("}")):
        return _ensure_private_dir(Path(candidate).expanduser())

    env_dir = (os.environ.get("PLUGIN_DATA") or "").strip()
    if env_dir and not (env_dir.startswith("${") and env_dir.endswith("}")):
        return _ensure_private_dir(Path(env_dir).expanduser())

    if os.name == "nt":
        base = Path(os.environ.get("LOCALAPPDATA") or tempfile.gettempdir())
        return _ensure_private_dir(base / "antigravity-agent-room")

    xdg_state = (os.environ.get("XDG_STATE_HOME") or "").strip()
    if xdg_state:
        try:
            return _ensure_private_dir(Path(xdg_state).expanduser() / "antigravity-agent-room")
        except OSError:
            pass

    home_state = Path.home() / ".local" / "state" / "antigravity-agent-room"
    try:
        return _ensure_private_dir(home_state)
    except OSError:
        fallback = Path(tempfile.gettempdir()) / f"antigravity-agent-room-{_safe_user_tag()}"
        return _ensure_private_dir(fallback)


def open_private_file(path: Path, flags: int, mode: int = 0o600) -> int:
    """Open a regular file safely without following symlinks and with 0o600 perms."""
    if path.is_symlink():
        raise OSError(f"Refusing symlink file: {path}")
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(str(path), flags | nofollow, mode)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(f"Refusing non-regular file: {path}")
        if os.name != "nt" and hasattr(os, "geteuid") and st.st_uid != os.geteuid():
            raise OSError(f"File not owned by current user: {path}")
        if os.name != "nt":
            try:
                os.fchmod(fd, mode)
            except OSError:
                pass
        return fd
    except Exception:
        os.close(fd)
        raise


@contextmanager
def cross_process_lock(lock_path: Path) -> Iterator[None]:
    """Acquire an advisory cross-process exclusive lock on `lock_path`."""
    fd = open_private_file(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        if os.name != "nt":
            import fcntl
            fcntl.flock(fd, fcntl.LOCK_EX)
        else:
            import msvcrt
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_LOCK, 1)
        yield
    finally:
        try:
            if os.name != "nt":
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_UN)
            else:
                import msvcrt
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        except OSError:
            pass
        os.close(fd)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _truncate(value: Any, limit: int) -> str:
    text = "" if value is None else str(value)
    if len(text) <= limit:
        return text
    return text[: limit - 1] + "…"


def _sanitize_meta(meta: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not isinstance(meta, dict) or not meta:
        return None
    cleaned: Dict[str, Any] = {}
    for k, v in list(meta.items())[:16]:
        key = str(k)[:40]
        if isinstance(v, (int, float, bool)) or v is None:
            cleaned[key] = v
        elif isinstance(v, str):
            cleaned[key] = _truncate(v, 1000)
        elif isinstance(v, list):
            cleaned[key] = v[:30]
        elif isinstance(v, dict):
            cleaned[key] = v
    try:
        raw = json.dumps(cleaned, ensure_ascii=False)
    except (TypeError, ValueError):
        return None
    if len(raw) <= MAX_META_JSON_LEN:
        return cleaned
    # Keep essential scalar fields if oversized
    trimmed: Dict[str, Any] = {}
    for key in (
        "tool_kind",
        "summary",
        "cwd",
        "command",
        "exit_code",
        "thread_id",
        "mode",
        "elapsed_seconds",
        "path",
        "agent",
        "agent_display_name",
        "shared",
        "turn_id",
        "room_id",
        "target_agent",
        "target_agent_display_name",
        "context_until_uid",
        "milestone",
    ):
        if key in cleaned:
            val = cleaned[key]
            trimmed[key] = _truncate(val, 400) if isinstance(val, str) else val
    return trimmed or None


def _serialize_disk_record(record: Dict[str, Any]) -> str:
    payload: Dict[str, Any] = {
        "uid": record["uid"],
        "turn": record["turn"],
        "actor": record["actor"],
        "kind": record["kind"],
        "title": record["title"],
        "detail": record["detail"],
        "status": record["status"],
        "item_key": record.get("item_key"),
        "time": record["time"],
        "updated_at": record.get("updated_at", record["time"]),
    }
    if record.get("meta"):
        payload["meta"] = record["meta"]
    return json.dumps(payload, ensure_ascii=False)


class EventStore:
    """Bounded in-memory + JSONL-backed event store with cross-process sync & byte pagination."""

    def __init__(
        self,
        data_dir: Optional[Path] = None,
        maxlen: int = DEFAULT_MAX_EVENTS,
        compact_threshold_lines: int = COMPACT_THRESHOLD_LINES,
        compact_threshold_bytes: int = COMPACT_THRESHOLD_BYTES,
        file_name: str = "events.jsonl",
        lock_name: str = "events.lock",
    ) -> None:
        self.maxlen = max(20, int(maxlen))
        self.compact_threshold_lines = max(self.maxlen + 10, int(compact_threshold_lines))
        self.compact_threshold_bytes = max(32 * 1024, int(compact_threshold_bytes))
        self._lock = threading.Lock()
        self._events: List[Dict[str, Any]] = []
        self._by_key: Dict[str, Dict[str, Any]] = {}
        self._by_uid: Dict[str, Dict[str, Any]] = {}
        self._seen_uids: deque = deque(maxlen=max(3000, self.maxlen * 5))
        self._seen_uid_set = set()
        self._next_id = 0
        self._rev = 0
        self._epoch = 1
        self._file_path: Optional[Path] = None
        self._lock_path: Optional[Path] = None
        self._file_offset = 0
        self._file_inode: Optional[Tuple[int, int]] = None
        self._file_lines = 0

        if data_dir is not None:
            safe_dir = _ensure_private_dir(data_dir)
            self._file_path = safe_dir / file_name
            self._lock_path = safe_dir / lock_name
            with self._lock:
                self._sync_from_disk_locked()

    @property
    def file_path(self) -> Optional[Path]:
        return self._file_path

    def _with_disk_lock(self):
        assert self._lock_path is not None
        return cross_process_lock(self._lock_path)

    def add(
        self,
        turn: str,
        actor: str,
        kind: str,
        title: str,
        detail: str = "",
        *,
        status: str = "",
        item_key: Optional[str] = None,
        meta: Optional[Dict[str, Any]] = None,
        persist: bool = True,
    ) -> Dict[str, Any]:
        """Add a new event or update an existing event matching `item_key`."""
        clean_turn = _truncate((turn or "桌面对话").strip() or "桌面对话", 80)
        clean_actor = _truncate(actor or "插件", 40)
        clean_kind = _truncate(kind or "状态", 20)
        clean_title = _truncate(title or "", MAX_TITLE_LEN)
        clean_detail = _truncate(detail or "", MAX_DETAIL_LEN)
        clean_status = _truncate(status or "", 30)
        clean_meta = _sanitize_meta(meta)

        with self._lock:
            if self._file_path is not None and persist:
                try:
                    with self._with_disk_lock():
                        self._sync_from_disk_locked(already_locked=True)
                        record = self._upsert_locked(
                            turn=clean_turn,
                            actor=clean_actor,
                            kind=clean_kind,
                            title=clean_title,
                            detail=clean_detail,
                            status=clean_status,
                            item_key=item_key,
                            meta=clean_meta,
                            timestamp=_now_iso(),
                            uid=None,
                        )
                        try:
                            self._append_disk_locked(record)
                        except OSError as exc:
                            logging.getLogger(__name__).warning("Failed to append event %s: %s", record["uid"], exc)
                        else:
                            self._compact_if_needed_locked()
                        return dict(record)
                except OSError as exc:
                    logging.getLogger(__name__).warning("Failed to lock event log: %s", exc)

            if self._file_path is not None:
                self._sync_from_disk_locked()
            record = self._upsert_locked(
                turn=clean_turn,
                actor=clean_actor,
                kind=clean_kind,
                title=clean_title,
                detail=clean_detail,
                status=clean_status,
                item_key=item_key,
                meta=clean_meta,
                timestamp=_now_iso(),
                uid=None,
            )
            return dict(record)

    def clear(self) -> int:
        """Clear all stored events and bump epoch."""
        with self._lock:
            if self._file_path is not None:
                with self._with_disk_lock():
                    self._clear_memory_locked()
                    try:
                        fd = open_private_file(self._file_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
                        try:
                            st = os.fstat(fd)
                            self._file_offset = 0
                            self._file_inode = (st.st_dev, st.st_ino)
                            self._file_lines = 0
                        finally:
                            os.close(fd)
                    except OSError:
                        pass
                    return self._rev
            self._clear_memory_locked()
            return self._rev

    def _clear_memory_locked(self) -> None:
        self._events.clear()
        self._by_key.clear()
        self._by_uid.clear()
        self._seen_uids.clear()
        self._seen_uid_set.clear()
        self._epoch += 1
        self._rev += 1

    def snapshot(
        self,
        *,
        after_rev: int = 0,
        epoch: Optional[int] = None,
        max_events: Optional[int] = None,
        max_bytes: Optional[int] = DEFAULT_PAGE_MAX_BYTES,
    ) -> Dict[str, Any]:
        """Return byte-budgeted forward-paginated events snapshot.

        `rev` in the returned payload is the cursor of the last event actually
        included in this page (or `latest_rev` if no new events matched), so the
        caller can advance cleanly across pages without ever skipping history or
        exceeding host message limits.
        """
        with self._lock:
            self._sync_from_disk_locked()
            reset = (epoch is not None and epoch != self._epoch) or after_rev <= 0
            if reset:
                candidates = [dict(ev) for ev in self._events]
            else:
                candidates = [dict(ev) for ev in self._events if ev["rev"] > after_rev]

            candidates.sort(key=lambda ev: ev["rev"])

            selected: List[Dict[str, Any]] = []
            used_bytes = 0
            limit_count = max_events if (max_events is not None and max_events > 0) else None
            limit_bytes = max_bytes if (max_bytes is not None and max_bytes > 0) else None

            for ev in candidates:
                if limit_count is not None and len(selected) >= limit_count:
                    break
                if limit_bytes is not None:
                    ev_bytes = len(json.dumps(ev, ensure_ascii=False).encode("utf-8")) + 2
                    if selected and used_bytes + ev_bytes > limit_bytes:
                        break
                    used_bytes += ev_bytes
                selected.append(ev)

            has_more = len(selected) < len(candidates)
            if has_more and selected:
                page_rev = selected[-1]["rev"]
            else:
                page_rev = self._rev

            return {
                "epoch": self._epoch,
                "rev": page_rev,
                "latest_rev": self._rev,
                "has_more": has_more,
                "total": len(self._events),
                "reset": reset,
                "events": selected,
            }

    def _remember_uid_locked(self, uid: str) -> None:
        if uid in self._seen_uid_set:
            return
        if len(self._seen_uids) == self._seen_uids.maxlen:
            old = self._seen_uids.popleft()
            self._seen_uid_set.discard(old)
        self._seen_uids.append(uid)
        self._seen_uid_set.add(uid)

    def mark_shared(
        self,
        uids: List[str],
        extra_meta: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Mark existing events as publicly shared in publication order."""
        if not uids:
            return []
        updated: List[Dict[str, Any]] = []
        with self._lock, self._with_disk_lock() if self._file_path else nullcontext():
            self._sync_from_disk_locked(already_locked=True)
            for uid in uids:
                existing = self._by_uid.get(uid)
                if existing is None:
                    continue
                meta = dict(existing.get("meta") or {})
                meta.update(extra_meta or {})
                meta["shared"] = True
                clean_meta = _sanitize_meta(meta)
                if clean_meta == existing.get("meta"):
                    updated.append(dict(existing))
                    continue
                # Only expose the reply in memory after the publication record has been written.
                published = dict(existing, meta=clean_meta, updated_at=_now_iso())
                self._append_disk_locked(published)
                record = self._upsert_locked(
                    turn=existing["turn"],
                    actor=existing["actor"],
                    kind=existing["kind"],
                    title=existing["title"],
                    detail=existing["detail"],
                    status=existing["status"],
                    item_key=existing.get("item_key"),
                    meta=clean_meta,
                    timestamp=existing["time"],
                    updated_at=published["updated_at"],
                    uid=uid,
                )
                updated.append(dict(record))
            self._compact_if_needed_locked()
        return updated

    def public_messages(self) -> List[Dict[str, Any]]:
        """Return all publicly shared events in publication order."""
        with self._lock:
            self._sync_from_disk_locked()
            return [dict(ev) for ev in self._events if bool((ev.get("meta") or {}).get("shared"))]

    def _evict_one_locked(self) -> None:
        if not self._events:
            return
        shared_reserve = min(200, self.maxlen // 2)
        evict_idx = 0
        if bool((self._events[0].get("meta") or {}).get("shared")):
            shared_count = sum(1 for ev in self._events if bool((ev.get("meta") or {}).get("shared")))
            if shared_count <= shared_reserve:
                for idx, ev in enumerate(self._events):
                    if not bool((ev.get("meta") or {}).get("shared")):
                        evict_idx = idx
                        break
        evicted = self._events.pop(evict_idx)
        evicted_key = evicted.get("item_key")
        if evicted_key and self._by_key.get(evicted_key) is evicted:
            del self._by_key[evicted_key]
        evicted_uid = evicted.get("uid")
        if evicted_uid and self._by_uid.get(evicted_uid) is evicted:
            del self._by_uid[evicted_uid]

    def _upsert_locked(
        self,
        *,
        turn: str,
        actor: str,
        kind: str,
        title: str,
        detail: str,
        status: str,
        item_key: Optional[str],
        meta: Optional[Dict[str, Any]],
        timestamp: str,
        uid: Optional[str],
        updated_at: Optional[str] = None,
    ) -> Dict[str, Any]:
        # Match by item_key first (live updates), then by uid (idempotent reload / shared publication)
        existing = self._by_key.get(item_key) if item_key else None
        if existing is None and uid:
            existing = self._by_uid.get(uid)
            if (
                existing is not None
                and existing["title"] == title
                and existing["detail"] == detail
                and existing["status"] == status
                and existing["turn"] == turn
                and (meta is None or (existing.get("meta") or None) == meta)
            ):
                # Identical uid already in memory with no content or meta change -> skip duplicate
                return existing

        if existing is not None:
            if (
                uid
                and existing.get("uid") == uid
                and existing["title"] == title
                and existing["detail"] == detail
                and existing["status"] == status
                and existing["turn"] == turn
                and (meta is None or (existing.get("meta") or None) == meta)
            ):
                return existing
            was_shared = bool((existing.get("meta") or {}).get("shared"))
            self._rev += 1
            existing["turn"] = turn
            existing["actor"] = actor
            existing["kind"] = kind
            existing["title"] = title
            existing["detail"] = detail
            existing["status"] = status
            if meta is not None:
                existing["meta"] = meta
            now_shared = bool((existing.get("meta") or {}).get("shared"))
            existing["updated_at"] = updated_at or timestamp
            existing["rev"] = self._rev
            if uid and uid != existing["uid"]:
                self._remember_uid_locked(uid)
            if not was_shared and now_shared:
                try:
                    self._events.remove(existing)
                except ValueError:
                    pass
                self._events.append(existing)
            return existing

        record_uid = uid or os.urandom(10).hex()
        if uid and uid in self._seen_uid_set:
            # Previously seen & evicted uid during an external reload -> ignore duplicate
            return {
                "id": 0,
                "rev": self._rev,
                "uid": record_uid,
                "turn": turn,
                "actor": actor,
                "kind": kind,
                "title": title,
                "detail": detail,
                "status": status,
                "time": timestamp,
                "updated_at": updated_at or timestamp,
            }

        self._remember_uid_locked(record_uid)
        self._rev += 1
        self._next_id += 1
        record: Dict[str, Any] = {
            "id": self._next_id,
            "rev": self._rev,
            "uid": record_uid,
            "turn": turn,
            "actor": actor,
            "kind": kind,
            "title": title,
            "detail": detail,
            "status": status,
            "time": timestamp,
            "updated_at": updated_at or timestamp,
        }
        if item_key:
            record["item_key"] = item_key
        if meta:
            record["meta"] = meta

        if len(self._events) >= self.maxlen:
            self._evict_one_locked()

        self._events.append(record)
        self._by_uid[record_uid] = record
        if item_key:
            self._by_key[item_key] = record
        return record

    def _append_disk_locked(self, record: Dict[str, Any]) -> None:
        """Append one record while holding the cross-process lock."""
        if self._file_path is None:
            return
        encoded = (_serialize_disk_record(record) + "\n").encode("utf-8")
        fd = open_private_file(self._file_path, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
        with os.fdopen(fd, "ab") as fh:
            fh.write(encoded)
            fh.flush()
            st = os.fstat(fh.fileno())
            self._file_offset = st.st_size
            self._file_inode = (st.st_dev, st.st_ino)
        self._file_lines += 1

    def _compact_if_needed_locked(self) -> None:
        if self._file_lines >= self.compact_threshold_lines or self._file_offset >= self.compact_threshold_bytes:
            self._compact_disk_locked()

    def _compact_disk_locked(self) -> None:
        """Atomically compact events.jsonl while holding the cross-process lock."""
        if self._file_path is None:
            return
        tmp_path = self._file_path.with_name(f".{self._file_path.name}.{os.getpid()}.tmp")
        try:
            fd = open_private_file(tmp_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
            fh = None
            try:
                fh = os.fdopen(fd, "w", encoding="utf-8")
            except Exception:
                os.close(fd)
                raise
            with fh:
                for ev in self._events:
                    fh.write(_serialize_disk_record(ev) + "\n")
                fh.flush()
            os.replace(str(tmp_path), str(self._file_path))
            st = self._file_path.lstat()
            self._file_offset = st.st_size
            self._file_inode = (st.st_dev, st.st_ino)
            self._file_lines = len(self._events)
        except OSError:
            try:
                if tmp_path.exists() or tmp_path.is_symlink():
                    tmp_path.unlink()
            except OSError:
                pass

    def _sync_from_disk_locked(self, *, already_locked: bool = False) -> None:
        """Tail new JSONL lines written by external processes (e.g., hooks or another server)."""
        if self._file_path is None:
            return

        if not already_locked:
            # Fast unlocked stat check before grabbing flock on quiet polls
            try:
                st = self._file_path.lstat()
                if stat.S_ISLNK(st.st_mode):
                    return
                if (
                    self._file_inode == (st.st_dev, st.st_ino)
                    and st.st_size == self._file_offset
                ):
                    return
            except OSError:
                return
            with self._with_disk_lock():
                self._sync_from_disk_locked(already_locked=True)
            return

        if not self._file_path.exists():
            return
        try:
            st = self._file_path.lstat()
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
                return
        except OSError:
            return

        inode = (st.st_dev, st.st_ino)
        # External clear (truncated to 0 bytes on same or new inode)
        if st.st_size == 0 and (self._file_offset > 0 or self._events):
            self._clear_memory_locked()
            self._file_offset = 0
            self._file_inode = inode
            self._file_lines = 0
            return

        inode_changed = self._file_inode is not None and self._file_inode != inode
        shrunk = st.st_size < self._file_offset
        if self._file_inode is None or inode_changed or shrunk:
            self._file_offset = 0
            self._file_inode = inode
            self._file_lines = 0

        if st.st_size == self._file_offset:
            return

        try:
            fd = open_private_file(self._file_path, os.O_RDONLY, 0o600)
            with os.fdopen(fd, "rb") as fh:
                fh.seek(self._file_offset)
                # A compacted file can still exceed 4 MiB. Its oldest rows may be protected public messages.
                for raw_line in fh:
                    if not raw_line.endswith(b"\n"):
                        break
                    self._file_offset += len(raw_line)
                    line = raw_line.decode("utf-8", "replace").strip()
                    if not line:
                        continue
                    self._file_lines += 1
                    try:
                        data = json.loads(line)
                    except ValueError:
                        continue
                    if not isinstance(data, dict):
                        continue
                    uid = data.get("uid") if isinstance(data.get("uid"), str) and data.get("uid") else None
                    item_key = data.get("item_key") if isinstance(data.get("item_key"), str) and data.get("item_key") else None
                    if uid and uid in self._seen_uid_set and not item_key and uid not in self._by_uid:
                        continue
                    self._upsert_locked(
                        turn=_truncate((data.get("turn") or "桌面对话").strip() or "桌面对话", 80),
                        actor=_truncate(data.get("actor") or "插件", 40),
                        kind=_truncate(data.get("kind") or "状态", 20),
                        title=_truncate(data.get("title") or "", MAX_TITLE_LEN),
                        detail=_truncate(data.get("detail") or "", MAX_DETAIL_LEN),
                        status=_truncate(data.get("status") or "", 30),
                        item_key=item_key,
                        meta=_sanitize_meta(data.get("meta")),
                        timestamp=str(data.get("time") or _now_iso()),
                        updated_at=str(data.get("updated_at") or data.get("time") or _now_iso()),
                        uid=uid,
                    )
        except OSError:
            return

        # Compact even when only external hooks have been writing
        self._compact_if_needed_locked()
