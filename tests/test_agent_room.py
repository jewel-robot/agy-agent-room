"""Comprehensive automated tests for the Agent Room Antigravity plugin."""
from __future__ import annotations

import http.client
import io
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import urlparse
from urllib.request import ProxyHandler, Request, build_opener

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src import agent_runner
from src.agent_runner import TurnManager, build_child_env
from src.events import EventStore, resolve_data_dir
from src.providers import AgentRegistry
from src.rooms import (
    HOOK_CALL_ID, RoomManager, hash_tool_call, lookup_active_room_for_conversation,
    record_pending_call, write_session_context,
)
from src.server import APP_MIME_TYPE, APP_RESOURCE_URI, McpServer


MOCK_CODEX_SCRIPT = r"""#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import time

mode = os.environ.get("MOCK_CODEX_MODE", "success")
thread_id = os.environ.get("MOCK_CODEX_THREAD", "11111111-2222-3333-4444-555555555555")
marker = os.environ.get("MOCK_CODEX_MARKER")
if marker:
    with open(marker, "w", encoding="utf-8") as fh:
        fh.write("started\n")
prompt = sys.stdin.read()

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

emit({"type": "thread.started", "thread_id": thread_id})

if mode == "success":
    emit({"type": "item.started", "item": {"id": "cmd1", "type": "command_execution", "command": "pytest"}})
    emit({"type": "item.updated", "item": {"id": "cmd1", "type": "command_execution", "command": "pytest", "aggregated_output": "running..."}})
    emit({"type": "item.completed", "item": {"id": "cmd1", "type": "command_execution", "command": "pytest", "exit_code": 0, "aggregated_output": "1 passed"}})
    emit({"type": "item.completed", "item": None})
    emit({"type": "item.completed", "item": {"id": "msg1", "type": "agent_message", "text": "Mock reply for: " + prompt.splitlines()[-1]}})
    emit({"type": "turn.completed", "usage": {"input_tokens": 100, "output_tokens": 42}})
    sys.exit(0)

if mode == "transient_error":
    emit({"type": "error", "message": "Reconnecting... 1/5 (stream disconnected before completion)"})
    emit({"type": "item.completed", "item": {"id": "msg1", "type": "agent_message", "text": "Recovered cleanly!"}})
    emit({"type": "turn.completed"})
    sys.exit(0)

if mode == "turn_failed_with_changes":
    emit({"type": "item.completed", "item": {"id": "fc1", "type": "file_change", "changes": [{"path": "app.py", "kind": "update"}]}})
    emit({"type": "turn.failed", "error": {"message": "Upstream model error"}})
    sys.exit(1)

if mode == "slow":
    emit({"type": "item.started", "item": {"id": "cmd1", "type": "command_execution", "command": "sleep 30"}})
    for i in range(60):
        time.sleep(0.15)
        if i in (2, 4):
            emit({"type": "item.started", "item": {"id": f"c{i}", "type": "command_execution", "command": f"echo step {i}"}})
            emit({"type": "item.completed", "item": {"id": f"c{i}", "type": "command_execution", "command": f"echo step {i}", "exit_code": 0}})
    emit({"type": "item.completed", "item": {"id": "msg1", "type": "agent_message", "text": "finished slow"}})
    emit({"type": "turn.completed"})
    sys.exit(0)

if mode == "stubborn_grandchild":
    pid_file = os.environ.get("MOCK_GRANDCHILD_PID_FILE", "")
    # Spawn a descendant that ignores SIGTERM and inherits stdout!
    child_code = (
        "import os, signal, time; "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        f"open({pid_file!r}, 'w').write(str(os.getpid())) if {pid_file!r} else None; "
        "time.sleep(60)"
    )
    subprocess.Popen([sys.executable, "-c", child_code], stdout=sys.stdout)
    emit({"type": "item.started", "item": {"id": "cmd1", "type": "command_execution", "command": "spawn stubborn"}})
    # Main codex process exits immediately while stubborn grandchild still holds stdout!
    time.sleep(0.2)
    sys.exit(0)

sys.stderr.write("Unknown mock mode\n")
sys.exit(2)
"""


def make_mock_codex(tmpdir: Path) -> Path:
    script = tmpdir / "mock_codex"
    script.write_text(MOCK_CODEX_SCRIPT, encoding="utf-8")
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return script


class PluginBundleTests(unittest.TestCase):
    def test_plugin_manifest_and_structure(self) -> None:
        manifest_path = ROOT / "plugin.json"
        self.assertTrue(manifest_path.is_file())
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

        allowed_fields = {
            "name",
            "displayName",
            "version",
            "description",
            "logo",
            "suggestedPrompts",
            "author",
            "homepage",
            "repository",
            "disabled",
        }
        self.assertTrue(set(manifest.keys()).issubset(allowed_fields))
        self.assertEqual(manifest["name"], "agent-room")
        self.assertEqual(len(manifest["suggestedPrompts"]), 3)
        self.assertTrue((ROOT / manifest["logo"]).is_file())

        mcp_cfg = json.loads((ROOT / "mcp_config.json").read_text(encoding="utf-8"))
        self.assertIn("agent-room", mcp_cfg["mcpServers"])
        args = mcp_cfg["mcpServers"]["agent-room"]["args"]
        self.assertIn("${PLUGIN_ROOT}/server.py", args)
        self.assertIn("${PLUGIN_DATA}", args)

        hooks_cfg = json.loads((ROOT / "hooks.json").read_text(encoding="utf-8"))
        self.assertIn("agent-room-activity", hooks_cfg)
        self.assertIn("PreInvocation", hooks_cfg["agent-room-activity"])
        self.assertIn("PreToolUse", hooks_cfg["agent-room-activity"])
        self.assertIn("PostToolUse", hooks_cfg["agent-room-activity"])
        self.assertTrue((ROOT / "scripts" / "hook_context.py").is_file())
        self.assertTrue((ROOT / "scripts" / "hook_pretool.py").is_file())
        self.assertTrue((ROOT / "scripts" / "hook_report.py").is_file())
        self.assertTrue((ROOT / "scripts" / "panel_api.py").is_file())

        sidecar_cfg = json.loads((ROOT / "sidecars" / "agent_panel" / "sidecar.json").read_text(encoding="utf-8"))
        self.assertTrue(sidecar_cfg["has_web_ui"])
        views = sidecar_cfg["ui_config"]["views"]
        self.assertEqual(len(views), 1)
        self.assertEqual(views[0]["entrypoint"], "SIDECAR_UI_ENTRYPOINT_AUX_PANE")
        self.assertTrue((ROOT / "sidecars" / "agent_panel" / "main.mjs").is_file())
        self.assertTrue((ROOT / "sidecars" / "agent_panel" / "store.mjs").is_file())

        skill_text = (ROOT / "skills" / "agent-collab" / "SKILL.md").read_text(encoding="utf-8")
        self.assertTrue(skill_text.startswith("---\n"))
        self.assertIn("name: agent-collab", skill_text)

        rules_text = (ROOT / "rules" / "AGENTS.md").read_text(encoding="utf-8")
        self.assertFalse(rules_text.lstrip().startswith("---"))


class EventStoreTests(unittest.TestCase):
    def test_upsert_incremental_clear_and_external_tail(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "data"
            store = EventStore(data_dir=data_dir, maxlen=100)

            e1 = store.add("轮次 1", "Codex", "工具", "运行中 · pytest", "line 1", status="running", item_key="t1:cmd1")
            e2 = store.add("轮次 1", "Codex", "工具", "完成 · pytest", "1 passed", status="completed", item_key="t1:cmd1")
            self.assertEqual(e1["id"], e2["id"])
            self.assertGreater(e2["rev"], e1["rev"])

            snap_all = store.snapshot(after_rev=0)
            self.assertEqual(snap_all["total"], 1)
            self.assertEqual(len(snap_all["events"]), 1)
            self.assertEqual(snap_all["events"][0]["title"], "完成 · pytest")

            hook_line = json.dumps(
                {
                    "uid": "ext-hook-001",
                    "turn": "对话 abcd",
                    "actor": "Antigravity",
                    "kind": "工具",
                    "title": "自动捕获 · 完成 · read_file",
                    "detail": "{}",
                    "status": "completed",
                    "time": "2026-12-09T00:00:00+00:00",
                }
            )
            with (data_dir / "events.jsonl").open("a", encoding="utf-8") as fh:
                fh.write(hook_line + "\n")

            snap_inc = store.snapshot(after_rev=snap_all["rev"], epoch=snap_all["epoch"])
            self.assertFalse(snap_inc["reset"])
            self.assertEqual(snap_inc["total"], 2)
            self.assertEqual(len(snap_inc["events"]), 1)
            self.assertEqual(snap_inc["events"][0]["actor"], "Antigravity")

            store2 = EventStore(data_dir=data_dir, maxlen=100)
            self.assertEqual(store2.snapshot(after_rev=0)["total"], 2)

            old_epoch = snap_inc["epoch"]
            store.clear()
            snap_after_clear = store.snapshot(after_rev=snap_inc["rev"], epoch=old_epoch)
            self.assertTrue(snap_after_clear["reset"])
            self.assertEqual(snap_after_clear["total"], 0)

    def test_compaction_preserves_uid_and_dedups_across_instances(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "data"
            store_a = EventStore(data_dir=data_dir, maxlen=20, compact_threshold_lines=30)
            store_b = EventStore(data_dir=data_dir, maxlen=20, compact_threshold_lines=30)

            for i in range(10):
                store_a.add("轮次 1", "Codex", "消息", f"msg-{i}", f"body-{i}")
            # store_b syncs first 10
            self.assertEqual(store_b.snapshot(after_rev=0)["total"], 10)

            # Force store_a to compact (inode changes)
            for i in range(10, 35):
                store_a.add("轮次 1", "Codex", "消息", f"msg-{i}", f"body-{i}")

            # store_b reloads compacted file without duplicating retained records
            snap_b = store_b.snapshot(after_rev=0)
            titles = [e["title"] for e in snap_b["events"]]
            self.assertEqual(len(titles), len(set(titles)))
            self.assertEqual(snap_b["total"], 20)

    def test_hook_only_writes_trigger_compaction(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "data"
            store = EventStore(data_dir=data_dir, maxlen=20, compact_threshold_lines=35)
            events_file = data_dir / "events.jsonl"
            with events_file.open("a", encoding="utf-8") as fh:
                for i in range(50):
                    fh.write(
                        json.dumps(
                            {
                                "uid": f"h-{i}",
                                "turn": "对话 1",
                                "actor": "Antigravity",
                                "kind": "工具",
                                "title": f"t-{i}",
                                "detail": "d",
                                "status": "completed",
                                "time": "2026-12-09T00:00:00+00:00",
                            }
                        )
                        + "\n"
                    )
            snap = store.snapshot(after_rev=0)
            self.assertEqual(snap["total"], 20)
            # Disk file must have been compacted down to <= 20 lines
            disk_lines = [l for l in events_file.read_text(encoding="utf-8").splitlines() if l.strip()]
            self.assertLessEqual(len(disk_lines), 20)

    def test_private_dir_rejects_symlink_and_enforces_perms(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "real"
            target.mkdir()
            link = Path(tmp) / "link"
            link.symlink_to(target)
            with self.assertRaises(ValueError):
                resolve_data_dir(str(link))

            private_dir = resolve_data_dir(str(Path(tmp) / "priv"))
            if os.name != "nt":
                mode = stat.S_IMODE(private_dir.lstat().st_mode)
                self.assertEqual(mode, 0o700)

    def test_byte_budgeted_pagination_backfills_all_events_under_1mib(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = EventStore(data_dir=Path(tmp) / "data", maxlen=600)
            payload_text = "中" * 2000  # ~6000 UTF-8 bytes per event
            for i in range(90):
                store.add("轮次 1", "Codex", "消息", f"msg-{i}", payload_text)

            collected = []
            cursor = 0
            epoch = None
            pages = 0
            while True:
                snap = store.snapshot(after_rev=cursor, epoch=epoch, max_bytes=180 * 1024)
                encoded_len = len(json.dumps(snap, ensure_ascii=False).encode("utf-8"))
                self.assertLess(encoded_len, 250 * 1024)
                collected.extend(snap["events"])
                cursor = snap["rev"]
                epoch = snap["epoch"]
                pages += 1
                if not snap["has_more"]:
                    break
                self.assertLess(pages, 20)

            self.assertGreater(pages, 1)
            self.assertEqual(len(collected), 90)
            self.assertEqual([e["title"] for e in collected], [f"msg-{i}" for i in range(90)])

    def test_unexpanded_template_dir_falls_back(self) -> None:
        resolved = resolve_data_dir("${PLUGIN_DATA}")
        self.assertNotIn("${PLUGIN_DATA}", str(resolved))
        self.assertTrue(resolved.is_dir())


class AgentRunnerTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmpdir = Path(self._tmp.name)
        self.workspace = self.tmpdir / "repo"
        self.workspace.mkdir()
        self.mock_codex = make_mock_codex(self.tmpdir)
        self.events = EventStore(data_dir=self.tmpdir / "data")

    def tearDown(self) -> None:
        for k in ("MOCK_CODEX_MODE", "MOCK_CODEX_MARKER", "MOCK_GRANDCHILD_PID_FILE"):
            os.environ.pop(k, None)
        self._tmp.cleanup()

    def test_success_turn_and_tool_upsert(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "success"
        turns = TurnManager(self.events, default_workspace=self.workspace, codex_path=str(self.mock_codex))
        progress_msgs = []
        rec = turns.start_turn(
            {"message": "hello codex", "mode": "review"},
            progress_cb=lambda step, msg: progress_msgs.append((step, msg)),
        )
        self.assertTrue(rec.done_event.wait(timeout=10))
        self.assertEqual(rec.status, "completed")
        self.assertEqual(rec.thread_id, "11111111-2222-3333-4444-555555555555")
        self.assertIn("Mock reply for: hello codex", rec.answers[0])
        self.assertEqual(rec.tool_count, 1)
        self.assertTrue(len(progress_msgs) >= 2)

        tool_events = [e for e in self.events.snapshot(after_rev=0)["events"] if e["kind"] == "工具"]
        self.assertEqual(len(tool_events), 1)
        self.assertIn("完成 · command_execution", tool_events[0]["title"])
        self.assertEqual(tool_events[0]["meta"]["command"], "pytest")

    def test_pipe_close_error_does_not_interrupt_turn_cleanup(self) -> None:
        turns = TurnManager(self.events, default_workspace=self.workspace, codex_path=str(self.mock_codex))
        real_popen = subprocess.Popen
        launched = []

        def launch(*args, **kwargs):
            process = real_popen(*args, **kwargs)
            close = process.stdout.close

            def close_with_error():
                close()
                raise OSError("pipe close error")

            process.stdout.close = close_with_error
            launched.append((turns.get_turn(), kwargs["stderr"]))
            return process

        def fail_registration(agent):
            raise RuntimeError("room commit failed")

        with patch.object(agent_runner.subprocess, "Popen", side_effect=launch):
            with self.assertLogs("src.agent_runner", level="WARNING") as warnings:
                with self.assertRaisesRegex(RuntimeError, "room commit failed"):
                    turns.start_turn({"message": "startup"}, on_process_started=fail_registration)
                failed, diag = launched[0]
                self.assertTrue(diag.closed)
                self.assertTrue(failed.done_event.is_set())
                self.assertEqual(failed.error, "room commit failed")
                self.assertIsNone(turns.get_turn(turn_id=failed.turn_id))
                self.assertEqual(turns.recent_turns(), [])
                self.assertFalse(turns.is_room_running("default"))

                completed = turns.start_turn({"message": "normal"})
                self.assertTrue(completed.done_event.wait(5))
                self.assertEqual(completed.status, "completed")
                self.assertIsNone(completed.process)
                self.assertFalse(turns.is_room_running("default"))
            self.assertEqual(sum("pipe close error" in line for line in warnings.output), 2)

    def test_cancel_while_spawning_uses_short_grace_period(self) -> None:
        turns = TurnManager(self.events, default_workspace=self.workspace, codex_path=str(self.mock_codex))
        real_popen = subprocess.Popen
        cancel = threading.Event()

        def launch(*args, **kwargs):
            process = real_popen(*args, **kwargs)
            cancel.set()
            return process

        with patch.object(agent_runner.subprocess, "Popen", side_effect=launch), patch.object(
            agent_runner, "terminate_process", wraps=agent_runner.terminate_process
        ) as stop:
            with self.assertRaises(agent_runner.TurnCancelledError):
                turns.start_turn({"message": "cancel"}, is_cancelled_cb=cancel.is_set)
            self.assertEqual(stop.call_args.kwargs["grace_seconds"], 0.3)
            self.assertIsNotNone(stop.call_args.args[0].poll())
        self.assertEqual(turns.active_summaries(), [])

    def test_transient_reconnect_error_does_not_fail_turn(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "transient_error"
        turns = TurnManager(self.events, default_workspace=self.workspace, codex_path=str(self.mock_codex))
        rec = turns.start_turn({"message": "please review"})
        self.assertTrue(rec.done_event.wait(timeout=10))
        self.assertEqual(rec.status, "completed")
        self.assertEqual(rec.answers, ["Recovered cleanly!"])

    def test_turn_failed_reports_changed_files(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "turn_failed_with_changes"
        turns = TurnManager(self.events, default_workspace=self.workspace, codex_path=str(self.mock_codex), allow_edits=True)
        rec = turns.start_turn({"message": "edit app.py", "mode": "work"})
        self.assertTrue(rec.done_event.wait(timeout=10))
        self.assertEqual(rec.status, "failed")
        self.assertEqual(rec.changed_files, ["app.py"])
        text = rec.format_result_text()
        self.assertIn("Upstream model error", text)
        self.assertIn("app.py", text)

    def test_cancel_slow_turn_and_release_lock(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "slow"
        turns = TurnManager(self.events, default_workspace=self.workspace, codex_path=str(self.mock_codex))
        rec = turns.start_turn({"message": "long work"})
        time.sleep(0.3)
        self.assertEqual(rec.status, "running")

        with self.assertRaises(RuntimeError):
            turns.start_turn({"message": "concurrent call"})

        cancelled = turns.cancel()
        self.assertIsNotNone(cancelled)
        self.assertTrue(rec.done_event.wait(timeout=5))
        self.assertEqual(rec.status, "cancelled")

        os.environ["MOCK_CODEX_MODE"] = "success"
        rec2 = turns.start_turn({"message": "after cancel"})
        self.assertTrue(rec2.done_event.wait(timeout=10))
        self.assertEqual(rec2.status, "completed")

    @unittest.skipIf(os.name == "nt", "POSIX process group SIGTERM-ignoring grandchild test")
    def test_cancel_kills_sigterm_ignoring_grandchild_holding_stdout(self) -> None:
        pid_file = self.tmpdir / "grandchild.pid"
        os.environ["MOCK_CODEX_MODE"] = "stubborn_grandchild"
        os.environ["MOCK_GRANDCHILD_PID_FILE"] = str(pid_file)
        turns = TurnManager(self.events, default_workspace=self.workspace, codex_path=str(self.mock_codex))
        rec = turns.start_turn({"message": "spawn stubborn"})
        # Wait for grandchild to write its PID and main process to exit
        deadline = time.monotonic() + 5.0
        while not pid_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertTrue(pid_file.exists())
        grandchild_pid = int(pid_file.read_text().strip())
        time.sleep(0.3)  # main mock_codex has exited, grandchild still holds stdout!

        turns.cancel()
        self.assertTrue(rec.done_event.wait(timeout=6), "Turn hung on stubborn grandchild stdout!")
        self.assertEqual(rec.status, "cancelled")
        # Grandchild must be dead (either reaped or zombie waiting on container PID 1)
        still_live = True
        try:
            os.kill(grandchild_pid, 0)
            stat_path = Path(f"/proc/{grandchild_pid}/stat")
            if stat_path.exists():
                txt = stat_path.read_text(encoding="ascii", errors="ignore")
                rp = txt.rfind(")")
                if rp != -1 and txt[rp + 2 :].split()[0] == "Z":
                    still_live = False
        except ProcessLookupError:
            still_live = False
        self.assertFalse(still_live, f"Stubborn grandchild {grandchild_pid} is still alive!")

    def test_timeout_watchdog_terminates_turn(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "slow"
        orig_min = agent_runner.MIN_TIMEOUT_SECONDS
        agent_runner.MIN_TIMEOUT_SECONDS = 1
        try:
            turns = TurnManager(self.events, default_workspace=self.workspace, codex_path=str(self.mock_codex), default_timeout=1)
            rec = turns.start_turn({"message": "timeout me", "timeout_seconds": 1})
            self.assertTrue(rec.done_event.wait(timeout=6))
            self.assertEqual(rec.status, "timed_out")
            self.assertIsNone(turns.active_summary())
        finally:
            agent_runner.MIN_TIMEOUT_SECONDS = orig_min

    @unittest.skipIf(os.name == "nt", "POSIX shebang PATH resolution test")
    def test_nvm_script_runs_with_stripped_gui_path(self) -> None:
        bin_dir = self.tmpdir / "nvm_bin"
        bin_dir.mkdir()
        fake_runtime = bin_dir / "fake_codex_runtime"
        fake_runtime.write_text(f"#!/bin/sh\nexec {sys.executable} \"$@\"\n", encoding="utf-8")
        fake_runtime.chmod(0o755)

        wrapper = bin_dir / "codex"
        wrapper.write_text("#!/usr/bin/env fake_codex_runtime\n" + "\n".join(MOCK_CODEX_SCRIPT.splitlines()[1:]), encoding="utf-8")
        wrapper.chmod(0o755)

        env = build_child_env(str(wrapper))
        self.assertEqual(env["PATH"].split(os.pathsep)[0], str(bin_dir))

        os.environ["MOCK_CODEX_MODE"] = "success"
        turns = TurnManager(self.events, default_workspace=self.workspace, codex_path=str(wrapper))
        rec = turns.start_turn({"message": "nvm path test"})
        self.assertTrue(rec.done_event.wait(timeout=10))
        self.assertEqual(rec.status, "completed")
        self.assertIn("Mock reply for: nvm path test", rec.answers[0])

    def test_allowed_roots_security_boundary(self) -> None:
        outside = self.tmpdir / "outside"
        outside.mkdir()
        turns = TurnManager(
            self.events,
            allowed_roots=[self.workspace],
            codex_path=str(self.mock_codex),
        )
        with self.assertRaises(ValueError) as ctx:
            turns.start_turn({"message": "hi", "workspace": str(outside)})
        self.assertIn("outside allowed roots", str(ctx.exception))

    def test_tiered_concurrency_parallel_reviews_and_work_exclusion(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "slow"
        ws2 = self.tmpdir / "repo2"
        ws2.mkdir()
        store1 = EventStore(data_dir=self.tmpdir / "r1")
        store2 = EventStore(data_dir=self.tmpdir / "r2")
        store3 = EventStore(data_dir=self.tmpdir / "r3")
        turns = TurnManager(
            default_workspace=self.workspace,
            codex_path=str(self.mock_codex),
            allow_edits=True,
            max_concurrent=3,
        )
        try:
            # Two `review` turns in DIFFERENT rooms on the SAME workspace run concurrently!
            r1 = turns.start_turn({"message": "sec review", "mode": "review"}, room_id="rm-1", event_store=store1)
            r2 = turns.start_turn({"message": "perf review", "mode": "review"}, room_id="rm-2", event_store=store2)
            time.sleep(0.25)
            self.assertEqual(r1.status, "running")
            self.assertEqual(r2.status, "running")
            self.assertEqual(len(turns.active_summaries()), 2)

            # Same room_id must still reject concurrent run
            with self.assertRaises(RuntimeError):
                turns.start_turn({"message": "dup room", "mode": "review"}, room_id="rm-1", event_store=store1)

            # Cancel one, then test mode='work' mutual exclusion on same workspace vs different workspace
            turns.cancel(room_id="rm-1")
            turns.cancel(room_id="rm-2")
            self.assertTrue(r1.done_event.wait(timeout=5))
            self.assertTrue(r2.done_event.wait(timeout=5))

            w1 = turns.start_turn(
                {"message": "edit repo1", "mode": "work", "workspace": str(self.workspace)},
                room_id="rm-w1",
                event_store=store1,
            )
            time.sleep(0.2)
            # Second `work` turn on SAME workspace MUST be blocked
            with self.assertRaises(RuntimeError) as ctx:
                turns.start_turn(
                    {"message": "conflict edit repo1", "mode": "work", "workspace": str(self.workspace)},
                    room_id="rm-w2",
                    event_store=store2,
                )
            self.assertIn("Parallel `work` edits", str(ctx.exception))

            # Second `work` turn on DIFFERENT workspace IS allowed concurrently!
            w3 = turns.start_turn(
                {"message": "edit repo2", "mode": "work", "workspace": str(ws2)},
                room_id="rm-w3",
                event_store=store3,
            )
            time.sleep(0.2)
            self.assertEqual(w1.status, "running")
            self.assertEqual(w3.status, "running")

            # Cancelling without room_id when multiple turns run must refuse ambiguously
            with self.assertRaises(ValueError):
                turns.cancel()
        finally:
            turns.shutdown()


class MultiRoomIsolationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmpdir = Path(self._tmp.name)
        self.ws_a = self.tmpdir / "repo_a"
        self.ws_b = self.tmpdir / "repo_b"
        self.ws_a.mkdir()
        self.ws_b.mkdir()
        self.mock_codex = make_mock_codex(self.tmpdir)
        self.data_dir = self.tmpdir / "plugin_data"
        self.rooms = RoomManager(data_dir=self.data_dir)
        self.turns = TurnManager(
            codex_path=str(self.mock_codex),
            allow_edits=True,
            max_concurrent=3,
        )
        self.out_buf = io.BytesIO()
        self.server = McpServer(
            rooms=self.rooms,
            turns=self.turns,
            panel_html_path=ROOT / "ui" / "panel.html",
            stdin=io.BytesIO(),
            stdout=self.out_buf,
        )

    def tearDown(self) -> None:
        self.server.shutdown()
        os.environ.pop("MOCK_CODEX_MODE", None)
        self._tmp.cleanup()

    def _wait_reply(self, req_id: int, timeout: float = 10.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.server._write_lock:
                raw = self.out_buf.getvalue()
            for line in raw.decode("utf-8").splitlines():
                if not line.strip():
                    continue
                msg = json.loads(line)
                if msg.get("id") == req_id:
                    return msg
            time.sleep(0.05)
        self.fail(f"Timed out waiting for reply id={req_id}")

    def test_session_isolation_default_reuse_and_multi_room_in_one_session(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "success"

        # 1. Conversation A runs two turns -> defaults to reusing the SAME single room
        write_session_context(self.data_dir, conversation_id="conv-aaaa-1111", workspace_paths=[str(self.ws_a)])
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": {"message": "turn 1 in A", "workspace": str(self.ws_a)}},
        })
        r1 = self._wait_reply(1)["result"]["structuredContent"]
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": {"message": "turn 2 in A", "workspace": str(self.ws_a)}},
        })
        r2 = self._wait_reply(2)["result"]["structuredContent"]
        self.assertEqual(r1["room_id"], r2["room_id"])

        # 2. Conversation A explicitly opens a SECOND room via new_room=True
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {
                "name": "agent_turn",
                "arguments": {"message": "perf audit", "workspace": str(self.ws_a), "new_room": True, "room_title": "性能审查"},
            },
        })
        r3 = self._wait_reply(3)["result"]["structuredContent"]
        self.assertNotEqual(r3["room_id"], r1["room_id"])
        self.assertEqual(r3["room_title"], "性能审查")

        # 3. Conversation B opens panel -> sees ZERO rooms from Conversation A!
        write_session_context(self.data_dir, conversation_id="conv-bbbb-2222", workspace_paths=[str(self.ws_b)])
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": {"name": "agent_panel", "arguments": {}},
        })
        panel_b = self._wait_reply(4)["result"]["structuredContent"]
        self.assertIsNone(panel_b["room_id"])
        self.assertEqual(panel_b["rooms"], [])
        self.assertEqual(panel_b["events"], [])

        # 4. Global scope='all' sees both of Conversation A's rooms!
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 5, "method": "tools/call",
            "params": {"name": "agent_rooms", "arguments": {"scope": "all"}},
        })
        all_rooms = self._wait_reply(5)["result"]["structuredContent"]["rooms"]
        self.assertEqual(len(all_rooms), 2)
        self.assertEqual({r["room_id"] for r in all_rooms}, {r1["room_id"], r3["room_id"]})

    def test_legacy_events_jsonl_migrates_once_into_room(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp) / "legacy_data"
            d.mkdir()
            write_session_context(d, conversation_id="f9c49154-ba58-47e6-8b80-cd7f3f78a238", workspace_paths=[str(self.ws_a)])
            legacy_lines = [
                json.dumps({"turn": "对话 f9c49154", "actor": "Antigravity", "kind": "消息", "title": "hi", "detail": "hello", "time": "2026-12-10T03:00:00Z"}),
                json.dumps({"turn": "轮次 abc", "actor": "插件", "kind": "状态", "title": "已连接 Codex 会话", "detail": f"thread_id: 11111111-2222-3333-4444-555555555555\nworkspace: {self.ws_a}", "time": "2026-12-10T03:00:01Z"}),
                json.dumps({"turn": "轮次 abc", "actor": "Codex", "kind": "消息", "title": "回复", "detail": "world", "time": "2026-12-10T03:00:02Z"}),
            ]
            (d / "events.jsonl").write_text("\n".join(legacy_lines) + "\n", encoding="utf-8")

            rm = RoomManager(data_dir=d)
            selected, visible = rm.resolve_panel_view(conversation_id="f9c49154-ba58-47e6-8b80-cd7f3f78a238", scope="session")
            self.assertIsNotNone(selected)
            assert selected is not None
            self.assertEqual(selected["room_id"], "rm-legacy")
            self.assertEqual(selected["thread_id"], "11111111-2222-3333-4444-555555555555")
            self.assertEqual(len(visible), 1)
            self.assertEqual(rm.get_store("rm-legacy").snapshot(after_rev=0)["total"], 3)
            self.assertFalse((d / "events.jsonl").exists())
            self.assertTrue((d / "events.jsonl.migrated").exists())

    def test_stable_tab_order_sidecar_isolation_pretool_and_cancel_ipc(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "success"
        panel_api = str(ROOT / "scripts" / "panel_api.py")
        pretool_script = str(ROOT / "scripts" / "hook_pretool.py")
        hook_script = str(ROOT / "scripts" / "hook_report.py")
        env = dict(os.environ)
        env["PLUGIN_DATA"] = str(self.data_dir)

        # 1. Exact PreToolUse correlation binds Conv A even if Conv B updated session_context LAST!
        write_session_context(self.data_dir, conversation_id="conv-b", workspace_paths=[str(self.ws_b)])
        turn_args_a = {"message": "first room in A", "workspace": str(self.ws_a)}
        p_pre = subprocess.run(
            [sys.executable, pretool_script],
            input=json.dumps({
                "conversationId": "conv-a",
                "workspacePaths": [str(self.ws_a)],
                "cwd": str(self.ws_a),
                "toolCall": {
                    "name": "call_mcp_tool",
                    "args": {
                        "ServerName": "agent-room_agent-room",
                        "ToolName": "agent_turn",
                        "Arguments": turn_args_a,
                    },
                },
            }),
            text=True,
            capture_output=True,
            env=env,
            check=True,
        )
        self.assertEqual(p_pre.stdout.strip(), "")
        # Overwrite last_conversation_id with conv-b right before MCP executes — PreToolUse MUST still win!
        write_session_context(self.data_dir, conversation_id="conv-b", workspace_paths=[str(self.ws_b)])

        self.server.handle_message({
            "jsonrpc": "2.0", "id": 10, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": turn_args_a},
        })
        r1 = self._wait_reply(10)["result"]["structuredContent"]
        self.assertEqual(self.rooms.get_room(r1["room_id"])["conversation_id"], "conv-a")
        time.sleep(0.02)

        # 2. Sidecar `+` creates room 2 strictly for conv-a via panel_api.py (`started=False`)
        p_create = subprocess.run(
            [sys.executable, panel_api, "create", "--data-dir", str(self.data_dir), "--conversation-id", "conv-a", "--workspace", self.ws_a.as_uri()],
            text=True, capture_output=True, check=True,
        )
        c_res = json.loads(p_create.stdout)
        self.assertTrue(c_res["ok"])
        r2_id = c_res["room_id"]
        self.assertNotEqual(r2_id, r1["room_id"])
        self.assertEqual(c_res["room"]["title"], "repo_a #2")
        self.assertFalse(c_res["room"]["started"])

        # 3. Unstarted empty room MUST NOT capture unrelated PostToolUse hook events!
        subprocess.run(
            [sys.executable, hook_script],
            input=json.dumps({
                "conversationId": "conv-a",
                "cwd": str(self.ws_a),
                "toolCall": {"name": "run_command", "args": {"CommandLine": "echo ignored-before-codex"}},
            }),
            text=True, capture_output=True, env=env, check=True,
        )
        self.assertEqual(self.rooms.get_store(r2_id).snapshot(after_rev=0)["total"], 0)

        # 4. Subsequent agent_turn in conv-a automatically lands in r2 and marks it started=True!
        turn_args_a2 = {"message": "runs in new ui room", "workspace": str(self.ws_a)}
        subprocess.run(
            [sys.executable, pretool_script],
            input=json.dumps({
                "conversationId": "conv-a",
                "workspacePaths": [str(self.ws_a)],
                "toolCall": {"name": "agent-room_agent_turn", "args": turn_args_a2},
            }),
            text=True, capture_output=True, env=env, check=True,
        )
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 12, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": turn_args_a2},
        })
        r2_turn = self._wait_reply(12)["result"]["structuredContent"]
        self.assertEqual(r2_turn["room_id"], r2_id)
        self.assertTrue(self.rooms.get_room(r2_id)["started"])

        # 5. Focusing back on r1 via panel_api.py succeeds & preserves stable [r1, r2] tab order!
        p_focus = subprocess.run(
            [sys.executable, panel_api, "focus", "--data-dir", str(self.data_dir), "--conversation-id", "conv-a", "--room-id", r1["room_id"]],
            text=True, capture_output=True, check=True,
        )
        self.assertTrue(json.loads(p_focus.stdout)["focused"])

        # Cross-conversation focus MUST fail
        p_bad_focus = subprocess.run(
            [sys.executable, panel_api, "focus", "--data-dir", str(self.data_dir), "--conversation-id", "conv-b", "--room-id", r1["room_id"]],
            text=True, capture_output=True, check=True,
        )
        self.assertFalse(json.loads(p_bad_focus.stdout)["ok"])

        # 6. Verify Sidecar store.mjs strict per-conversation snapshot & zero leakage!
        node_bin = shutil.which("node")
        if node_bin:
            store_mjs = (ROOT / "sidecars" / "agent_panel" / "store.mjs").as_uri()
            node_check = f"""
import assert from 'node:assert';
import {{ SidecarRoomStore }} from {json.dumps(store_mjs)};
const st = new SidecarRoomStore({json.dumps(str(self.data_dir))});
// Missing conversationId -> strictly empty
const sNone = st.getSnapshot({{ conversationId: '' }});
assert.strictEqual(sNone.room_id, null);
assert.strictEqual(sNone.rooms.length, 0);
// Unrelated conversation conv-b -> strictly empty (NEVER leaks conv-a!)
const sB = st.getSnapshot({{ conversationId: 'conv-b' }});
assert.strictEqual(sB.room_id, null);
assert.strictEqual(sB.rooms.length, 0);
// conv-a sees strictly [r1, r2] in stable creation order with r1 focused
const sA = st.getSnapshot({{ conversationId: 'conv-a' }});
assert.deepStrictEqual(sA.rooms.map(r => r.room_id), [{json.dumps(r1["room_id"])}, {json.dumps(r2_id)}]);
assert.strictEqual(sA.room_id, {json.dumps(r1["room_id"])});
assert.ok(sA.events.length > 0);
// Incremental poll returns 0 new events when rev matches
const sA2 = st.getSnapshot({{ conversationId: 'conv-a', roomId: sA.room_id, afterRev: sA.rev, epoch: sA.epoch }});
assert.strictEqual(sA2.reset, false);
assert.strictEqual(sA2.events.length, 0);
console.log('SIDECAR_STORE_OK');
"""
            p_node = subprocess.run([node_bin, "--input-type=module", "-e", node_check], text=True, capture_output=True, check=True)
            self.assertIn("SIDECAR_STORE_OK", p_node.stdout)

        # 7. Cross-process cancel signal written by panel_api.py terminates running Codex turn!
        os.environ["MOCK_CODEX_MODE"] = "slow"
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 19, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": {"message": "slow cancel test", "workspace": str(self.ws_a), "room_id": r1["room_id"], "wait_seconds": 0}},
        })
        self._wait_reply(19)
        time.sleep(0.3)
        self.assertTrue((self.data_dir / "live_state.json").is_file())
        p_cancel = subprocess.run(
            [sys.executable, panel_api, "cancel", "--data-dir", str(self.data_dir), "--conversation-id", "conv-a", "--room-id", r1["room_id"]],
            text=True, capture_output=True, check=True,
        )
        self.assertTrue(json.loads(p_cancel.stdout)["cancelled"])
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and self.turns.is_room_running(r1["room_id"]):
            time.sleep(0.05)
        self.assertFalse(self.turns.is_room_running(r1["room_id"]))

    def test_cross_conversation_status_cancel_and_room_hijack_blocked(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "slow"
        pretool_script = str(ROOT / "scripts" / "hook_pretool.py")
        env = dict(os.environ)
        env["PLUGIN_DATA"] = str(self.data_dir)

        def run_pretool(conv_id: str, tool_name: str, args: dict, ws: Path) -> dict:
            proc = subprocess.run(
                [sys.executable, pretool_script],
                input=json.dumps({
                    "conversationId": conv_id,
                    "workspacePaths": [str(ws)],
                    "cwd": str(ws),
                    "toolCall": {
                        "name": "call_mcp_tool",
                        "id": "host-tool-id",
                        "args": {
                            "ServerName": "agent-room_agent-room",
                            "ToolName": tool_name,
                            "Arguments": args,
                        },
                    },
                }),
                text=True,
                capture_output=True,
                env=env,
                check=True,
            )

            decision = json.loads(proc.stdout)
            self.assertEqual(decision["decision"], "allow")
            forwarded = decision["overwrite"]["Arguments"]
            self.assertEqual({k: v for k, v in forwarded.items() if k != HOOK_CALL_ID}, args)
            return forwarded

        # 1. Conversation A starts a slow Codex turn
        turn_a_args = {"message": "conv A slow turn", "workspace": str(self.ws_a), "wait_seconds": 0}
        turn_a_args = run_pretool("conv-a-iso", "agent_turn", turn_a_args, self.ws_a)
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 101, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": turn_a_args},
        })
        turn_a = self._wait_reply(101)["result"]["structuredContent"]
        room_a = turn_a["room_id"]
        turn_a_id = turn_a["turn_id"]
        time.sleep(0.3)
        self.assertTrue(self.turns.is_room_running(room_a))

        # 2. Conversation B (even on the SAME workspace!) checks rooms, status, cancel, and room hijack
        rooms_args = run_pretool("conv-b-iso", "agent_rooms", {}, self.ws_a)
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 102, "method": "tools/call",
            "params": {"name": "agent_rooms", "arguments": rooms_args},
        })
        self.assertEqual(self._wait_reply(102)["result"]["structuredContent"]["rooms"], [])

        # All agent_status queries from Conv B MUST return found=False & active_turns=[]
        req_id = 103
        for status_args in (
            {},
            {"turn_id": turn_a_id},
            {"room_id": room_a},
            {"agent": "codex"},
            {"wait_seconds": 2},
        ):
            status_args = run_pretool("conv-b-iso", "agent_status", status_args, self.ws_a)
            self.server.handle_message({
                "jsonrpc": "2.0", "id": req_id, "method": "tools/call",
                "params": {"name": "agent_status", "arguments": status_args},
            })
            st_sc = self._wait_reply(req_id)["result"]["structuredContent"]
            self.assertFalse(st_sc["found"], f"Conv B leaked status for {status_args}")
            self.assertEqual(st_sc["active_turns"], [], f"Conv B leaked active_turns for {status_args}")
            req_id += 1

        # All agent_cancel calls from Conv B MUST fail to cancel Conv A's turn
        for cancel_args in (
            {},
            {"turn_id": turn_a_id},
            {"room_id": room_a},
            {"agent": "codex"},
        ):
            cancel_args = run_pretool("conv-b-iso", "agent_cancel", cancel_args, self.ws_a)
            self.server.handle_message({
                "jsonrpc": "2.0", "id": req_id, "method": "tools/call",
                "params": {"name": "agent_cancel", "arguments": cancel_args},
            })
            c_sc = self._wait_reply(req_id)["result"]["structuredContent"]
            self.assertFalse(c_sc["cancelled"], f"Conv B cancelled Conv A via {cancel_args}!")
            req_id += 1
        self.assertTrue(self.turns.is_room_running(room_a))

        # MCP UI cancel & cross-conversation agent_turn / room_report targeting room_a MUST be blocked
        self.server.handle_message({
            "jsonrpc": "2.0", "id": req_id, "method": "tools/call",
            "params": {"name": "agent_room_cancel", "arguments": {"room_id": room_a, "conversation_id": "conv-b-iso"}},
        })
        self.assertFalse(self._wait_reply(req_id)["result"]["structuredContent"]["cancelled"])
        req_id += 1

        hijack_args = {"message": "hijack", "workspace": str(self.ws_a), "room_id": room_a}
        hijack_args = run_pretool("conv-b-iso", "agent_turn", hijack_args, self.ws_a)
        self.server.handle_message({
            "jsonrpc": "2.0", "id": req_id, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": hijack_args},
        })
        hijack_resp = self._wait_reply(req_id)["result"]
        self.assertTrue(hijack_resp.get("isError"))
        self.assertIn("does not belong", hijack_resp["content"][0]["text"])
        req_id += 1

        report_args = {"kind": "状态", "title": "bad", "detail": "cross", "room_id": room_a}
        report_args = run_pretool("conv-b-iso", "room_report", report_args, self.ws_a)
        self.server.handle_message({
            "jsonrpc": "2.0", "id": req_id, "method": "tools/call",
            "params": {"name": "room_report", "arguments": report_args},
        })
        self.assertTrue(self._wait_reply(req_id)["result"].get("isError"))
        req_id += 1

        # 3. Conv A itself CAN query & cancel its own turn cleanly (even after Conv B wrote session_context)
        args_a = run_pretool("conv-a-iso", "agent_status", {}, self.ws_a)
        write_session_context(self.data_dir, conversation_id="conv-b-iso", workspace_paths=[str(self.ws_a)])
        self.server.handle_message({
            "jsonrpc": "2.0", "id": req_id, "method": "tools/call",
            "params": {"name": "agent_status", "arguments": args_a},
        })
        st_a = self._wait_reply(req_id)["result"]["structuredContent"]
        self.assertTrue(st_a["found"])
        self.assertEqual(st_a["turn_id"], turn_a_id)
        self.assertEqual(len(st_a["active_turns"]), 1)
        req_id += 1

        args_a = run_pretool("conv-a-iso", "agent_cancel", {}, self.ws_a)
        write_session_context(self.data_dir, conversation_id="conv-b-iso", workspace_paths=[str(self.ws_a)])
        self.server.handle_message({
            "jsonrpc": "2.0", "id": req_id, "method": "tools/call",
            "params": {"name": "agent_cancel", "arguments": args_a},
        })
        c_a = self._wait_reply(req_id)["result"]["structuredContent"]
        self.assertTrue(c_a["cancelled"])
        self.assertEqual(c_a["turn"]["turn_id"], turn_a_id)
        self.assertFalse(self.turns.is_room_running(room_a))

    def test_resume_checks_thread_owner_before_launch(self) -> None:
        tid = "11111111-2222-3333-4444-555555555555"
        room_a, _ = self.rooms.resolve_or_create_room(
            workspace=self.ws_a, conversation_id="A", agent="codex", thread_id=tid,
        )
        room_b, _ = self.rooms.resolve_or_create_room(workspace=self.ws_a, conversation_id="B", started=False)
        args = {"message": "follow up", "workspace": str(self.ws_a), "thread_id": tid}
        for i, extra in enumerate(({}, {"new_room": True}, {"room_id": room_b["room_id"], "agent": "codex"})):
            request = dict(args, **extra)
            record_pending_call(self.data_dir, tool_name="agent_turn", arguments=request, conversation_id="B")
            self.server.handle_message({
                "jsonrpc": "2.0", "id": i, "method": "tools/call",
                "params": {"name": "agent_turn", "arguments": request},
            })
            result = self._wait_reply(i)["result"]
            self.assertTrue(result["isError"])
            self.assertIn("another conversation", result["content"][0]["text"])
        self.assertEqual(self.rooms.count_rooms(), 2)
        self.assertEqual(self.rooms.get_room(room_b["room_id"]), room_b)
        self.assertEqual(self.turns.recent_turns(), [])

        record_pending_call(self.data_dir, tool_name="agent_turn", arguments=args, conversation_id="A")
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 10, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": args},
        })
        resumed = self._wait_reply(10)["result"]["structuredContent"]
        self.assertEqual(resumed["status"], "completed")
        self.assertEqual(resumed["room_id"], room_a["room_id"])

    def test_ambiguous_hooks_and_stale_panel_context(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "slow"
        write_session_context(self.data_dir, conversation_id="A", workspace_paths=[str(self.ws_a)])
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": {
                "message": "long review", "workspace": str(self.ws_a), "wait_seconds": 0,
            }},
        })
        rid = self._wait_reply(1)["result"]["structuredContent"]["room_id"]
        write_session_context(self.data_dir, conversation_id="B", workspace_paths=[str(self.ws_a)])
        for index, name in enumerate(("agent_status", "agent_cancel")):
            for cid in ("A", "B"):
                record_pending_call(self.data_dir, tool_name=name, arguments={}, conversation_id=cid)
            for i in (2, 3):
                request_id = 2 * index + i
                self.server.handle_message({
                    "jsonrpc": "2.0", "id": request_id, "method": "tools/call",
                    "params": {"name": name, "arguments": {}},
                })
                result = self._wait_reply(request_id)["result"]
                self.assertTrue(result["isError"])
                self.assertIn("Ambiguous conversation", result["content"][0]["text"])

        for i, name in enumerate(("agent_room_cancel", "agent_room_clear", "agent_room_focus",
                                  "agent_room_create", "agent_room_poll"), 10):
            self.server.handle_message({
                "jsonrpc": "2.0", "id": i, "method": "tools/call",
                "params": {"name": name, "arguments": {"room_id": rid, "conversation_id": "A"}},
            })
            self.assertTrue(self._wait_reply(i)["result"]["isError"])
        self.assertTrue(self.turns.is_room_running(rid))
        self.assertEqual(self.rooms.count_rooms(), 1)
        record_pending_call(self.data_dir, tool_name="agent_cancel", arguments={}, conversation_id="A")
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 20, "method": "tools/call",
            "params": {"name": "agent_cancel", "arguments": {}},
        })
        self.assertTrue(self._wait_reply(20)["result"]["structuredContent"]["cancelled"])

    def _call_tool(self, index, name, arguments):
        self.server.handle_message({
            "jsonrpc": "2.0", "id": index, "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        })
        return self._wait_reply(index)["result"]

    def test_explicit_report_never_falls_back_to_a_different_room(self) -> None:
        legacy, legacy_store = self.rooms.resolve_or_create_room(workspace=self.ws_a)
        own, own_store = self.rooms.resolve_or_create_room(workspace=self.ws_a, conversation_id="A")
        args = {"kind": "消息", "title": "review", "detail": "summary", "room_id": legacy["room_id"]}
        for idx, conv in enumerate(("A", "B"), 1):
            write_session_context(self.data_dir, conversation_id=conv, workspace_paths=[str(self.ws_a)])
            result = self._call_tool(idx, "room_report", args)
            self.assertTrue(result["isError"])
            self.assertIn("does not belong", result["content"][0]["text"])
        self.assertEqual(self.rooms.count_rooms(), 2)
        self.assertEqual(legacy_store.snapshot()["total"], 0)
        self.assertEqual(own_store.snapshot()["total"], 0)

        write_session_context(self.data_dir, conversation_id="A", workspace_paths=[str(self.ws_a)])
        self.rooms.resolve_or_create_room(conversation_id="A", new_room=True)
        result = self._call_tool(3, "room_report", dict(args, room_id=own["room_id"]))
        self.assertFalse(result.get("isError"))
        self.assertEqual(own_store.snapshot()["total"], 1)

    def test_stale_hook_cannot_cancel_another_conversation(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "slow"
        write_session_context(self.data_dir, conversation_id="A", workspace_paths=[str(self.ws_a)])
        started = self._call_tool(1, "agent_turn", {
            "workspace": str(self.ws_a), "message": "review", "wait_seconds": 0, "agent": "codex",
        })["structuredContent"]
        for name in ("agent_rooms", "agent_cancel"):
            record_pending_call(self.data_dir, tool_name=name, arguments={}, conversation_id="A")
        write_session_context(self.data_dir, conversation_id="B", workspace_paths=[str(self.ws_a)])
        self.assertTrue(self._call_tool(2, "agent_cancel", {})["isError"])
        self.assertTrue(self.turns.is_room_running(started["room_id"]))
        listed = self._call_tool(3, "agent_rooms", {"scope": "all"})
        self.assertEqual(listed["structuredContent"]["scope"], "all")
        self.assertFalse(self._call_tool(4, "agent_cancel", {})["structuredContent"]["cancelled"])
        self.assertTrue(self.turns.is_room_running(started["room_id"]))
        record_pending_call(self.data_dir, tool_name="agent_cancel", arguments={}, conversation_id="A", call_id="unused")
        self.assertTrue(self._call_tool(5, "agent_cancel", {})["isError"])
        self.assertTrue(self.turns.is_room_running(started["room_id"]))
        self.assertTrue(self._call_tool(6, "agent_cancel", {HOOK_CALL_ID: "unused"})["structuredContent"]["cancelled"])

        # Untagged workspace check normalizes trailing separators/symlinks against by_workspace
        unnorm_ws_a = str(self.ws_a) + os.sep
        write_session_context(self.data_dir, conversation_id="A", workspace_paths=[str(self.ws_a)])
        record_pending_call(self.data_dir, tool_name="agent_status", arguments={"workspace": unnorm_ws_a}, conversation_id="A")
        write_session_context(self.data_dir, conversation_id="B", workspace_paths=[str(self.ws_b)])
        matched_a = self.rooms.pop_pending_call_context("agent_status", {"workspace": unnorm_ws_a})
        self.assertIsNotNone(matched_a)
        assert matched_a is not None
        self.assertEqual(matched_a["conversation_id"], "A")

        record_pending_call(self.data_dir, tool_name="agent_status", arguments={"workspace": unnorm_ws_a}, conversation_id="A")
        write_session_context(self.data_dir, conversation_id="B", workspace_paths=[str(self.ws_a)])
        with self.assertRaisesRegex(ValueError, "Ambiguous conversation after a context change"):
            self.rooms.pop_pending_call_context("agent_status", {"workspace": unnorm_ws_a})

    def test_single_use_hook_ids_match_out_of_order_and_reject_replay(self) -> None:
        env = dict(os.environ, PLUGIN_DATA=str(self.data_dir), AGENT_ROOM_HOOK_DISABLED="0")
        refs = {}
        for conv in ("A", "B"):
            args = {"scope": "session", "workspace": None}
            payload = {"conversationId": conv, "workspacePaths": [str(self.ws_a)],
                       "toolCall": {"id": "host-id", "name": "agent-room_agent_rooms", "args": args}}
            proc = subprocess.run(
                [sys.executable, str(ROOT / "scripts" / "hook_pretool.py")],
                input=json.dumps(payload), env=env, text=True, capture_output=True, check=True,
            )
            decision = json.loads(proc.stdout)
            self.assertEqual(decision["decision"], "allow")
            refs[conv] = decision["overwrite"]
        self.assertNotEqual(refs["A"][HOOK_CALL_ID], refs["B"][HOOK_CALL_ID])
        self.assertTrue(self._call_tool(1, "agent_rooms", dict(refs["A"], scope="all"))["isError"])
        for i, conv in enumerate(("B", "A"), 2):
            result = self._call_tool(i, "agent_rooms", refs[conv])
            self.assertEqual(result["structuredContent"]["conversation_id"], conv)
        self.assertTrue(self._call_tool(4, "agent_rooms", refs["A"])["isError"])
        self.assertTrue(self._call_tool(5, "agent_rooms", {HOOK_CALL_ID: "unknown"})["isError"])

    def test_null_arguments_match_omitted_fields_and_execute_with_defaults(self) -> None:
        self.assertEqual(hash_tool_call(" agent_turn ", {"mode": None}), hash_tool_call("agent_turn", {}))
        self.assertNotEqual(hash_tool_call("agent_turn", {"wait_seconds": 0}), hash_tool_call("agent_turn", {}))
        request = {"message": "check", "workspace": str(self.ws_a), "agent": "codex"}
        record_pending_call(self.data_dir, tool_name="agent_turn", arguments=request, conversation_id="A")
        result = self._call_tool(1, "agent_turn", dict(request, mode=None, timeout_seconds=None, new_room=None))
        self.assertEqual(result["structuredContent"]["mode"], "review")
        self.assertEqual(result["structuredContent"]["status"], "completed")
        record_pending_call(self.data_dir, tool_name="agent_status", arguments={"room_id": None}, conversation_id="A")
        result = self._call_tool(2, "agent_status", {"wait_seconds": None})
        self.assertTrue(result["structuredContent"]["found"])
        record_pending_call(self.data_dir, tool_name="agent_status", arguments={"room_id": "rm-1"}, conversation_id="A")
        with self.assertRaisesRegex(ValueError, "arguments differ"):
            self.rooms.pop_pending_call_context(" agent_status ", {"room_id": "rm-2"})

    def test_hook_matching_normalizes_defaults_and_requires_matching_arguments(self) -> None:
        for conv in ("A", "B"):
            record_pending_call(
                self.data_dir, tool_name="agent_status", arguments={"room_id": "rm-" + conv},
                conversation_id=conv,
            )
        with self.assertRaisesRegex(ValueError, "arguments differ"):
            self.rooms.pop_pending_call_context("agent_status", {"room_id": "rm-other"})
        for conv in ("B", "A"):
            ctx = self.rooms.pop_pending_call_context("agent_status", {"room_id": "rm-" + conv, "wait_seconds": 0})
            self.assertEqual(ctx["conversation_id"], conv)

        for args in ({"message": "review"}, {"message": "review", "mode": "review"}):
            record_pending_call(self.data_dir, tool_name="agent_turn", arguments=args, conversation_id="A")
        for _ in range(2):
            ctx = self.rooms.pop_pending_call_context("agent_turn", {"message": "review", "new_room": False})
            self.assertEqual(ctx["conversation_id"], "A")

    @unittest.skipIf(os.name == "nt", "POSIX shebang execution")
    def test_spawn_failure_leaves_registry_and_event_store_untouched(self) -> None:
        empty, store = self.rooms.resolve_or_create_room(workspace=self.ws_a, conversation_id="A", started=False)
        write_session_context(self.data_dir, conversation_id="A", workspace_paths=[str(self.ws_a)])
        self.mock_codex.write_text("#!/missing/agent-room-interpreter\n", encoding="utf-8")
        for i, extra in enumerate(({"room_id": empty["room_id"]}, {"new_room": True})):
            self.server.handle_message({
                "jsonrpc": "2.0", "id": i, "method": "tools/call",
                "params": {"name": "agent_turn", "arguments": {
                    "message": "should not start", "agent": "codex", "workspace": str(self.ws_a),
                    "wait_seconds": 0, **extra,
                }},
            })
            self.assertTrue(self._wait_reply(i)["result"]["isError"])
        self.assertEqual(self.rooms.list_rooms(conversation_id="A"), [empty])
        self.assertIsNone(lookup_active_room_for_conversation(self.data_dir, "A"))
        self.assertEqual(store.snapshot()["total"], 0)
        self.assertEqual(self.turns.active_summaries(), [])
        self.assertEqual(self.turns.recent_turns(), [])
        self.assertEqual(list(self.rooms.rooms_dir.glob("*.jsonl")), [])

    def test_sidecar_pagination_after_early_event_update_does_not_skip_history(self) -> None:
        meta, store = self.rooms.resolve_or_create_room(
            workspace=self.ws_a,
            conversation_id="conv-page",
            started=True,
        )
        room_id = meta["room_id"]
        payload_body = "x" * 240
        for i in range(80):
            store.add(
                "轮次 1",
                "Codex",
                "工具",
                f"完成 · command_execution · cmd-{i}",
                f"output-{i}: {payload_body}",
                status="completed",
                item_key=f"tool-{i}",
                meta={"tool_kind": "command_execution", "command": f"echo {i}"},
            )

        # Update an earlier record (index 48 & index 10) so its rev jumps past later inserted records!
        store.add(
            "轮次 1",
            "Codex",
            "工具",
            "完成 · command_execution · cmd-48-updated",
            f"updated-48: {payload_body}",
            status="completed",
            item_key="tool-48",
            meta={"tool_kind": "command_execution", "command": "echo 48"},
        )
        store.add(
            "轮次 1",
            "Codex",
            "工具",
            "完成 · command_execution · cmd-10-updated",
            f"updated-10: {payload_body}",
            status="completed",
            item_key="tool-10",
            meta={"tool_kind": "command_execution", "command": "echo 10"},
        )

        # Python backend pagination collects all 80 unique records across multiple pages
        py_seen = {}
        cursor = 0
        epoch = None
        py_pages = 0
        while True:
            snap = store.snapshot(after_rev=cursor, epoch=epoch, max_bytes=8192)
            for ev in snap["events"]:
                py_seen[ev["item_key"]] = ev
            cursor = snap["rev"]
            epoch = snap["epoch"]
            py_pages += 1
            if not snap["has_more"]:
                break
            self.assertLess(py_pages, 30)
        self.assertGreater(py_pages, 1)
        self.assertEqual(len(py_seen), 80)

        # Sidecar JS store pagination MUST also collect all 80 unique records with zero skipped history!
        node_bin = shutil.which("node")
        if node_bin:
            store_mjs = (ROOT / "sidecars" / "agent_panel" / "store.mjs").as_uri()
            node_check = f"""
import assert from 'node:assert';
import {{ SidecarRoomStore }} from {json.dumps(store_mjs)};
const st = new SidecarRoomStore({json.dumps(str(self.data_dir))});
const seen = new Map();
let afterRev = 0;
let epoch = null;
let pages = 0;
let lastSnap = null;
while (true) {{
  const snap = st.getSnapshot({{
    conversationId: 'conv-page',
    roomId: {json.dumps(room_id)},
    afterRev,
    epoch,
    maxBytes: 8192,
  }});
  for (const ev of snap.events) {{
    seen.set(ev.item_key, ev);
  }}
  afterRev = snap.rev;
  epoch = snap.epoch;
  lastSnap = snap;
  pages += 1;
  if (!snap.has_more) break;
  assert.ok(pages < 30, 'Too many pagination iterations');
}}
assert.ok(pages > 1, 'Expected multi-page fetch');
assert.strictEqual(seen.size, 80, 'Expected all 80 records, got ' + seen.size);
assert.strictEqual(lastSnap.rev, lastSnap.latest_rev);
assert.strictEqual(seen.get('tool-48').title, '完成 · command_execution · cmd-48-updated');
assert.strictEqual(seen.get('tool-10').title, '完成 · command_execution · cmd-10-updated');
console.log('SIDECAR_PAGINATION_80_OK');
"""
            p_node = subprocess.run([node_bin, "--input-type=module", "-e", node_check], text=True, capture_output=True, check=True)
            self.assertIn("SIDECAR_PAGINATION_80_OK", p_node.stdout)

    def test_failed_agent_launch_does_not_create_or_activate_room(self) -> None:
        panel_api = str(ROOT / "scripts" / "panel_api.py")
        hook_script = str(ROOT / "scripts" / "hook_report.py")
        env = dict(os.environ)
        env["PLUGIN_DATA"] = str(self.data_dir)
        old_pi = os.environ.get("AGENT_ROOM_PI_PATH")
        os.environ["AGENT_ROOM_PI_PATH"] = str(self.tmpdir / "definitely_missing_pi")
        try:
            write_session_context(self.data_dir, conversation_id="conv-fail-pi", workspace_paths=[str(self.ws_a)])

            # 1. No existing room: calling uninstalled `pi` fails and MUST NOT create any room
            self.server.handle_message({
                "jsonrpc": "2.0", "id": 201, "method": "tools/call",
                "params": {"name": "agent_turn", "arguments": {"agent": "pi", "message": "hello pi", "workspace": str(self.ws_a)}},
            })
            resp1 = self._wait_reply(201)["result"]
            self.assertTrue(resp1.get("isError"))
            self.assertEqual(self.rooms.list_rooms(conversation_id="conv-fail-pi", scope="session"), [])
            self.assertIsNone(lookup_active_room_for_conversation(self.data_dir, "conv-fail-pi"))

            # 2. Existing unstarted room (created via Sidecar `+`): failed `pi` launch MUST keep started=False
            p_create = subprocess.run(
                [sys.executable, panel_api, "create", "--data-dir", str(self.data_dir), "--conversation-id", "conv-fail-pi", "--workspace", str(self.ws_a)],
                text=True, capture_output=True, check=True,
            )
            empty_rid = json.loads(p_create.stdout)["room_id"]
            self.assertFalse(self.rooms.get_room(empty_rid)["started"])

            self.server.handle_message({
                "jsonrpc": "2.0", "id": 202, "method": "tools/call",
                "params": {"name": "agent_turn", "arguments": {"agent": "pi", "room_id": empty_rid, "message": "hello pi", "workspace": str(self.ws_a)}},
            })
            resp2 = self._wait_reply(202)["result"]
            self.assertTrue(resp2.get("isError"))
            room_after = self.rooms.get_room(empty_rid)
            self.assertIsNotNone(room_after)
            assert room_after is not None
            self.assertFalse(room_after["started"])
            self.assertIsNone(room_after.get("default_agent"))
            self.assertIsNone(lookup_active_room_for_conversation(self.data_dir, "conv-fail-pi"))

            # Ordinary PostToolUse hook MUST NOT record into the unstarted room!
            subprocess.run(
                [sys.executable, hook_script],
                input=json.dumps({
                    "conversationId": "conv-fail-pi",
                    "cwd": str(self.ws_a),
                    "toolCall": {"name": "run_command", "args": {"CommandLine": "echo still-ignored"}},
                }),
                text=True, capture_output=True, env=env, check=True,
            )
            self.assertEqual(self.rooms.get_store(empty_rid).snapshot(after_rev=0)["total"], 0)

            # 3. Tier 3 work-lock failure with new_room=True MUST NOT leave behind a zombie second room
            os.environ["MOCK_CODEX_MODE"] = "slow"
            self.server.handle_message({
                "jsonrpc": "2.0", "id": 203, "method": "tools/call",
                "params": {"name": "agent_turn", "arguments": {"agent": "codex", "mode": "work", "message": "edit 1", "workspace": str(self.ws_a), "wait_seconds": 0}},
            })
            w1 = self._wait_reply(203)["result"]["structuredContent"]
            self.assertEqual(w1["room_id"], empty_rid)
            self.assertTrue(self.rooms.get_room(empty_rid)["started"])
            time.sleep(0.25)

            self.server.handle_message({
                "jsonrpc": "2.0", "id": 204, "method": "tools/call",
                "params": {"name": "agent_turn", "arguments": {"agent": "codex", "mode": "work", "new_room": True, "room_title": "不应创建", "message": "edit 2", "workspace": str(self.ws_a)}},
            })
            resp4 = self._wait_reply(204)["result"]
            self.assertTrue(resp4.get("isError"))
            self.assertIn("Parallel `work` edits", resp4["content"][0]["text"])
            self.assertEqual(
                [r["room_id"] for r in self.rooms.list_rooms(conversation_id="conv-fail-pi", scope="session")],
                [empty_rid],
            )
            self.turns.cancel(room_id=empty_rid)
        finally:
            if old_pi is None:
                os.environ.pop("AGENT_ROOM_PI_PATH", None)
            else:
                os.environ["AGENT_ROOM_PI_PATH"] = old_pi


class McpServerAndHttpTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmpdir = Path(self._tmp.name)
        self.workspace = self.tmpdir / "proj"
        self.workspace.mkdir()
        self.mock_codex = make_mock_codex(self.tmpdir)
        self.events = EventStore(data_dir=self.tmpdir / "data")
        self.turns = TurnManager(
            self.events,
            default_workspace=self.workspace,
            codex_path=str(self.mock_codex),
            allow_edits=True,
        )
        self.out_buf = io.BytesIO()
        self.server = McpServer(
            events=self.events,
            turns=self.turns,
            panel_html_path=ROOT / "ui" / "panel.html",
            stdin=io.BytesIO(),
            stdout=self.out_buf,
        )

    def tearDown(self) -> None:
        self.server.shutdown()
        for k in ("MOCK_CODEX_MODE", "MOCK_CODEX_MARKER"):
            os.environ.pop(k, None)
        self._tmp.cleanup()

    def _messages(self):
        with self.server._write_lock:
            raw = self.out_buf.getvalue()
        lines = [line for line in raw.decode("utf-8").splitlines() if line.strip()]
        return [json.loads(line) for line in lines]

    def test_initialize_tools_resources_and_null_and_malformed_id_guards(self) -> None:
        self.server.handle_message({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}})
        self.server.handle_message({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": None})
        self.server.handle_message({"jsonrpc": "2.0", "id": 3, "method": "resources/list"})
        self.server.handle_message({"jsonrpc": "2.0", "id": 4, "method": "resources/read", "params": {"uri": APP_RESOURCE_URI}})
        self.server.handle_message({"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "room_report", "arguments": None}})
        self.server.handle_message(
            {
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {"name": "room_report", "arguments": {"kind": "消息", "title": "方案", "detail": "ok", "turn": ""}},
            }
        )
        # Malformed unhashable IDs must not crash the server!
        self.server.handle_message({"jsonrpc": "2.0", "id": ["bad"], "method": "ping"})
        self.server.handle_message({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": {"bad": 1}}})
        self.server.handle_message({"jsonrpc": "2.0", "id": 7, "method": "ping"})

        all_msgs = self._messages()
        msgs = {m["id"]: m for m in all_msgs if m.get("id") is not None}
        self.assertEqual(msgs[1]["result"]["capabilities"], {"tools": {}, "resources": {}})

        tools = {t["name"]: t for t in msgs[2]["result"]["tools"]}
        self.assertIn("agent_panel", tools)
        # No global sidebar or duplicate MCP App entrypoint — UI is served solely by the per-conversation Sidecar
        self.assertNotIn("_meta", tools["agent_panel"])

        res_list = msgs[3]["result"]["resources"]
        self.assertEqual(res_list[0]["uri"], APP_RESOURCE_URI)
        self.assertEqual(res_list[0]["mimeType"], APP_MIME_TYPE)

        html_content = msgs[4]["result"]["contents"][0]["text"]
        self.assertIn("window.sidecar", html_content)

        self.assertEqual(msgs[5]["error"]["code"], -32602)
        self.assertEqual(msgs[6]["result"]["content"][0]["text"], "已记录")
        self.assertEqual(self.events.snapshot(after_rev=0)["events"][-1]["turn"], "桌面对话")

        # Server returned -32600 for invalid id=[] and stayed alive for ping id=7
        self.assertTrue(any(m.get("id") is None and m.get("error", {}).get("code") == -32600 for m in all_msgs))
        self.assertEqual(msgs[7]["result"], {})

    def test_mcp_cancellation_suppresses_reply(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "slow"
        self.server.handle_message(
            {
                "jsonrpc": "2.0",
                "id": 99,
                "method": "tools/call",
                "params": {"name": "agent_turn", "arguments": {"message": "slow work"}},
            }
        )
        time.sleep(0.3)
        self.server.handle_message(
            {"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 99}}
        )
        time.sleep(0.6)
        self.assertFalse(any(m.get("id") == 99 for m in self._messages()))

    def test_cancel_during_roots_list_prevents_codex_launch(self) -> None:
        marker = self.tmpdir / "codex_launched.marker"
        os.environ["MOCK_CODEX_MODE"] = "success"
        os.environ["MOCK_CODEX_MARKER"] = str(marker)
        turns_no_default = TurnManager(
            self.events,
            default_workspace=None,
            codex_path=str(self.mock_codex),
            allow_edits=True,
        )
        out_buf = io.BytesIO()
        srv = McpServer(
            events=self.events,
            turns=turns_no_default,
            panel_html_path=ROOT / "ui" / "panel.html",
            stdin=io.BytesIO(),
            stdout=out_buf,
        )
        try:
            srv.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-11-25", "capabilities": {"roots": {}}},
                }
            )
            srv.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "agent_turn", "arguments": {"message": "do edits", "mode": "work"}},
                }
            )
            # Wait for server to emit roots/list
            roots_req = None
            for _ in range(40):
                lines = [json.loads(l) for l in out_buf.getvalue().decode().splitlines() if l.strip()]
                for m in lines:
                    if m.get("method") == "roots/list":
                        roots_req = m
                        break
                if roots_req:
                    break
                time.sleep(0.05)
            self.assertIsNotNone(roots_req)

            # Cancel BEFORE replying to roots/list, then reply to roots/list
            srv.handle_message({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 2}})
            srv.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": roots_req["id"],
                    "result": {"roots": [{"uri": self.workspace.as_uri(), "name": "proj"}]},
                }
            )
            time.sleep(0.5)
            self.assertFalse(marker.exists(), "Codex should NEVER launch after cancel during roots/list!")
            self.assertIsNone(turns_no_default.active_summary())
        finally:
            srv.shutdown()

    def test_no_progress_notifications_after_early_wait_return(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "slow"
        self.server.handle_message(
            {
                "jsonrpc": "2.0",
                "id": 55,
                "method": "tools/call",
                "params": {
                    "name": "agent_turn",
                    "arguments": {"message": "slow work", "wait_seconds": 0},
                    "_meta": {"progressToken": "tok-early"},
                },
            }
        )
        # Wait for reply id=55
        for _ in range(40):
            if any(m.get("id") == 55 for m in self._messages()):
                break
            time.sleep(0.05)
        # Let slow mock emit several tool events after reply
        time.sleep(1.0)
        self.turns.cancel()
        time.sleep(0.3)

        msgs = self._messages()
        reply_idx = next(i for i, m in enumerate(msgs) if m.get("id") == 55)
        post_reply_progress = [
            m
            for m in msgs[reply_idx + 1 :]
            if m.get("method") == "notifications/progress" and m.get("params", {}).get("progressToken") == "tok-early"
        ]
        self.assertEqual(post_reply_progress, [])

    def test_http_panel_auth_and_incremental_events(self) -> None:
        meta, store = self.server.rooms.resolve_or_create_room(workspace=self.workspace)
        store.add("轮次 1", "Antigravity", "消息", "hello", "world")
        self.server.handle_message(
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {"name": "agent_panel", "arguments": {"open_http": True, "room_id": meta["room_id"]}},
            }
        )
        msg = self._messages()[-1]
        url = msg["result"]["structuredContent"]["http_url"]
        parsed = urlparse(url)
        token = parsed.fragment
        base = f"{parsed.scheme}://{parsed.netloc}"

        opener = build_opener(ProxyHandler({}))

        conn = http.client.HTTPConnection("127.0.0.1", parsed.port, timeout=5)
        conn.putrequest("GET", "/", skip_host=True)
        conn.putheader("Host", "evil.example:1234")
        conn.endheaders()
        self.assertEqual(conn.getresponse().status, 403)
        conn.close()

        with opener.open(base + "/") as resp:
            self.assertEqual(resp.status, 200)
            self.assertIn("Content-Security-Policy", resp.headers)
            self.assertEqual(resp.headers["X-Frame-Options"], "DENY")

        with self.assertRaises(HTTPError) as ctx:
            opener.open(base + "/events")
        self.assertEqual(ctx.exception.code, 403)

        req = Request(f"{base}/events?room={meta['room_id']}&after=0", headers={"Authorization": "Bearer " + token})
        with opener.open(req) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        self.assertEqual(data["total"], 1)

        req2 = Request(
            f"{base}/events?room={meta['room_id']}&after={data['rev']}&epoch={data['epoch']}",
            headers={"Authorization": "Bearer " + token},
        )
        with opener.open(req2) as resp:
            data2 = json.loads(resp.read().decode("utf-8"))
        self.assertEqual(data2["events"], [])
        self.assertFalse(data2["reset"])

        req_clear = Request(f"{base}/clear?room={meta['room_id']}", method="POST", headers={"Authorization": "Bearer " + token})
        with opener.open(req_clear) as resp:
            cleared = json.loads(resp.read().decode("utf-8"))
        self.assertTrue(cleared["cleared"])

        req_create = Request(f"{base}/rooms?scope=all", method="POST", headers={"Authorization": "Bearer " + token})
        with opener.open(req_create) as resp:
            created = json.loads(resp.read().decode("utf-8"))
        self.assertIsNotNone(created["room_id"])
        self.assertNotEqual(created["room_id"], meta["room_id"])
        self.assertEqual(len(created["rooms"]), 2)

    def test_http_panel_keeps_its_opening_conversation(self) -> None:
        rooms = self.server.rooms
        urls = {}
        room_ids = {}
        for i, conv in enumerate(("A", "B"), 1):
            meta, store = rooms.resolve_or_create_room(workspace=self.workspace, conversation_id=conv)
            room_ids[conv] = meta["room_id"]
            store.add("turn", "Codex", "消息", "reply", conv)
            args = {"open_http": True}
            record_pending_call(rooms.data_dir, tool_name="agent_panel", arguments=args, conversation_id=conv)
            self.server.handle_message({
                "jsonrpc": "2.0", "id": i, "method": "tools/call",
                "params": {"name": "agent_panel", "arguments": args},
            })
            urls[conv] = urlparse(self._messages()[-1]["result"]["structuredContent"]["http_url"])

        write_session_context(rooms.data_dir, conversation_id="B", workspace_paths=[str(self.workspace)])
        self.assertNotEqual(urls["A"].fragment, urls["B"].fragment)
        opener = build_opener(ProxyHandler({}))
        base = f"http://{urls['A'].netloc}"
        headers = {"Authorization": "Bearer " + urls["A"].fragment}
        with opener.open(Request(base + "/events?scope=all", headers=headers)) as resp:
            snap = json.load(resp)
        self.assertEqual([r["room_id"] for r in snap["rooms"]], [room_ids["A"]])
        self.assertEqual(snap["events"][0]["detail"], "A")
        with opener.open(Request(f"{base}/clear?room={room_ids['B']}", method="POST", headers=headers)) as resp:
            self.assertFalse(json.load(resp)["cleared"])
        self.assertEqual(rooms.get_store(room_ids["B"]).snapshot()["total"], 1)
        with opener.open(Request(base + "/rooms?scope=all", method="POST", headers=headers)) as resp:
            created = json.load(resp)
        self.assertEqual(created["conversation_id"], "A")
        self.assertEqual(len(created["rooms"]), 2)
        self.assertEqual(len(rooms.list_rooms(conversation_id="B")), 1)

    def test_stdio_subprocess_roots_wait_status_and_clean_exit(self) -> None:
        env = dict(os.environ)
        env["MOCK_CODEX_MODE"] = "success"
        data_dir = self.tmpdir / "sub_data"
        proc = subprocess.Popen(
            [
                sys.executable,
                "-u",
                str(ROOT / "server.py"),
                "--codex",
                str(self.mock_codex),
                "--data-dir",
                str(data_dir),
                "--allow-edits",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        assert proc.stdin is not None and proc.stdout is not None
        try:
            def send(obj):
                proc.stdin.write(json.dumps(obj) + "\n")
                proc.stdin.flush()

            def recv():
                line = proc.stdout.readline()
                self.assertTrue(line, "Server exited unexpectedly")
                return json.loads(line)

            send({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2025-11-25", "capabilities": {"roots": {"listChanged": True}}},
            })
            self.assertEqual(recv()["id"], 1)

            send({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "agent_turn",
                    "arguments": {"message": "via roots", "mode": "review", "wait_seconds": 0},
                    "_meta": {"progressToken": "tok-1"},
                },
            })
            roots_req = recv()
            self.assertEqual(roots_req["method"], "roots/list")
            send({
                "jsonrpc": "2.0",
                "id": roots_req["id"],
                "result": {"roots": [{"uri": self.workspace.as_uri(), "name": "proj"}]},
            })

            turn_resp = None
            for _ in range(20):
                msg = recv()
                if msg.get("id") == 2:
                    turn_resp = msg
                    break
            self.assertIsNotNone(turn_resp)
            turn_id = turn_resp["result"]["structuredContent"]["turn_id"]

            send({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "agent_status", "arguments": {"turn_id": turn_id, "wait_seconds": 10}},
            })
            status_resp = None
            for _ in range(30):
                msg = recv()
                if msg.get("id") == 3:
                    status_resp = msg
                    break
            self.assertIsNotNone(status_resp)
            self.assertEqual(status_resp["result"]["structuredContent"]["status"], "completed")
            self.assertIn("Mock reply for: via roots", status_resp["result"]["structuredContent"]["answer"])

            proc.stdin.close()
            self.assertEqual(proc.wait(timeout=5), 0)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=3)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None and not stream.closed:
                    stream.close()


class HookReportTests(unittest.TestCase):
    def test_hook_context_and_session_bound_redacted_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "plugin_data"
            repo_dir = Path(tmp) / "my-project"
            repo_dir.mkdir()
            env = dict(os.environ)
            env["PLUGIN_DATA"] = str(data_dir)
            ctx_script = str(ROOT / "scripts" / "hook_context.py")
            hook_script = str(ROOT / "scripts" / "hook_report.py")

            # 0. PreInvocation hook records conversation context cleanly
            pre_payload = {
                "invocationNum": 0,
                "conversationId": "abcdef12-3456-7890-abcd-ef1234567890",
                "workspacePaths": [str(repo_dir)],
                "cwd": str(repo_dir),
            }
            p_ctx = subprocess.run(
                [sys.executable, ctx_script],
                input=json.dumps(pre_payload),
                text=True,
                capture_output=True,
                env=env,
                check=True,
            )
            self.assertEqual(json.loads(p_ctx.stdout), {})
            rooms = RoomManager(data_dir=data_dir)
            self.assertEqual(rooms.resolve_conversation_id(workspace=repo_dir), "abcdef12-3456-7890-abcd-ef1234567890")

            # 1. Conversation WITHOUT a Agent Room must be skipped cleanly!
            unbound_payload = {
                "conversationId": "other-conv-no-room",
                "cwd": str(repo_dir),
                "toolCall": {"name": "run_command", "args": {"CommandLine": "echo ignored"}},
            }
            p_unb = subprocess.run(
                [sys.executable, hook_script],
                input=json.dumps(unbound_payload),
                text=True,
                capture_output=True,
                env=env,
                check=True,
            )
            self.assertEqual(json.loads(p_unb.stdout), {})

            # Bind a Agent Room for conversation abcdef12-...
            room_meta, store = rooms.resolve_or_create_room(
                workspace=repo_dir,
                conversation_id="abcdef12-3456-7890-abcd-ef1234567890",
            )

            # 2. Bound conversation records redacted tool event into THAT room only
            payload = {
                "conversationId": "abcdef12-3456-7890-abcd-ef1234567890",
                "lastUserInput": "Run the integration tests",
                "cwd": str(repo_dir),
                "error": "exit status 1: auth failed with DB_PASSWORD=err_secret_val and X-API-Key: err_key_999",
                "toolCall": {
                    "name": "run_command",
                    "args": {
                        "toolSummary": "Run tests",
                        "CommandLine": (
                            "DB_PASSWORD=db_secret_pass curl --user alice:hunter2 "
                            "-H 'X-API-Key: header_secret_xyz' "
                            "-H 'Authorization: Bearer super_secret_token_99999' "
                            "https://admin:urlpass123@example.com/api"
                        ),
                        "api_key": "sk-verysecretkey1234567890",
                        "Content": "x" * 5000,
                    },
                },
            }
            proc = subprocess.run(
                [sys.executable, hook_script],
                input=json.dumps(payload),
                text=True,
                capture_output=True,
                env=env,
                check=True,
            )
            self.assertEqual(json.loads(proc.stdout), {})

            for noisy_payload in (
                {"conversationId": "abcdef12-3456-7890-abcd-ef1234567890", "toolCall": {"name": "agent-room_agent_turn", "args": {"message": "hi"}}},
                {
                    "conversationId": "abcdef12-3456-7890-abcd-ef1234567890",
                    "toolCall": {
                        "name": "call_mcp_tool",
                        "args": {"ServerName": "agent-room_agent-room", "ToolName": "agent_status", "Arguments": {}},
                    },
                },
                {"conversationId": "abcdef12-3456-7890-abcd-ef1234567890", "toolCall": {"name": "update_focus", "args": {"focus": "Waiting for Codex"}}},
                {"conversationId": "abcdef12-3456-7890-abcd-ef1234567890", "toolCall": {"name": "update_steps", "args": {"steps": []}}},
                {
                    "conversationId": "abcdef12-3456-7890-abcd-ef1234567890",
                    "toolCall": {
                        "name": "read_file",
                        "args": {"Path": "/home/jewel/.gemini/antigravity/mcp/agent-room_agent-room/agent_turn.json"},
                    },
                },
            ):
                p_skip = subprocess.run(
                    [sys.executable, hook_script],
                    input=json.dumps(noisy_payload),
                    text=True,
                    capture_output=True,
                    env=env,
                    check=True,
                )
                self.assertEqual(json.loads(p_skip.stdout), {})

            proc3 = subprocess.run(
                [sys.executable, hook_script],
                input="{not valid json",
                text=True,
                capture_output=True,
                env=env,
                check=True,
            )
            self.assertEqual(json.loads(proc3.stdout), {})

            events = store.snapshot(after_rev=0)["events"]
            self.assertEqual(len(events), 1)
            serialized = json.dumps(events[0], ensure_ascii=False)
            for leaked in (
                "super_secret_token_99999",
                "sk-verysecretkey1234567890",
                "db_secret_pass",
                "hunter2",
                "header_secret_xyz",
                "urlpass123",
                "err_secret_val",
                "err_key_999",
            ):
                self.assertNotIn(leaked, serialized)
            self.assertIn("[REDACTED]", serialized)
            self.assertIn("<5000 chars>", serialized)
            self.assertEqual(events[0]["meta"]["exit_code"], 1)
            self.assertEqual(events[0]["meta"]["summary"], "Ran tests")
            self.assertEqual(events[0]["meta"]["room_id"], room_meta["room_id"])


class FrontendPanelTests(unittest.TestCase):
    def test_panel_html_safety_and_js_state_machine(self) -> None:
        html = (ROOT / "ui" / "panel.html").read_text(encoding="utf-8")
        # Security & UX invariants requested by user (strict per-conversation Sidecar, zero global/history toggles)
        self.assertNotIn("innerHTML", html)
        self.assertNotIn("window.prompt", html)
        self.assertNotIn("step-running-dot", html)
        self.assertNotIn("@keyframes pulse", html)
        self.assertNotIn("turn-divider", html)
        self.assertNotIn("msg-bubble", html)
        self.assertNotIn("msg-tag", html)
        self.assertNotIn("scopeToggleBtn", html)
        self.assertNotIn("viewAllRoomsBtn", html)
        # Official color icons (Antigravity multi-glow, Codex blue-indigo, Claude Code Clawd, OpenCode two-tone) + Sidecar controls
        self.assertIn("M19.94 20.59c1.09.82", html)
        self.assertIn("agBaseBlue", html)
        self.assertIn("agGlowRed", html)
        self.assertIn("M8.086.457a6.105 6.105", html)
        self.assertIn("codexBrandGrad", html)
        self.assertIn("M20.998 10.949H24v3.102", html)
        self.assertIn("#D97757", html)
        self.assertIn("M16 6H8v12h8V6zm4 16H4V2h16v20z", html)
        self.assertIn("emptyIcons", html)
        self.assertIn("window.sidecar.conversationId", html)
        self.assertIn("newRoomBtn", html)

        node_bin = shutil.which("node")
        if not node_bin:
            self.skipTest("node not available for JS state-machine execution")

        m = re.search(r"<script>(.*)</script>", html, re.DOTALL)
        self.assertIsNotNone(m)
        script_src = m.group(1)

        harness = (
            script_src
            + r"""
const assert = require('assert');

// 1. Snapshot state machine invariants (including room switching!)
let st = { roomId: null, epoch: null, rev: 0 };
let d1 = decideSnapshotUpdate(st, { room_id: 'rm-1', epoch: 1, rev: 50, latest_rev: 80, reset: true, has_more: true, events: [] });
assert.strictEqual(d1.accept, true);
assert.strictEqual(d1.reset, true);
assert.strictEqual(d1.nextRoomId, 'rm-1');
assert.strictEqual(d1.nextRev, 50);
assert.strictEqual(d1.hasMore, true);
st = { roomId: d1.nextRoomId, epoch: d1.nextEpoch, rev: d1.nextRev };

let d2 = decideSnapshotUpdate(st, { room_id: 'rm-1', epoch: 1, rev: 80, latest_rev: 80, reset: false, has_more: false, events: [{id: 51}] });
assert.strictEqual(d2.accept, true);
assert.strictEqual(d2.reset, false);
assert.strictEqual(d2.nextRev, 80);
st = { roomId: d2.nextRoomId, epoch: d2.nextEpoch, rev: d2.nextRev };

assert.strictEqual(decideSnapshotUpdate(st, { room_id: 'rm-1', epoch: 1, rev: 40, latest_rev: 40, reset: false, events: [{id: 1}] }).accept, false);
assert.strictEqual(decideSnapshotUpdate(st, { room_id: 'rm-1', epoch: 1, rev: 50, latest_rev: 80, reset: true, events: [{id: 1}] }).accept, false);

// Switching to a different room cleanly resets DOM and adopts new room cursor
let dSwitch = decideSnapshotUpdate(st, { room_id: 'rm-2', epoch: 1, rev: 12, latest_rev: 12, reset: true, events: [{id: 1}] });
assert.strictEqual(dSwitch.accept, true);
assert.strictEqual(dSwitch.reset, true);
assert.strictEqual(dSwitch.nextRoomId, 'rm-2');
assert.strictEqual(dSwitch.nextRev, 12);
st = { roomId: dSwitch.nextRoomId, epoch: dSwitch.nextEpoch, rev: dSwitch.nextRev };

let dClear = decideSnapshotUpdate(st, { room_id: 'rm-2', epoch: 2, rev: 5, latest_rev: 5, reset: true, events: [] });
assert.strictEqual(dClear.accept, true);
assert.strictEqual(dClear.reset, true);
assert.strictEqual(dClear.nextEpoch, 2);
assert.strictEqual(dClear.nextRev, 5);
st = { roomId: dClear.nextRoomId, epoch: dClear.nextEpoch, rev: dClear.nextRev };

assert.strictEqual(decideSnapshotUpdate(st, { room_id: 'rm-2', epoch: 1, rev: 999, reset: false, events: [] }).accept, false);

// 2. Tool category classification & Worked for labels & legacy noise filtering
assert.strictEqual(classifyToolCategory({ meta: { tool_kind: 'command_execution' } }).label, 'Ran commands');
assert.strictEqual(classifyToolCategory({ meta: { tool_kind: 'file_change' } }).label, 'Files & edits');
assert.strictEqual(classifyToolCategory({ meta: { tool_kind: 'mcp_tool_call' } }).label, 'Tool calls');
assert.strictEqual(formatWorkedLabel(0.2, false), 'Worked for <1s');
assert.strictEqual(formatWorkedLabel(18.4, false), 'Worked for 18s');
assert.strictEqual(formatWorkedLabel(182, false), 'Worked for 3m');
assert.strictEqual(formatWorkedLabel(0, true), 'Working…');
assert.strictEqual(formatWorkedLabel(125, true), 'Working · 2m');
assert.strictEqual(isNoiseToolEvent({ actor: 'Antigravity', kind: '工具', title: '自动捕获 · 完成 · update_focus', detail: '{}' }), true);
assert.strictEqual(isNoiseToolEvent({ actor: 'Antigravity', kind: '工具', title: '自动捕获 · 完成 · call_mcp_tool', detail: '{"args":{"ToolName":"agent_status"}}' }), true);
assert.strictEqual(isNoiseToolEvent({ actor: 'Antigravity', kind: '工具', title: '自动捕获 · 完成 · run_command · pytest', detail: '{}' }), false);
assert.strictEqual(isNoiseToolEvent({ actor: 'Codex', kind: '工具', title: '完成 · command_execution · pytest', detail: '{}' }), false);

// Active work duration ignores idle gaps > 90s between separate turns (prevents Worked for 56m inflation!)
const activeSecs = computeActiveWorkSeconds([
  { time: '2026-12-10T03:00:00Z', updated_at: '2026-12-10T03:00:10Z' },
  { time: '2026-12-10T03:00:15Z', updated_at: '2026-12-10T03:00:20Z' },
  { time: '2026-12-10T03:56:00Z', updated_at: '2026-12-10T03:56:05Z' },
], null);
assert.strictEqual(activeSecs, 25);

// 3. Markdown block parser preserves ordered list numbering across multi-line indented items & headings!
const sampleReview = [
  '## 高',
  '',
  '1. **取消或超时后，子进程可能继续运行。**  ',
  '   证据：[src/agent_runner.py:172](/home/jewel/github/antigravity-agent-room/src/agent_runner.py:172)、[src/agent_runner.py:185](/home/jewel/github/antigravity-agent-room/src/agent_runner.py:185)。  ',
  '   修复：清理整个进程树。',
  '',
  '2. **启动阶段收到取消通知。**  ',
  '   证据：[src/server.py:530](/home/jewel/github/antigravity-agent-room/src/server.py:530)。  ',
  '   修复：重新检查取消状态。',
  '',
  '## 中',
  '',
  '3. **钩子会持久化凭据。**  ',
  '   证据：[scripts/hook_report.py:35](/home/jewel/github/antigravity-agent-room/scripts/hook_report.py:35)。',
  '',
  '| 字段 | 说明 |',
  '| --- | --- |',
  '| `rev` | 游标 |',
].join('\n');

const blocks = parseMarkdownBlocks(sampleReview);
assert.strictEqual(blocks[0].type, 'heading');
assert.strictEqual(blocks[0].text, '高');
assert.strictEqual(blocks[1].type, 'ol');
assert.strictEqual(blocks[1].start, 1);
assert.strictEqual(blocks[1].items.length, 2);
assert.strictEqual(blocks[1].items[0].value, 1);
assert.strictEqual(blocks[1].items[1].value, 2);
assert.ok(blocks[1].items[0].raw.includes('证据：'));
assert.ok(blocks[1].items[0].raw.includes('修复：'));

assert.strictEqual(blocks[2].type, 'heading');
assert.strictEqual(blocks[2].text, '中');
assert.strictEqual(blocks[3].type, 'ol');
assert.strictEqual(blocks[3].start, 3);
assert.strictEqual(blocks[3].items[0].value, 3);

assert.strictEqual(blocks[4].type, 'table');
assert.deepStrictEqual(blocks[4].headers, ['字段', '说明']);
assert.strictEqual(blocks[4].rows.length, 1);

// 4. Inline link & XSS URL classification
const inlineTokens = parseInlineMarkdown('证据：[src/agent_runner.py:172](/home/jewel/github/antigravity-agent-room/src/agent_runner.py:172)、`ok`');
const linkTok = inlineTokens.find(t => t.type === 'link');
assert.ok(linkTok);
assert.strictEqual(linkTok.label, 'src/agent_runner.py:172');
const fileHref = classifyHref(linkTok.href);
assert.strictEqual(fileHref.kind, 'file');
assert.strictEqual(fileHref.uri, 'file:///home/jewel/github/antigravity-agent-room/src/agent_runner.py');

assert.strictEqual(classifyHref('javascript:alert(1)').kind, 'blocked');
assert.strictEqual(classifyHref('https://example.com').kind, 'web');

// 5. Multi-agent live bar summary & icon resolution
const singleLive = formatLiveBarSummary([{ agent: 'claude', agent_display_name: 'Claude', elapsed_seconds: 18.2, last_activity: '运行中 · Bash' }], null);
assert.strictEqual(singleLive.label, 'Claude 运行中 (18s)');
assert.strictEqual(singleLive.detail, '运行中 · Bash');
const multiLive = formatLiveBarSummary([
  { agent: 'codex', agent_display_name: 'Codex', elapsed_seconds: 12, last_activity: 'cmd 1' },
  { agent: 'claude', agent_display_name: 'Claude', elapsed_seconds: 25, last_activity: 'cmd 2' },
], null);
assert.strictEqual(multiLive.label, 'Codex、Claude 运行中 (25s)');
assert.strictEqual(multiLive.detail, 'cmd 2');
assert.strictEqual(resolveAgentIconId('UnknownBot', null), 'default');
assert.strictEqual(resolveAgentIconId('Antigravity', null), 'antigravity');

console.log('JS_PANEL_TESTS_OK');
"""
        )
        proc = subprocess.run([node_bin, "-e", harness], text=True, capture_output=True, check=True)
        self.assertIn("JS_PANEL_TESTS_OK", proc.stdout)

    def test_magpie_style_provider_icon_coverage_guard(self) -> None:
        """Every registered AgentMeta.icon_id and alias MUST have a valid SVG entry in ui/panel.html."""
        html = (ROOT / "ui" / "panel.html").read_text(encoding="utf-8")
        m = re.search(r"<script>(.*)</script>", html, re.DOTALL)
        self.assertIsNotNone(m)
        script_src = m.group(1)

        registry = AgentRegistry()
        metas = [meta.to_dict() for meta in registry.list_metas()]
        self.assertGreaterEqual(len(metas), 4)

        node_bin = shutil.which("node")
        if not node_bin:
            for meta in metas:
                self.assertIn(f"{meta['icon_id']}:", script_src)
            return

        harness = (
            script_src
            + f"""
const assert = require('assert');
const metas = {json.dumps(metas, ensure_ascii=False)};
assert.ok(AGENT_ICONS.antigravity && AGENT_ICONS.antigravity.d.length > 10);
assert.ok(AGENT_ICONS.default && AGENT_ICONS.default.d.length > 10);
for (const meta of metas) {{
  const spec = AGENT_ICONS[meta.icon_id];
  assert.ok(spec, 'Missing AGENT_ICONS entry for ' + meta.icon_id);
  assert.ok(typeof spec.d === 'string' && spec.d.length > 10, 'Invalid SVG path for ' + meta.icon_id);
  assert.ok(typeof spec.fill === 'string' && spec.fill.length > 0, 'Missing fill for ' + meta.icon_id);
  assert.strictEqual(resolveAgentIconId(meta.display_name, null), meta.icon_id);
  assert.strictEqual(resolveAgentIconId('Other', {{ agent: meta.id }}), meta.icon_id);
  for (const alias of meta.aliases) {{
    assert.strictEqual(resolveAgentIconId('Other', {{ agent: alias }}), meta.icon_id);
  }}
}}
console.log('ICON_COVERAGE_OK');
"""
        )
        proc = subprocess.run([node_bin, "-e", harness], text=True, capture_output=True, check=True)
        self.assertIn("ICON_COVERAGE_OK", proc.stdout)


MOCK_CLAUDE_SCRIPT = r"""#!/usr/bin/env python3
import json
import os
import sys
import time

if "--version" in sys.argv:
    print("2.1.341 (Claude Code)")
    sys.exit(0)

args_log = os.environ.get("MOCK_CLAUDE_ARGS_FILE")
if args_log:
    with open(args_log, "w", encoding="utf-8") as fh:
        json.dump({"argv": sys.argv[1:], "has_claudecode": "CLAUDECODE" in os.environ}, fh)

mode = os.environ.get("MOCK_CLAUDE_MODE", "success")
sess = os.environ.get("MOCK_CLAUDE_SESSION", "claude-sess-01")
prompt = sys.stdin.read()

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

emit({"type": "system", "subtype": "init", "session_id": sess, "tools": ["Read", "Bash", "Edit"]})

if mode == "success":
    emit({
        "type": "assistant",
        "session_id": sess,
        "message": {
            "role": "assistant",
            "content": [
                {"type": "tool_use", "id": "tu-bash-1", "name": "Bash", "input": {"command": "git status"}},
                {"type": "tool_use", "id": "tu-edit-1", "name": "Edit", "input": {"file_path": "src/foo.py"}},
            ],
        },
    })
    emit({
        "type": "user",
        "session_id": sess,
        "message": {
            "role": "user",
            "content": [
                {"type": "tool_result", "tool_use_id": "tu-bash-1", "content": "On branch main\n", "is_error": False},
                {"type": "tool_result", "tool_use_id": "tu-edit-1", "content": [{"type": "text", "text": "Updated src/foo.py"}], "is_error": False},
            ],
        },
    })
    reply = "Claude reply for: " + prompt.splitlines()[-1]
    emit({
        "type": "assistant",
        "session_id": sess,
        "message": {"role": "assistant", "content": [{"type": "text", "text": reply}]},
    })
    emit({
        "type": "result",
        "subtype": "success",
        "session_id": sess,
        "is_error": False,
        "result": reply,
        "total_cost_usd": 0.0123,
        "duration_ms": 1400,
        "usage": {"input_tokens": 200, "output_tokens": 55},
    })
    sys.exit(0)

if mode == "error":
    emit({"type": "result", "subtype": "error_during_execution", "session_id": sess, "is_error": True, "errors": ["Permission denied"]})
    sys.exit(1)

if mode == "slow":
    emit({
        "type": "assistant",
        "session_id": sess,
        "message": {"role": "assistant", "content": [{"type": "tool_use", "id": "tu-slow", "name": "Bash", "input": {"command": "sleep 30"}}]},
    })
    for _ in range(80):
        time.sleep(0.15)
    emit({"type": "result", "subtype": "success", "session_id": sess, "is_error": False, "result": "done slow"})
    sys.exit(0)

sys.exit(2)
"""


MOCK_OPENCODE_SCRIPT = r"""#!/usr/bin/env python3
import json
import os
import sys
import time

if "--version" in sys.argv:
    print("opencode v2.0.30")
    sys.exit(0)

args_log = os.environ.get("MOCK_OPENCODE_ARGS_FILE")
if args_log:
    with open(args_log, "w", encoding="utf-8") as fh:
        json.dump({"argv": sys.argv[1:]}, fh)

mode = os.environ.get("MOCK_OPENCODE_MODE", "success")
sess = os.environ.get("MOCK_OPENCODE_SESSION", "ses_oc_123456")
prompt = sys.stdin.read()

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

emit({"type": "step_start", "timestamp": 1767036059000, "sessionID": sess, "part": {"id": "prt_s1", "type": "step-start"}})

if mode == "success":
    emit({
        "type": "tool_use",
        "timestamp": 1767036061200,
        "sessionID": sess,
        "part": {
            "id": "prt_t1",
            "type": "tool-use",
            "callID": "call_bash_1",
            "tool": "bash",
            "state": {
                "status": "completed",
                "input": {"command": "pytest -q"},
                "output": "3 passed\n",
                "metadata": {"exit": 0},
                "time": {"start": 1767036060000, "end": 1767036061200},
            },
        },
    })
    emit({
        "type": "tool_use",
        "timestamp": 1767036062000,
        "sessionID": sess,
        "part": {
            "id": "prt_t2",
            "type": "tool-use",
            "callID": "call_edit_1",
            "tool": "edit",
            "state": {
                "status": "completed",
                "input": {"filePath": "app.py"},
                "output": "ok",
                "time": {"start": 1767036061500, "end": 1767036062000},
            },
        },
    })
    emit({
        "type": "text",
        "timestamp": 1767036062500,
        "sessionID": sess,
        "part": {"id": "prt_txt1", "type": "text", "text": "OpenCode reply for: " + prompt.splitlines()[-1]},
    })
    emit({
        "type": "step_finish",
        "timestamp": 1767036063000,
        "sessionID": sess,
        "part": {"id": "prt_f1", "type": "step-finish", "reason": "stop", "tokens": {"input": 80, "output": 20, "total": 100}, "cost": 0.002},
    })
    sys.exit(0)

if mode == "error":
    emit({"type": "error", "sessionID": sess, "error": {"name": "ProviderError", "data": {"message": "Rate limited"}}})
    sys.exit(1)

if mode == "slow":
    for _ in range(80):
        time.sleep(0.15)
    sys.exit(0)

sys.exit(2)
"""


MOCK_PI_SCRIPT = r"""#!/usr/bin/env python3
import json
import os
import sys
import time

if "--version" in sys.argv:
    print("pi 0.42.0")
    sys.exit(0)

args_log = os.environ.get("MOCK_PI_ARGS_FILE")
if args_log:
    with open(args_log, "w", encoding="utf-8") as fh:
        json.dump({"argv": sys.argv[1:]}, fh)

mode = os.environ.get("MOCK_PI_MODE", "success")
sess = os.environ.get("MOCK_PI_SESSION", "pi-sess-9999")
prompt = sys.stdin.read()

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

emit({"type": "session", "version": 3, "id": sess, "cwd": os.getcwd()})

if mode == "success":
    emit({"type": "tool_execution_start", "toolCallId": "tc1", "toolName": "bash", "args": {"command": "ls -la"}})
    emit({"type": "tool_execution_update", "toolCallId": "tc1", "toolName": "bash", "partialResult": "README.md\n"})
    emit({"type": "tool_execution_end", "toolCallId": "tc1", "toolName": "bash", "result": {"content": [{"type": "text", "text": "README.md\nsrc/"}]}, "isError": False, "durationMs": 600})
    emit({"type": "tool_execution_start", "toolCallId": "tc2", "toolName": "write", "args": {"path": "notes.md"}})
    emit({"type": "tool_execution_end", "toolCallId": "tc2", "toolName": "write", "result": "written", "isError": False, "durationMs": 200})
    emit({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "content": [{"type": "text", "text": "Pi reply for: " + prompt.splitlines()[-1]}],
            "usage": {"input_tokens": 50, "output_tokens": 25},
            "stopReason": "stop",
        },
    })
    emit({"type": "agent_end", "messages": []})
    sys.exit(0)

if mode == "error":
    emit({"type": "message_end", "message": {"role": "assistant", "content": [], "stopReason": "error", "errorMessage": "Upstream Pi failure"}})
    sys.exit(1)

if mode == "slow":
    emit({"type": "tool_execution_start", "toolCallId": "tc-slow", "toolName": "bash", "args": {"command": "sleep 30"}})
    for _ in range(80):
        time.sleep(0.15)
    sys.exit(0)

sys.exit(2)
"""


def _write_exec_script(path: Path, body: str) -> Path:
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return path


class MultiProviderAdapterTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmpdir = Path(self._tmp.name)
        self.workspace = self.tmpdir / "repo"
        self.workspace.mkdir()
        self.mock_codex = make_mock_codex(self.tmpdir)
        self.mock_claude = _write_exec_script(self.tmpdir / "mock_claude", MOCK_CLAUDE_SCRIPT)
        self.mock_opencode = _write_exec_script(self.tmpdir / "mock_opencode", MOCK_OPENCODE_SCRIPT)
        self.mock_pi = _write_exec_script(self.tmpdir / "mock_pi", MOCK_PI_SCRIPT)
        self.agent_paths = {
            "codex": str(self.mock_codex),
            "claude": str(self.mock_claude),
            "opencode": str(self.mock_opencode),
            "pi": str(self.mock_pi),
        }

    def tearDown(self) -> None:
        for k in (
            "MOCK_CODEX_MODE",
            "MOCK_CLAUDE_MODE",
            "MOCK_CLAUDE_ARGS_FILE",
            "MOCK_OPENCODE_MODE",
            "MOCK_OPENCODE_ARGS_FILE",
            "MOCK_PI_MODE",
            "MOCK_PI_ARGS_FILE",
            "CLAUDECODE",
            "AGENT_ROOM_DEFAULT_AGENT",
            "AGENT_ROOM_OPENCODE_AUTO",
        ):
            os.environ.pop(k, None)
        self._tmp.cleanup()

    def test_claude_adapter_review_work_resume_error_and_env_scrub(self) -> None:
        args_file = self.tmpdir / "claude_args.json"
        os.environ["MOCK_CLAUDE_MODE"] = "success"
        os.environ["MOCK_CLAUDE_ARGS_FILE"] = str(args_file)
        os.environ["CLAUDECODE"] = "1"
        events = EventStore(data_dir=self.tmpdir / "claude_data")
        turns = TurnManager(events, default_workspace=self.workspace, agent_paths=self.agent_paths, allow_edits=True)

        # 1. Review mode enforces plan + disallowedTools and strips CLAUDECODE
        rec = turns.start_turn({"agent": "cc", "message": "review auth", "mode": "review"})
        self.assertTrue(rec.done_event.wait(timeout=10))
        self.assertEqual(rec.status, "completed")
        self.assertEqual(rec.agent, "claude")
        self.assertEqual(rec.agent_display_name, "Claude")
        self.assertEqual(rec.thread_id, "claude-sess-01")
        self.assertEqual(rec.resume_command, "claude --resume claude-sess-01")
        self.assertEqual(len(rec.answers), 1)  # Must NOT duplicate text from assistant + result
        self.assertIn("Claude reply for: review auth", rec.answers[0])
        self.assertEqual(rec.changed_files, ["src/foo.py"])
        self.assertEqual(rec.tool_count, 2)
        self.assertEqual(rec.usage["cost_usd"], 0.0123)

        recorded = json.loads(args_file.read_text(encoding="utf-8"))
        self.assertFalse(recorded["has_claudecode"])
        self.assertIn("--permission-mode", recorded["argv"])
        self.assertIn("plan", recorded["argv"])
        self.assertIn("--disallowedTools", recorded["argv"])

        # 2. Work mode with resume & model
        rec_work = turns.start_turn({
            "agent": "claude",
            "message": "apply fix",
            "mode": "work",
            "model": "sonnet",
            "thread_id": "claude-sess-01",
        })
        self.assertTrue(rec_work.done_event.wait(timeout=10))
        self.assertEqual(rec_work.status, "completed")
        recorded_w = json.loads(args_file.read_text(encoding="utf-8"))
        self.assertIn("acceptEdits", recorded_w["argv"])
        self.assertIn("--resume", recorded_w["argv"])
        self.assertIn("claude-sess-01", recorded_w["argv"])
        self.assertIn("--model", recorded_w["argv"])
        self.assertIn("sonnet", recorded_w["argv"])

        # 3. Error result fails cleanly
        os.environ["MOCK_CLAUDE_MODE"] = "error"
        rec_err = turns.start_turn({"agent": "claude", "message": "fail me", "mode": "review"})
        self.assertTrue(rec_err.done_event.wait(timeout=10))
        self.assertEqual(rec_err.status, "failed")
        self.assertIn("Permission denied", rec_err.error)

    def test_opencode_adapter_review_work_resume_and_error(self) -> None:
        args_file = self.tmpdir / "opencode_args.json"
        os.environ["MOCK_OPENCODE_MODE"] = "success"
        os.environ["MOCK_OPENCODE_ARGS_FILE"] = str(args_file)
        events = EventStore(data_dir=self.tmpdir / "oc_data")
        turns = TurnManager(events, default_workspace=self.workspace, agent_paths=self.agent_paths, allow_edits=True)

        rec = turns.start_turn({"agent": "oc", "message": "audit api", "mode": "review"})
        self.assertTrue(rec.done_event.wait(timeout=10))
        self.assertEqual(rec.status, "completed")
        self.assertEqual(rec.agent, "opencode")
        self.assertEqual(rec.agent_display_name, "OpenCode")
        self.assertEqual(rec.thread_id, "ses_oc_123456")
        self.assertEqual(rec.resume_command, "opencode -s ses_oc_123456")
        self.assertIn("OpenCode reply for: audit api", rec.answers[0])
        self.assertEqual(rec.changed_files, ["app.py"])
        self.assertEqual(rec.usage["total_tokens"], 100)

        recorded = json.loads(args_file.read_text(encoding="utf-8"))
        self.assertIn("--format", recorded["argv"])
        self.assertIn("json", recorded["argv"])
        self.assertIn("--agent", recorded["argv"])
        self.assertIn("plan", recorded["argv"])

        tool_events = [e for e in events.snapshot(after_rev=0)["events"] if e["kind"] == "工具"]
        self.assertEqual(len(tool_events), 2)
        self.assertEqual(tool_events[0]["actor"], "OpenCode")
        self.assertEqual(tool_events[0]["meta"]["agent"], "opencode")
        self.assertEqual(tool_events[0]["meta"]["duration_seconds"], 1.2)

        # Work + resume
        rec_w = turns.start_turn({
            "agent": "opencode",
            "message": "patch bug",
            "mode": "work",
            "model": "anthropic/claude-sonnet-4",
            "thread_id": "ses_oc_123456",
        })
        self.assertTrue(rec_w.done_event.wait(timeout=10))
        recorded_w = json.loads(args_file.read_text(encoding="utf-8"))
        self.assertIn("--auto", recorded_w["argv"])
        self.assertIn("--session", recorded_w["argv"])
        self.assertIn("ses_oc_123456", recorded_w["argv"])

        # Error
        os.environ["MOCK_OPENCODE_MODE"] = "error"
        rec_err = turns.start_turn({"agent": "opencode", "message": "fail", "mode": "review"})
        self.assertTrue(rec_err.done_event.wait(timeout=10))
        self.assertEqual(rec_err.status, "failed")
        self.assertIn("Rate limited", rec_err.error)

    def test_pi_adapter_review_work_resume_and_error(self) -> None:
        args_file = self.tmpdir / "pi_args.json"
        os.environ["MOCK_PI_MODE"] = "success"
        os.environ["MOCK_PI_ARGS_FILE"] = str(args_file)
        events = EventStore(data_dir=self.tmpdir / "pi_data")
        turns = TurnManager(events, default_workspace=self.workspace, agent_paths=self.agent_paths, allow_edits=True)

        rec = turns.start_turn({"agent": "pi-coding-agent", "message": "inspect repo", "mode": "review"})
        self.assertTrue(rec.done_event.wait(timeout=10))
        self.assertEqual(rec.status, "completed")
        self.assertEqual(rec.agent, "pi")
        self.assertEqual(rec.agent_display_name, "Pi")
        self.assertEqual(rec.thread_id, "pi-sess-9999")
        self.assertEqual(rec.resume_command, "pi --session pi-sess-9999")
        self.assertIn("Pi reply for: inspect repo", rec.answers[0])
        self.assertEqual(rec.changed_files, ["notes.md"])

        recorded = json.loads(args_file.read_text(encoding="utf-8"))
        self.assertIn("--mode", recorded["argv"])
        self.assertIn("json", recorded["argv"])
        self.assertIn("--tools", recorded["argv"])
        self.assertIn("read,grep,find,ls", recorded["argv"])

        # Work + resume omits read-only --tools restriction
        rec_w = turns.start_turn({
            "agent": "pi",
            "message": "edit file",
            "mode": "work",
            "thread_id": "pi-sess-9999",
        })
        self.assertTrue(rec_w.done_event.wait(timeout=10))
        recorded_w = json.loads(args_file.read_text(encoding="utf-8"))
        self.assertNotIn("--tools", recorded_w["argv"])
        self.assertIn("--session", recorded_w["argv"])
        self.assertIn("pi-sess-9999", recorded_w["argv"])

        # Error
        os.environ["MOCK_PI_MODE"] = "error"
        rec_err = turns.start_turn({"agent": "pi", "message": "err", "mode": "review"})
        self.assertTrue(rec_err.done_event.wait(timeout=10))
        self.assertEqual(rec_err.status, "failed")
        self.assertIn("Upstream Pi failure", rec_err.error)

    def test_agent_providers_mcp_tool_and_default_precedence(self) -> None:
        os.environ["AGENT_ROOM_DEFAULT_AGENT"] = "claude"
        rooms = RoomManager(data_dir=self.tmpdir / "prov_data")
        turns = TurnManager(default_workspace=self.workspace, agent_paths=self.agent_paths)
        out_buf = io.BytesIO()
        srv = McpServer(
            rooms=rooms,
            turns=turns,
            panel_html_path=ROOT / "ui" / "panel.html",
            stdin=io.BytesIO(),
            stdout=out_buf,
        )
        try:
            srv.handle_message({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
            srv.handle_message({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "agent_providers", "arguments": {}}})
            msgs = {
                m["id"]: m
                for m in (json.loads(l) for l in out_buf.getvalue().decode("utf-8").splitlines() if l.strip())
                if m.get("id") is not None
            }
            tools = {t["name"]: t for t in msgs[1]["result"]["tools"]}
            self.assertIn("agent_providers", tools)
            self.assertIn("agent", tools["agent_turn"]["inputSchema"]["properties"])
            self.assertIn("agent", tools["agent_status"]["inputSchema"]["properties"])
            self.assertIn("agent", tools["agent_cancel"]["inputSchema"]["properties"])

            sc = msgs[2]["result"]["structuredContent"]
            self.assertEqual(sc["default_agent"], "claude")
            by_id = {p["id"]: p for p in sc["providers"]}
            self.assertEqual(set(by_id.keys()), {"codex", "claude", "opencode", "pi"})
            self.assertTrue(by_id["claude"]["default"])
            self.assertTrue(by_id["claude"]["available"])
            self.assertIn("2.1.341", by_id["claude"]["version"])
            self.assertIn("opencode v2.0.30", by_id["opencode"]["version"])
            self.assertIn("pi 0.42.0", by_id["pi"]["version"])

            # Verify structured per-CLI permission model metadata
            self.assertEqual(by_id["codex"]["permissions"]["readonly_mechanism"], "filesystem_sandbox")
            self.assertEqual(by_id["codex"]["permissions"]["work_permission_scope"], "workspace_filesystem_sandbox")
            self.assertEqual(by_id["claude"]["permissions"]["readonly_mechanism"], "permission_mode_and_tool_denylist")
            self.assertEqual(by_id["claude"]["permissions"]["work_permission_scope"], "auto_accept_edits")
            self.assertEqual(by_id["opencode"]["permissions"]["readonly_mechanism"], "agent_policy")
            self.assertEqual(by_id["opencode"]["permissions"]["work_permission_scope"], "auto_approve_not_denied")
            self.assertEqual(by_id["pi"]["permissions"]["readonly_mechanism"], "tool_allowlist")
            self.assertEqual(by_id["pi"]["permissions"]["work_permission_scope"], "cli_default_full_tools")

            # Verify OpenCode --auto opt-out via AGENT_ROOM_OPENCODE_AUTO=false
            oc_adapter = turns.registry.get("opencode")
            self.assertIn("--auto", oc_adapter.build_command(self.agent_paths["opencode"], mode="work"))
            os.environ["AGENT_ROOM_OPENCODE_AUTO"] = "false"
            self.assertNotIn("--auto", oc_adapter.build_command(self.agent_paths["opencode"], mode="work"))
            srv.handle_message({
                "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": {"name": "agent_providers", "arguments": {"include_version": False}},
            })
            result = json.loads(out_buf.getvalue().splitlines()[-1])["result"]
            disabled = next(p for p in result["structuredContent"]["providers"] if p["id"] == "opencode")
            self.assertEqual(disabled["permissions"]["work_permission_scope"], "cli_controlled")
            self.assertIn("已关闭", disabled["permissions"]["work_summary"])
            self.assertIn(disabled["permissions"]["work_summary"], result["content"][0]["text"])
        finally:
            srv.shutdown()


class MultiBotGroupChatTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmpdir = Path(self._tmp.name)
        self.workspace = self.tmpdir / "repo"
        self.workspace.mkdir()
        self.data_dir = self.tmpdir / "plugin_data"
        self.mock_codex = make_mock_codex(self.tmpdir)
        self.mock_claude = _write_exec_script(self.tmpdir / "mock_claude", MOCK_CLAUDE_SCRIPT)
        self.agent_paths = {
            "codex": str(self.mock_codex),
            "claude": str(self.mock_claude),
        }
        self.rooms = RoomManager(data_dir=self.data_dir)
        self.turns = TurnManager(
            default_workspace=self.workspace,
            agent_paths=self.agent_paths,
            allow_edits=True,
            max_concurrent=4,
            state_dir=self.data_dir,
        )
        self.out_buf = io.BytesIO()
        self.server = McpServer(
            rooms=self.rooms,
            turns=self.turns,
            panel_html_path=ROOT / "ui" / "panel.html",
            stdin=io.BytesIO(),
            stdout=self.out_buf,
        )

    def tearDown(self) -> None:
        self.server.shutdown()
        for k in ("MOCK_CODEX_MODE", "MOCK_CLAUDE_MODE"):
            os.environ.pop(k, None)
        self._tmp.cleanup()

    def _wait_reply(self, req_id: int, timeout: float = 10.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.server._write_lock:
                raw = self.out_buf.getvalue()
            for line in raw.decode("utf-8").splitlines():
                if not line.strip():
                    continue
                msg = json.loads(line)
                if msg.get("id") == req_id:
                    return msg
            time.sleep(0.05)
        self.fail(f"Timed out waiting for reply id={req_id}")

    def test_concurrent_first_turns_share_default_room_and_agent_slot(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "slow"
        os.environ["MOCK_CLAUDE_MODE"] = "slow"
        write_session_context(self.data_dir, conversation_id="first", workspace_paths=[str(self.workspace)])
        for i, agent in enumerate(("codex", "claude", "codex"), 1):
            self.server.handle_message({
                "jsonrpc": "2.0", "id": i, "method": "tools/call",
                "params": {"name": "agent_turn", "arguments": {
                    "agent": agent, "message": f"review {i}", "wait_seconds": 0,
                }},
            })
        results = [self._wait_reply(i)["result"] for i in (1, 2, 3)]
        started = [r["structuredContent"] for r in results if not r["isError"]]
        self.assertEqual(len(started), 2, results)
        self.assertEqual({r["agent"] for r in started}, {"codex", "claude"})
        self.assertEqual(len({r["room_id"] for r in started}), 1)
        self.assertIn("already has a running", next(r for r in results if r["isError"])["content"][0]["text"])
        self.assertEqual(self.rooms.count_rooms(), 1)

    def test_same_room_parallel_review_threads_map_live_state_and_cross_agent_work_lock(self) -> None:
        os.environ["MOCK_CODEX_MODE"] = "slow"
        os.environ["MOCK_CLAUDE_MODE"] = "slow"
        write_session_context(self.data_dir, conversation_id="conv-group-1", workspace_paths=[str(self.workspace)])

        # 1. Start Codex AND Claude concurrently in the SAME room in review mode!
        self.server.handle_message({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": {"agent": "codex", "message": "codex review", "mode": "review", "wait_seconds": 0}},
        })
        r_codex = self._wait_reply(1)["result"]["structuredContent"]
        room_id = r_codex["room_id"]

        self.server.handle_message({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "agent_turn", "arguments": {"agent": "claude", "room_id": room_id, "message": "claude review", "mode": "review", "wait_seconds": 0}},
        })
        r_claude = self._wait_reply(2)["result"]["structuredContent"]
        self.assertEqual(r_claude["room_id"], room_id)

        time.sleep(0.35)
        active = self.turns.active_summaries(room_id=room_id)
        self.assertEqual(len(active), 2)
        self.assertEqual({a["agent"] for a in active}, {"codex", "claude"})

        # Room threads map records BOTH agents' sessions inside the same Room!
        room_meta = self.rooms.get_room(room_id)
        self.assertIsNotNone(room_meta)
        assert room_meta is not None
        self.assertIn("codex", room_meta["threads"])
        self.assertIn("claude", room_meta["threads"])

        # Same (room_id, agent) MUST be rejected by Tier 1 lock
        with self.assertRaises(RuntimeError):
            self.turns.start_turn({"agent": "codex", "message": "dup codex", "mode": "review"}, room_id=room_id, event_store=self.rooms.get_store(room_id))

        # Verify Sidecar store.mjs reads BOTH concurrent turns in active_turns!
        node_bin = shutil.which("node")
        if node_bin:
            store_mjs = (ROOT / "sidecars" / "agent_panel" / "store.mjs").as_uri()
            node_check = f"""
import assert from 'node:assert';
import {{ SidecarRoomStore }} from {json.dumps(store_mjs)};
const st = new SidecarRoomStore({json.dumps(str(self.data_dir))});
const snap = st.getSnapshot({{ conversationId: 'conv-group-1', roomId: {json.dumps(room_id)} }});
assert.strictEqual(snap.active_turns.length, 2);
assert.strictEqual(snap.rooms[0].running, true);
assert.strictEqual(snap.rooms[0].running_agents.length, 2);
console.log('MULTI_LIVE_OK');
"""
            p_node = subprocess.run([node_bin, "--input-type=module", "-e", node_check], text=True, capture_output=True, check=True)
            self.assertIn("MULTI_LIVE_OK", p_node.stdout)

        # Ambiguous agent_cancel(room_id=...) without agent MUST raise ValueError
        with self.assertRaises(ValueError):
            self.turns.cancel(room_id=room_id)

        # Cross-process room-wide panel_api.py cancel stops BOTH running agents cleanly (no race!)
        panel_api = str(ROOT / "scripts" / "panel_api.py")
        p_cancel = subprocess.run(
            [sys.executable, panel_api, "cancel", "--data-dir", str(self.data_dir), "--conversation-id", "conv-group-1", "--room-id", room_id],
            text=True, capture_output=True, check=True,
        )
        self.assertTrue(json.loads(p_cancel.stdout)["cancelled"])
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and self.turns.is_room_running(room_id):
            time.sleep(0.05)
        self.assertFalse(self.turns.is_room_running(room_id))

        # 2. Cross-agent Tier 3 lock: Codex in mode='work' blocks Claude mode='work' on the SAME workspace!
        store_w1 = self.rooms.get_store(room_id)
        w_codex = self.turns.start_turn({"agent": "codex", "message": "edit", "mode": "work"}, room_id=room_id, event_store=store_w1)
        time.sleep(0.2)
        with self.assertRaises(RuntimeError) as ctx:
            self.turns.start_turn(
                {"agent": "claude", "message": "conflict edit", "mode": "work"},
                room_id="rm-other-work",
                event_store=EventStore(data_dir=self.tmpdir / "other_work"),
            )
        self.assertIn("Parallel `work` edits", str(ctx.exception))

        # Claude in mode='review' on the SAME workspace IS allowed while Codex runs work!
        r_claude_ro = self.turns.start_turn({"agent": "claude", "message": "read only check", "mode": "review"}, room_id=room_id, event_store=store_w1)
        time.sleep(0.2)
        self.assertEqual(r_claude_ro.status, "running")
        self.turns.shutdown()
        self.assertTrue(w_codex.done_event.wait(timeout=5))
        self.assertTrue(r_claude_ro.done_event.wait(timeout=5))

    def test_legacy_v03_rooms_json_backward_compat_threads_map(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp) / "compat"
            d.mkdir()
            (d / "rooms.json").write_text(
                json.dumps(
                    {
                        "rooms": {
                            "rm-old1": {
                                "room_id": "rm-old1",
                                "title": "Legacy Room",
                                "workspace": str(self.workspace),
                                "conversation_id": "conv-old",
                                "thread_id": "11111111-2222-3333-4444-555555555555",
                                "started": True,
                                "created_at": "2026-12-09T00:00:00Z",
                                "updated_at": "2026-12-09T00:01:00Z",
                            }
                        },
                        "active_by_conversation": {"conv-old": "rm-old1"},
                        "focused_room_id": "rm-old1",
                    }
                ),
                encoding="utf-8",
            )
            rm = RoomManager(data_dir=d)
            meta = rm.get_room("rm-old1")
            self.assertIsNotNone(meta)
            assert meta is not None
            self.assertEqual(meta["default_agent"], "codex")
            self.assertEqual(meta["threads"], {"codex": "11111111-2222-3333-4444-555555555555"})
            rm.bind_thread("rm-old1", "claude-sess-new", agent="claude")
            updated = rm.get_room("rm-old1")
            assert updated is not None
            self.assertEqual(updated["threads"]["codex"], "11111111-2222-3333-4444-555555555555")
            self.assertEqual(updated["threads"]["claude"], "claude-sess-new")
            self.assertEqual(updated["default_agent"], "codex")


if __name__ == "__main__":
    unittest.main()
