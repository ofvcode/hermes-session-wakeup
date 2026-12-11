"""Unit and integration tests for hermes-session-wakeup.

Runs with stdlib ``python3 -m unittest -v`` or ``pytest -q``.
"""

from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_plugin_pkg():
    pkg_name = "hermes_session_wakeup_testpkg"
    if pkg_name in sys.modules:
        return sys.modules[pkg_name]
    spec = importlib.util.spec_from_file_location(
        pkg_name,
        REPO_ROOT / "__init__.py",
        submodule_search_locations=[str(REPO_ROOT)],
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[pkg_name] = mod
    spec.loader.exec_module(mod)
    return mod


plugin_mod = _load_plugin_pkg()
sched_mod = sys.modules["hermes_session_wakeup_testpkg.scheduler"]


class _FakeContext:
    def __init__(self, db_path: Path) -> None:
        self.plugin_id = "session-wakeup"
        self._config = {"db_path": str(db_path)}
        self.tools: Dict[str, Callable] = {}
        self.hooks: Dict[str, Callable] = {}
        self.commands: Dict[str, Callable] = {}
        self.cli_commands: Dict[str, Any] = {}
        self.prompt_sections: Dict[str, str] = {}
        self.unload_callbacks: List[Callable] = []
        self.injected: List[Dict[str, Any]] = []

    def get_config(self, key: str, default: Any = None) -> Any:
        return self._config.get(key, default)

    def session_surface(self) -> str:
        return "telegram"

    def on_unload(self, cb: Callable[[], None]) -> None:
        self.unload_callbacks.append(cb)

    def register_tool(self, name: str, toolset: str, schema: dict, handler: Callable, **_: Any) -> None:
        self.tools[name] = handler

    def register_hook(self, hook_name: str, callback: Callable, **_: Any) -> None:
        self.hooks[hook_name] = callback

    def register_system_prompt_section(self, id: str, content: str, **_: Any) -> None:
        self.prompt_sections[id] = content

    def register_command(self, name: str, handler: Callable, **_: Any) -> None:
        self.commands[name] = handler

    def register_cli_command(self, name: str, **kw: Any) -> None:
        self.cli_commands[name] = kw

    def inject_message(self, content: str, role: str = "user", *, session_key: Optional[str] = None) -> bool:
        self.injected.append({"content": content, "role": role, "session_key": session_key})
        return True


class SessionWakeupTests(unittest.TestCase):
    def test_parse_wakeup_time_variants(self):
        base = 1_800_000_000.0
        self.assertAlmostEqual(sched_mod.parse_wakeup_time(delay_seconds=45, now=base), base + 45)
        self.assertAlmostEqual(sched_mod.parse_wakeup_time(in_minutes=15, now=base), base + 900)
        self.assertAlmostEqual(sched_mod.parse_wakeup_time(in_hours=2, now=base), base + 7200)
        self.assertAlmostEqual(sched_mod.parse_wakeup_time(at="1h30m", now=base), base + 5400)
        self.assertAlmostEqual(sched_mod.parse_wakeup_time(at="+45s", now=base), base + 45)
        self.assertGreater(sched_mod.parse_wakeup_time(at="2026-12-15T10:00:00+00:00", now=base), 0)
        self.assertGreater(sched_mod.parse_wakeup_time(at="11:59 PM", now=base), base)
        with self.assertRaises(ValueError):
            sched_mod.parse_wakeup_time(at="not-a-time", now=base)

    def test_store_schedule_update_cancel_and_reply_window(self):
        with tempfile.TemporaryDirectory() as d:
            store = sched_mod.WakeupStore(Path(d) / "wakeups.db")
            now = time.time()

            item = store.schedule(
                session_id="sess_1",
                session_key="agent:main:telegram:dm:42",
                surface="telegram",
                fire_at=now + 7200,
                reason="Morning ping",
                cancel_on_user_reply=True,
                cancel_on_reply_after=now + 3600,
                now=now,
            )
            self.assertEqual(item["status"], "pending")
            self.assertTrue(item["cancelOnUserReply"])

            # Reply BEFORE cancel_on_reply_after keeps it armed
            cancelled, remaining = store.on_user_reply("agent:main:telegram:dm:42", now=now + 600)
            self.assertEqual(cancelled, 0)
            self.assertEqual(len(remaining), 1)

            # Reply AFTER cancel_on_reply_after cancels it
            cancelled, remaining = store.on_user_reply("agent:main:telegram:dm:42", now=now + 3700)
            self.assertEqual(cancelled, 1)
            self.assertEqual(remaining, [])

            # Schedule + update in place
            item2 = store.schedule(
                session_id="sess_1",
                session_key="agent:main:telegram:dm:42",
                fire_at=now + 1200,
                reason="Check deploy",
                every_minutes=15,
                until_at=now + 7200,
                now=now,
            )
            updated = store.update(
                item2["id"],
                session_id="agent:main:telegram:dm:42",
                reason="Check production deploy",
                clear_interval=True,
                clear_until=True,
                now=now,
            )
            self.assertIsNotNone(updated)
            assert updated is not None
            self.assertEqual(updated["reason"], "Check production deploy")
            self.assertIsNone(updated["everyMinutes"])
            self.assertIsNone(updated["untilAt"])

    def test_store_interval_auto_rearm_and_hop_limit(self):
        with tempfile.TemporaryDirectory() as d:
            store = sched_mod.WakeupStore(Path(d) / "wakeups.db")
            now = time.time()

            first = store.schedule(
                session_id="sess_watch",
                session_key="agent:main:discord:ch:9",
                fire_at=now + 900,
                reason="Watch CI",
                every_minutes=15,
                until_at=now + 4000,
                max_hops=2,
                now=now,
            )
            due, missed = store.claim_due(now=now + 905)
            self.assertEqual(len(due), 1)
            self.assertEqual(due[0]["id"], first["id"])
            self.assertEqual(missed, [])

            second = store.mark_fired(first["id"], first["sessionId"], first["hopCount"], now=now + 905)
            self.assertIsNotNone(second)
            assert second is not None
            self.assertEqual(second["hopCount"], 2)
            self.assertAlmostEqual(second["fireAt"], first["fireAt"] + 900)

            due2, _ = store.claim_due(now=second["fireAt"] + 1)
            self.assertEqual(len(due2), 1)
            third = store.mark_fired(
                second["id"], second["sessionId"], second["hopCount"], now=second["fireAt"] + 1
            )
            self.assertIsNone(third)

    def test_store_crash_recovery_and_retry(self):
        with tempfile.TemporaryDirectory() as d:
            db_file = Path(d) / "wakeups.db"
            store = sched_mod.WakeupStore(db_file)
            now = time.time()

            item = store.schedule(session_id="sess_r", fire_at=now + 30, reason="Retry me", now=now)
            due, _ = store.claim_due(now=now + 35)
            self.assertEqual(len(due), 1)

            # Reopening WakeupStore recovers 'firing' rows back to 'pending'
            store2 = sched_mod.WakeupStore(db_file)
            recovered = store2.get(item["id"])
            assert recovered is not None
            self.assertEqual(recovered["status"], "pending")

            r1 = store2.schedule_retry(item["id"], "host unavailable")
            assert r1 is not None
            self.assertEqual(r1["retryCount"], 1)
            r2 = store2.schedule_retry(item["id"], "host unavailable")
            assert r2 is not None
            self.assertEqual(r2["retryCount"], 2)
            self.assertIsNone(store2.schedule_retry(item["id"], "host unavailable"))
            final = store2.get(item["id"])
            assert final is not None
            self.assertEqual(final["status"], "missed")

    def test_scheduler_fires_on_due_wakeup(self):
        with tempfile.TemporaryDirectory() as d:
            store = sched_mod.WakeupStore(Path(d) / "sched.db")
            fired_event = threading.Event()
            fired_items: List[Dict[str, Any]] = []

            def on_fire(item: Dict[str, Any]) -> bool:
                fired_items.append(item)
                fired_event.set()
                return True

            sched = sched_mod.WakeupScheduler(store, on_fire=on_fire)
            sched.start()
            try:
                now = time.time()
                store.schedule(
                    session_id="sess_live",
                    session_key="agent:main:telegram:dm:1",
                    fire_at=now + 0.2,
                    reason="Fire immediately",
                    now=now - 15.0,
                )
                sched.poke()
                self.assertTrue(fired_event.wait(timeout=3.0))
                self.assertEqual(len(fired_items), 1)
                self.assertEqual(fired_items[0]["reason"], "Fire immediately")
            finally:
                sched.stop()

    def test_plugin_register_tool_hooks_and_commands(self):
        with tempfile.TemporaryDirectory() as d:
            ctx = _FakeContext(Path(d) / "plugin.db")
            plugin_mod.register(ctx)
            try:
                self.assertIn("session_wakeup", ctx.tools)
                self.assertIn("wakeup", ctx.commands)
                self.assertIn("wakeup", ctx.cli_commands)
                self.assertIn("post_gateway_admission", ctx.hooks)
                self.assertIn("pre_llm_call", ctx.hooks)
                self.assertIn("on_session_reset", ctx.hooks)
                self.assertIn("on_session_delete", ctx.hooks)
                self.assertIn("session-wakeup-guidance", ctx.prompt_sections)

                tool = ctx.tools["session_wakeup"]
                res = json.loads(
                    tool(
                        {
                            "action": "schedule",
                            "in_minutes": 30,
                            "reason": "Check deployment health",
                            "cancel_on_user_reply": True,
                        },
                        session_id="s1",
                        conversation_id="agent:main:telegram:dm:99",
                        platform="telegram",
                    )
                )
                self.assertTrue(res["ok"])
                wid = res["wakeup"]["id"]
                self.assertEqual(res["wakeup"]["sessionKey"], "agent:main:telegram:dm:99")

                slash_out = ctx.commands["wakeup"]("list", session_key="agent:main:telegram:dm:99")
                self.assertIn(wid, slash_out)
                self.assertIn("Check deployment health", slash_out)

                upd = json.loads(
                    tool(
                        {"action": "update", "wakeup_id": wid, "reason": "Check prod rollout"},
                        session_id="s1",
                        conversation_id="agent:main:telegram:dm:99",
                    )
                )
                self.assertTrue(upd["ok"])
                self.assertEqual(upd["wakeup"]["reason"], "Check prod rollout")

                ctx.hooks["post_gateway_admission"](session_key="agent:main:telegram:dm:99")
                listed = json.loads(
                    tool(
                        {"action": "list"},
                        session_id="s1",
                        conversation_id="agent:main:telegram:dm:99",
                    )
                )
                self.assertEqual(listed["wakeups"], [])
            finally:
                for cb in reversed(ctx.unload_callbacks):
                    cb()


if __name__ == "__main__":
    unittest.main()
