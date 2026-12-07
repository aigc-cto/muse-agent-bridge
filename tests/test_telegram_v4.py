"""Offline tests for bridge v4 (quarantine, sender classification,
retry cap, stale handling, watchdog).

No Telegram calls, no credentials, no external sender: the send
command is always a fake script or a mocked runner.
"""
import json
import os
import stat
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from bridge_core import queue as queue_core
from bridge_core import telegram
from bridge_core import watchdog
from bridge_core.store import JsonStateStore


def _enqueue_first(store):
    # One item only: claim_batch takes a whole lane, so a second
    # item in the same lane must be enqueued after the first claim,
    # or the first claim would take both.
    with store.transaction() as state:
        queue_core.enqueue(
            state, platform="telegram", external_id=1,
            chat_id=100, chat_type="supergroup", sender_id=7,
            text="first",
        )


def _enqueue_second(store):
    with store.transaction() as state:
        queue_core.enqueue(
            state, platform="telegram", external_id=2,
            chat_id=100, chat_type="supergroup", sender_id=8,
            text="second",
        )


class V4QueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "state.json"
        self.store = JsonStateStore(self.path)
        _enqueue_first(self.store)

    def item(self, external_id):
        return queue_core.find_item(self.store.load(), "telegram", external_id)

    def claim_first(self):
        with self.store.transaction() as state:
            batch = queue_core.claim_batch(state, platform="telegram")
        return batch["claim_token"]

    def test_sending_overdue_moves_to_quarantine_and_frees_lane(self):
        token = self.claim_first()
        with self.store.transaction() as state:
            self.assertTrue(
                queue_core.mark_sending(state, "telegram", 1, token)
            )
            item = queue_core.find_item(state, "telegram", 1)
            item["sending_deadline"] = time.time() - 1
        _enqueue_second(self.store)
        with self.store.transaction() as state:
            batch = queue_core.claim_batch(state, platform="telegram")
        self.assertIsNotNone(batch)
        self.assertEqual([i["external_id"] for i in batch["items"]], ["2"])
        quarantined = self.item(1)
        self.assertEqual(quarantined["status"], queue_core.QUARANTINED)
        self.assertEqual(quarantined["quarantine_reason"], "send-unknown")
        self.assertEqual(quarantined["claim_token"], token)

    def test_quarantined_item_never_reclaimed_or_resent(self):
        token = self.claim_first()
        with self.store.transaction() as state:
            queue_core.mark_sending(state, "telegram", 1, token)
            item = queue_core.find_item(state, "telegram", 1)
            item["sending_deadline"] = time.time() - 1
            queue_core.quarantine_overdue(state, now=time.time())
        _enqueue_second(self.store)
        with self.store.transaction() as state:
            batch = queue_core.claim_batch(state, platform="telegram")
        self.assertEqual([i["external_id"] for i in batch["items"]], ["2"])
        # Release the second item and claim again: the quarantined
        # item is still never selected.
        with self.store.transaction() as state:
            self.assertTrue(
                queue_core.release(
                    state, "telegram", 2, batch["claim_token"]
                )
            )
        with self.store.transaction() as state:
            batch = queue_core.claim_batch(state, platform="telegram")
        self.assertEqual([i["external_id"] for i in batch["items"]], ["2"])
        self.assertEqual(self.item(1)["status"], queue_core.QUARANTINED)

    def test_quarantine_close_requires_evidence(self):
        token = self.claim_first()
        with self.store.transaction() as state:
            queue_core.mark_sending(state, "telegram", 1, token)
            queue_core.quarantine_item(
                state, "telegram", 1, token, "send-unknown"
            )
        with self.store.transaction() as state:
            self.assertFalse(
                queue_core.mark_done(
                    state, "telegram", 1, token, reason="superseded"
                )
            )
            self.assertTrue(
                queue_core.mark_done(
                    state, "telegram", 1, token,
                    reason="superseded", evidence="msg 204",
                )
            )
        self.assertEqual(self.item(1)["status"], queue_core.DONE)
        self.assertEqual(self.item(1)["done_evidence"], "msg 204")

    def test_quarantine_send_failed_returns_to_pending(self):
        token = self.claim_first()
        with self.store.transaction() as state:
            queue_core.mark_sending(state, "telegram", 1, token)
            queue_core.quarantine_item(
                state, "telegram", 1, token, "send-unknown"
            )
            self.assertTrue(
                queue_core.mark_send_failed(state, "telegram", 1, token)
            )
        item = self.item(1)
        self.assertEqual(item["status"], queue_core.PENDING)
        self.assertIsNone(item["claim_token"])
        self.assertIsNone(item["quarantine_reason"])

    def test_stale_send_moves_to_quarantine(self):
        token = self.claim_first()
        with self.store.transaction() as state:
            item = queue_core.find_item(state, "telegram", 1)
            item["received_at"] = time.time() - 2000
        with mock.patch.dict(
            os.environ, {telegram.SEND_CMD_ENV: "/fake/sender"}
        ):
            with mock.patch.object(
                telegram, "_run_send_command"
            ) as sender:
                result = telegram.send_fenced(
                    self.store, 1, token, 100, "reply"
                )
        sender.assert_not_called()
        self.assertEqual(result, {"ok": False, "stage": "stale"})
        item = self.item(1)
        self.assertEqual(item["status"], queue_core.QUARANTINED)
        self.assertEqual(item["quarantine_reason"], "stale")
        # The lane is free for the next item.
        _enqueue_second(self.store)
        with self.store.transaction() as state:
            batch = queue_core.claim_batch(state, platform="telegram")
        self.assertEqual([i["external_id"] for i in batch["items"]], ["2"])

    def test_rejected_retry_cap(self):
        token = self.claim_first()
        with mock.patch.dict(
            os.environ, {telegram.SEND_CMD_ENV: "/fake/sender"}
        ):
            with mock.patch.object(
                telegram, "_run_send_command",
                return_value=("rejected", None),
            ):
                result = telegram.send_fenced(
                    self.store, 1, token, 100, "reply"
                )
        self.assertEqual(result, {"ok": False, "stage": "rejected"})
        item = self.item(1)
        self.assertEqual(item["status"], queue_core.PENDING)
        self.assertEqual(item["auto_resends"], 1)
        # Fresh claim, second rejection quarantines instead of looping.
        with self.store.transaction() as state:
            batch = queue_core.claim_batch(state, platform="telegram")
        token2 = batch["claim_token"]
        with mock.patch.dict(
            os.environ, {telegram.SEND_CMD_ENV: "/fake/sender"}
        ):
            with mock.patch.object(
                telegram, "_run_send_command",
                return_value=("rejected", None),
            ):
                result = telegram.send_fenced(
                    self.store, 1, token2, 100, "reply"
                )
        self.assertEqual(
            result, {"ok": False, "stage": "rejected-quarantined"}
        )
        item = self.item(1)
        self.assertEqual(item["status"], queue_core.QUARANTINED)
        self.assertEqual(item["quarantine_reason"], "rejected-twice")


class SendCommandClassificationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.dir = Path(self.temp.name)

    def write_cmd(self, body):
        path = self.dir / "fake-sender"
        path.write_text(
            "#!/usr/bin/env python3\nimport sys\n" + body,
            encoding="utf-8",
        )
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
        return str(path)

    def test_rejected_marker(self):
        cmd = self.write_cmd(
            "print('rejected: 403 Forbidden', file=sys.stderr)\n"
            "sys.exit(1)\n"
        )
        self.assertEqual(
            telegram._run_send_command(cmd, 100, "hi"), ("rejected", None)
        )

    def test_not_sent_marker(self):
        cmd = self.write_cmd(
            "print('not-sent: Connection refused', file=sys.stderr)\n"
            "sys.exit(1)\n"
        )
        self.assertEqual(
            telegram._run_send_command(cmd, 100, "hi"), ("rejected", None)
        )

    def test_unknown_marker(self):
        cmd = self.write_cmd(
            "print('unknown: timeout', file=sys.stderr)\n"
            "sys.exit(1)\n"
        )
        self.assertEqual(
            telegram._run_send_command(cmd, 100, "hi"), ("unknown", None)
        )

    def test_bare_nonzero_exit_stays_unknown(self):
        cmd = self.write_cmd("sys.exit(3)\n")
        self.assertEqual(
            telegram._run_send_command(cmd, 100, "hi"), ("unknown", None)
        )

    def test_traceback_stays_unknown(self):
        cmd = self.write_cmd("raise ConnectionError('lost response')\n")
        self.assertEqual(
            telegram._run_send_command(cmd, 100, "hi"), ("unknown", None)
        )

    def test_success_returns_id(self):
        cmd = self.write_cmd("print('777')\n")
        self.assertEqual(
            telegram._run_send_command(cmd, 100, "hi"), ("sent", "777")
        )


class WatchdogTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.dir = Path(self.temp.name)
        self.path = self.dir / "state.json"
        self.store = JsonStateStore(self.path)
        self.log = self.dir / "sent.log"
        sender = self.dir / "fake-alert-sender"
        sender.write_text(
            "#!/usr/bin/env python3\n"
            "import sys\n"
            "from pathlib import Path\n"
            f"Path({str(self.log)!r}).open('a').write(sys.stdin.read() + chr(10))\n",
            encoding="utf-8",
        )
        sender.chmod(sender.stat().st_mode | stat.S_IXUSR)
        self.sender = str(sender)

    def test_alerts_cover_sending_quarantine_backlog(self):
        now = time.time()
        with self.store.transaction() as state:
            queue_core.enqueue(
                state, platform="telegram", external_id=1,
                chat_id=200, chat_type="supergroup", sender_id=7, text="a",
            )
            batch = queue_core.claim_batch(state, platform="telegram")
            queue_core.mark_sending(
                state, "telegram", 1, batch["claim_token"]
            )
            item = queue_core.find_item(state, "telegram", 1)
            item["sending_deadline"] = now - 1
            item["sending_at"] = now - 700
            for i in range(11):
                queue_core.enqueue(
                    state, platform="telegram", external_id=100 + i,
                    chat_id=100, chat_type="supergroup", sender_id=7,
                    text="backlog",
                )
            # Stalled lane: oldest pending 31 minutes old, nothing in
            # flight in chat 100 (the sending item is in chat 200).
            for item in state["queue"]:
                if item["chat_id"] == 100:
                    item["received_at"] = now - 1900
        state = self.store.load()
        alerts = watchdog.check_alerts(state, now=now)
        keys = [a["key"] for a in alerts]
        self.assertIn("sending", keys)
        self.assertIn("backlog:telegram:100", keys)

    def test_backlog_needs_oldest_over_30min_and_stalled(self):
        now = time.time()

        def keys_for(setup):
            with self.store.transaction() as state:
                state["queue"] = []
                setup(state)
            return [
                a["key"]
                for a in watchdog.check_alerts(self.store.load(), now=now)
            ]

        def fresh_eleven(state):
            for i in range(11):
                queue_core.enqueue(
                    state, platform="telegram", external_id=100 + i,
                    chat_id=100, chat_type="supergroup", sender_id=7,
                    text="x",
                )

        # Fresh burst: count alone never alerts.
        self.assertNotIn("backlog:telegram:100", keys_for(fresh_eleven))

        def aged_eleven(state):
            fresh_eleven(state)
            for item in state["queue"]:
                item["received_at"] = now - 1900

        # 31 minutes old, nothing in flight: stalled, alerts.
        self.assertIn("backlog:telegram:100", keys_for(aged_eleven))

        def aged_but_digesting(state):
            aged_eleven(state)
            item = state["queue"][0]
            item["status"] = queue_core.CLAIMED
            item["claimed_at"] = now

        # Same age, but an item is claimed in the lane: digesting,
        # not stalled, no alert.
        self.assertNotIn(
            "backlog:telegram:100", keys_for(aged_but_digesting)
        )

        def aged_three(state):
            for i in range(3):
                queue_core.enqueue(
                    state, platform="telegram", external_id=100 + i,
                    chat_id=100, chat_type="supergroup", sender_id=7,
                    text="x",
                )
            for item in state["queue"]:
                item["received_at"] = now - 2400

        # Only 3 pending, but 40 minutes old and stalled: alerts.
        self.assertIn("backlog:telegram:100", keys_for(aged_three))

        def under_threshold(state):
            fresh_eleven(state)
            for item in state["queue"]:
                item["received_at"] = now - 1200

        # 20 minutes old, stalled, but under 30 minutes: log-only.
        self.assertNotIn("backlog:telegram:100", keys_for(under_threshold))

    def test_quarantine_reminder_once(self):
        now = time.time()
        with self.store.transaction() as state:
            queue_core.enqueue(
                state, platform="telegram", external_id=9,
                chat_id=100, chat_type="supergroup", sender_id=7, text="a",
            )
            batch = queue_core.claim_batch(state, platform="telegram")
            queue_core.mark_sending(
                state, "telegram", 9, batch["claim_token"]
            )
            queue_core.quarantine_item(
                state, "telegram", 9, batch["claim_token"], "send-unknown",
                now=now - 90000,
            )
        state = self.store.load()
        keys = [a["key"] for a in watchdog.check_alerts(state, now=now)]
        # Item "b": no blanket quarantine broadcast any more; the
        # 24-hour reminder is still emitted (main() logs it only).
        self.assertNotIn("quarantine", keys)
        self.assertIn("quarantine-reminder:9", keys)

    def test_main_sends_once_then_suppresses(self):
        now = time.time()
        with self.store.transaction() as state:
            for i in range(11):
                queue_core.enqueue(
                    state, platform="telegram", external_id=100 + i,
                    chat_id=100, chat_type="supergroup", sender_id=7,
                    text="x",
                )
            for item in state["queue"]:
                item["received_at"] = now - 1900
        env = {
            watchdog.STATE_PATH_ENV: str(self.path),
            watchdog.SEND_CMD_ENV: self.sender,
            watchdog.TECH_CHAT_ENV: "-1005682525420",
        }
        with mock.patch.dict(os.environ, env):
            self.assertEqual(watchdog.main(), 0)
        self.assertTrue(self.log.exists())
        first = self.log.read_text(encoding="utf-8")
        self.assertIn("积压", first)
        # Same wave still open: second run sends nothing more.
        with mock.patch.dict(os.environ, env):
            self.assertEqual(watchdog.main(), 0)
        self.assertEqual(self.log.read_text(encoding="utf-8"), first)

    def test_wave_closes_on_digest_then_realerts(self):
        now = time.time()
        env = {
            watchdog.STATE_PATH_ENV: str(self.path),
            watchdog.SEND_CMD_ENV: self.sender,
            watchdog.TECH_CHAT_ENV: "-1005682525420",
        }

        def stall_wave(first_id):
            with self.store.transaction() as state:
                state["queue"] = []
                for i in range(3):
                    queue_core.enqueue(
                        state, platform="telegram",
                        external_id=first_id + i,
                        chat_id=100, chat_type="supergroup", sender_id=7,
                        text="x",
                    )
                for item in state["queue"]:
                    item["received_at"] = now - 1900

        stall_wave(100)
        with mock.patch.dict(os.environ, env):
            self.assertEqual(watchdog.main(), 0)
        self.assertIn("积压", self.log.read_text(encoding="utf-8"))
        sent_once = self.log.read_text(encoding="utf-8")

        # Wave digests: pending cleared, next run sends nothing and
        # closes the wave.
        with self.store.transaction() as state:
            for item in state["queue"]:
                item["status"] = queue_core.DONE
        with mock.patch.dict(os.environ, env):
            self.assertEqual(watchdog.main(), 0)
        self.assertEqual(self.log.read_text(encoding="utf-8"), sent_once)

        # A new stalled wave alerts again.
        stall_wave(200)
        with mock.patch.dict(os.environ, env):
            self.assertEqual(watchdog.main(), 0)
        self.assertNotEqual(self.log.read_text(encoding="utf-8"), sent_once)
        self.assertEqual(
            self.log.read_text(encoding="utf-8").count("积压"), 2
        )

    def _quarantine_item(self, external_id, *, reason="stale", at=None):
        """Enqueue, claim, send and quarantine one item."""
        now = time.time() if at is None else at
        with self.store.transaction() as state:
            queue_core.enqueue(
                state, platform="telegram", external_id=external_id,
                chat_id=100, chat_type="supergroup", sender_id=7,
                text="x",
            )
            batch = queue_core.claim_batch(state, platform="telegram")
            queue_core.mark_sending(
                state, "telegram", external_id, batch["claim_token"]
            )
            queue_core.quarantine_item(
                state, "telegram", external_id, batch["claim_token"],
                reason, now=now,
            )

    def _watchdog_env(self):
        return {
            watchdog.STATE_PATH_ENV: str(self.path),
            watchdog.SEND_CMD_ENV: self.sender,
            watchdog.TECH_CHAT_ENV: "-1005682525420",
        }

    def test_quarantine_baseline_never_broadcast(self):
        # First run seeds the baseline: existing quarantined items
        # are recorded, never sent.
        self._quarantine_item(1)
        self._quarantine_item(2)
        with mock.patch.dict(os.environ, self._watchdog_env()):
            self.assertEqual(watchdog.main(), 0)
        self.assertFalse(self.log.exists())
        suppression = json.loads(
            (self.dir / "watchdog-alerts.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(
            suppression["quarantine:seen"], ["telegram:1", "telegram:2"]
        )

    def test_quarantine_threshold_needs_three_new(self):
        self._quarantine_item(1)
        env = self._watchdog_env()
        with mock.patch.dict(os.environ, env):
            self.assertEqual(watchdog.main(), 0)
        self.assertFalse(self.log.exists())

        # One new item: log-only, no send.
        self._quarantine_item(2)
        with mock.patch.dict(os.environ, env):
            self.assertEqual(watchdog.main(), 0)
        self.assertFalse(self.log.exists())
        # Second new item: still below threshold, no send.
        self._quarantine_item(3)
        with mock.patch.dict(os.environ, env):
            self.assertEqual(watchdog.main(), 0)
        self.assertFalse(self.log.exists())
        # Third new item: one broadcast listing all three new ids.
        self._quarantine_item(4)
        with mock.patch.dict(os.environ, env):
            self.assertEqual(watchdog.main(), 0)
        sent = self.log.read_text(encoding="utf-8")
        self.assertIn("隔离区新增 3 条待对账", sent)
        self.assertIn("2、3、4", sent)
        self.assertEqual(sent.count("隔离区新增"), 1)
        # Same state again: nothing more is sent.
        with mock.patch.dict(os.environ, env):
            self.assertEqual(watchdog.main(), 0)
        self.assertEqual(self.log.read_text(encoding="utf-8"), sent)

    def test_quarantine_reminder_is_log_only(self):
        import io
        from contextlib import redirect_stderr

        self._quarantine_item(9, reason="send-unknown")
        # Age the item past 24 hours so the reminder fires.
        with self.store.transaction() as state:
            item = queue_core.find_item(state, "telegram", 9)
            item["quarantined_at"] = time.time() - 90000
        err = io.StringIO()
        with mock.patch.dict(os.environ, self._watchdog_env()):
            with redirect_stderr(err):
                self.assertEqual(watchdog.main(), 0)
        self.assertFalse(self.log.exists())
        self.assertIn(
            "quarantine-reminder-log-only key=quarantine-reminder:9",
            err.getvalue(),
        )

    def test_daily_summary_due_only_after_2330_cst(self):
        # 23:29 CST: not due. 23:30 CST: due. Same day again: not due.
        day = datetime(2026, 12, 7, tzinfo=timezone.utc)
        before = datetime(2026, 12, 7, 15, 29, tzinfo=timezone.utc)
        at = datetime(2026, 12, 7, 15, 30, tzinfo=timezone.utc)
        self.assertFalse(
            watchdog.daily_summary_due(before.timestamp(), {})
        )
        self.assertTrue(watchdog.daily_summary_due(at.timestamp(), {}))
        self.assertFalse(
            watchdog.daily_summary_due(
                at.timestamp(), {"daily-summary:last-date": "2026-12-07"}
            )
        )

    def test_daily_summary_sent_once(self):
        frozen = datetime(
            2026, 12, 7, 15, 31, tzinfo=timezone.utc
        ).timestamp()  # 23:31 CST
        self._quarantine_item(1, at=frozen - 3600)
        env = self._watchdog_env()
        with mock.patch("time.time", return_value=frozen):
            with mock.patch.dict(os.environ, env):
                self.assertEqual(watchdog.main(), 0)
        sent = self.log.read_text(encoding="utf-8")
        self.assertEqual(sent.count("桥每日汇总"), 1)
        self.assertIn("2026-12-07 23:30 CST", sent)
        self.assertIn("隔离区 1 条", sent)
        # Second run at the same frozen time: no duplicate summary.
        with mock.patch("time.time", return_value=frozen):
            with mock.patch.dict(os.environ, env):
                self.assertEqual(watchdog.main(), 0)
        self.assertEqual(self.log.read_text(encoding="utf-8"), sent)


if __name__ == "__main__":
    unittest.main()
