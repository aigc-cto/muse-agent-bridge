"""Loop self-heal standard (2026-12-11): waiter hard timeout,
exit code/stderr logged, heartbeat thread, supervisor restart
decision (>30s stale, 5s check, no agent wake)."""
import importlib.util
import json
import os
import pathlib
import sys
import tempfile
import time
import unittest

HOOKS = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                     "..", "hooks")


def load(name, env=None):
    old = dict(os.environ)
    os.environ.update(env or {})
    try:
        spec = importlib.util.spec_from_file_location(
            name.replace("-", "_"), os.path.join(HOOKS, name))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        os.environ.clear()
        os.environ.update(old)


class WaiterHardTimeout(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.loop = load("qq-responder-loop.py", {
            "QQ_RESPONDER_STATE_DIR": self.tmp,
            "QQ_RESPONDER_WAITER_TIMEOUT": "2"})
        self.loop.STATE_DIR = self.tmp
        self.loop.LOG = os.path.join(self.tmp, "loop.log")

    def _fake_waiter(self, body):
        path = os.path.join(self.tmp, "fake-waiter.py")
        with open(path, "w") as fh:
            fh.write(body)
        self.loop.WAIT_ITEM = path

    def test_hung_waiter_killed_at_hard_timeout(self):
        self._fake_waiter("import time; time.sleep(60)\n")
        started = time.time()
        self.assertEqual(self.loop.run_waiter(), "")
        self.assertLess(time.time() - started, 10)
        with open(self.loop.LOG) as fh:
            self.assertIn("hard timeout", fh.read())

    def test_exit_code_and_stderr_logged(self):
        self._fake_waiter(
            "import sys; sys.stderr.write('boom-detail'); sys.exit(3)\n")
        self.assertEqual(self.loop.run_waiter(), "")
        with open(self.loop.LOG) as fh:
            log = fh.read()
        self.assertIn("rc=3", log)
        self.assertIn("boom-detail", log)

    def test_heartbeat_file_written(self):
        self.loop.HEARTBEAT_FILE = os.path.join(
            self.tmp, "loop-heartbeat.json")
        self.loop.write_loop_heartbeat()
        with open(self.loop.HEARTBEAT_FILE) as fh:
            beat = json.load(fh)
        self.assertEqual(beat["pid"], os.getpid())
        self.assertIn("last_progress_at", beat)


class SupervisorDecision(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.sup = load("qq-loop-supervisor.py", {
            "QQ_RESPONDER_STATE_DIR": self.tmp})
        self.sup.STATE_DIR = self.tmp
        self.sup.HEARTBEAT_FILE = os.path.join(
            self.tmp, "loop-heartbeat.json")
        self.sup.PIDFILE = os.path.join(self.tmp, "loop.pid")

    def _beat(self, age):
        with open(self.sup.HEARTBEAT_FILE, "w") as fh:
            json.dump({"pid": 999999, "ts": time.time() - age}, fh)
        with open(self.sup.PIDFILE, "w") as fh:
            fh.write("999999")

    def test_stale_over_30_restarts(self):
        self._beat(31)
        restart, reason = self.sup.needs_restart()
        self.assertTrue(restart)
        self.assertIn("stale", reason)

    def test_fresh_but_dead_pid_restarts(self):
        self._beat(1)
        restart, _ = self.sup.needs_restart()
        self.assertTrue(restart)

    def test_no_heartbeat_dead_loop_restarts(self):
        restart, _ = self.sup.needs_restart()
        self.assertTrue(restart)

    def test_defaults_are_standard(self):
        self.assertEqual(self.sup.CHECK_INTERVAL, 5.0)
        self.assertEqual(self.sup.STALE_AFTER, 30.0)


class ParallelTierDedupe(unittest.TestCase):
    """优化三件套: batch tier + key dedupe helpers."""

    def setUp(self):
        self.loop = load("qq-responder-loop.py")

    def test_tiers(self):
        self.assertEqual(self.loop.batch_tier(
            {"items": [{"chat_type": "private"}]}), 0)
        self.assertEqual(self.loop.batch_tier(
            {"items": [{"mentioned": {"at": True}}]}), 1)
        self.assertEqual(self.loop.batch_tier(
            {"items": [{"mentioned": {"keyword": True}}]}), 2)
        self.assertEqual(self.loop.batch_tier(
            {"items": [], "bot_messages": [{"id": 1}]}), 3)

    def test_key_stable_regardless_of_order(self):
        a = {"items": [{"external_id": "B"}, {"external_id": "A"}],
             "bot_messages": [{"id": 2}, {"id": 1}]}
        b = {"items": [{"external_id": "A"}, {"external_id": "B"}],
             "bot_messages": [{"id": 1}, {"id": 2}]}
        self.assertEqual(self.loop.batch_key(a),
                         self.loop.batch_key(b))

    def test_max_inflight_default(self):
        self.assertGreaterEqual(self.loop.MAX_INFLIGHT, 3)

    def test_main_entrypoint_present(self):
        src = pathlib.Path(HOOKS, "qq-responder-loop.py").read_text(
            encoding="utf-8")
        self.assertIn('if __name__ == "__main__":', src)


if __name__ == "__main__":
    unittest.main()
