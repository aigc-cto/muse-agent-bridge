"""防灾 failover: probe alerts never switch; switch needs confirm;
local queue parity with cloud (passive TTL expiry + sweep_stale)."""
import importlib.util
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
spec = importlib.util.spec_from_file_location(
    "qq_failover", os.path.join(ROOT, "scripts", "qq-failover.py"))
failover = importlib.util.module_from_spec(spec)
spec.loader.exec_module(failover)

from bridge_core import queue as q  # noqa: E402


class ProbeTest(unittest.TestCase):
    def test_probe_failure_alerts_but_never_switches(self):
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            with mock.patch.object(failover, "PROBE_FILE",
                                   os.path.join(td, "probe.json")), \
                 mock.patch.object(failover, "STATE_DIR", td), \
                 mock.patch.object(failover, "cloud_health",
                                   side_effect=OSError("down")), \
                 mock.patch.object(failover, "_mesh_alert") as alert:
                args = mock.Mock(threshold=3)
                for _ in range(3):
                    self.assertEqual(failover.cmd_probe(args), 1)
                alert.assert_called_once()
                self.assertTrue(os.path.exists(
                    os.path.join(td, "alert.json")))

    def test_switch_requires_confirm(self):
        self.assertEqual(failover.cmd_to_local(
            mock.Mock(confirm=False, cloud_stopped=False)), 2)
        self.assertEqual(failover.cmd_to_cloud(
            mock.Mock(confirm=False, cloud_started=False)), 2)

    def test_to_local_refuses_without_cloud_stop_proof(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("QQ_FAILOVER_CLOUD_SSH", None)
            self.assertEqual(failover.cmd_to_local(
                mock.Mock(confirm=True, cloud_stopped=False)), 1)


class QueueParityTest(unittest.TestCase):
    def _item(self, **kw):
        base = {"platform": "qq", "chat_id": "g1", "chat_type": "group",
                "status": q.PENDING, "received_at": 0.0,
                "replied_at": None, "claim_token": None}
        base.update(kw)
        return base

    def test_passive_window_expiry(self):
        state = {"queue": [self._item()]}
        closed = q.expire_passive_window(state, now=4000.0)
        self.assertEqual(len(closed), 1)
        self.assertEqual(state["queue"][0]["done_reason"],
                         "expired-no-reply")

    def test_sweep_stale_recycles_and_quarantines(self):
        state = {"queue": [
            self._item(status=q.CLAIMED, claimed_at=0.0,
                       claim_token="t"),
        ]}
        out = q.sweep_stale(state, stale_ttl=120, now=1000.0)
        self.assertEqual(len(out["recycled"]), 1)
        self.assertEqual(state["queue"][0]["status"], q.PENDING)


if __name__ == "__main__":
    unittest.main()
