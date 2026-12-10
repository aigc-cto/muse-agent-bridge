"""Offline tests for the QQ context checkpoint (bridge_core.checkpoint).

No network or credentials are used. Covers: checkpoint save/load,
rule-based summary, increment-only reads, high-water advance over
done items only, and corrupt/missing checkpoint fallback to a full
read. Also covers build_payload carrying summary + increment.
"""
import json
import os
import tempfile
import unittest

from bridge_core import checkpoint as checkpoint_mod
from bridge_core import queue as queue_core
from bridge_core import qq as qq_adapter

GROUP_OPENID = "GROUP_OPENID_TEST"
OTHER_OPENID = "OTHER_GROUP_TEST"


def _item(external_id, status="done", sender="涛哥-空空", text="hello",
          chat=GROUP_OPENID, date="2026-12-10T02:00:00+08:00"):
    return {
        "platform": "qq",
        "external_id": external_id,
        "chat_id": chat,
        "chat_type": "group",
        "sender_name": sender,
        "text": text,
        "date": date,
        "status": status,
        "item_class": queue_core.CLASS_REQUEST,
    }


def _queue(n_done=5, n_claimed=0, n_pending=0):
    queue = []
    for i in range(n_done):
        queue.append(_item(f"done-{i}", status="done",
                            sender="涛哥-空空" if i % 2 == 0 else "小月亮",
                            text=f"done message {i}"))
    for i in range(n_claimed):
        queue.append(_item(f"claimed-{i}", status="claimed", text="new?"))
    for i in range(n_pending):
        queue.append(_item(f"pending-{i}", status="pending", text="later"))
    return queue


class TestCheckpointFile(unittest.TestCase):
    def test_save_load_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "checkpoint.json")
            cp = checkpoint_mod.summarize_queue(_queue(3))
            cp["updated_at"] = "2026-12-10T00:00:00+00:00"
            self.assertTrue(checkpoint_mod.save_checkpoint(cp, path))
            loaded = checkpoint_mod.load_checkpoint(path)
            self.assertEqual(loaded, cp)

    def test_missing_checkpoint_loads_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertIsNone(
                checkpoint_mod.load_checkpoint(os.path.join(tmp, "nope.json")))

    def test_corrupt_checkpoint_loads_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "checkpoint.json")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("{not json")
            self.assertIsNone(checkpoint_mod.load_checkpoint(path))

    def test_non_dict_checkpoint_loads_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "checkpoint.json")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("[1, 2, 3]")
            self.assertIsNone(checkpoint_mod.load_checkpoint(path))

    def test_wrong_version_loads_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "checkpoint.json")
            cp = {"version": 99, "last_external_id": "x"}
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(json.dumps(cp))
            self.assertIsNone(checkpoint_mod.load_checkpoint(path))

    def test_save_never_raises_on_bad_path(self):
        # A checkpoint failure must never break the caller: save
        # returns False instead of raising. Use a path whose parent
        # is a regular file, so makedirs cannot create it.
        with tempfile.NamedTemporaryFile() as tmp:
            bad = os.path.join(tmp.name, "checkpoint.json")
            self.assertFalse(
                checkpoint_mod.save_checkpoint(
                    {"version": 1, "last_external_id": "x"}, bad))


class TestSummary(unittest.TestCase):
    def test_summary_counts_senders_and_recent(self):
        queue = _queue(5)
        summary = checkpoint_mod.summarize_queue(queue)
        self.assertEqual(summary["version"], 1)
        self.assertEqual(summary["processed_count"], 5)
        self.assertEqual(summary["last_external_id"], "done-4")
        self.assertEqual(summary["senders"], {"涛哥-空空": 3, "小月亮": 2})
        self.assertEqual(summary["by_chat"], {GROUP_OPENID: 5})
        self.assertEqual(len(summary["recent"]), 5)
        # Chronological: oldest first.
        self.assertEqual(summary["recent"][0]["text"], "done message 0")
        self.assertEqual(summary["recent"][-1]["text"], "done message 4")

    def test_summary_only_covers_done_items(self):
        queue = _queue(3, n_claimed=2, n_pending=1)
        summary = checkpoint_mod.summarize_queue(queue)
        self.assertEqual(summary["processed_count"], 3)
        self.assertEqual(summary["last_external_id"], "done-2")

    def test_summary_bounded_by_upto_id(self):
        queue = _queue(5)
        summary = checkpoint_mod.summarize_queue(queue, upto_external_id="done-1")
        self.assertEqual(summary["processed_count"], 2)
        self.assertEqual(summary["last_external_id"], "done-1")

    def test_summary_truncates_long_text(self):
        queue = [_item("d0", text="x" * 500)]
        summary = checkpoint_mod.summarize_queue(queue)
        self.assertLessEqual(len(summary["recent"][0]["text"]), 201)

    def test_summary_empty_queue(self):
        summary = checkpoint_mod.summarize_queue([])
        self.assertEqual(summary["processed_count"], 0)
        self.assertIsNone(summary["last_external_id"])
        self.assertEqual(summary["recent"], [])


class TestIncrement(unittest.TestCase):
    def test_items_after_checkpoint(self):
        queue = _queue(3, n_claimed=1, n_pending=1)
        after = checkpoint_mod.items_after_checkpoint(queue, "done-1")
        self.assertEqual(
            [it["external_id"] for it in after],
            ["done-2", "claimed-0", "pending-0"])

    def test_items_after_unknown_id_returns_none(self):
        queue = _queue(3)
        self.assertIsNone(
            checkpoint_mod.items_after_checkpoint(queue, "no-such-id"))

    def test_items_after_none_returns_whole_queue(self):
        queue = _queue(2)
        self.assertEqual(len(checkpoint_mod.items_after_checkpoint(queue, None)), 2)

    def test_checkpoint_usable(self):
        state = {"queue": _queue(3)}
        cp = checkpoint_mod.summarize_queue(state["queue"])
        self.assertTrue(checkpoint_mod.checkpoint_usable(state, cp))
        self.assertFalse(checkpoint_mod.checkpoint_usable(state, None))
        stale = dict(cp, last_external_id="gone")
        self.assertFalse(checkpoint_mod.checkpoint_usable(state, stale))

    def test_incremental_context_splits_summary_and_increment(self):
        queue = _queue(4, n_claimed=1)
        state = {"queue": queue}
        cp = checkpoint_mod.summarize_queue(queue, upto_external_id="done-1")
        summary, inc = checkpoint_mod.incremental_context(state, cp, GROUP_OPENID)
        self.assertEqual(summary, cp)
        # v1.0.8 proposal 6: increment views carry short display ids
        # (last 8 chars); "claimed-0" (9 chars) shortens to "laimed-0".
        self.assertEqual(
            [it["external_id"] for it in inc],
            ["done-2", "done-3", "laimed-0"])

    def test_incremental_context_falls_back_when_unusable(self):
        queue = _queue(3)
        state = {"queue": queue}
        summary, inc = checkpoint_mod.incremental_context(state, None, GROUP_OPENID)
        self.assertIsNone(summary)
        self.assertEqual(len(inc), 3)  # full read

    def test_incremental_context_filters_by_chat(self):
        queue = _queue(2)
        queue.append(_item("other-0", chat=OTHER_OPENID))
        state = {"queue": queue}
        cp = checkpoint_mod.summarize_queue(queue, upto_external_id="done-0")
        _, inc = checkpoint_mod.incremental_context(state, cp, GROUP_OPENID)
        self.assertEqual([it["external_id"] for it in inc], ["done-1"])


class TestAdvance(unittest.TestCase):
    def test_high_water_only_over_done(self):
        queue = _queue(3, n_claimed=1, n_pending=1)
        self.assertEqual(
            checkpoint_mod.high_water_done_id(queue), "done-2")

    def test_high_water_stops_at_first_non_done(self):
        queue = [_item("c0", status="claimed"), _item("d1", status="done")]
        self.assertIsNone(checkpoint_mod.high_water_done_id(queue))

    def test_high_water_empty_queue(self):
        self.assertIsNone(checkpoint_mod.high_water_done_id([]))

    def test_maybe_advance_moves_over_done_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "checkpoint.json")
            state = {"queue": _queue(3, n_claimed=1)}
            self.assertTrue(checkpoint_mod.maybe_advance(state, path))
            cp = checkpoint_mod.load_checkpoint(path)
            self.assertEqual(cp["last_external_id"], "done-2")
            self.assertEqual(cp["processed_count"], 3)
            # Idempotent: a second advance does not move.
            self.assertFalse(checkpoint_mod.maybe_advance(state, path))

    def test_maybe_advance_never_past_claimed(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "checkpoint.json")
            state = {"queue": _queue(2, n_claimed=1)}
            checkpoint_mod.maybe_advance(state, path)
            cp = checkpoint_mod.load_checkpoint(path)
            self.assertEqual(cp["last_external_id"], "done-1")
            # The claimed item is never summarised.
            self.assertNotIn("claimed-0",
                             [r["external_id"] for r in cp["recent"]])

    def test_maybe_advance_rebuilds_when_mark_vanished(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "checkpoint.json")
            stale = {"version": 1, "last_external_id": "gone",
                     "processed_count": 9}
            checkpoint_mod.save_checkpoint(stale, path)
            state = {"queue": _queue(2)}
            self.assertTrue(checkpoint_mod.maybe_advance(state, path))
            cp = checkpoint_mod.load_checkpoint(path)
            self.assertEqual(cp["last_external_id"], "done-1")
            self.assertEqual(cp["processed_count"], 2)

    def test_maybe_advance_never_raises(self):
        # A checkpoint failure must never break the caller.
        with tempfile.NamedTemporaryFile() as tmp:
            bad = os.path.join(tmp.name, "cp.json")
            self.assertFalse(
                checkpoint_mod.maybe_advance({"queue": _queue(1)}, bad))


class TestPayloadCheckpoint(unittest.TestCase):
    def _fresh_state_with_batch(self):
        state = {}
        queue_core.ensure_state(state)
        for i in range(3):
            qq_adapter.ingest_group_at(state, {
                "id": f"MSG{i}", "content": f"msg {i}",
                "timestamp": "2026-12-10T02:00:00+08:00",
                "group_openid": GROUP_OPENID,
                "author": {"member_openid": f"M{i}", "username": "someone",
                           "bot": False},
                "mentions": [],
            })
        batch = queue_core.claim_batch(state, platform="qq")
        return state, batch

    def test_payload_carries_summary_and_increment(self):
        state, batch = self._fresh_state_with_batch()
        # Pretend the first two items are already done (processed).
        for item in state["queue"][:2]:
            item["status"] = "done"
        cp = checkpoint_mod.summarize_queue(
            state["queue"], upto_external_id=state["queue"][1]["external_id"])
        payload = qq_adapter.build_payload(state, batch, checkpoint=cp)
        self.assertEqual(payload["context_summary"], cp)
        self.assertEqual(payload["context_summary"]["processed_count"], 2)
        # The increment excludes the batch items themselves.
        batch_ids = {it["external_id"] for it in batch["items"]}
        self.assertTrue(all(
            it["external_id"] not in batch_ids
            for it in payload["context_increment"]))

    def test_payload_without_checkpoint_falls_back(self):
        state, batch = self._fresh_state_with_batch()
        payload = qq_adapter.build_payload(state, batch, checkpoint=None)
        self.assertIsNone(payload["context_summary"])
        self.assertEqual(payload["context_increment"], [])
        # The batch itself is still delivered.
        self.assertEqual(payload["count"], len(batch["items"]))

    def test_payload_stale_checkpoint_falls_back(self):
        state, batch = self._fresh_state_with_batch()
        stale = {"version": 1, "last_external_id": "gone",
                 "processed_count": 9}
        payload = qq_adapter.build_payload(state, batch, checkpoint=stale)
        self.assertIsNone(payload["context_summary"])
        self.assertEqual(payload["context_increment"], [])


if __name__ == "__main__":
    unittest.main()
