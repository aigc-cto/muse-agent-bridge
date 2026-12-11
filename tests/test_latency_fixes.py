"""Latency fixes (涛爸 2026-12-11): lease/quarantine shortening,
token cache, name-glued addressing, quote capture, and
claim without a placeholder. No network or credentials."""
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from bridge_core import qq as qq_adapter
from bridge_core import queue as queue_core
from bridge_core.store import JsonStateStore


class TestNameGlue(unittest.TestCase):
    def test_glued_name_first_person_task(self):
        self.assertTrue(qq_adapter.name_addresses_bot(
            "小平安我继续测试", names=("小平安",)))
        self.assertTrue(qq_adapter.name_addresses_bot(
            "小平安我问你个事", names=("小平安",)))

    def test_third_person_statements_stay_quiet(self):
        self.assertFalse(qq_adapter.name_addresses_bot(
            "小平安要去开会", names=("小平安",)))
        self.assertFalse(qq_adapter.name_addresses_bot(
            "小平安我觉得他不错", names=("小平安",)))
        self.assertFalse(qq_adapter.name_addresses_bot(
            "小平安还没回", names=("小平安",)))

    def test_question_still_matches(self):
        self.assertTrue(qq_adapter.name_addresses_bot(
            "曦仔需要我协助什么？", names=("曦仔",)))


class TestLeaseAndQuarantine(unittest.TestCase):
    def test_constants(self):
        self.assertEqual(queue_core.DEFAULT_STALE_TTL, 120.0)
        self.assertEqual(queue_core.SENDING_RECONCILE_SECONDS, 60.0)

    def _state_with(self, status, **kw):
        state = {"owner_id": "O", "group_id": "G", "queue": []}
        item = queue_core.enqueue(
            state, platform="qq", external_id="M1", chat_id="G",
            chat_type="group", sender_id="U", sender_name="u",
            is_bot=False, text="hi", date=None,
            item_class=queue_core.CLASS_REQUEST, now=__import__("time").time())
        item["status"] = status
        item.update(kw)
        return state, item

    def test_claimed_lease_recycles_after_120s(self):
        state, item = self._state_with(
            "claimed", claimed_at=1000.0, claim_token="t1",
            ever_claimed=True)
        batch = queue_core.claim_batch(
            state, platform="qq", now=1000.0 + 121)
        self.assertIsNotNone(batch)
        self.assertNotEqual(batch["claim_token"], "t1")

    def test_sending_quarantines_after_60s_not_resent(self):
        state, item = self._state_with(
            "sending", sending_at=1000.0,
            sending_deadline=1000.0 + 60, claim_token="t1")
        moved = queue_core.quarantine_overdue(state, now=1000.0 + 61)
        self.assertEqual(len(moved), 1)
        self.assertEqual(item["status"], "quarantined")
        # Lane freed, item itself never re-claimed.
        self.assertIsNone(queue_core.claim_batch(
            state, platform="qq", now=1000.0 + 62))


class TestTokenCache(unittest.TestCase):
    def test_cached_until_near_expiry(self):
        qq_adapter._TOKEN_CACHE.clear()
        calls = []

        def fake(app_id, secret):
            calls.append(app_id)
            return "tok-%d" % len(calls), 7200

        with mock.patch.object(qq_adapter, "get_access_token", fake):
            a = qq_adapter.cached_access_token("app1", "s")
            b = qq_adapter.cached_access_token("app1", "s")
            self.assertEqual(a, b)
            self.assertEqual(len(calls), 1)
            c = qq_adapter.cached_access_token("app1", "s", force=True)
            self.assertNotEqual(a, c)
            self.assertEqual(len(calls), 2)


class TestQuoteCapture(unittest.TestCase):
    def test_reference_field_captured(self):
        item = {}
        qq_adapter._attach_quote(item, {
            "id": "M2", "content": "你这个回复时回我哪一个？",
            "message_reference": {"message_id": "M1",
                                  "content": "我继续测试"}})
        self.assertEqual(item["quote"]["message_id"], "M1")
        self.assertEqual(item["quote"]["content"], "我继续测试")
        self.assertIn("message_reference", item["raw_field_names"])

    def test_no_reference_no_quote_but_field_names(self):
        item = {}
        qq_adapter._attach_quote(item, {"id": "M2", "content": "hi"})
        self.assertNotIn("quote", item)
        self.assertEqual(item["raw_field_names"], ["content", "id"])


class TestClaimNoPlaceholder(unittest.TestCase):
    def test_claim_sends_nothing_and_adds_no_placeholder_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = JsonStateStore(str(Path(tmp) / "state.json"))
            with store.transaction() as state:
                qq_adapter._ensure_adapter_state(state)
                state["owner_id"] = "OWNER"
                item = queue_core.enqueue(
                    state, platform="qq", external_id="M1", chat_id="G",
                    chat_type="group", sender_id="OWNER",
                    sender_name="owner", is_bot=False,
                    text="<@BOT> 云桥为什么慢？", date=None,
                    item_class=queue_core.CLASS_REQUEST, now=__import__("time").time())
                item["mentioned"] = {"at": True, "addressed": True}
                # Historical fields remain readable/compatible; claim
                # must neither refresh nor deliver a placeholder.
                item["placeholder_sent_at"] = 123.0
            with mock.patch.object(
                    qq_adapter, "send_group_message") as send_group, \
                    mock.patch.object(
                        qq_adapter, "send_c2c_message") as send_c2c:
                payload = qq_adapter._claim_and_payload(store)
            self.assertEqual(payload["count"], 1)
            send_group.assert_not_called()
            send_c2c.assert_not_called()
            saved = queue_core.find_item(store.load(), "qq", "M1")
            self.assertEqual(saved["placeholder_sent_at"], 123.0)
            self.assertNotIn("placeholder_marked_at", saved)
            self.assertNotIn("placeholder_delivered_at", saved)
            self.assertNotIn("placeholder_message_id", saved)

class TestInferQuote(unittest.TestCase):
    def _state(self):
        return {"queue": [
            {"external_id": "M1", "chat_id": "G", "received_at": 1,
             "text": "我继续测试", "sender_name": "涛哥-空空",
             "replied_at": 2, "reply_text": "收到，继续测试。"},
            {"external_id": "M2", "chat_id": "G", "received_at": 3,
             "text": "你这个回复时回我哪一个？", "sender_name": "涛哥-空空"},
        ]}

    def test_inferred_from_bot_last_reply(self):
        state = self._state()
        q = qq_adapter._infer_quote(state, state["queue"][1])
        self.assertEqual(q["source"], "inferred")
        self.assertEqual(q["content"], "收到，继续测试。")
        self.assertTrue(q["referential"])

    def test_api_quote_wins(self):
        state = self._state()
        item = dict(state["queue"][1],
                    quote={"field": "message_reference",
                           "message_id": "M1", "content": "我继续测试"})
        q = qq_adapter._infer_quote(state, item)
        self.assertEqual(q["source"], "api")
        self.assertEqual(q["content"], "我继续测试")


if __name__ == "__main__":
    unittest.main()


class TestPriorityTiers(unittest.TestCase):
    """优化三件套分级: owner DM > @/name > keyword/context."""

    def _add(self, state, eid, chat, chat_type, mentioned, now):
        item = queue_core.enqueue(
            state, platform="qq", external_id=eid, chat_id=chat,
            chat_type=chat_type, sender_id="U", sender_name="u",
            is_bot=False, text="hi", date=None,
            item_class=queue_core.CLASS_REQUEST, now=now)
        item["mentioned"] = mentioned
        return item

    def test_tier_order_claims_dm_then_at_then_keyword(self):
        now = time.time()
        state = {"owner_id": "O", "queue": []}
        self._add(state, "KW", "G1", "group",
                  {"keyword": True, "addressed": True}, now - 300)
        self._add(state, "AT", "G2", "group",
                  {"at": True, "addressed": True}, now - 200)
        self._add(state, "DM", "O", "private",
                  {"at": True, "addressed": True}, now - 100)
        got = []
        for _ in range(3):
            batch = queue_core.claim_batch(
                state, platform="qq", now=now)
            got.append(batch["items"][0]["external_id"])
            for it in batch["items"]:
                it["status"] = "done"
        self.assertEqual(got, ["DM", "AT", "KW"])

    def test_priority_tier_values(self):
        self.assertEqual(queue_core.priority_tier(
            {"platform": "qq", "chat_type": "private"}), 0)
        self.assertEqual(queue_core.priority_tier(
            {"mentioned": {"name": True}}), 1)
        self.assertEqual(queue_core.priority_tier(
            {"mentioned": {"context": True}}), 2)
        self.assertEqual(queue_core.priority_tier(
            {"mentioned": {"addressed": False}}), 3)
