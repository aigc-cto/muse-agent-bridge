"""Offline tests for QQ bridge v1.0.6 (涛爸 2026-12-11 03:12 新口径，
03:57 「马上」令）.

- Name addressing: a group message naming the bot (「小平安」) with
  context pointing at it (question / task / direct address) IS a call;
  a third-person incidental mention is context only.
- Full enqueue: every group message is queued with a `mentioned`
  verdict; context-only items are closed at ingest (done,
  reason context-only) and can never be claimed/woken/replied to.
- Send layer: mention() builds the @ marker, replies @ whoever
  asked, and text sends default to msg_type 2 (markdown) so the @
  actually renders (msg_type 0 shows the raw number string).

No network or credentials are used.
"""
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from bridge_core import checkpoint as checkpoint_mod
from bridge_core import queue as queue_core
from bridge_core import qq as qq_adapter
from bridge_core.store import JsonStateStore

GROUP_OPENID = "GROUP_OPENID_TEST"
USER_OPENID = "USER_OPENID_OWNER"
BOT_USER_ID = "BOT_USER_ID_TEST"
BOT_MEMBER_ID = "0D66CB39C9D322EC4D2F828FDB729C8A"


def _fresh_state():
    state = {}
    queue_core.ensure_state(state)
    return state


def _group_data(message_id="M1", content="hello", sender="MEMBER1",
                mentions=None):
    return {
        "id": message_id,
        "content": content,
        "timestamp": "2026-12-11T03:00:00+08:00",
        "group_openid": GROUP_OPENID,
        "author": {"member_openid": sender, "username": "someone",
                   "bot": False},
        "mentions": mentions if mentions is not None else [],
    }


def _bot_mention():
    return [{"bot": True, "id": BOT_MEMBER_ID, "is_you": True,
             "member_nickname": "小平安", "username": "小平安"}]


class TestNameAddressesBot(unittest.TestCase):
    """name_addresses_bot: name + context pointing at the bot."""

    def test_vocative_comma_plus_question(self):
        self.assertTrue(
            qq_adapter.name_addresses_bot("小平安，这个怎么做？"))

    def test_vocative_comma_plus_question_word(self):
        self.assertTrue(qq_adapter.name_addresses_bot("小平安，升级好了吗"))

    def test_name_plus_ni(self):
        self.assertTrue(qq_adapter.name_addresses_bot("小平安你帮我看看"))

    def test_name_plus_task_verb(self):
        self.assertTrue(qq_adapter.name_addresses_bot("小平安帮我修一下桥"))

    def test_name_plus_question_word(self):
        self.assertTrue(qq_adapter.name_addresses_bot("小平安怎么做这个？"))

    def test_name_plus_ba_task(self):
        self.assertTrue(qq_adapter.name_addresses_bot("小平安把 v1.0.6 发一下"))

    def test_name_plus_question_mark(self):
        self.assertTrue(qq_adapter.name_addresses_bot("小平安？"))

    def test_name_plus_qing(self):
        self.assertTrue(qq_adapter.name_addresses_bot("小平安请确认一下"))

    def test_name_mid_sentence_question(self):
        self.assertTrue(qq_adapter.name_addresses_bot("大家好，小平安在吗？"))

    def test_at_marker_stripped_before_check(self):
        # An @ marker for someone else must not hide the name verdict.
        self.assertTrue(qq_adapter.name_addresses_bot(
            "<@AAAA> 小平安，这个怎么做？"))
        self.assertFalse(qq_adapter.name_addresses_bot(
            "<@AAAA> 小平安还没回"))

    def test_status_statement_is_third_person(self):
        self.assertFalse(qq_adapter.name_addresses_bot("小平安还没回"))

    def test_ask_someone_else_to_ask_is_third_person(self):
        self.assertFalse(qq_adapter.name_addresses_bot("问小平安"))

    def test_busy_statement_is_third_person(self):
        self.assertFalse(qq_adapter.name_addresses_bot("小平安在忙"))

    def test_reported_speech_is_third_person(self):
        self.assertFalse(
            qq_adapter.name_addresses_bot("刚才小平安说那个方案不行"))

    def test_name_with_conjunction_is_third_person(self):
        self.assertFalse(
            qq_adapter.name_addresses_bot("小平安和小月亮在对需求"))

    def test_returned_statement_is_third_person(self):
        self.assertFalse(qq_adapter.name_addresses_bot("小平安回来了"))

    def test_no_name(self):
        self.assertFalse(qq_adapter.name_addresses_bot("大家好"))

    def test_empty(self):
        self.assertFalse(qq_adapter.name_addresses_bot(""))
        self.assertFalse(qq_adapter.name_addresses_bot(None))


class TestFullEnqueue(unittest.TestCase):
    """ingest_group_message: everything enqueues; only addressed
    items stay pending (claimable)."""

    def test_plain_chatter_is_context_only(self):
        state = _fresh_state()
        item = qq_adapter.ingest_group_message(
            state, _group_data(content="大家好"), BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(item["status"], "done")
        self.assertEqual(item["done_reason"], "context-only")
        self.assertIsNone(item["replied_at"])
        self.assertEqual(item["mentioned"],
                         {"at": False, "name": False, "context": False, "keyword": False, "keyword_hits": [], "addressed": False})

    def test_third_person_name_is_context_only(self):
        state = _fresh_state()
        item = qq_adapter.ingest_group_message(
            state, _group_data(content="小平安还没回"), BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(item["status"], "done")
        self.assertEqual(item["done_reason"], "context-only")
        self.assertEqual(item["mentioned"],
                         {"at": False, "name": False, "context": False, "keyword": False, "keyword_hits": [], "addressed": False})

    def test_name_addressed_stays_pending(self):
        state = _fresh_state()
        item = qq_adapter.ingest_group_message(
            state, _group_data(content="小平安，这个怎么做？"), BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(item["status"], "pending")
        self.assertEqual(item["mentioned"],
                         {"at": False, "name": True, "context": False, "keyword": False, "keyword_hits": [], "addressed": True})

    def test_at_stays_pending_with_verdict(self):
        state = _fresh_state()
        item = qq_adapter.ingest_group_message(
            state, _group_data(content=f"<@{BOT_MEMBER_ID}> 来",
                               mentions=_bot_mention()), BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(item["status"], "pending")
        self.assertEqual(item["mentioned"],
                         {"at": True, "name": False, "context": False, "keyword": False, "keyword_hits": [], "addressed": True})

    def test_claim_skips_context_only_items(self):
        # Chatter first, addressed second: the claim must take only
        # the addressed item — a context-only item is done, never
        # claimed, and never blocks the lane.
        state = _fresh_state()
        qq_adapter.ingest_group_message(
            state, _group_data(message_id="C1", content="大家好"),
            BOT_USER_ID)
        qq_adapter.ingest_group_message(
            state, _group_data(message_id="A1", content="小平安，这个怎么做？"),
            BOT_USER_ID)
        batch = queue_core.claim_batch(state, platform="qq")
        self.assertIsNotNone(batch)
        self.assertEqual([it["external_id"] for it in batch["items"]],
                         ["A1"])

    def test_context_only_does_not_block_checkpoint(self):
        # A context-only item is done at ingest, so the checkpoint
        # high-water mark can advance past it; a pending addressed
        # item still blocks advancement, as it must.
        state = _fresh_state()
        qq_adapter.ingest_group_message(
            state, _group_data(message_id="C1", content="大家好"),
            BOT_USER_ID)
        qq_adapter.ingest_group_message(
            state, _group_data(message_id="A1", content="小平安，这个怎么做？"),
            BOT_USER_ID)
        self.assertEqual(
            checkpoint_mod.high_water_done_id(state["queue"]), "C1")
        batch = queue_core.claim_batch(state, platform="qq")
        queue_core.mark_done(state, "qq", "A1", batch["claim_token"],
                             reason="replied")
        self.assertEqual(
            checkpoint_mod.high_water_done_id(state["queue"]), "A1")

    def test_group_at_records_mentioned(self):
        state = _fresh_state()
        item = qq_adapter.ingest_group_at(
            state, _group_data(content="hello @bot"))
        self.assertEqual(item["mentioned"],
                         {"at": True, "name": False, "context": False, "keyword": False, "keyword_hits": [], "addressed": True})

    def test_c2c_records_mentioned_addressed(self):
        state = _fresh_state()
        state["owner_id"] = USER_OPENID
        data = {
            "id": "C2C1", "content": "hi",
            "timestamp": "2026-12-11T03:00:00+08:00",
            "author": {"user_openid": USER_OPENID, "username": "owner",
                       "bot": False},
        }
        item = qq_adapter.ingest_c2c(state, data)
        self.assertEqual(item["mentioned"],
                         {"at": False, "name": False, "context": False, "keyword": False, "keyword_hits": [], "addressed": True})

    def test_payload_carries_mentioned(self):
        state = _fresh_state()
        qq_adapter.ingest_group_message(
            state, _group_data(content="小平安，这个怎么做？"), BOT_USER_ID)
        batch = queue_core.claim_batch(state, platform="qq")
        payload = qq_adapter.build_payload(state, batch)
        self.assertEqual(payload["items"][0]["mentioned"],
                         {"at": False, "name": True, "context": False, "keyword": False, "keyword_hits": [], "addressed": True})

    def test_payload_defaults_mentioned_for_legacy_items(self):
        # Items queued before v1.0.6 carry no field; a claimed item
        # was addressed by construction, so the default is addressed.
        state = _fresh_state()
        item = {"external_id": "M1", "platform": "qq"}
        view = qq_adapter._payload_item(state, item, set())
        self.assertEqual(view["mentioned"],
                         {"at": True, "name": False, "context": False, "keyword": False, "keyword_hits": [], "addressed": True})


class TestSendMention(unittest.TestCase):
    """Send layer: mention(), auto-@, msg_type 2 default."""

    def test_mention_format(self):
        self.assertEqual(qq_adapter.mention("MEMBER1"), "<@!MEMBER1>")

    def test_default_msg_type_is_markdown(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("QQ_BRIDGE_MSG_TYPE", None)
            self.assertEqual(qq_adapter.default_msg_type(), 2)

    def test_msg_type_env_switches_back_to_plain(self):
        with mock.patch.dict(os.environ, {"QQ_BRIDGE_MSG_TYPE": "0"}):
            self.assertEqual(qq_adapter.default_msg_type(), 0)

    def _capture_send(self, func, *args, **kwargs):
        captured = {}

        def fake_api_post(path, token, body):
            captured["path"] = path
            captured["body"] = body
            return {"id": "SENT1"}

        with mock.patch.object(qq_adapter, "api_post",
                               side_effect=fake_api_post):
            result = func("tok", *args, **kwargs)
        self.assertEqual(result, {"id": "SENT1"})
        return captured["body"]

    def test_send_group_defaults_msg_type_2(self):
        body = self._capture_send(
            qq_adapter.send_group_message, GROUP_OPENID, "hi")
        self.assertEqual(body["msg_type"], 2)
        self.assertEqual(body["markdown"]["content"], "hi")
        self.assertNotIn("content", body)
        self.assertNotIn("msg_id", body)

    def test_send_group_mentions_prepended(self):
        body = self._capture_send(
            qq_adapter.send_group_message, GROUP_OPENID, "hi",
            mentions=["MEMBER1", "MEMBER2"])
        self.assertEqual(body["markdown"]["content"], "<@!MEMBER1> <@!MEMBER2> hi")
        self.assertNotIn("content", body)

    def test_send_group_msg_type_env_override(self):
        with mock.patch.dict(os.environ, {"QQ_BRIDGE_MSG_TYPE": "0"}):
            body = self._capture_send(
                qq_adapter.send_group_message, GROUP_OPENID, "hi")
        self.assertEqual(body["msg_type"], 0)
        # msg_type 0 carries the text in top-level "content".
        self.assertEqual(body["content"], "hi")
        self.assertNotIn("markdown", body)

    def test_send_group_passive_reply_keeps_msg_id(self):
        body = self._capture_send(
            qq_adapter.send_group_message, GROUP_OPENID, "hi",
            msg_id="M1", mentions=["MEMBER1"])
        self.assertEqual(body["msg_type"], 2)
        self.assertEqual(body["msg_id"], "M1")
        self.assertEqual(body["markdown"]["content"], "<@!MEMBER1> hi")
        self.assertNotIn("content", body)

    def test_send_c2c_defaults_msg_type_2_and_ignores_mentions(self):
        body = self._capture_send(
            qq_adapter.send_c2c_message, USER_OPENID, "hi",
            mentions=["MEMBER1"])
        self.assertEqual(body["msg_type"], 2)
        # No @ in a private chat: mentions are accepted but ignored.
        self.assertEqual(body["markdown"]["content"], "hi")
        self.assertNotIn("content", body)

    def test_already_mentions_guard(self):
        self.assertTrue(qq_adapter._already_mentions("<@!MEMBER1> hi", "MEMBER1"))
        self.assertTrue(qq_adapter._already_mentions("<@MEMBER1> hi", "MEMBER1"))
        self.assertFalse(qq_adapter._already_mentions("hi", "MEMBER1"))
        self.assertFalse(qq_adapter._already_mentions("<@!OTHER> hi", "MEMBER1"))
        self.assertFalse(qq_adapter._already_mentions("hi", None))

    def test_with_mentions_dedupes_list_body_and_repeated_markers(self):
        self.assertEqual(
            qq_adapter._with_mentions(
                "收到", ["MEMBER1", "MEMBER1", "MEMBER2"]),
            "<@!MEMBER1> <@!MEMBER2> 收到")
        self.assertEqual(
            qq_adapter._with_mentions(
                "<@!MEMBER1> 收到", ["MEMBER1"]),
            "<@!MEMBER1> 收到")
        self.assertEqual(
            qq_adapter._with_mentions(
                "<@!MEMBER1> <@MEMBER1> 收到", ["MEMBER1"]),
            "<@!MEMBER1> 收到")

    def test_labelled_reply_strips_hand_typed_sender_mention(self):
        item = {"sender_name": "曦仔", "text": "云桥接入卡住了"}
        self.assertEqual(
            qq_adapter._labelled_reply_text(
                item, "@曦仔 @曦仔 收到"),
            "⟦回你上一条「云桥接入卡住了」⟧：收到")
        self.assertEqual(
            qq_adapter._labelled_reply_text(
                item, "<@!MEMBER1> @曦仔 收到"),
            "<@!MEMBER1> ⟦回你上一条「云桥接入卡住了」⟧：收到")


class TestSendFencedAutoMention(unittest.TestCase):
    """--send-fenced @'s the sender of the queued item."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = JsonStateStore(str(Path(self.tmp.name) / "state.json"))
        self.limiter_path = str(Path(self.tmp.name) / "qq-rate.json")

    def tearDown(self):
        self.tmp.cleanup()

    def _enqueue_claimed_group(self, content="小平安，这个怎么做？"):
        with self.store.transaction() as state:
            qq_adapter._ensure_adapter_state(state)
            qq_adapter.ingest_group_message(
                state, _group_data(content=content), BOT_USER_ID)
            return queue_core.claim_batch(state, platform="qq")

    def _send(self, external_id, token, text):
        captured = {}

        def fake_api_post(path, access_token, body):
            captured["body"] = body
            return {"id": "SENT1"}

        with mock.patch.object(qq_adapter, "get_access_token",
                               return_value=("tok", 7200)), \
                mock.patch.object(qq_adapter, "api_post",
                                  side_effect=fake_api_post):
            result = qq_adapter.send_fenced(
                self.store, external_id, token, text,
                app_id="1906664369", secret="<redacted>",
                limiter=qq_adapter.RateLimiter(self.limiter_path),
            )
        return result, captured.get("body")

    def test_fenced_group_reply_mentions_sender(self):
        batch = self._enqueue_claimed_group()
        result, body = self._send("M1", batch["claim_token"], "这样做")
        self.assertEqual(result, {"ok": True, "message_id": "SENT1"})
        self.assertEqual(body["msg_type"], 2)
        # Sender of the queued item is MEMBER1 (see _group_data).
        self.assertEqual(
            body["markdown"]["content"],
            "<@!MEMBER1> ⟦回你上一条「小平安，这个怎么做？」⟧：这样做")
        self.assertNotIn("content", body)
        self.assertEqual(body["msg_id"], "M1")

    def test_fenced_group_reply_no_double_mention(self):
        batch = self._enqueue_claimed_group()
        result, body = self._send(
            "M1", batch["claim_token"], "<@!MEMBER1> 这样做")
        self.assertEqual(result, {"ok": True, "message_id": "SENT1"})
        self.assertEqual(
            body["markdown"]["content"],
            "<@!MEMBER1> ⟦回你上一条「小平安，这个怎么做？」⟧：这样做")
        self.assertNotIn("content", body)

    def test_fenced_c2c_reply_has_no_mention(self):
        with self.store.transaction() as state:
            qq_adapter._ensure_adapter_state(state)
            state["owner_id"] = USER_OPENID
            qq_adapter.ingest_c2c(state, {
                "id": "C2C1", "content": "hi",
                "timestamp": "2026-12-11T03:00:00+08:00",
                "author": {"user_openid": USER_OPENID,
                           "username": "owner", "bot": False},
            })
            batch = queue_core.claim_batch(state, platform="qq")
        result, body = self._send("C2C1", batch["claim_token"], "hi there")
        self.assertEqual(result, {"ok": True, "message_id": "SENT1"})
        self.assertEqual(
            body["markdown"]["content"],
            "hi there")  # C2C 无标签（涛爸 2026-12-11）
        self.assertNotIn("content", body)


class TestHookWakeDetermination(unittest.TestCase):
    """The hook scripts' wake gate: only addressed claimed items wake.

    The gate lives in ~/hooks/scripts (outside the repo); these tests
    cover the same rule through the adapter's payload path, which the
    hook scripts rely on: a context-only item can never be claimed,
    so it can never be woken. The poll/wait scripts additionally
    filter on `mentioned.addressed` as a second gate.
    """

    def test_context_only_never_claims_so_never_wakes(self):
        state = _fresh_state()
        qq_adapter.ingest_group_message(
            state, _group_data(message_id="C1", content="大家好"),
            BOT_USER_ID)
        qq_adapter.ingest_group_message(
            state, _group_data(message_id="C2", content="小平安还没回"),
            BOT_USER_ID)
        self.assertIsNone(queue_core.claim_batch(state, platform="qq"))

    def test_name_addressed_claims_and_wakes(self):
        state = _fresh_state()
        qq_adapter.ingest_group_message(
            state, _group_data(content="小平安，这个怎么做？"), BOT_USER_ID)
        batch = queue_core.claim_batch(state, platform="qq")
        self.assertIsNotNone(batch)
        payload = qq_adapter.build_payload(state, batch)
        self.assertTrue(payload["items"][0]["mentioned"]["addressed"])


if __name__ == "__main__":
    unittest.main()
