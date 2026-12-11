"""Offline tests for the QQ adapter (bridge_core.qq).

No network or credentials are used. Intake mapping, classification, the
rate limiter, payload shaping and the gateway's op handling are driven
through the real adapter functions; the gateway socket is faked.
"""
import base64
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from bridge_core import queue as queue_core
from bridge_core import qq as qq_adapter
from bridge_core.store import JsonStateStore

try:
    import websocket  # websocket-client
    HAVE_WEBSOCKET = True
except ImportError:
    HAVE_WEBSOCKET = False

GROUP_OPENID = "GROUP_OPENID_TEST"
USER_OPENID = "USER_OPENID_OWNER"
OTHER_OPENID = "USER_OPENID_OTHER"
BOT_USER_ID = "BOT_USER_ID_TEST"


def _fresh_state():
    state = {}
    queue_core.ensure_state(state)
    return state


def _group_at_data(message_id="MSG1", content="hello @bot", sender="MEMBER1",
                   group=GROUP_OPENID):
    return {
        "id": message_id,
        "content": content,
        "timestamp": "2026-12-10T02:00:00+08:00",
        "group_openid": group,
        "author": {"member_openid": sender, "username": "someone", "bot": False},
        "mentions": [],
    }


def _c2c_data(message_id="C2C1", content="hi", sender=USER_OPENID):
    return {
        "id": message_id,
        "content": content,
        "timestamp": "2026-12-10T02:00:00+08:00",
        "author": {"user_openid": sender, "username": "owner", "bot": False},
    }


class TestClassify(unittest.TestCase):
    def test_bare_greeting_is_conversation(self):
        self.assertEqual(
            qq_adapter.classify_message(text="你好", is_owner=False,
                                        is_group=True, mentioned_bot=True),
            queue_core.CLASS_CONVERSATION,
        )

    def test_question_is_request(self):
        self.assertEqual(
            qq_adapter.classify_message(text="这个怎么做？", is_owner=False,
                                        is_group=True, mentioned_bot=True),
            queue_core.CLASS_REQUEST,
        )

    def test_owner_is_always_request(self):
        self.assertEqual(
            qq_adapter.classify_message(text="你好", is_owner=True,
                                        is_group=True, mentioned_bot=True),
            queue_core.CLASS_REQUEST,
        )

    def test_empty_text_is_request(self):
        self.assertEqual(
            qq_adapter.classify_message(text="  ", is_owner=False,
                                        is_group=True, mentioned_bot=True),
            queue_core.CLASS_REQUEST,
        )


class TestIngest(unittest.TestCase):
    def test_group_at_enqueues(self):
        state = _fresh_state()
        item = qq_adapter.ingest_group_at(state, _group_at_data())
        self.assertIsNotNone(item)
        self.assertEqual(item["platform"], "qq")
        self.assertEqual(item["external_id"], "MSG1")
        self.assertEqual(item["chat_id"], GROUP_OPENID)
        self.assertEqual(item["chat_type"], "group")
        self.assertEqual(item["text"], "hello @bot")
        self.assertEqual(item["item_class"], queue_core.CLASS_REQUEST)

    def test_group_at_duplicate_is_dropped(self):
        state = _fresh_state()
        first = qq_adapter.ingest_group_at(state, _group_at_data())
        second = qq_adapter.ingest_group_at(state, _group_at_data())
        self.assertIsNotNone(first)
        self.assertIsNone(second)
        self.assertEqual(len(state["queue"]), 1)

    def test_group_allowlist_blocks_other_groups(self):
        state = _fresh_state()
        with mock.patch.dict(os.environ, {"QQ_BRIDGE_GROUP_IDS": GROUP_OPENID}):
            ok = qq_adapter.ingest_group_at(state, _group_at_data())
            blocked = qq_adapter.ingest_group_at(
                state, _group_at_data(message_id="MSG2", group="OTHER_GROUP"))
        self.assertIsNotNone(ok)
        self.assertIsNone(blocked)

    def test_group_at_greeting_classifies_conversation(self):
        state = _fresh_state()
        item = qq_adapter.ingest_group_at(state, _group_at_data(content="你好"))
        self.assertEqual(item["item_class"], queue_core.CLASS_CONVERSATION)

    def test_group_message_with_bot_mention_enqueues(self):
        # With "get all group messages" on, @-mentions arrive as
        # GROUP_MESSAGE_CREATE with the bot in mentions.
        state = _fresh_state()
        data = _group_at_data(message_id="GM1", content="hello")
        data["mentions"] = [{"id": BOT_USER_ID, "username": "小平安",
                             "bot": True}]
        item = qq_adapter.ingest_group_message(state, data, BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(item["platform"], "qq")
        self.assertEqual(item["external_id"], "GM1")

    def test_group_message_is_you_mention_enqueues(self):
        # Live shape: the mention id is the group member_openid, not
        # the READY user id; the gateway marks it with is_you=true.
        state = _fresh_state()
        data = _group_at_data(
            message_id="GM1b",
            content="<@0D66CB39C9D322EC4D2F828FDB729C8A> 来")
        data["mentions"] = [{
            "bot": True, "id": "0D66CB39C9D322EC4D2F828FDB729C8A",
            "is_you": True, "member_nickname": "小平安",
            "member_openid": "0D66CB39C9D322EC4D2F828FDB729C8A",
            "username": "小平安",
        }]
        item = qq_adapter.ingest_group_message(
            state, data, "7354235741691447345")
        self.assertIsNotNone(item)
        self.assertEqual(item["external_id"], "GM1b")
        # The bot's own <@...> marker is KEPT as addressing evidence:
        # stripping it when the bot is @-mentioned first makes the
        # queued text look like it only @'s someone else, and the
        # responder then misreads the item as not-addressed
        # (2026-12-10 23:55 涛爸漏回事故）.
        self.assertEqual(
            item["text"], "<@0D66CB39C9D322EC4D2F828FDB729C8A> 来")

    def test_group_message_multi_mention_keeps_bot_marker(self):
        # Regression for 2026-12-10 23:55 涛爸漏回：bot @-mentioned
        # FIRST, then others. The bot's marker must survive the
        # strip, or the responder sees only @小月亮 @曦仔 and closes
        # the item as not-addressed.
        state = _fresh_state()
        data = _group_at_data(
            message_id="GM1c",
            content="<@0D66CB39C9D322EC4D2F828FDB729C8A> "
                    "<@AAAA> <@BBBB> 项目牛头不对马嘴")
        data["mentions"] = [
            {"bot": True, "id": "0D66CB39C9D322EC4D2F828FDB729C8A",
             "is_you": True, "username": "小平安"},
            {"id": "AAAA", "username": "小月亮"},
            {"id": "BBBB", "username": "曦仔"},
        ]
        item = qq_adapter.ingest_group_message(
            state, data, "7354235741691447345")
        self.assertIsNotNone(item)
        self.assertIn("0D66CB39C9D322EC4D2F828FDB729C8A", item["text"])

    def test_group_message_leading_other_mention_stripped(self):
        # Leading @ of someone else is still stripped for a clean
        # text; the bot's marker (later in the text) is untouched.
        state = _fresh_state()
        data = _group_at_data(
            message_id="GM1d",
            content="<@AAAA> <@0D66CB39C9D322EC4D2F828FDB729C8A> 你好")
        data["mentions"] = [
            {"id": "AAAA", "username": "小月亮"},
            {"bot": True, "id": "0D66CB39C9D322EC4D2F828FDB729C8A",
             "is_you": True, "username": "小平安"},
        ]
        item = qq_adapter.ingest_group_message(
            state, data, "7354235741691447345")
        self.assertIsNotNone(item)
        self.assertNotIn("<@AAAA>", item["text"])
        self.assertIn("0D66CB39C9D322EC4D2F828FDB729C8A", item["text"])

    def test_group_message_with_at_marker_in_content_enqueues(self):
        state = _fresh_state()
        data = _group_at_data(message_id="GM2",
                              content=f"<@!{BOT_USER_ID}> 你好")
        item = qq_adapter.ingest_group_message(state, data, BOT_USER_ID)
        self.assertIsNotNone(item)

    def test_group_message_without_mention_is_context_only(self):
        # v1.0.6 full enqueue: plain group chatter with no @ is
        # enqueued as context, not dropped — but closed at ingest as
        # context-only (done, never claimed/woken/replied), so the
        # bot still stays silent unless called.
        state = _fresh_state()
        data = _group_at_data(message_id="GM3", content="大家好")
        data["mentions"] = []
        item = qq_adapter.ingest_group_message(state, data, BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(len(state["queue"]), 1)
        self.assertEqual(item["status"], "done")
        self.assertEqual(item["done_reason"], "context-only")
        self.assertIsNone(item["replied_at"])
        self.assertEqual(item["mentioned"],
                         {"at": False, "name": False, "context": False, "keyword": False, "keyword_hits": [], "addressed": False})

    def test_group_message_without_bot_id_is_you_enqueues(self):
        # is_you needs no bot_id: the gateway marks the bot's own
        # mention, so it is detected even before READY sets bot_id.
        state = _fresh_state()
        data = _group_at_data(message_id="GM4", content="hello")
        data["mentions"] = [{"id": "0D66CB39C9D322EC4D2F828FDB729C8A",
                             "is_you": True, "username": "小平安",
                             "bot": True}]
        item = qq_adapter.ingest_group_message(state, data, None)
        self.assertIsNotNone(item)

    def test_human_name_mention_without_at_is_addressed(self):
        # v1.0.6 (涛爸 2026-12-11 03:12 新口径）: naming the bot
        # (\"小平安\") with context pointing at it — here a vocative
        # ， plus a question — IS a call, even without @. It enqueues
        # as pending work (claimable), not context-only.
        state = _fresh_state()
        data = _group_at_data(message_id="GM5", content="小平安，这个怎么做？")
        data["mentions"] = []
        item = qq_adapter.ingest_group_message(state, data, BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(item["status"], "pending")
        self.assertEqual(item["mentioned"],
                         {"at": False, "name": True, "context": False, "keyword": False, "keyword_hits": [], "addressed": True})

    def test_human_mention_of_someone_else_is_context_only(self):
        # A human message that @-mentions someone else (and not the
        # bot) is a conversation with that person, not with the bot.
        # Do not butt in (2026-12-10 涛爸: "为什么我和曦仔对话，
        # 你也要接话"). v1.0.6: it is enqueued as context-only
        # (done at ingest), not dropped — the context stays, the
        # reply never happens.
        state = _fresh_state()
        data = _group_at_data(message_id="GM5b", content="好了")
        data["mentions"] = [{"id": "XIZAI_MEMBER_OPENID",
                             "is_you": False, "bot": True,
                             "username": "曦仔"}]
        item = qq_adapter.ingest_group_message(state, data, BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(item["status"], "done")
        self.assertEqual(item["done_reason"], "context-only")
        self.assertEqual(item["mentioned"],
                         {"at": False, "name": False, "context": False, "keyword": False, "keyword_hits": [], "addressed": False})

    def test_bot_sender_without_at_is_context_only(self):
        # Bot-to-bot is always @: a message from another bot that does
        # not @ us is not for us. v1.0.6: it is enqueued as
        # context-only (done at ingest), not dropped.
        state = _fresh_state()
        data = _group_at_data(message_id="GM6", content="大家好")
        data["mentions"] = []
        data["author"] = {"member_openid": "OTHER_BOT",
                          "username": "other-bot", "bot": True}
        item = qq_adapter.ingest_group_message(state, data, BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(item["status"], "done")
        self.assertEqual(item["done_reason"], "context-only")

    def test_bot_sender_with_at_enqueues(self):
        state = _fresh_state()
        data = _group_at_data(message_id="GM7", content="hello")
        data["mentions"] = [{"id": "0D66CB39C9D322EC4D2F828FDB729C8A",
                             "is_you": True, "bot": True,
                             "username": "小平安"}]
        data["author"] = {"member_openid": "OTHER_BOT",
                          "username": "other-bot", "bot": True}
        item = qq_adapter.ingest_group_message(state, data, BOT_USER_ID)
        self.assertIsNotNone(item)

    def test_c2c_owner_only(self):
        state = _fresh_state()
        state["owner_id"] = USER_OPENID
        owner_item = qq_adapter.ingest_c2c(state, _c2c_data())
        other_item = qq_adapter.ingest_c2c(
            state, _c2c_data(message_id="C2C2", sender=OTHER_OPENID))
        self.assertIsNotNone(owner_item)
        self.assertEqual(owner_item["chat_type"], "private")
        self.assertEqual(owner_item["chat_id"], USER_OPENID)
        self.assertIsNone(other_item)

    def test_c2c_dropped_when_no_owner_adopted(self):
        state = _fresh_state()
        self.assertIsNone(qq_adapter.ingest_c2c(state, _c2c_data()))


class TestPayload(unittest.TestCase):
    def test_build_payload_shape(self):
        state = _fresh_state()
        qq_adapter.ingest_group_at(state, _group_at_data())
        batch = queue_core.claim_batch(state, platform="qq")
        self.assertIsNotNone(batch)
        payload = qq_adapter.build_payload(state, batch)
        self.assertEqual(payload["platform"], "qq")
        self.assertEqual(payload["count"], 1)
        self.assertEqual(payload["claim_token"], batch["claim_token"])
        self.assertEqual(payload["items"][0]["chat_id"], GROUP_OPENID)
        self.assertEqual(payload["items"][0]["text"], "hello @bot")
        # Compatibility: first item's fields at top level.
        self.assertEqual(payload["chat_id"], GROUP_OPENID)

    def test_build_payload_refuses_foreign_platform(self):
        state = _fresh_state()
        qq_adapter.ingest_group_at(state, _group_at_data())
        batch = queue_core.claim_batch(state, platform="qq")
        batch["items"][0]["platform"] = "telegram"
        with self.assertRaises(ValueError):
            qq_adapter.build_payload(state, batch)

    def test_payload_item_missing_fields_defaults(self):
        # 2026-12-10 曦仔 bug: a malformed queue item must not throw
        # and poison the whole claim batch. Missing fields fall back
        # to empty values.
        state = _fresh_state()
        item = {"external_id": "M1", "platform": "qq"}
        view = qq_adapter._payload_item(state, item, set())
        self.assertEqual(view["update_id"], "M1")
        self.assertEqual(view["chat_id"], "")
        self.assertEqual(view["text"], "")
        self.assertFalse(view["is_bot"])

    def test_safe_claim_returns_none_on_error(self):
        # A claim failure must never raise out of the daemon's
        # dispatch path (that is the stall: intake kept working
        # while claiming died). _safe_claim_and_payload swallows it.
        store = mock.Mock()
        with mock.patch.object(
                qq_adapter, "_claim_and_payload",
                side_effect=RuntimeError("boom")):
            self.assertIsNone(qq_adapter._safe_claim_and_payload(store))

    def test_claim_sweep_claims_pending(self):
        # The background sweep claims a pending item even with no new
        # message arriving, so a stalled claim self-heals.
        import threading
        from bridge_core.store import JsonStateStore
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "state.json")
            store = JsonStateStore(path)
            with store.transaction() as state:
                qq_adapter._ensure_adapter_state(state)
                qq_adapter.ingest_group_at(state, _group_at_data())
            stop = threading.Event()
            thread = threading.Thread(
                target=qq_adapter._claim_sweep,
                args=(store, stop, 0.05), daemon=True)
            thread.start()
            thread.join(timeout=2)
            stop.set()
            thread.join(timeout=2)
            with store.transaction() as state:
                self.assertEqual(
                    state["queue"][0]["status"], "claimed")


class TestRateLimiter(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = str(Path(self.tmp.name) / "qq-rate.json")

    def tearDown(self):
        self.tmp.cleanup()

    def test_allows_up_to_limit_then_refuses(self):
        limiter = qq_adapter.RateLimiter(self.path)
        now = 1000000.0
        for _ in range(5):
            self.assertTrue(limiter.allow("group", "passive", now=now))
        self.assertFalse(limiter.allow("group", "passive", now=now))

    def test_window_expires(self):
        limiter = qq_adapter.RateLimiter(self.path)
        now = 1000000.0
        for _ in range(5):
            self.assertTrue(limiter.allow("group", "passive", now=now))
        self.assertFalse(limiter.allow("group", "passive", now=now))
        # 61s later the window has slid past the first sends.
        self.assertTrue(limiter.allow("group", "passive", now=now + 61))

    def test_c2c_proactive_is_one_per_day(self):
        limiter = qq_adapter.RateLimiter(self.path)
        now = 1000000.0
        self.assertTrue(limiter.allow("c2c", "proactive", now=now))
        self.assertFalse(limiter.allow("c2c", "proactive", now=now))
        self.assertTrue(limiter.allow("c2c", "proactive", now=now + 86401))

    def test_scopes_are_independent(self):
        limiter = qq_adapter.RateLimiter(self.path)
        now = 1000000.0
        for _ in range(5):
            self.assertTrue(limiter.allow("group", "passive", now=now))
        self.assertFalse(limiter.allow("group", "passive", now=now))
        self.assertTrue(limiter.allow("c2c", "passive", now=now))

    def test_persists_across_instances(self):
        first = qq_adapter.RateLimiter(self.path)
        now = 1000000.0
        for _ in range(5):
            self.assertTrue(first.allow("group", "passive", now=now))
        second = qq_adapter.RateLimiter(self.path)
        self.assertFalse(second.allow("group", "passive", now=now))


class TestSendFencedOffline(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = JsonStateStore(str(Path(self.tmp.name) / "state.json"))
        self.limiter_path = str(Path(self.tmp.name) / "qq-rate.json")

    def tearDown(self):
        self.tmp.cleanup()

    def _enqueue_claimed(self):
        with self.store.transaction() as state:
            qq_adapter._ensure_adapter_state(state)
            qq_adapter.ingest_group_at(state, _group_at_data())
            batch = queue_core.claim_batch(state, platform="qq")
        return batch

    def test_stale_external_id(self):
        result = qq_adapter.send_fenced(
            self.store, "NOPE", "token", "hi",
            app_id="1906664369", secret="x",
            limiter=qq_adapter.RateLimiter(self.limiter_path),
        )
        self.assertEqual(result, {"ok": False, "stage": "stale"})

    def test_rate_limited_leaves_item_claimed(self):
        batch = self._enqueue_claimed()
        limiter = qq_adapter.RateLimiter(self.limiter_path)
        now = time.time()
        for _ in range(5):
            self.assertTrue(limiter.allow("group", "passive", now=now))
        result = qq_adapter.send_fenced(
            self.store, "MSG1", batch["claim_token"], "hi",
            app_id="1906664369", secret="x", limiter=limiter,
        )
        self.assertEqual(result, {"ok": False, "stage": "rate_limited"})
        # Item is still claimed (not fenced to sending), so it can retry.
        state = self.store.load()
        item = queue_core.find_item(state, "qq", "MSG1")
        self.assertEqual(item["status"], "claimed")


    def test_replied_cli_records_reply_message_id(self):
        # Regression: --replied used to take 2 args, but
        # queue_core.mark_replied needs (external_id, message_id, token).
        batch = self._enqueue_claimed()
        with self.store.transaction() as state:
            ok = queue_core.mark_sending(
                state, "qq", "MSG1", batch["claim_token"])
        self.assertTrue(ok)
        store_path = str(Path(self.tmp.name) / "state.json")
        with mock.patch.object(qq_adapter, "state_path",
                               return_value=store_path), \
                mock.patch.object(qq_adapter, "read_app_secret",
                                  return_value="x"):
            rc = qq_adapter.main([
                "--app-id", "1906664369",
                "--replied", "MSG1", "REPLY_MSG_ID", batch["claim_token"],
            ])
        self.assertEqual(rc, 0)
        state = self.store.load()
        item = queue_core.find_item(state, "qq", "MSG1")
        self.assertEqual(item["reply_message_id"], "REPLY_MSG_ID")
        self.assertIn("replied_at", item)


class TestImageSend(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = JsonStateStore(str(Path(self.tmp.name) / "state.json"))
        self.limiter_path = str(Path(self.tmp.name) / "qq-rate.json")
        # A tiny valid PNG (1x1) for upload tests.
        self.png = Path(self.tmp.name) / "tiny.png"
        self.png.write_bytes(
            base64.b64decode(
                "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
            )
        )

    def tearDown(self):
        self.tmp.cleanup()

    def _enqueue_claimed(self):
        with self.store.transaction() as state:
            qq_adapter._ensure_adapter_state(state)
            qq_adapter.ingest_group_at(state, _group_at_data())
            batch = queue_core.claim_batch(state, platform="qq")
        return batch

    def test_upload_missing_file(self):
        with self.assertRaises(qq_adapter.QQError):
            qq_adapter.upload_file("tok", "OPENID", False, "/no/such.png")

    def test_upload_oversize_file(self):
        big = Path(self.tmp.name) / "big.png"
        big.write_bytes(b"\x00" * (qq_adapter.MAX_IMAGE_BYTES + 1))
        with self.assertRaises(qq_adapter.QQError):
            qq_adapter.upload_file("tok", "OPENID", False, str(big))

    def test_upload_returns_file_info(self):
        with mock.patch.object(
            qq_adapter, "api_post",
            return_value={"file_info": "FILEINFO123"},
        ) as post:
            info = qq_adapter.upload_file(
                "tok", "OPENID", False, str(self.png))
        self.assertEqual(info, "FILEINFO123")
        # C2C upload goes to the users files endpoint.
        self.assertIn("/v2/users/OPENID/files", post.call_args[0][0])
        body = post.call_args[0][2]
        self.assertEqual(body["file_type"], 1)
        self.assertFalse(body["srv_send_msg"])
        self.assertTrue(body["file_data"])

    def test_send_c2c_image_body(self):
        with mock.patch.object(
            qq_adapter, "api_post", return_value={"id": "MID1"},
        ) as post:
            result = qq_adapter.send_c2c_image(
                "tok", "OPENID", "FILEINFO123", content="cap",
                msg_id="ORIG", msg_seq=1,
            )
        self.assertEqual(result, {"id": "MID1"})
        url, body = post.call_args[0][0], post.call_args[0][2]
        self.assertIn("/v2/users/OPENID/messages", url)
        self.assertEqual(body["msg_type"], 7)
        self.assertEqual(body["media"], {"file_info": "FILEINFO123"})
        self.assertEqual(body["content"], "cap")
        self.assertEqual(body["msg_id"], "ORIG")

    def test_send_image_fenced_stale(self):
        result = qq_adapter.send_image_fenced(
            self.store, "NOPE", "token", str(self.png), None,
            app_id="1906664369", secret="x",
            limiter=qq_adapter.RateLimiter(self.limiter_path),
        )
        self.assertEqual(result, {"ok": False, "stage": "stale"})

    def test_send_image_fenced_missing_file(self):
        batch = self._enqueue_claimed()
        result = qq_adapter.send_image_fenced(
            self.store, "MSG1", batch["claim_token"], "/no/such.png", None,
            app_id="1906664369", secret="x",
            limiter=qq_adapter.RateLimiter(self.limiter_path),
        )
        self.assertEqual(result, {"ok": False, "stage": "input"})

    def test_send_image_fenced_happy_path(self):
        batch = self._enqueue_claimed()
        calls = []

        def fake_api_post(path, access_token, body):
            calls.append((path, body))
            if path.endswith("/files"):
                return {"file_info": "FILEINFO123"}
            return {"id": "MID1"}

        with mock.patch.object(
            qq_adapter, "api_post", side_effect=fake_api_post), \
            mock.patch.object(
                qq_adapter, "get_access_token",
                return_value=("tok", 7200)):
            result = qq_adapter.send_image_fenced(
                self.store, "MSG1", batch["claim_token"], str(self.png),
                "caption",
                app_id="1906664369", secret="x",
                limiter=qq_adapter.RateLimiter(self.limiter_path),
            )
        self.assertEqual(result, {"ok": True, "message_id": "MID1"})
        # Upload first, then the msg_type 7 send as a passive reply.
        self.assertEqual(len(calls), 2)
        self.assertTrue(calls[0][0].endswith("/files"))
        send_body = calls[1][1]
        self.assertEqual(send_body["msg_type"], 7)
        self.assertEqual(send_body["media"], {"file_info": "FILEINFO123"})
        self.assertEqual(
            send_body["content"],
            "<@!MEMBER1> ⟦回你上一条「hello @bot」⟧：caption")
        self.assertEqual(send_body["msg_id"], "MSG1")


@unittest.skipUnless(HAVE_WEBSOCKET, "websocket-client not importable")
class TestGateway(unittest.TestCase):
    def _gateway(self):
        return qq_adapter.QQGateway("1906664369", "secret-unused-here")

    def test_identify_payload(self):
        gw = self._gateway()
        gw.access_token = "TOKEN123"
        sent = []
        gw._ws = mock.Mock()
        gw._ws.send = lambda payload: sent.append(json.loads(payload))
        gw._identify()
        payload = sent[0]
        self.assertEqual(payload["op"], qq_adapter.OP_IDENTIFY)
        self.assertEqual(payload["d"]["token"], "QQBot TOKEN123")
        self.assertEqual(payload["d"]["intents"], 33554433)
        self.assertEqual(payload["d"]["shard"], [0, 1])

    def test_resume_payload(self):
        gw = self._gateway()
        gw.access_token = "TOKEN123"
        gw.session_id = "SESSION1"
        gw.last_seq = 42
        sent = []
        gw._ws = mock.Mock()
        gw._ws.send = lambda payload: sent.append(json.loads(payload))
        gw._resume()
        payload = sent[0]
        self.assertEqual(payload["op"], qq_adapter.OP_RESUME)
        self.assertEqual(payload["d"]["session_id"], "SESSION1")
        self.assertEqual(payload["d"]["seq"], 42)

    def test_handle_ready(self):
        gw = self._gateway()
        seen = []
        gw.on_ready = lambda user: seen.append(user)
        verdict = gw._handle({
            "op": 0, "s": 1, "t": "READY",
            "d": {"session_id": "S1", "version": 1,
                  "user": {"id": "7354235741691447345", "username": "小平安", "bot": True}},
        })
        self.assertEqual(verdict, "ok")
        self.assertTrue(gw._ready)
        self.assertEqual(gw.session_id, "S1")
        self.assertEqual(seen[0]["username"], "小平安")

    def test_handle_group_at_dispatch(self):
        gw = self._gateway()
        events = []
        gw.on_dispatch = lambda t, d: events.append((t, d))
        verdict = gw._handle({
            "op": 0, "s": 7, "t": "GROUP_AT_MESSAGE_CREATE",
            "d": _group_at_data(),
        })
        self.assertEqual(verdict, "ok")
        self.assertEqual(gw.last_seq, 7)
        self.assertEqual(events[0][0], "GROUP_AT_MESSAGE_CREATE")
        self.assertEqual(events[0][1]["id"], "MSG1")

    def test_handle_c2c_dispatch(self):
        gw = self._gateway()
        events = []
        gw.on_dispatch = lambda t, d: events.append((t, d))
        verdict = gw._handle({
            "op": 0, "s": 8, "t": "C2C_MESSAGE_CREATE", "d": _c2c_data(),
        })
        self.assertEqual(verdict, "ok")
        self.assertEqual(events[0][0], "C2C_MESSAGE_CREATE")

    def test_handle_heartbeat_ack(self):
        gw = self._gateway()
        self.assertEqual(gw._handle({"op": 11}), "ok")
        self.assertTrue(gw.heartbeat_acked)

    def test_handle_invalid_session(self):
        gw = self._gateway()
        gw.session_id = "S1"
        self.assertEqual(gw._handle({"op": 9}), "invalid")

    def test_handle_reconnect(self):
        gw = self._gateway()
        self.assertEqual(gw._handle({"op": 7}), "reconnect")

    def test_handle_hello_updates_interval(self):
        gw = self._gateway()
        self.assertEqual(
            gw._handle({"op": 10, "d": {"heartbeat_interval": 30000}}), "ok")
        self.assertAlmostEqual(gw.heartbeat_interval, 30.0)


if __name__ == "__main__":
    unittest.main()
