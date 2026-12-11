"""Two-layer keyword library tests （涛爸 2026-12-11).

Permanent layer is manual per bot; temporary layer self-expands,
lives seven days initially, and each headless hit adds exactly
48 hours.  Keyword hits trigger evaluation, never a forced reply.
No network or credentials.
"""
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from bridge_core import inbound as inbound_mod
from bridge_core import keywords as keywords_mod
from bridge_core import qq as qq_adapter
from bridge_core import queue as queue_core
from bridge_core.store import JsonStateStore

GROUP = "GROUP_TEST"
OWNER = "OWNER_TEST"
OTHER = "OTHER_TEST"
DAY = 86400


def _data(message_id="M1", content="hello", sender=OTHER, mentions=None):
    return {
        "id": message_id,
        "content": content,
        "timestamp": "2026-12-11T23:00:00+08:00",
        "group_openid": GROUP,
        "author": {"member_openid": sender, "username": "someone",
                   "bot": False},
        "mentions": mentions or [],
        "attachments": [],
    }


class KeywordCase(unittest.TestCase):
    def setUp(self):
        self.env = mock.patch.dict(os.environ, {
            "QQ_BRIDGE_BOT_NAMES": "小平安",
            "QQ_BRIDGE_KEYWORDS_PERMANENT": "",
            "QQ_BRIDGE_KEYWORDS_FILE": "",
            "QQ_BRIDGE_KEYWORD_TEMP_CAPACITY": "200",
        })
        self.env.start()

    def tearDown(self):
        self.env.stop()

    def state(self):
        state = {"owner_id": OWNER, "group_id": GROUP, "queue": []}
        qq_adapter._ensure_adapter_state(state)
        return state


class TestPermanentLayer(KeywordCase):
    def test_xiaopingan_profile_only_for_xiaopingan(self):
        words = keywords_mod.permanent_keywords(
            {}, bot_names=("小平安",))
        for word in ("小平安", "技术总监", "CTO", "云桥", "桥",
                     "织梦", "画布", "寻址", "mesh", "claim",
                     "fence", "QQ bot"):
            self.assertIn(word, words)
        other = keywords_mod.permanent_keywords(
            {}, bot_names=("小月亮",))
        self.assertIn("小月亮", other)
        self.assertNotIn("技术总监", other)

    def test_env_and_state_permanent(self):
        with mock.patch.dict(os.environ, {
                "QQ_BRIDGE_KEYWORDS_PERMANENT": "产品经理,PRD"}):
            state = self.state()
            result = keywords_mod.add_permanent_keywords(
                state, ["原型", "原型", "api_token"])
            self.assertEqual(result["added"], ["原型"])
            self.assertEqual(result["rejected"], ["api_token"])
            words = keywords_mod.permanent_keywords(
                state, bot_names=("小月亮",))
            self.assertIn("产品经理", words)
            self.assertIn("PRD", words)
            self.assertIn("原型", words)


class TestTempLifecycle(KeywordCase):
    def test_initial_week_headless_hit_adds_48h_not_reset(self):
        state = self.state()
        now = 1_000_000.0
        keywords_mod.add_temp_keywords(
            state, ["星尘计划"], source="project", now=now,
            bot_names=("小平安",))
        row = state["keyword_temp"][0]
        self.assertEqual(row["created_at"], now)
        self.assertEqual(row["last_hit_at"], now)
        self.assertEqual(row["expires_at"], now + 7 * DAY)

        hit_at = now + 6 * DAY
        hits = keywords_mod.match_keywords(
            state, "星尘计划推进到哪了", bot_names=("小平安",),
            now=hit_at)
        self.assertEqual(hits[0]["layer"], "temp")
        keywords_mod.record_headless_hits(
            state, hits, now=hit_at, chat_id=GROUP)
        # +48h on the old expiry, not hit_at + 7 days.
        self.assertEqual(row["expires_at"], now + 9 * DAY)
        self.assertEqual(row["last_hit_at"], hit_at)
        self.assertEqual(row["hits"], 1)

    def test_at_and_name_messages_do_not_extend(self):
        state = self.state()
        now = 1_000_000.0
        keywords_mod.add_temp_keywords(
            state, ["星尘计划"], source="project", now=now,
            bot_names=("小平安",))
        expires = state["keyword_temp"][0]["expires_at"]
        for index, content in enumerate((
                "@小平安 星尘计划推进到哪了",
                "小平安，星尘计划推进到哪了")):
            item = qq_adapter.ingest_group_message(
                state, _data(f"M{index}", content), "BOT_ID",
                now=now + DAY)
            self.assertTrue(item["mentioned"]["addressed"])
            self.assertFalse(item["mentioned"]["keyword"])
        self.assertEqual(state["keyword_temp"][0]["expires_at"], expires)
        self.assertEqual(state["keyword_temp"][0]["hits"], 0)

    def test_headless_ingest_extends_and_expired_pruned(self):
        state = self.state()
        now = 1_000_000.0
        keywords_mod.add_temp_keywords(
            state, ["星尘计划", "旧词项目"], source="project", now=now,
            bot_names=("小平安",))
        item = qq_adapter.ingest_group_message(
            state, _data("M1", "星尘计划推进到哪了", sender=OWNER),
            "BOT_ID",
            now=now + DAY)
        self.assertEqual(item["status"], "pending")
        self.assertTrue(item["mentioned"]["keyword"])
        self.assertEqual(
            item["mentioned"]["keyword_hits"][0]["keyword"], "星尘计划")
        row = next(r for r in state["keyword_temp"]
                   if r["keyword"] == "星尘计划")
        self.assertEqual(row["expires_at"], now + 9 * DAY)

        removed = keywords_mod.prune_temp_keywords(
            state, now=now + 8 * DAY)
        self.assertEqual(removed, ["旧词项目"])
        self.assertEqual(
            [r["keyword"] for r in state["keyword_temp"]], ["星尘计划"])

    def test_capacity_generic_and_credential_rejected(self):
        state = self.state()
        with mock.patch.dict(os.environ, {
                "QQ_BRIDGE_KEYWORD_TEMP_CAPACITY": "2"}):
            result = keywords_mod.add_temp_keywords(
                state,
                ["甲项目", "乙项目", "丙项目", "这个", "x",
                 "secret-token", "密码123"],
                source="test", now=1000.0, bot_names=("小平安",))
        self.assertEqual(len(state["keyword_temp"]), 2)
        self.assertIn("这个", result["rejected"])
        self.assertIn("secret-token", result["rejected"])

    def test_feedback_downgrade_remove_and_relevant(self):
        state = self.state()
        keywords_mod.add_temp_keywords(
            state, ["星尘计划"], source="project", now=1000.0,
            bot_names=("小平安",))
        for _ in range(2):
            keywords_mod.keyword_feedback(
                state, ["星尘计划"], relevant=False, now=1001.0)
        self.assertEqual(len(state["keyword_temp"]), 1)
        keywords_mod.keyword_feedback(
            state, ["星尘计划"], relevant=True, now=1002.0)
        self.assertEqual(
            state["keyword_temp"][0]["irrelevant_count"], 0)
        for _ in range(3):
            result = keywords_mod.keyword_feedback(
                state, ["星尘计划"], relevant=False, now=1003.0)
        self.assertEqual(result["removed"], ["星尘计划"])
        self.assertEqual(state["keyword_temp"], [])

    def test_extract_and_learn_from_reply(self):
        state = self.state()
        result = keywords_mod.learn_from_text(
            state,
            "「星尘计划」v2.0.5 已部署，mesh 通道和画布模块都通了，"
            "token 不要进库",
            source="reply:M1", now=1000.0, bot_names=("小平安",))
        words = [row["keyword"] for row in state["keyword_temp"]]
        self.assertIn("星尘计划", words)
        self.assertIn("v2.0.5", words)
        self.assertNotIn("mesh", words)  # already permanent
        self.assertFalse(any("token" in word for word in words))
        self.assertTrue(result["added"])


class TestKeywordAddressing(KeywordCase):
    def test_permanent_headless_triggers_evaluation(self):
        state = self.state()
        item = qq_adapter.ingest_group_message(
            state,
            _data("M1", "云桥又慢了，看看哪段卡住", sender=OWNER),
            "BOT_ID",
            now=1000.0)
        self.assertEqual(item["status"], "pending")
        self.assertTrue(item["mentioned"]["keyword"])
        layers = {hit["layer"]
                  for hit in item["mentioned"]["keyword_hits"]}
        self.assertEqual(layers, {"permanent"})
        payload = qq_adapter.build_payload(
            state, {"claim_token": "t", "items": [item]},
            checkpoint=None)
        self.assertIn("keyword trigger only",
                      payload["items"][0]["addressing_instruction"])
        self.assertIn("recent_context", payload["items"][0])

    def test_other_addressee_and_third_person_do_not_trigger(self):
        state = self.state()
        cases = [
            _data("M1", "@小月亮 云桥你看看", sender=OWNER),
            _data("M2", "小月亮，云桥你看看", sender=OWNER),
            _data("M3", "小平安还没回，云桥先放着", sender=OWNER),
            _data("M4", "云桥的事你问问他", sender=OWNER),
            _data("M5", "<@MEMBER9> 云桥你看看", sender=OWNER,
                  mentions=[{"id": "MEMBER9", "is_you": False}]),
        ]
        for data in cases:
            item = qq_adapter.ingest_group_message(
                state, data, "BOT_ID", now=1000.0)
            self.assertFalse(item["mentioned"]["keyword"], data)
            self.assertEqual(item["status"], "done", data)

    def test_no_claim_placeholder_for_keyword_ack_or_ask(self):
        cases = [
            ("M1", "云桥又慢了", {
                "at": False, "name": False, "context": False,
                "keyword": True, "addressed": True}),
            ("M2", "<@BOT> 收到，四项已落地", {
                "at": True, "name": False, "context": False,
                "keyword": False, "addressed": True}),
            ("M3", "<@BOT> 云桥为什么慢？", {
                "at": True, "name": False, "context": False,
                "keyword": False, "addressed": True}),
        ]
        for external_id, text, mentioned in cases:
            with tempfile.TemporaryDirectory() as tmp:
                store = JsonStateStore(str(Path(tmp) / "state.json"))
                with store.transaction() as state:
                    qq_adapter._ensure_adapter_state(state)
                    state["owner_id"] = OWNER
                    item = queue_core.enqueue(
                        state, platform="qq", external_id=external_id,
                        chat_id=GROUP, chat_type="group",
                        sender_id=OWNER, sender_name="owner",
                        is_bot=False, text=text, date=None,
                        item_class=queue_core.CLASS_REQUEST,
                        now=__import__("time").time())
                    item["mentioned"] = mentioned
                with mock.patch.object(
                        qq_adapter, "send_group_message") as send_group:
                    payload = qq_adapter._claim_and_payload(store)
                self.assertEqual(payload["count"], 1, external_id)
                send_group.assert_not_called()
                saved = queue_core.find_item(
                    store.load(), "qq", external_id)
                self.assertNotIn("placeholder_sent_at", saved)
                self.assertNotIn("placeholder_marked_at", saved)


class TestHeadlessOwnerOnly(KeywordCase):
    """涛爸 2026-12-11 定版：无头源头只能是涛爸本人。"""

    def _seed_bot_call(self, state):
        qq_adapter.ingest_group_at(
            state,
            _data("P1", "小平安，升级好了吗", sender=OWNER,
                  mentions=[{"id": "BOT_MEMBER", "is_you": True}]),
            now=999.0)

    def test_owner_headless_keyword_and_context_trigger(self):
        state = self.state()
        keyword_item = qq_adapter.ingest_group_message(
            state, _data("M1", "云桥又慢了", sender=OWNER),
            "BOT_ID", now=1000.0)
        self.assertEqual(keyword_item["status"], "pending")
        self.assertTrue(keyword_item["mentioned"]["keyword"])
        self.assertTrue(keyword_item["mentioned"]["addressed"])

        state = self.state()
        self._seed_bot_call(state)
        context_item = qq_adapter.ingest_group_message(
            state, _data("M2", "你到底行不行啊？", sender=OWNER),
            "BOT_ID", now=1000.0)
        self.assertEqual(context_item["status"], "pending")
        self.assertTrue(context_item["mentioned"]["context"])
        self.assertTrue(context_item["mentioned"]["addressed"])

    def test_other_headless_keyword_and_context_silent(self):
        state = self.state()
        now = 1_000_000.0
        keywords_mod.add_temp_keywords(
            state, ["星尘计划"], source="project", now=now,
            bot_names=("小平安",))
        expires = state["keyword_temp"][0]["expires_at"]
        keyword_item = qq_adapter.ingest_group_message(
            state, _data("M1", "星尘计划推进到哪了", sender=OTHER),
            "BOT_ID", now=now + DAY)
        self.assertEqual(keyword_item["status"], "done")
        self.assertEqual(keyword_item["done_reason"], "context-only")
        self.assertFalse(keyword_item["mentioned"]["keyword"])
        self.assertFalse(keyword_item["mentioned"]["addressed"])
        # A non-owner headless hit is not accepted, so it does not
        # extend the temporary word's life.
        self.assertEqual(state["keyword_temp"][0]["expires_at"], expires)
        self.assertEqual(state["keyword_temp"][0]["hits"], 0)

        state = self.state()
        self._seed_bot_call(state)
        context_item = qq_adapter.ingest_group_message(
            state, _data("M2", "你到底行不行啊？", sender=OTHER),
            "BOT_ID", now=1000.0)
        self.assertEqual(context_item["status"], "done")
        self.assertEqual(context_item["done_reason"], "context-only")
        self.assertFalse(context_item["mentioned"]["context"])
        self.assertFalse(context_item["mentioned"]["addressed"])

    def test_other_at_and_name_still_trigger(self):
        state = self.state()
        cases = [
            _data("M1", "云桥看看", sender=OTHER,
                  mentions=[{"id": "BOT_MEMBER", "is_you": True}]),
            _data("M2", "@小平安 云桥看看", sender=OTHER),
            _data("M3", "小平安，云桥看看", sender=OTHER),
        ]
        for data in cases:
            item = qq_adapter.ingest_group_message(
                state, data, "BOT_ID", now=1000.0)
            self.assertEqual(item["status"], "pending", data)
            self.assertTrue(item["mentioned"]["addressed"], data)
            self.assertFalse(item["mentioned"]["keyword"], data)


class TestExplicitOtherAddresseeGuard(KeywordCase):
    """@别人时，其他 bot 不得靠 context/keyword 抢答。"""

    def _seed_call(self, state, bot_name):
        qq_adapter.ingest_group_at(
            state,
            _data("P1", f"{bot_name}，升级好了吗", sender=OWNER,
                  mentions=[{"id": "BOT_MEMBER", "is_you": True}]),
            now=999.0)

    def test_selected_at_moon_does_not_wake_xizai_but_wakes_moon(self):
        with mock.patch.dict(os.environ,
                             {"QQ_BRIDGE_BOT_NAMES": "曦仔"}):
            state = self.state()
            self._seed_call(state, "曦仔")
            item = qq_adapter.ingest_group_message(
                state,
                _data("M1", "<@MOON_MEMBER> 你呢", sender=OWNER,
                      mentions=[{"id": "MOON_MEMBER",
                                 "is_you": False}]),
                "XIZAI_BOT_ID", now=1000.0)
            self.assertEqual(item["status"], "done")
            self.assertEqual(item["done_reason"], "context-only")
            self.assertFalse(item["mentioned"]["context"])
            self.assertFalse(item["mentioned"]["keyword"])
            self.assertFalse(item["mentioned"]["addressed"])

        with mock.patch.dict(os.environ,
                             {"QQ_BRIDGE_BOT_NAMES": "小月亮"}):
            state = self.state()
            item = qq_adapter.ingest_group_message(
                state,
                _data("M1", "<@MOON_MEMBER> 你呢", sender=OWNER,
                      mentions=[{"id": "MOON_MEMBER",
                                 "is_you": True}]),
                "MOON_BOT_ID", now=1000.0)
            self.assertEqual(item["status"], "pending")
            self.assertTrue(item["mentioned"]["at"])
            self.assertTrue(item["mentioned"]["addressed"])

    def test_selected_or_hand_at_other_suppresses_context_and_keyword(self):
        cases = [
            _data("M1", "<@MOON_MEMBER> 你呢", sender=OWNER,
                  mentions=[{"id": "MOON_MEMBER", "is_you": False}]),
            _data("M2", "<@MOON_MEMBER> 云桥你看看", sender=OWNER,
                  mentions=[{"id": "MOON_MEMBER", "is_you": False}]),
            _data("M3", "@小月亮 你呢", sender=OWNER),
            _data("M4", "@小月亮 云桥你看看", sender=OWNER),
            _data("M5", "@涛哥-空空 云桥你看看", sender=OWNER),
        ]
        for data in cases:
            state = self.state()
            self._seed_call(state, "小平安")
            item = qq_adapter.ingest_group_message(
                state, data, "BOT_ID", now=1000.0)
            self.assertEqual(item["status"], "done", data)
            self.assertEqual(item["done_reason"], "context-only", data)
            self.assertFalse(item["mentioned"]["context"], data)
            self.assertFalse(item["mentioned"]["keyword"], data)
            self.assertFalse(item["mentioned"]["addressed"], data)

    def test_owner_headless_followup_still_wakes_xiaopingan(self):
        state = self.state()
        self._seed_call(state, "小平安")
        item = qq_adapter.ingest_group_message(
            state, _data("M1", "你呢，部署了吗？", sender=OWNER),
            "BOT_ID", now=1000.0)
        self.assertEqual(item["status"], "pending")
        self.assertTrue(item["mentioned"]["context"])
        self.assertTrue(item["mentioned"]["addressed"])


class TestReplyReferenceLabel(KeywordCase):
    """Replies @ the sender and identify the original message."""

    def test_body_uses_reply_label(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = JsonStateStore(str(Path(tmp) / "state.json"))
            with store.transaction() as state:
                qq_adapter._ensure_adapter_state(state)
                state["owner_id"] = OWNER
                qq_adapter.ingest_group_at(
                    state,
                    _data("M2", "云桥为什么慢？", sender=OTHER))
                batch = queue_core.claim_batch(state, platform="qq")
            with mock.patch.object(
                    qq_adapter, "api_post",
                    return_value={"id": "MID1"}) as post,                     mock.patch.object(
                        qq_adapter, "get_access_token",
                        return_value=("tok", 7200)):
                result = qq_adapter.send_fenced(
                    store, "M2", batch["claim_token"], "正在查",
                    app_id="1906664369", secret="x",
                    limiter=qq_adapter.RateLimiter(
                        str(Path(tmp) / "rate.json")))
            self.assertEqual(result, {"ok": True, "message_id": "MID1"})
            body = post.call_args[0][2]
            self.assertEqual(
                body["markdown"]["content"],
                f"<@!{OTHER}> ⟦回你上一条「云桥为什么慢？」⟧：正在查")
            saved = queue_core.find_item(store.load(), "qq", "M2")
            self.assertEqual(
                saved["reply_text"],
                "⟦回你上一条「云桥为什么慢？」⟧：正在查")

    def test_existing_label_not_duplicated(self):
        item = {"text": "云桥为什么慢？"}
        self.assertEqual(
            qq_adapter._labelled_reply_text(
                item, "回你上一条「云桥为什么慢？」：正在查"),
            "⟦回你上一条「云桥为什么慢？」⟧：正在查")

    def test_label_not_nested_when_quoting_labelled_reply(self):
        item = {"text": "@涛哥-空空 回你上一条「早上好」：涛爸早上好，我在。"}
        out = qq_adapter._labelled_reply_text(item, "我在")
        self.assertEqual(out.count("回你上一条"), 1)
        self.assertEqual(out, "⟦回你上一条「涛爸早上好，我在。」⟧：我在")

    def test_label_not_nested_multilayer(self):
        item = {"text": "回你上一条「回你上一条「早上好」：涛爸早上好」：收到"}
        out = qq_adapter._labelled_reply_text(item, "好的")
        self.assertEqual(out.count("回你上一条"), 1)

    def test_nested_labels_in_body_collapsed(self):
        item = {"text": "早上好"}
        out = qq_adapter._labelled_reply_text(
            item, "回你上一条「回你上一条「早上好」：x」：收到")
        self.assertEqual(out, "⟦回你上一条「早上好」⟧：收到")

    def test_marker_label_not_repeated_when_quoted(self):
        item = {"text": "@涛哥-空空 ⟦回你上一条「早上好」⟧：涛爸早上好，我在。"}
        out = qq_adapter._labelled_reply_text(item, "我在")
        self.assertEqual(out.count("⟦"), 1)
        self.assertEqual(out, "⟦回你上一条「涛爸早上好，我在。」⟧：我在")

    def test_marker_quote_chain_three_layers_single_label(self):
        a = qq_adapter._labelled_reply_text(
            {"text": "早上好", "sender_name": "涛哥-空空"}, "涛爸早上好，我在。")
        b = qq_adapter._labelled_reply_text(
            {"text": f"@涛哥-空空 {a}", "sender_name": "小月亮"}, "收到")
        c = qq_adapter._labelled_reply_text(
            {"text": b, "sender_name": "小倔牛"}, "好的")
        for out in (a, b, c):
            self.assertEqual(out.count("⟦"), 1)
            self.assertEqual(out.count("回你上一条"), 1)
        self.assertEqual(c, "⟦回你上一条「收到」⟧：好的")

    def test_private_reply_has_no_label(self):
        # 涛爸 2026-12-11: C2C 私聊不需要引用上一条；群聊保留标签。
        item = {"text": "收到", "chat_type": "private",
                "sender_name": "涛哥-空空"}
        self.assertEqual(
            qq_adapter._labelled_reply_text(item, "私聊通了就好。"),
            "私聊通了就好。")
        self.assertEqual(
            qq_adapter._labelled_reply_text(
                item, "⟦回你上一条「收到」⟧：私聊通了就好。"),
            "私聊通了就好。")
        self.assertEqual(
            qq_adapter._labelled_reply_text(
                item, "回你上一条「收到」：私聊通了就好。"),
            "私聊通了就好。")
        group = {"text": "收到", "chat_type": "group"}
        self.assertIn("⟦回你上一条「收到」⟧：",
                      qq_adapter._labelled_reply_text(group, "好"))

    def test_marker_segment_mid_text_stripped_from_snippet(self):
        item = {"text": "看看 ⟦回你上一条「旧」⟧ 这个"}
        out = qq_adapter._labelled_reply_text(item, "好")
        self.assertEqual(out, "⟦回你上一条「看看 这个」⟧：好")


class TestKeywordCommands(KeywordCase):
    def test_parse_and_status_text_remaining(self):
        self.assertEqual(
            inbound_mod.parse_slash_command(
                "@小平安 /keywords", bot_names=("小平安",)),
            inbound_mod.COMMAND_KEYWORDS)
        state = self.state()
        keywords_mod.add_temp_keywords(
            state, ["星尘计划"], source="project", now=1000.0,
            bot_names=("小平安",))
        text = keywords_mod.keyword_status_text(
            state, bot_names=("小平安",), now=1000.0 + DAY)
        self.assertIn("永驻", text)
        self.assertIn("星尘计划", text)
        self.assertIn("剩余 6 天", text)

    def test_cli_add_and_list_without_secret(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "state.json")
            out = io.StringIO()
            with redirect_stdout(out):
                code = qq_adapter.main([
                    "--keyword-state-path", path,
                    "--keyword-add-temp", "星尘计划",
                    "--keyword-source", "project"])
            self.assertEqual(code, 0)
            self.assertIn("星尘计划", out.getvalue())
            out = io.StringIO()
            with redirect_stdout(out):
                code = qq_adapter.main([
                    "--keyword-state-path", path, "--keywords"])
            self.assertEqual(code, 0)
            body = json.loads(out.getvalue())
            self.assertEqual(body["temp_count"], 1)
            self.assertAlmostEqual(
                body["temp"][0]["remaining_days"], 7.0, delta=0.01)


if __name__ == "__main__":
    unittest.main()
