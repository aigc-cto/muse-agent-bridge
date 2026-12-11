"""Offline tests for QQ bridge v1.0.8 (涛爸 2026-12-11 04:36 定）.

Three parts:
1. Context recognition, three-step rule (recognise -> evaluate ->
   decide): a message with no @ and no name is still addressed to
   the bot when the recent thread shows it is aimed at it; a
   context-addressed item is only woken when it needs a reply.
2. Responder self-healing (hook watchdog, option B): a heartbeat
   file records intake/wake activity; the hook fires a watchdog
   payload when addressed items sit pending while the wake
   heartbeat is stale.
3. Token optimisation (曦仔提案 1/2/5/6): bounded increment with
   roll-up, burst coalescing with owner/@ immediate, short display
   ids in context views.

No network or credentials are used.
"""
import json
import os
import tempfile
import time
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
                mentions=None, username="someone"):
    return {
        "id": message_id,
        "content": content,
        "timestamp": "2026-12-11T03:00:00+08:00",
        "group_openid": GROUP_OPENID,
        "author": {"member_openid": sender, "username": username,
                   "bot": False},
        "mentions": mentions if mentions is not None else [],
    }


def _bot_mention():
    return [{"bot": True, "id": BOT_MEMBER_ID, "is_you": True,
             "member_nickname": "小平安", "username": "小平安"}]


def _addressed_item(external_id, text, sender="MEMBER1", **extra):
    """A queued item whose mentioned verdict says addressed."""
    item = {
        "platform": "qq",
        "external_id": external_id,
        "chat_id": GROUP_OPENID,
        "chat_type": "group",
        "sender_id": sender,
        "sender_name": "someone",
        "is_bot": False,
        "text": text,
        "date": "2026-12-11T03:00:00+08:00",
        "status": "done",
        "replied_at": None,
        "mentioned": {"at": True, "name": False, "context": False,
                      "keyword": False, "keyword_hits": [], "addressed": True},
    }
    item.update(extra)
    return item


def _context_item(external_id, text, sender="MEMBER1"):
    item = _addressed_item(external_id, text, sender=sender)
    item["mentioned"] = {"at": False, "name": False, "context": True,
                         "keyword": False, "keyword_hits": [], "addressed": True}
    return item


class TestContextAddressesBot(unittest.TestCase):
    """context_addresses_bot: no @, no name, but the thread shows
    the message is aimed at the bot."""

    def test_second_person_question_after_bot_call(self):
        recent = [_addressed_item("P1", "小平安，升级好了吗")]
        self.assertTrue(qq_adapter.context_addresses_bot(
            "你到底行不行啊？", recent))

    def test_reply_reference_after_unanswered_call(self):
        recent = [_addressed_item("P1", "小平安，跨版本升级会不会出bug？")]
        self.assertTrue(qq_adapter.context_addresses_bot(
            "怎么还没回复我", recent))

    def test_question_about_recognition_after_call(self):
        recent = [_addressed_item("P1", "小平安，你又行了？")]
        self.assertTrue(qq_adapter.context_addresses_bot(
            "现在能识别我这句话是问你的？", recent))

    def test_follow_up_after_bot_reply(self):
        recent = [_addressed_item(
            "P1", "小平安，这个怎么做？", replied_at=1234567890.0)]
        self.assertTrue(qq_adapter.context_addresses_bot(
            "你说得对吗？", recent))

    def test_third_person_name_is_not_context(self):
        recent = [_addressed_item("P1", "小平安，升级好了吗")]
        self.assertFalse(qq_adapter.context_addresses_bot(
            "小平安还没回", recent))

    def test_third_person_name_with_you_belongs_to_other(self):
        recent = [_addressed_item("P1", "小平安，升级好了吗")]
        self.assertFalse(qq_adapter.context_addresses_bot(
            "小平安还没回，你问问他", recent))

    def test_no_bot_in_thread_is_not_context(self):
        recent = [{
            "platform": "qq", "external_id": "P1",
            "chat_id": GROUP_OPENID, "text": "今天天气不错",
            "status": "done", "replied_at": None,
            "mentioned": {"at": False, "name": False, "context": False,
                          "keyword": False, "keyword_hits": [], "addressed": False},
        }]
        self.assertFalse(qq_adapter.context_addresses_bot(
            "你帮我看看", recent))

    def test_no_recent_context_is_not_context(self):
        self.assertFalse(qq_adapter.context_addresses_bot(
            "你到底行不行啊？", []))

    def test_names_another_member_is_not_context(self):
        recent = [_addressed_item("P1", "小平安，升级好了吗")]
        self.assertFalse(qq_adapter.context_addresses_bot(
            "小月亮你帮我看看", recent))

    def test_bare_exclamation_is_not_context(self):
        recent = [_addressed_item("P1", "小平安，升级好了吗")]
        self.assertFalse(qq_adapter.context_addresses_bot("哈哈", recent))

    def test_bare_statement_is_not_context(self):
        recent = [_addressed_item("P1", "小平安，升级好了吗")]
        self.assertFalse(qq_adapter.context_addresses_bot("这个不错", recent))

    def test_empty_is_not_context(self):
        recent = [_addressed_item("P1", "小平安，升级好了吗")]
        self.assertFalse(qq_adapter.context_addresses_bot("", recent))


class TestContextIngest(unittest.TestCase):
    """Ingest: a context-directed message stays pending with
    mentioned.context=True; plain chatter is still context-only."""

    def test_context_directed_stays_pending(self):
        state = _fresh_state()
        state["owner_id"] = USER_OPENID
        qq_adapter.ingest_group_at(
            state, _group_data("P1", "小平安，升级好了吗",
                               sender=USER_OPENID, mentions=_bot_mention()))
        item = qq_adapter.ingest_group_message(
            state, _group_data("M1", "你到底行不行啊？",
                               sender=USER_OPENID),
            BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(item["status"], "pending")
        self.assertEqual(item["mentioned"], {
            "at": False, "name": False, "context": True,
            "keyword": False, "keyword_hits": [], "addressed": True})

    def test_plain_chatter_still_context_only(self):
        state = _fresh_state()
        item = qq_adapter.ingest_group_message(
            state, _group_data("M1", "今天天气不错", sender="MEMBER1"),
            BOT_USER_ID)
        self.assertIsNotNone(item)
        self.assertEqual(item["status"], "done")
        self.assertEqual(item["done_reason"], "context-only")
        self.assertEqual(item["mentioned"], {
            "at": False, "name": False, "context": False,
            "keyword": False, "keyword_hits": [], "addressed": False})

    def test_third_person_still_context_only(self):
        state = _fresh_state()
        qq_adapter.ingest_group_at(
            state, _group_data("P1", "小平安，升级好了吗",
                               sender="MEMBER1", mentions=_bot_mention()))
        item = qq_adapter.ingest_group_message(
            state, _group_data("M1", "小平安还没回", sender="MEMBER1"),
            BOT_USER_ID)
        self.assertEqual(item["status"], "done")
        self.assertEqual(item["done_reason"], "context-only")


class TestNeedsReply(unittest.TestCase):
    """needs_reply: step 2 — only context items are gated."""

    def test_at_call_always_needs_reply(self):
        mentioned = {"at": True, "name": False, "context": False,
                     "keyword": False, "keyword_hits": [], "addressed": True}
        self.assertTrue(qq_adapter.needs_reply("小平安你好", mentioned, []))

    def test_name_call_always_needs_reply(self):
        mentioned = {"at": False, "name": True, "context": False,
                     "keyword": False, "keyword_hits": [], "addressed": True}
        self.assertTrue(qq_adapter.needs_reply("小平安你好", mentioned, []))

    def test_legacy_item_needs_reply(self):
        self.assertTrue(qq_adapter.needs_reply("hello", None, []))

    def test_context_question_needs_reply(self):
        mentioned = {"at": False, "name": False, "context": True,
                     "keyword": False, "keyword_hits": [], "addressed": True}
        self.assertTrue(qq_adapter.needs_reply(
            "你到底行不行啊？", mentioned, []))

    def test_context_reply_reference_needs_reply(self):
        mentioned = {"at": False, "name": False, "context": True,
                     "keyword": False, "keyword_hits": [], "addressed": True}
        self.assertTrue(qq_adapter.needs_reply(
            "怎么还没回复我", mentioned, []))

    def test_context_greeting_needs_no_reply(self):
        mentioned = {"at": False, "name": False, "context": True,
                     "keyword": False, "keyword_hits": [], "addressed": True}
        self.assertFalse(qq_adapter.needs_reply("哦", mentioned, []))
        self.assertFalse(qq_adapter.needs_reply("哈哈", mentioned, []))
        self.assertFalse(qq_adapter.needs_reply("好的", mentioned, []))

    def test_context_plain_statement_needs_no_reply(self):
        mentioned = {"at": False, "name": False, "context": True,
                     "keyword": False, "keyword_hits": [], "addressed": True}
        self.assertFalse(qq_adapter.needs_reply("你还在啊", mentioned, []))

    def test_context_already_answered_needs_no_reply(self):
        mentioned = {"at": False, "name": False, "context": True,
                     "keyword": False, "keyword_hits": [], "addressed": True}
        recent = [_addressed_item(
            "P1", "你到底行不行啊？", replied_at=1234567890.0)]
        self.assertFalse(qq_adapter.needs_reply(
            "你到底行不行啊？", mentioned, recent))

    def test_context_same_text_unanswered_needs_reply(self):
        mentioned = {"at": False, "name": False, "context": True,
                     "keyword": False, "keyword_hits": [], "addressed": True}
        recent = [_addressed_item("P1", "你到底行不行啊？")]
        self.assertTrue(qq_adapter.needs_reply(
            "你到底行不行啊？", mentioned, recent))


class TestFilterContextNoReply(unittest.TestCase):
    """filter_context_no_reply: claim-time close with reason."""

    def test_no_reply_item_closed_and_excluded(self):
        state = _fresh_state()
        ctx = _context_item("M1", "哦")
        ctx["status"] = "pending"
        ctx["received_at"] = 1700000000.0
        state["queue"].append(ctx)
        name_item = _addressed_item("M2", "小平安，升级好了吗")
        name_item["mentioned"] = {
            "at": False, "name": True, "context": False, "addressed": True}
        name_item["status"] = "pending"
        name_item["received_at"] = 1700000001.0
        state["queue"].append(name_item)
        batch = queue_core.claim_batch(state, platform="qq")
        self.assertIsNotNone(batch)
        kept = qq_adapter.filter_context_no_reply(state, batch["items"])
        self.assertEqual([it["external_id"] for it in kept], ["M2"])
        closed = queue_core.find_item(state, "qq", "M1")
        self.assertEqual(closed["status"], "done")
        self.assertEqual(closed["done_reason"], "context-no-reply")

    def test_needs_reply_context_item_kept(self):
        state = _fresh_state()
        ctx = _context_item("M1", "你到底行不行啊？")
        ctx["status"] = "pending"
        ctx["received_at"] = 1700000000.0
        state["queue"].append(ctx)
        batch = queue_core.claim_batch(state, platform="qq")
        kept = qq_adapter.filter_context_no_reply(state, batch["items"])
        self.assertEqual([it["external_id"] for it in kept], ["M1"])


class TestHeartbeatAndWatchdog(unittest.TestCase):
    """Heartbeat file + responder_stalled watchdog (option B)."""

    def test_heartbeat_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "heartbeat.json")
            self.assertTrue(
                qq_adapter.touch_heartbeat("intake", path=path))
            self.assertTrue(
                qq_adapter.touch_heartbeat("wake", "M1", path=path))
            data = qq_adapter.load_heartbeat(path)
            self.assertIsNotNone(data)
            self.assertIn("last_intake_at", data)
            self.assertIn("last_wake_at", data)
            self.assertEqual(data["last_wake_external_id"], "M1")

    def test_load_heartbeat_missing_is_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertIsNone(qq_adapter.load_heartbeat(
                str(Path(tmp) / "nope.json")))

    def test_touch_heartbeat_never_raises(self):
        # Parent is a regular file, not a directory: makedirs fails
        # with NotADirectoryError (an OSError) and the touch returns
        # False instead of raising.
        with tempfile.TemporaryDirectory() as tmp:
            blocker = str(Path(tmp) / "blocker")
            Path(blocker).write_text("x", encoding="utf-8")
            self.assertFalse(qq_adapter.touch_heartbeat(
                "wake", path=blocker + "/heartbeat.json"))

    def _stale_pending_state(self, now):
        state = _fresh_state()
        item = _addressed_item("M1", "小平安，升级好了吗")
        item["status"] = "pending"
        item["received_at"] = now - 300
        state["queue"].append(item)
        return state

    def test_watchdog_fires_on_stale_pending_and_stale_wake(self):
        now = 1700000000.0
        state = self._stale_pending_state(now)
        heartbeat = {"last_wake_at": "2023-01-01T00:00:00+00:00",
                     "last_intake_at": "2023-01-01T00:00:00+00:00"}
        report = qq_adapter.responder_stalled(state, heartbeat, now=now)
        self.assertIsNotNone(report)
        self.assertEqual(report["kind"], "responder-stalled")
        self.assertEqual(len(report["pending"]), 1)
        self.assertEqual(report["pending"][0]["external_id"], "M1")
        self.assertFalse(report["lane_blocked"])

    def test_watchdog_quiet_when_wake_is_fresh(self):
        now = 1700000000.0
        state = self._stale_pending_state(now)
        heartbeat = {
            "last_wake_at": time.strftime(
                "%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(now - 10)),
        }
        self.assertIsNone(
            qq_adapter.responder_stalled(state, heartbeat, now=now))

    def test_watchdog_quiet_when_nothing_pending(self):
        now = 1700000000.0
        state = _fresh_state()
        self.assertIsNone(
            qq_adapter.responder_stalled(state, None, now=now))

    def test_watchdog_quiet_when_pending_is_fresh(self):
        now = 1700000000.0
        state = _fresh_state()
        item = _addressed_item("M1", "小平安，升级好了吗")
        item["status"] = "pending"
        item["received_at"] = now - 30
        state["queue"].append(item)
        self.assertIsNone(
            qq_adapter.responder_stalled(state, None, now=now))

    def test_watchdog_reports_lane_blocked(self):
        now = 1700000000.0
        state = self._stale_pending_state(now)
        blocked = _addressed_item("M0", "小平安，升级好了吗")
        blocked["status"] = "sending"
        state["queue"].append(blocked)
        report = qq_adapter.responder_stalled(state, None, now=now)
        self.assertIsNotNone(report)
        self.assertTrue(report["lane_blocked"])

    def test_send_failure_streak(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "responder.log")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("2026-12-10 19:56:16 ok replied=done\n")
                handle.write("2026-12-10 20:11:28 SEND-FAILED unknown\n")
                handle.write("2026-12-10 20:22:45 SEND-FAILED unknown\n")
                handle.write("2026-12-10 20:23:30 SEND-FAILED unknown\n")
            self.assertEqual(
                qq_adapter.recent_send_failure_streak(path), 3)
            with open(path, "a", encoding="utf-8") as handle:
                handle.write("2026-12-10 20:30:00 ok replied=done\n")
            self.assertEqual(
                qq_adapter.recent_send_failure_streak(path), 0)

    def test_send_failure_streak_missing_log_is_zero(self):
        self.assertEqual(qq_adapter.recent_send_failure_streak(
            "/nonexistent-dir-xyz/responder.log"), 0)


class TestShortIds(unittest.TestCase):
    """Proposal 6: short display ids in context views only."""

    def test_short_id_truncates_long(self):
        long_id = "ROBOT1.0_em1GrKZum33klU-QIOiAoHl1GiSbcnwJcmJpK8"
        self.assertEqual(checkpoint_mod.short_id(long_id), "bcnwJcmJpK8"[-8:])
        self.assertEqual(len(checkpoint_mod.short_id(long_id)), 8)

    def test_short_id_keeps_short(self):
        self.assertEqual(checkpoint_mod.short_id("M1"), "M1")
        self.assertEqual(checkpoint_mod.short_id(""), "")

    def test_item_view_uses_short_id(self):
        view = checkpoint_mod._item_view({
            "external_id": "ROBOT1.0_em1GrKZum33klU-QIOiAoHl1GiSbcnwJcmJpK8",
            "sender_name": "someone", "text": "hi", "date": "",
            "chat_type": "group", "status": "done",
        })
        self.assertEqual(len(view["external_id"]), 8)

    def test_payload_item_keeps_full_id(self):
        state = _fresh_state()
        view = qq_adapter._payload_item(
            state,
            {"external_id": "ROBOT1.0_em1GrKZum33klU-QIOiAoHl1GiSbcnwJcmJpK8",
             "platform": "qq"},
            set())
        self.assertEqual(
            view["update_id"],
            "ROBOT1.0_em1GrKZum33klU-QIOiAoHl1GiSbcnwJcmJpK8")


class TestBoundedIncrement(unittest.TestCase):
    """Proposals 1/2: increment cap + roll-up into the summary."""

    def _state_with_increment(self, n, chat_id=GROUP_OPENID):
        state = _fresh_state()
        for i in range(n):
            state["queue"].append({
                "platform": "qq",
                "external_id": f"MSG-{i:04d}",
                "chat_id": chat_id,
                "chat_type": "group",
                "sender_name": "涛哥-空空" if i % 2 == 0 else "曦仔",
                "text": f"上下文消息 {i}",
                "date": "2026-12-11T04:00:00+08:00",
                "status": "done",
            })
        checkpoint = checkpoint_mod.summarize_queue(
            state["queue"], upto_external_id="MSG-0009")
        return state, checkpoint

    def test_under_cap_is_unchanged(self):
        state, checkpoint = self._state_with_increment(15)
        summary, inc = checkpoint_mod.bounded_incremental_context(
            state, checkpoint, GROUP_OPENID)
        self.assertEqual(len(inc), 5)
        self.assertNotIn("rolled", summary)

    def test_over_cap_keeps_last_20_and_rolls_rest(self):
        state, checkpoint = self._state_with_increment(61)
        summary, inc = checkpoint_mod.bounded_incremental_context(
            state, checkpoint, GROUP_OPENID)
        self.assertEqual(len(inc), 20)
        self.assertEqual(inc[-1]["text"], "上下文消息 60")
        self.assertIn("rolled", summary)
        self.assertEqual(summary["rolled"]["count"], 31)
        self.assertEqual(summary["rolled"]["senders"]["涛哥-空空"], 16)
        self.assertEqual(len(summary["rolled"]["recent"]), 3)

    def test_exclude_drops_batch_ids(self):
        state, checkpoint = self._state_with_increment(15)
        summary, inc = checkpoint_mod.bounded_incremental_context(
            state, checkpoint, GROUP_OPENID, exclude={"MSG-0014"})
        self.assertEqual(len(inc), 4)
        self.assertNotIn("MSG-0014",
                         [it["external_id"] for it in inc])

    def test_unusable_checkpoint_is_not_capped(self):
        state, _ = self._state_with_increment(61)
        summary, inc = checkpoint_mod.bounded_incremental_context(
            state, None, GROUP_OPENID)
        self.assertIsNone(summary)
        self.assertEqual(len(inc), 61)

    def test_explicit_max_increment(self):
        state, checkpoint = self._state_with_increment(61)
        summary, inc = checkpoint_mod.bounded_incremental_context(
            state, checkpoint, GROUP_OPENID, max_increment=5)
        self.assertEqual(len(inc), 5)
        self.assertEqual(summary["rolled"]["count"], 46)


class TestCoalesce(unittest.TestCase):
    """Proposal 5: burst coalescing — owner/@ immediate, same-sender
    burst immediate, single young message waits for the window."""

    def _state_with_pending(self, items, now=1700000000.0):
        state = _fresh_state()
        state["owner_id"] = USER_OPENID
        for external_id, sender, age, mentioned in items:
            state["queue"].append({
                "platform": "qq",
                "external_id": external_id,
                "chat_id": GROUP_OPENID,
                "chat_type": "group",
                "sender_id": sender,
                "sender_name": "someone",
                "text": "hi",
                "status": "pending",
                "replied_at": None,
                "received_at": now - age,
                "mentioned": mentioned,
            })
        return state, now

    def _name_mentioned(self):
        return {"at": False, "name": True, "context": False,
                "keyword": False, "keyword_hits": [], "addressed": True}

    def test_owner_claims_immediately(self):
        state, now = self._state_with_pending([
            ("M1", USER_OPENID, 1, self._name_mentioned()),
        ])
        self.assertTrue(qq_adapter._coalesce_ready(state, now=now))

    def test_at_claims_immediately(self):
        state, now = self._state_with_pending([
            ("M1", "MEMBER1", 1, {"at": True, "name": False,
                                  "context": False, "addressed": True}),
        ])
        self.assertTrue(qq_adapter._coalesce_ready(state, now=now))

    def test_burst_of_two_claims_immediately(self):
        state, now = self._state_with_pending([
            ("M1", "MEMBER1", 5, self._name_mentioned()),
            ("M2", "MEMBER1", 1, self._name_mentioned()),
        ])
        self.assertTrue(qq_adapter._coalesce_ready(state, now=now))

    def test_single_young_message_waits(self):
        state, now = self._state_with_pending([
            ("M1", "MEMBER1", 1, self._name_mentioned()),
        ])
        self.assertFalse(qq_adapter._coalesce_ready(state, now=now))

    def test_single_old_message_claims(self):
        state, now = self._state_with_pending([
            ("M1", "MEMBER1", 60, self._name_mentioned()),
        ])
        self.assertTrue(qq_adapter._coalesce_ready(state, now=now))

    def test_no_pending_is_not_ready(self):
        state, now = self._state_with_pending([])
        self.assertFalse(qq_adapter._coalesce_ready(state, now=now))

    def test_busy_lane_is_not_ready(self):
        state, now = self._state_with_pending([
            ("M1", "MEMBER1", 60, self._name_mentioned()),
        ])
        state["queue"].append({
            "platform": "qq", "external_id": "M0",
            "chat_id": GROUP_OPENID, "chat_type": "group",
            "sender_id": "MEMBER2", "text": "hi",
            "status": "sending", "replied_at": None,
            "received_at": now - 120,
        })
        self.assertFalse(qq_adapter._coalesce_ready(state, now=now))


class TestBuildPayloadBounded(unittest.TestCase):
    """build_payload carries the bounded increment (cap + roll)."""

    def test_payload_increment_capped_with_rolled_summary(self):
        state = _fresh_state()
        for i in range(10):
            state["queue"].append({
                "platform": "qq",
                "external_id": f"MSG-{i:04d}",
                "chat_id": GROUP_OPENID,
                "chat_type": "group",
                "sender_name": "someone",
                "text": f"历史 {i}",
                "date": "2026-12-11T04:00:00+08:00",
                "status": "done",
            })
        for i in range(10, 61):
            state["queue"].append({
                "platform": "qq",
                "external_id": f"MSG-{i:04d}",
                "chat_id": GROUP_OPENID,
                "chat_type": "group",
                "sender_name": "someone",
                "text": f"增量 {i}",
                "date": "2026-12-11T04:00:00+08:00",
                "status": "done",
            })
        checkpoint = checkpoint_mod.summarize_queue(
            state["queue"], upto_external_id="MSG-0009")
        batch_item = {
            "platform": "qq", "external_id": "M-NEW",
            "chat_id": GROUP_OPENID, "chat_type": "group",
            "sender_id": "MEMBER1", "sender_name": "someone",
            "text": "小平安，升级好了吗",
            "status": "claimed", "claim_token": "tok",
            "mentioned": {"at": False, "name": True, "context": False,
                          "keyword": False, "keyword_hits": [], "addressed": True},
        }
        state["queue"].append(batch_item)
        payload = qq_adapter.build_payload(
            state, {"claim_token": "tok", "items": [batch_item]},
            checkpoint=checkpoint)
        self.assertLessEqual(len(payload["context_increment"]), 8)
        self.assertIn("rolled", payload["context_summary"])
        self.assertEqual(
            payload["context_summary"]["rolled"]["count"], 43)


if __name__ == "__main__":
    unittest.main()
