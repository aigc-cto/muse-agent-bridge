"""Tests for MuseConnect-inspired inbound handling.

Covers the four borrowed pieces: bounded LRU dedup, the normalized
InboundMessage boundary, gateway slash commands + proactive-push
subscriptions, and attachment redirect/header revalidation.  The
bridge's own addressing (selected/hand-typed @, name, context,
keywords), bot-to-bot mesh and claim/fence discipline are unchanged
and covered by their existing suites.
"""
import io
import json
import os
import stat
import tempfile
import unittest
import urllib.request
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from bridge_core import inbound as inbound_mod
from bridge_core import queue as queue_core
from bridge_core import qq as qq_adapter
from bridge_core.store import JsonStateStore

GROUP = "GROUP_TEST"
OWNER = "OWNER_TEST"
ADMIN = "ADMIN_TEST"
OTHER = "OTHER_TEST"


def _group_data(message_id="M1", content="hello", sender=OTHER):
    return {
        "id": message_id,
        "content": content,
        "timestamp": "2026-12-11T22:00:00+08:00",
        "group_openid": GROUP,
        "author": {"member_openid": sender, "username": "someone",
                   "bot": False},
        "mentions": [],
        "attachments": [{"filename": "a.png", "url": "qpic.cn/a.png"}],
    }


def _c2c_data(message_id="C1", content="hi", sender=OWNER):
    return {
        "id": message_id,
        "content": content,
        "timestamp": "2026-12-11T22:00:00+08:00",
        "author": {"user_openid": sender, "username": "owner",
                   "bot": False},
    }


class _AllowLimiter:
    def allow(self, scope, kind, *, now=None):
        return True


class TestLruDedup(unittest.TestCase):
    def test_event_or_message_id_duplicate(self):
        dedup = inbound_mod.LruDedup(capacity=10)
        self.assertFalse(dedup.duplicate("E1", "M1"))
        self.assertTrue(dedup.duplicate("E1", "M2"))   # same event
        self.assertTrue(dedup.duplicate("E2", "M1"))   # same message
        self.assertFalse(dedup.duplicate("E3", "M3"))
        self.assertFalse(dedup.duplicate(None, None))

    def test_bounded_eviction(self):
        dedup = inbound_mod.LruDedup(capacity=4)
        for index in range(10):
            dedup.duplicate(f"E{index}", f"M{index}")
        self.assertLessEqual(len(dedup), 4)
        # Oldest evicted: redelivery is no longer recognised here
        # (the state queue dedup still catches accepted work).
        self.assertFalse(dedup.duplicate("E0", "M0"))

    def test_gateway_drops_duplicate_dispatch_before_intake(self):
        gateway = object.__new__(qq_adapter.QQGateway)
        gateway._dedup = inbound_mod.LruDedup(capacity=500)
        gateway._ready = True
        gateway.session_id = None
        gateway.last_seq = None
        gateway.ready_user = {}
        gateway.on_ready = None
        gateway._log_prefix = "[qq]"
        events = []
        gateway.on_dispatch = lambda t, d: events.append((t, d))
        frame = {
            "op": 0, "t": "GROUP_MESSAGE_CREATE", "id": "EV1",
            "d": _group_data(message_id="M-DUP"),
        }
        self.assertEqual(gateway._handle(frame), "ok")
        self.assertEqual(gateway._handle(frame), "ok")
        self.assertEqual(len(events), 1)


class TestInboundModel(unittest.TestCase):
    def test_normalize_group(self):
        msg = inbound_mod.normalize_qq_inbound(
            "GROUP_MESSAGE_CREATE", _group_data(),
            mentioned={"at": True, "name": False,
                       "context": False, "addressed": True})
        self.assertEqual(msg.channel, "qq")
        self.assertEqual(msg.chat_id, GROUP)
        self.assertEqual(msg.user_id, OTHER)
        self.assertEqual(msg.scope, "group")
        self.assertEqual(msg.message_id, "M1")
        self.assertEqual(len(msg.attachments), 1)
        self.assertTrue(msg.addressed)
        metadata = msg.queue_metadata()
        self.assertNotIn("raw", metadata)
        self.assertEqual(metadata["attachment_count"], 1)

    def test_normalize_c2c(self):
        msg = inbound_mod.normalize_qq_inbound(
            "C2C_MESSAGE_CREATE", _c2c_data())
        self.assertEqual(msg.scope, "private")
        self.assertEqual(msg.chat_id, OWNER)
        self.assertEqual(msg.user_id, OWNER)

    def test_ingest_records_inbound_metadata(self):
        state = {}
        queue_core.ensure_state(state)
        item = qq_adapter.ingest_group_message(
            state, _group_data(content="@小平安 你好吗？"), "BOT_ID")
        self.assertIsNotNone(item)
        self.assertEqual(item["inbound"]["channel"], "qq")
        self.assertEqual(item["inbound"]["scope"], "group")
        self.assertTrue(item["inbound"]["mentioned"]["addressed"])


class TestSlashCommandParsing(unittest.TestCase):
    def test_exact_commands_and_at_forms(self):
        names = ("小平安",)
        self.assertEqual(
            inbound_mod.parse_slash_command("/status", bot_names=names),
            inbound_mod.COMMAND_STATUS)
        self.assertEqual(
            inbound_mod.parse_slash_command(
                "<@!MEMBER1> /push here", bot_names=names),
            inbound_mod.COMMAND_PUSH_HERE)
        self.assertEqual(
            inbound_mod.parse_slash_command(
                "@小平安 /push off", bot_names=names),
            inbound_mod.COMMAND_PUSH_OFF)
        self.assertEqual(
            inbound_mod.parse_slash_command(
                "＠ 小平安 ／push status", bot_names=names),
            inbound_mod.COMMAND_PUSH_STATUS)

    def test_non_commands_are_conversation(self):
        names = ("小平安",)
        for text in ("/status please", "/push", "/help",
                     "小平安 /status", "status", ""):
            self.assertIsNone(
                inbound_mod.parse_slash_command(text, bot_names=names),
                text)


class TestSlashCommandsAndPush(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.store = JsonStateStore(str(root / "state.json"))
        with self.store.transaction() as state:
            queue_core.ensure_state(state)
            state["owner_id"] = OWNER
            state["admin_ids"] = [ADMIN]
            queue_core.enqueue(
                state, platform="qq", external_id="PENDING1",
                chat_id=GROUP, chat_type="group", text="waiting",
                item_class=queue_core.CLASS_REQUEST)
        self.env = mock.patch.dict(os.environ, {
            "QQ_BRIDGE_PUSH_SUBSCRIPTIONS_PATH":
                str(root / "push-subscriptions.json"),
            "QQ_BRIDGE_ADMIN_IDS": "",
        })
        self.env.start()

    def tearDown(self):
        self.env.stop()
        self.tmp.cleanup()

    def _inbound(self, text, sender=OTHER, scope="group"):
        if scope == "group":
            return inbound_mod.normalize_qq_inbound(
                "GROUP_MESSAGE_CREATE",
                _group_data(content=text, sender=sender))
        return inbound_mod.normalize_qq_inbound(
            "C2C_MESSAGE_CREATE", _c2c_data(content=text, sender=sender))

    def test_status_anyone_and_counts(self):
        reply = qq_adapter.slash_command_reply(
            self.store, self._inbound("/status"),
            inbound_mod.COMMAND_STATUS, ready=True,
            subscriptions_in_state=False)
        self.assertIn("READY", reply)
        self.assertIn("pending 1", reply)
        self.assertIn("未订阅", reply)
        self.assertIn("只发正文（claim 占位已取消", reply)

    def test_push_change_admin_only_and_side_file_persistence(self):
        refused = qq_adapter.slash_command_reply(
            self.store, self._inbound("/push here", sender=OTHER),
            inbound_mod.COMMAND_PUSH_HERE, subscriptions_in_state=False)
        self.assertIn("只限涛爸和曦仔", refused)

        added = qq_adapter.slash_command_reply(
            self.store, self._inbound("/push here", sender=ADMIN),
            inbound_mod.COMMAND_PUSH_HERE, subscriptions_in_state=False)
        self.assertIn("已订阅", added)
        path = Path(os.environ["QQ_BRIDGE_PUSH_SUBSCRIPTIONS_PATH"])
        self.assertTrue(path.exists())
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        rows = json.loads(path.read_text(encoding="utf-8"))[
            "push_subscriptions"]
        self.assertEqual(rows[0]["chat_id"], GROUP)

        status = qq_adapter.slash_command_reply(
            self.store, self._inbound("/push status", sender=OTHER),
            inbound_mod.COMMAND_PUSH_STATUS,
            subscriptions_in_state=False)
        self.assertIn("已订阅", status)

        removed = qq_adapter.slash_command_reply(
            self.store, self._inbound("/push off", sender=OWNER),
            inbound_mod.COMMAND_PUSH_OFF, subscriptions_in_state=False)
        self.assertIn("已取消", removed)

    def test_push_in_state_persistence(self):
        qq_adapter.slash_command_reply(
            self.store, self._inbound("/push here", sender=OWNER),
            inbound_mod.COMMAND_PUSH_HERE, subscriptions_in_state=True)
        state = self.store.load()
        self.assertEqual(
            state["push_subscriptions"][0]["chat_id"], GROUP)

    def test_group_command_requires_at_private_triggers(self):
        with mock.patch.object(
                qq_adapter, "get_access_token",
                return_value=("TOKEN", 7200)), \
                mock.patch.object(
                    qq_adapter, "send_group_message",
                    return_value={"id": "REPLY1"}) as send_group, \
                mock.patch.object(
                    qq_adapter, "send_c2c_message",
                    return_value={"id": "REPLY2"}) as send_c2c:
            self.assertFalse(qq_adapter.maybe_handle_slash_command(
                self.store, self._inbound("/status"),
                at_mentioned=False, app_id="APP", secret="SECRET",
                ready=True, limiter=_AllowLimiter(),
                subscriptions_in_state=False))
            send_group.assert_not_called()

            self.assertTrue(qq_adapter.maybe_handle_slash_command(
                self.store, self._inbound("@小平安 /status"),
                at_mentioned=True, app_id="APP", secret="SECRET",
                ready=True, limiter=_AllowLimiter(),
                subscriptions_in_state=False))
            send_group.assert_called_once()

            self.assertTrue(qq_adapter.maybe_handle_slash_command(
                self.store,
                self._inbound("/status", sender=OTHER, scope="private"),
                at_mentioned=False, app_id="APP", secret="SECRET",
                ready=True, limiter=_AllowLimiter(),
                subscriptions_in_state=False))
            send_c2c.assert_called_once()

    def test_send_to_push_subscribers(self):
        qq_adapter.slash_command_reply(
            self.store, self._inbound("/push here", sender=OWNER),
            inbound_mod.COMMAND_PUSH_HERE, subscriptions_in_state=True)
        with mock.patch.object(
                qq_adapter, "get_access_token",
                return_value=("TOKEN", 7200)), \
                mock.patch.object(
                    qq_adapter, "send_group_message",
                    return_value={"id": "PUSH1"}) as send_group:
            result = qq_adapter.send_to_push_subscribers(
                self.store, "主动消息", "APP", "SECRET",
                limiter=_AllowLimiter(), subscriptions_in_state=True)
        self.assertTrue(result["ok"])
        self.assertEqual(result["sent"], 1)
        send_group.assert_called_once()


class _FakeResponse(io.BytesIO):
    def __init__(self, payload=b"img", headers=None, url=None):
        super().__init__(payload)
        self.headers = Message()
        for key, value in (headers or {}).items():
            self.headers[key] = value
        self._url = url

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
        return False

    def geturl(self):
        return self._url


class _FakeOpener:
    def __init__(self, response):
        self.response = response
        self.requests = []

    def open(self, req, timeout=None):
        self.requests.append(req)
        return self.response


class TestAttachmentRevalidation(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def _dest(self):
        return str(Path(self.tmp.name) / "pic.jpg")

    def test_redirect_relative_target_resolved_and_allowed(self):
        handler = qq_adapter._AllowlistedRedirectHandler()
        req = urllib.request.Request("https://qpic.cn/a/b.jpg")
        redirected = handler.redirect_request(
            req, None, 302, "Found", {}, "../c.jpg")
        self.assertEqual(redirected.full_url, "https://qpic.cn/c.jpg")

    def test_redirect_to_non_qq_host_refused_every_hop(self):
        handler = qq_adapter._AllowlistedRedirectHandler()
        req = urllib.request.Request("https://qpic.cn/a.jpg")
        with self.assertRaises(qq_adapter.QQError):
            handler.redirect_request(
                req, None, 302, "Found", {},
                "https://evil.example.com/a.jpg")

    def test_non_identity_content_encoding_refused(self):
        opener = _FakeOpener(_FakeResponse(
            headers={"Content-Encoding": "gzip"},
            url="https://qpic.cn/a.jpg"))
        with mock.patch("urllib.request.build_opener",
                        return_value=opener):
            with self.assertRaises(qq_adapter.QQError):
                qq_adapter.download_attachment(
                    "https://qpic.cn/a.jpg", self._dest())
        self.assertFalse(os.path.exists(self._dest()))

    def test_declared_content_length_over_cap_refused(self):
        opener = _FakeOpener(_FakeResponse(
            headers={"Content-Length": "999999999"},
            url="https://qpic.cn/a.jpg"))
        with mock.patch("urllib.request.build_opener",
                        return_value=opener):
            with self.assertRaises(qq_adapter.QQError):
                qq_adapter.download_attachment(
                    "https://qpic.cn/a.jpg", self._dest())

    def test_final_url_off_allowlist_refused(self):
        opener = _FakeOpener(_FakeResponse(
            url="https://evil.example.com/a.jpg"))
        with mock.patch("urllib.request.build_opener",
                        return_value=opener):
            with self.assertRaises(qq_adapter.QQError):
                qq_adapter.download_attachment(
                    "https://qpic.cn/a.jpg", self._dest())

    def test_identity_headers_accepted(self):
        opener = _FakeOpener(_FakeResponse(
            payload=b"abc",
            headers={"Content-Encoding": "identity",
                     "Content-Length": "3"},
            url="https://qpic.cn/a.jpg"))
        with mock.patch("urllib.request.build_opener",
                        return_value=opener):
            result = qq_adapter.download_attachment(
                "https://qpic.cn/a.jpg", self._dest())
        self.assertEqual(result, {"size": 3})
        self.assertEqual(
            opener.requests[0].get_header("Accept-encoding"), "identity")


if __name__ == "__main__":
    unittest.main()
