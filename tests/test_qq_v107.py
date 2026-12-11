"""v1.0.7: msg_type 2 body shape — markdown.content, not top-level content.

Regression: v1.0.6 sent {"msg_type": 2, "content": "..."} and the QQ
API rejected every plain-text send with HTTP 400 「无效 markdown
content」 (code 40034011). 涛爸's 04:19 name-mention reply
(「小平安，那么快就更新好了？」) got stuck in sending for exactly
this reason; the v1.0.6 report itself only went out after switching
to QQ_BRIDGE_MSG_TYPE=0. The QQ API takes msg_type 2 text in
``markdown.content`` — three independent sources agree (Koishi docs,
DSH hub plugin docs, linux.do guide). _text_body() builds the body
per msg_type so no caller can get the shape wrong again.
"""

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from bridge_core import queue as queue_core
from bridge_core import qq as qq_adapter
from bridge_core.store import JsonStateStore

GROUP_OPENID = "GROUP1"
USER_OPENID = "USER1"
BOT_USER_ID = "BOTUSER"
BOT_MEMBER_ID = "BOTMEMBER"


def _group_data(message_id="M1", content="hello", sender="MEMBER1"):
    return {
        "id": message_id,
        "group_openid": GROUP_OPENID,
        "content": content,
        "author": {"member_openid": sender, "user_openid": sender},
        "mentions": [],
        "msg_seq": 1,
    }


class TestTextBodyShape(unittest.TestCase):
    """_text_body() shapes the body per msg_type."""

    def test_msg_type_2_uses_markdown_content(self):
        body = qq_adapter._text_body("你好", 2, 1)
        self.assertEqual(body, {
            "msg_type": 2,
            "markdown": {"content": "你好"},
            "msg_seq": 1,
        })

    def test_msg_type_0_uses_top_level_content(self):
        body = qq_adapter._text_body("你好", 0, 3)
        self.assertEqual(body, {
            "msg_type": 0,
            "content": "你好",
            "msg_seq": 3,
        })

    def test_plain_chinese_text_is_valid_markdown_content(self):
        # The exact regression: a plain Chinese sentence, no markdown
        # syntax in it, must ride in markdown.content (markdown is a
        # superset of plain text) — v1.0.6 put it in top-level
        # "content" with msg_type 2 and the API rejected it.
        body = qq_adapter._text_body("小平安，那么快就更新好了？", 2, 1)
        self.assertEqual(
            body["markdown"]["content"], "小平安，那么快就更新好了？")
        self.assertNotIn("content", body)


class TestSendTextShape(unittest.TestCase):
    """send_group_message / send_c2c_message shape the body per msg_type."""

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

    def test_plain_chinese_group_send_goes_in_markdown(self):
        body = self._capture_send(
            qq_adapter.send_group_message, GROUP_OPENID,
            "v1.0.6 做完了，已推上去，我自己先更新了。")
        self.assertEqual(body["msg_type"], 2)
        self.assertEqual(
            body["markdown"]["content"],
            "v1.0.6 做完了，已推上去，我自己先更新了。")
        self.assertNotIn("content", body)

    def test_explicit_msg_type_2_uses_markdown(self):
        body = self._capture_send(
            qq_adapter.send_group_message, GROUP_OPENID, "hi",
            msg_type=2)
        self.assertEqual(body["msg_type"], 2)
        self.assertEqual(body["markdown"]["content"], "hi")
        self.assertNotIn("content", body)

    def test_explicit_msg_type_0_uses_top_level_content(self):
        body = self._capture_send(
            qq_adapter.send_group_message, GROUP_OPENID, "hi",
            msg_type=0)
        self.assertEqual(body["msg_type"], 0)
        self.assertEqual(body["content"], "hi")
        self.assertNotIn("markdown", body)

    def test_mentions_inside_markdown_content(self):
        body = self._capture_send(
            qq_adapter.send_group_message, GROUP_OPENID, "这样做",
            mentions=["MEMBER1"])
        self.assertEqual(body["msg_type"], 2)
        self.assertEqual(
            body["markdown"]["content"], "<@!MEMBER1> 这样做")
        self.assertNotIn("content", body)

    def test_c2c_plain_chinese_goes_in_markdown(self):
        body = self._capture_send(
            qq_adapter.send_c2c_message, USER_OPENID, "你好")
        self.assertEqual(body["msg_type"], 2)
        self.assertEqual(body["markdown"]["content"], "你好")
        self.assertNotIn("content", body)


class TestSendFencedChineseReply(unittest.TestCase):
    """The stuck-in-sending case: a Chinese --send-fenced reply must
    go out as markdown.content with the sender @'d."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = JsonStateStore(str(Path(self.tmp.name) / "state.json"))
        self.limiter_path = str(Path(self.tmp.name) / "qq-rate.json")

    def tearDown(self):
        self.tmp.cleanup()

    def test_fenced_chinese_reply_uses_markdown_content(self):
        with self.store.transaction() as state:
            qq_adapter._ensure_adapter_state(state)
            qq_adapter.ingest_group_message(
                state,
                _group_data(content="小平安，那么快就更新好了？"),
                BOT_USER_ID)
            batch = queue_core.claim_batch(state, platform="qq")
        captured = {}

        def fake_api_post(path, access_token, body):
            captured["body"] = body
            return {"id": "SENT1"}

        with mock.patch.object(qq_adapter, "get_access_token",
                               return_value=("tok", 7200)), \
                mock.patch.object(qq_adapter, "api_post",
                                  side_effect=fake_api_post):
            result = qq_adapter.send_fenced(
                self.store, "M1", batch["claim_token"], "是的，刚更新完",
                app_id="1906664369", secret="<redacted>",
                limiter=qq_adapter.RateLimiter(self.limiter_path),
            )
        self.assertEqual(result, {"ok": True, "message_id": "SENT1"})
        body = captured["body"]
        self.assertEqual(body["msg_type"], 2)
        self.assertEqual(
            body["markdown"]["content"],
            "<@!MEMBER1> ⟦回你上一条「小平安，那么快就更新好了？」⟧："
            "是的，刚更新完")
        self.assertNotIn("content", body)


if __name__ == "__main__":
    unittest.main()
