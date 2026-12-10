"""Offline tests for QQ bridge v1.0.9 (涛爸 2026-12-11 06:37 实测）.

Relaxed name matching: 涛爸只喊名字「曦仔 曦仔云桥环境需要
我协助什么？」在 v1.0.8 里漏认（mentioned 全 false）。Five
defects, all in bridge_core/qq.py:

1. name_addresses_bot only checked the FIRST occurrence
   (text.find); the first 「曦仔」 is followed by a space, so it
   failed and the second occurrence was never tried.
2. A space after the name did not count as a vocative separator.
3. _NAME_QUESTION_WORDS had no 「什么/啥/哪/谁」, and the
   window was only 6 characters — 「什么？」 sits at the end of
   the sentence, outside the window.
4. 「需要」 was not a task verb.
5. context_addresses_bot's third-person guard returned False the
   moment the name was present but the name check failed, which
   also killed the context fallback for genuine follow-ups.

No network or credentials are used.
"""
import unittest
from unittest import mock

from bridge_core import qq as qq_adapter


class TestNameAddressesBotV109(unittest.TestCase):
    """name_addresses_bot: repeated calling, space separator,
    sentence-final question words, 需要/要 task verbs."""

    def test_reported_sentence_repeated_name(self):
        # 涛爸 2026-12-11 06:37:20 实测原句.
        self.assertTrue(qq_adapter.name_addresses_bot(
            "曦仔 曦仔云桥环境需要我协助什么？", names=("曦仔",)))

    def test_single_name_with_xuyao(self):
        self.assertTrue(qq_adapter.name_addresses_bot(
            "曦仔需要我协助什么？", names=("曦仔",)))

    def test_name_space_question(self):
        self.assertTrue(qq_adapter.name_addresses_bot(
            "曦仔 升级好了吗", names=("曦仔",)))

    def test_name_space_question_word_at_end(self):
        self.assertTrue(qq_adapter.name_addresses_bot(
            "曦仔 云桥环境怎么样？", names=("曦仔",)))

    def test_name_space_you(self):
        self.assertTrue(qq_adapter.name_addresses_bot(
            "小平安 你帮我看看"))

    def test_name_space_task_verb(self):
        self.assertTrue(qq_adapter.name_addresses_bot(
            "小平安 帮我修一下桥"))

    def test_name_followed_by_shenme(self):
        self.assertTrue(qq_adapter.name_addresses_bot(
            "小平安，这是什么情况？"))

    def test_name_with_na(self):
        self.assertTrue(qq_adapter.name_addresses_bot(
            "小平安，哪个版本有问题？"))

    def test_name_with_shei(self):
        self.assertTrue(qq_adapter.name_addresses_bot(
            "小平安，谁让你这么干的？"))

    def test_name_space_statement_still_third_person(self):
        # A space alone is not a vocative: 「小平安 在忙」 is still
        # a statement about the bot, not an address to it.
        self.assertFalse(qq_adapter.name_addresses_bot("小平安 在忙"))
        self.assertFalse(qq_adapter.name_addresses_bot("小平安 还没回"))

    def test_plain_third_person_unchanged(self):
        self.assertFalse(qq_adapter.name_addresses_bot("小平安还没回"))
        self.assertFalse(qq_adapter.name_addresses_bot("小平安在忙"))
        self.assertFalse(
            qq_adapter.name_addresses_bot("刚才小平安说那个方案不行"))
        self.assertFalse(
            qq_adapter.name_addresses_bot("小平安和小月亮在对需求"))
        self.assertFalse(qq_adapter.name_addresses_bot("小平安回来了"))
        self.assertFalse(qq_adapter.name_addresses_bot("问小平安"))

    def test_v106_positives_unchanged(self):
        self.assertTrue(
            qq_adapter.name_addresses_bot("小平安，这个怎么做？"))
        self.assertTrue(qq_adapter.name_addresses_bot("小平安，升级好了吗"))
        self.assertTrue(qq_adapter.name_addresses_bot("小平安你帮我看看"))
        self.assertTrue(qq_adapter.name_addresses_bot("小平安帮我修一下桥"))
        self.assertTrue(qq_adapter.name_addresses_bot("小平安怎么做这个？"))
        self.assertTrue(qq_adapter.name_addresses_bot("小平安把 v1.0.6 发一下"))
        self.assertTrue(qq_adapter.name_addresses_bot("小平安？"))
        self.assertTrue(qq_adapter.name_addresses_bot("小平安请确认一下"))
        self.assertTrue(qq_adapter.name_addresses_bot("大家好，小平安在吗？"))


def _addressed_item(external_id):
    return {
        "platform": "qq", "external_id": external_id,
        "chat_id": "GROUP_OPENID_TEST", "text": "小平安，升级好了吗",
        "status": "done", "replied_at": None,
        "mentioned": {"at": True, "name": False, "context": False,
                      "addressed": True},
    }


class TestContextGuardRelaxedV109(unittest.TestCase):
    """context_addresses_bot: a failed name check no longer blocks
    the context fallback outright (v1.0.9)."""

    def test_chase_reply_with_you_falls_through(self):
        # Name present, name check fails, but the 「你」 is aimed at
        # the bot (chasing its reply): context may now decide.
        recent = [_addressed_item("P1")]
        self.assertTrue(qq_adapter.context_addresses_bot(
            "小平安还没回，你倒是说句话啊", recent))

    def test_pure_third_person_still_blocked(self):
        recent = [_addressed_item("P1")]
        self.assertFalse(qq_adapter.context_addresses_bot(
            "小平安还没回", recent))

    def test_handoff_to_third_person_still_blocked(self):
        recent = [_addressed_item("P1")]
        self.assertFalse(qq_adapter.context_addresses_bot(
            "小平安还没回，你问问他", recent))

    def test_own_name_not_another_member(self):
        # On 曦仔's own bot, 「曦仔」 is self, not "another member":
        # the other-member guard must not reject it.
        recent = [_addressed_item("P1")]
        with mock.patch.object(qq_adapter, "bot_names",
                               return_value=("曦仔",)):
            self.assertTrue(qq_adapter.context_addresses_bot(
                "曦仔还没回，你倒是说句话啊", recent))

    def test_other_member_still_blocked(self):
        recent = [_addressed_item("P1")]
        self.assertFalse(qq_adapter.context_addresses_bot(
            "小月亮你帮我看看", recent))


class TestGroupAddressedV109(unittest.TestCase):
    """End-to-end verdict for the reported sentence."""

    def test_reported_sentence_is_addressed(self):
        data = {
            "id": "M1", "content": "曦仔 曦仔云桥环境需要我协助什么？",
            "group_openid": "GROUP_OPENID_TEST",
            "author": {"member_openid": "MEMBER1", "username": "someone",
                       "bot": False},
            "mentions": [],
        }
        with mock.patch.object(qq_adapter, "bot_names",
                               return_value=("曦仔",)):
            verdict = qq_adapter._group_message_addressed(data, None, [])
        self.assertTrue(verdict["name"])
        self.assertTrue(verdict["addressed"])


if __name__ == "__main__":
    unittest.main()
