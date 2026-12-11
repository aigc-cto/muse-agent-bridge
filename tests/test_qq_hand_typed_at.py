"""Offline tests: hand-typed @ equals selected @ (涛爸 2026-12-11).

「小平安，手打@和选择@等同，升级后告知」— typing ``@小平安`` by
hand produces plain text with no structured mention, so before
this change it was recognised only when a vocative / question /
task cue happened to follow the name. A hand-typed @ is now an
explicit address exactly like a selected @: ``at`` in the
addressing verdict, unconditional on what follows the name.

No network or credentials are used.
"""
import unittest
from unittest import mock

from bridge_core import qq as qq_adapter


class TestHandTypedAtBot(unittest.TestCase):
    def test_plain_hand_typed_at(self):
        self.assertTrue(qq_adapter.hand_typed_at_bot("@小平安 这个先放着"))

    def test_hand_typed_at_statement_after_name(self):
        # The old name heuristic missed this: no cue after the name.
        self.assertTrue(qq_adapter.hand_typed_at_bot("@小平安在忙"))
        self.assertTrue(qq_adapter.name_addresses_bot("@小平安在忙"))

    def test_bare_hand_typed_at_at_end(self):
        self.assertTrue(qq_adapter.hand_typed_at_bot("@小平安"))
        self.assertTrue(qq_adapter.hand_typed_at_bot("大家看一下 @小平安"))

    def test_fullwidth_at(self):
        self.assertTrue(qq_adapter.hand_typed_at_bot("＠小平安 这个先放着"))

    def test_space_between_at_and_name(self):
        self.assertTrue(qq_adapter.hand_typed_at_bot("@ 小平安 这个先放着"))

    def test_hand_typed_at_mid_sentence(self):
        self.assertTrue(
            qq_adapter.hand_typed_at_bot("这个让 @小平安 跟进一下后续"))

    def test_at_someone_else_is_not_at_bot(self):
        self.assertFalse(qq_adapter.hand_typed_at_bot("@小月亮 这个先放着"))
        self.assertFalse(
            qq_adapter.hand_typed_at_bot("@小月亮 小平安在忙"))

    def test_no_at_no_match(self):
        self.assertFalse(qq_adapter.hand_typed_at_bot("小平安在忙"))
        self.assertFalse(qq_adapter.hand_typed_at_bot(""))
        self.assertFalse(qq_adapter.hand_typed_at_bot(None))

    def test_structured_marker_is_not_hand_typed(self):
        # <@id> is a selected @, handled by _mentions_bot, not here.
        self.assertFalse(
            qq_adapter.hand_typed_at_bot("<@0D66CB39> 这个先放着"))

    def test_own_names_from_env(self):
        self.assertTrue(qq_adapter.hand_typed_at_bot(
            "@曦仔 这个先放着", names=("曦仔",)))
        self.assertFalse(qq_adapter.hand_typed_at_bot(
            "@小平安 这个先放着", names=("曦仔",)))

    def test_third_person_still_not_addressed(self):
        self.assertFalse(qq_adapter.name_addresses_bot("小平安还没回"))
        self.assertFalse(qq_adapter.name_addresses_bot("小平安在忙"))


class TestGroupAddressedHandTypedAt(unittest.TestCase):
    """End-to-end verdict: hand-typed @ counts as ``at``."""

    def _verdict(self, content):
        data = {
            "id": "M1", "content": content,
            "group_openid": "GROUP_OPENID_TEST",
            "author": {"member_openid": "MEMBER1", "username": "someone",
                       "bot": False},
            "mentions": [],
        }
        return qq_adapter._group_message_addressed(data, None, [])

    def test_hand_typed_at_is_at(self):
        verdict = self._verdict("@小平安 这个先放着")
        self.assertTrue(verdict["at"])
        self.assertTrue(verdict["addressed"])

    def test_hand_typed_at_needs_reply(self):
        verdict = self._verdict("@小平安")
        self.assertTrue(verdict["at"])
        self.assertTrue(qq_adapter.needs_reply("@小平安", verdict, []))

    def test_at_other_member_not_addressed(self):
        verdict = self._verdict("@小月亮 这个先放着")
        self.assertFalse(verdict["at"])
        self.assertFalse(verdict["addressed"])

    def test_other_bot_names_via_env(self):
        with mock.patch.object(qq_adapter, "bot_names",
                               return_value=("曦仔",)):
            verdict = self._verdict("@曦仔 这个先放着")
        self.assertTrue(verdict["at"])
        self.assertTrue(verdict["addressed"])


if __name__ == "__main__":
    unittest.main()
