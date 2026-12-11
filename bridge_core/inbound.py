"""Normalized inbound-message boundary shared by bridge channels.

This is the small, channel-neutral layer borrowed from MuseConnect's
message model (MIT), adapted to this bridge's stricter addressing and
claim/fence discipline.  QQ is the only channel today; Feishu/DingTalk
adapters can normalize into :class:`InboundMessage` later without
changing the queue item shape.
"""

from __future__ import annotations

import re
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field, replace
from typing import Any, Iterable


@dataclass(frozen=True)
class InboundMessage:
    """One normalized inbound message.

    ``mentioned`` is this bridge's full addressing verdict
    (``at``/``name``/``context``/``addressed``), not a bare boolean:
    hand-typed @, name addressing, context follow-ups and keyword
    triggers must survive normalization.  ``raw`` is the channel
    payload, kept in memory at the boundary only; queue items store
    :meth:`queue_metadata` instead of the raw payload.
    """

    channel: str
    chat_id: str
    user_id: str
    user_name: str = ""
    scope: str = "private"  # "group" | "private"
    message_id: str = ""
    text: str = ""
    attachments: tuple[dict[str, Any], ...] = ()
    mentioned: dict[str, bool] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)
    received_at: float = field(default_factory=time.time)
    event_type: str = ""
    is_bot: bool = False

    @property
    def addressed(self) -> bool:
        return bool(self.mentioned.get("addressed"))

    def with_text(self, text: str) -> "InboundMessage":
        return replace(self, text=text)

    def with_mentioned(self, mentioned: dict[str, bool]) -> "InboundMessage":
        return replace(self, mentioned=dict(mentioned))

    def queue_metadata(self) -> dict[str, Any]:
        """JSON-safe summary stored on the queue item (no raw payload)."""
        return {
            "channel": self.channel,
            "chat_id": self.chat_id,
            "user_id": self.user_id,
            "user_name": self.user_name,
            "scope": self.scope,
            "message_id": self.message_id,
            "attachment_count": len(self.attachments),
            "mentioned": dict(self.mentioned),
            "received_at": self.received_at,
            "event_type": self.event_type,
            "is_bot": self.is_bot,
        }


def normalize_qq_inbound(
    event_type: str,
    data: dict[str, Any] | None,
    *,
    mentioned: dict[str, bool] | None = None,
    received_at: float | None = None,
) -> InboundMessage:
    """Normalize one QQ gateway dispatch ``d`` payload.

    Group events carry ``group_openid`` + ``author.member_openid``;
    C2C carries ``author.user_openid`` and the chat is the sender.
    Defensive by construction: missing fields become empty strings,
    never an exception that could take down intake.
    """
    payload = data if isinstance(data, dict) else {}
    author = payload.get("author") if isinstance(payload.get("author"), dict) else {}
    is_group = event_type in ("GROUP_AT_MESSAGE_CREATE", "GROUP_MESSAGE_CREATE") \
        or bool(payload.get("group_openid"))
    if is_group:
        chat_id = str(payload.get("group_openid") or "")
        user_id = str(author.get("member_openid") or author.get("user_openid") or "")
        scope = "group"
    else:
        user_id = str(author.get("user_openid") or author.get("member_openid") or "")
        chat_id = user_id
        scope = "private"
    attachments = payload.get("attachments")
    normalized_attachments = tuple(
        dict(item) for item in attachments if isinstance(item, dict)
    ) if isinstance(attachments, list) else ()
    return InboundMessage(
        channel="qq",
        chat_id=chat_id,
        user_id=user_id,
        user_name=str(author.get("username") or author.get("member_nickname") or ""),
        scope=scope,
        message_id=str(payload.get("id") or payload.get("msg_id") or ""),
        text=str(payload.get("content") or ""),
        attachments=normalized_attachments,
        mentioned=dict(mentioned or {}),
        raw=dict(payload),
        received_at=time.time() if received_at is None else received_at,
        event_type=event_type,
        is_bot=bool(author.get("bot")),
    )


class LruDedup:
    """Bounded duplicate-delivery cache (gateway intake layer).

    Reference shape: MuseConnect's ``_duplicate`` — an OrderedDict of
    ``(kind, value)`` keys, ``move_to_end`` on touch, oldest evicted
    past capacity.  A delivery is a duplicate when either its event
    id or its message id was seen before.  This sits in front of the
    state queue's own (platform, external_id) dedup; it does not
    replace claim/fence reconciliation for accepted work.
    """

    def __init__(self, capacity: int = 500):
        self.capacity = max(1, int(capacity))
        self._seen: OrderedDict[tuple[str, str], None] = OrderedDict()
        self._lock = threading.Lock()

    def duplicate(self, event_id: str | None, message_id: str | None) -> bool:
        keys = [
            (kind, str(value))
            for kind, value in (("event", event_id), ("message", message_id))
            if value
        ]
        if not keys:
            return False
        with self._lock:
            duplicate = any(key in self._seen for key in keys)
            for key in keys:
                self._seen[key] = None
                self._seen.move_to_end(key)
            while len(self._seen) > self.capacity:
                self._seen.popitem(last=False)
            return duplicate

    def __len__(self) -> int:
        with self._lock:
            return len(self._seen)


# --------------------------------------------------------------------------
# Slash commands (gateway layer; never enter the agent wake queue)
# --------------------------------------------------------------------------

COMMAND_STATUS = "status"
COMMAND_PUSH_HERE = "push_here"
COMMAND_PUSH_OFF = "push_off"
COMMAND_PUSH_STATUS = "push_status"
COMMAND_KEYWORDS = "keywords"

_COMMANDS = {
    "/status": COMMAND_STATUS,
    "/push here": COMMAND_PUSH_HERE,
    "/push off": COMMAND_PUSH_OFF,
    "/push status": COMMAND_PUSH_STATUS,
    "/keywords": COMMAND_KEYWORDS,
}

_LEADING_MARKER_RE = re.compile(r"^\s*<@!?[^>]+>\s*")


def parse_slash_command(
    text: str,
    *,
    bot_names: Iterable[str] = (),
) -> str | None:
    """Parse an exact bridge slash command, else ``None``.

    Accepts the forms a group @ actually arrives in: a leading
    ``<@member_openid>`` marker, a hand-typed ``@小平安 /status``
    (full-width ＠ and a space after @ included), or a bare command
    (private chat).  Only the exact commands match — anything
    else is ordinary conversation for the agent, never swallowed.
    """
    stripped = (text or "").strip()
    if not stripped:
        return None
    stripped = _LEADING_MARKER_RE.sub("", stripped, count=1).strip()
    for name in bot_names:
        if not name:
            continue
        pattern = re.compile(
            r"^[＠@]\s*" + re.escape(str(name)) + r"[\s，：:、]*"
        )
        stripped = pattern.sub("", stripped, count=1).strip()
    # Full-width slash is how some IMEs emit the command.
    normalized = " ".join(stripped.replace("／", "/").lower().split())
    return _COMMANDS.get(normalized)


# --------------------------------------------------------------------------
# Proactive-push subscriptions (persisted by the caller)
# --------------------------------------------------------------------------

PUSH_SUBSCRIPTIONS_KEY = "push_subscriptions"


def _subscription_rows(container: dict[str, Any]) -> list[dict[str, Any]]:
    rows = container.get(PUSH_SUBSCRIPTIONS_KEY)
    if not isinstance(rows, list):
        rows = []
        container[PUSH_SUBSCRIPTIONS_KEY] = rows
    return rows


def push_subscribe(
    container: dict[str, Any],
    *,
    channel: str,
    chat_id: str,
    scope: str,
    subscribed_by: str,
    now: float | None = None,
) -> bool:
    """Add/refresh one subscription. True when newly added."""
    rows = _subscription_rows(container)
    for row in rows:
        if row.get("channel") == channel and row.get("chat_id") == chat_id:
            row["scope"] = scope
            row["subscribed_by"] = subscribed_by
            row["updated_at"] = time.time() if now is None else now
            return False
    rows.append({
        "channel": channel,
        "chat_id": chat_id,
        "scope": scope,
        "subscribed_by": subscribed_by,
        "updated_at": time.time() if now is None else now,
    })
    return True


def push_unsubscribe(
    container: dict[str, Any],
    *,
    channel: str,
    chat_id: str,
) -> bool:
    """Remove one subscription. True when one was removed."""
    rows = _subscription_rows(container)
    kept = [
        row for row in rows
        if not (row.get("channel") == channel and row.get("chat_id") == chat_id)
    ]
    removed = len(kept) != len(rows)
    container[PUSH_SUBSCRIPTIONS_KEY] = kept
    return removed


def push_is_subscribed(
    container: dict[str, Any],
    *,
    channel: str,
    chat_id: str,
) -> bool:
    return any(
        row.get("channel") == channel and row.get("chat_id") == chat_id
        for row in _subscription_rows(container)
    )


def push_subscribers(
    container: dict[str, Any],
    *,
    channel: str | None = None,
) -> list[dict[str, Any]]:
    """Copy of the subscription rows, optionally for one channel."""
    return [
        dict(row) for row in _subscription_rows(container)
        if channel is None or row.get("channel") == channel
    ]
