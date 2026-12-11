"""Platform-neutral intake queue with batch-claim discipline.

The queue lives in the ``"queue"`` list of the shared state document
(see ``store.JsonStateStore``); every function here mutates that state
in place and is meant to be called inside ``store.transaction()`` so
the whole load -> modify -> save cycle is serialized.

Claim discipline (the rules that keep wake turns from double-answering):

- At most ONE batch is in flight PER conversation lane. While an
  item of a lane is ``claimed`` or ``sending`` and not stale,
  ``claim_batch`` will not claim that lane again — but other lanes
  (and other platforms) stay claimable, so one conversation's
  backlog never stalls the rest.
- Each claim issues one token shared by the batch; every transition
  (``mark_sending``, ``mark_replied``, ``mark_done``, ``release``,
  ``mark_send_failed``) only applies when the caller's token matches
  the item's current claim.
- Sending is an explicit lifecycle, not a side effect: a turn moves an
  item to ``sending`` (``mark_sending``) BEFORE calling the platform
  send API, then records the outcome — ``mark_replied`` on success,
  ``mark_send_failed`` only when the platform definitively rejected
  the send. ``sending`` items are NEVER recycled: the send may or may
  not have been delivered, so they wait for an operator to reconcile
  them rather than risking an automatic duplicate.
- v4 quarantine: a ``sending`` item past its reconcile deadline
  (``SENDING_RECONCILE_SECONDS``) is moved to ``quarantined`` by the
  claim-time sweep. Quarantine is not a recycle — the item is never
  re-claimed or re-sent and keeps its claim token — but it stops
  blocking its lane, so one unknown send can no longer stall a whole
  conversation. A stale send-fence refusal and a twice-rejected send
  quarantine the item the same way. Only operator transitions move
  quarantined items again (evidence close, or confirmed send-failed).
- An item with a recorded reply (``replied_at`` set) is NEVER recycled
  and can never be released or send-failed back to pending, however
  old its claim gets: the reply already went out, so re-waking it
  could only produce a duplicate. ``claim_batch`` never selects such
  an item either, even if it somehow sits in ``pending`` (legacy or
  hand-edited state); it is left for operator reconciliation.
- Closing a ``sending`` item that has no recorded reply requires
  reconciliation ``evidence`` in ``mark_done`` — a reference to how
  the send outcome was established (the reply found in platform
  history, or a definitive non-delivery confirmation). A ``reason``
  alone never closes such an item: the outcome is unknown, so the
  close must cite evidence, stored as ``done_evidence`` (kept
  separate from the optional ``done_reason`` context).
- Stale recycle applies only to unreplied ``claimed`` items older than
  the TTL (default 120s lease): a wake turn that died before sending must
  not block the queue forever, but a slow turn is never raced by a
  second claim. After a recycle the old batch token no longer matches,
  so the stale turn's late transition calls are all rejected.
- Unclaimed ``pending`` items are not kept forever either: before any
  claim, a sweep expires old ordinary conversation instead of waking
  a turn for it — a turn answering hours-old room chatter only
  produces late, off-context replies. Expiry is deliberately
  narrow. Only an item whose intake classification (``item_class``)
  is explicitly "conversation" can expire, and only under its chat
  class TTL (group/supergroup default 600s; private items have no
  TTL by default — they carry the principal's own asks, and
  dropping one silently is worse than a late wake). Requests,
  corrections, follow-ups to open work and legacy records with no
  classification are never expired by the sweep. Neither is an item
  that was ever claimed (``ever_claimed``): once a turn has taken
  work, the work is preserved for reassessment, however it later
  returns to ``pending``. Claimed, sending and replied items are
  likewise never touched (see ``expire_stale_pending``).
- A batch is a single conversation lane: ``claim_batch`` takes items
  of one platform and one chat only (the lane of the oldest pending
  item for the requested platform), so a turn never mixes platforms
  or conversations.

Every item records ``received_at``, ``claimed_at``, ``sending_at``
and ``replied_at`` so intake latency can be measured end to end.
"""
from __future__ import annotations

import math
import secrets
import time

DEFAULT_BATCH_SIZE = 5
DEFAULT_STALE_TTL = 120.0

#: Seconds after ``mark_sending`` before an unreconciled ``sending``
#: item is moved to quarantine (v4). Quarantine frees the lane; it
#: is NOT a recycle — the item is never re-claimed or re-sent, and
#: only an operator transition (evidence close or confirmed
#: send-failed) moves it again.
SENDING_RECONCILE_SECONDS = 60.0

#: Automatic resends after a definitive rejection, per claim
#: lifecycle (v4, Xizai reinforcement): at most one. A second
#: rejection quarantines the item for manual handling.
MAX_AUTO_RESENDS = 1

#: Default age (seconds since intake) after which an unclaimed
#: group/supergroup item is expired by the claim-time sweep instead
#: of being woken. Group conversation moves on quickly; a reply to
#: an hours-old room item lands off-context.
DEFAULT_GROUP_PENDING_TTL = 600.0

#: done_reason recorded when an item is closed for exceeding its
#: age limit (the claim-time sweep or the operator purge).
EXPIRED_REASON = "expired"

#: QQ passive replies (msg_id + msg_seq) only accepted inside a window
#: (cloud v2.0.14 parity, 防灾同步 2026-12-11): pending older than
#: this can never be passive-replied; claim sweep closes them.
PASSIVE_REPLY_TTL = 3600.0
PASSIVE_EXPIRED_REASON = "expired-no-reply"

#: Intake classifications stored on the queue record as
#: ``item_class``. Only CLASS_CONVERSATION ("ordinary conversation")
#: is eligible for pending expiry; CLASS_REQUEST marks work that
#: must be preserved — messages addressed to anyone, commands,
#: replies and other follow-ups, questions and asks, corrections
#: and cancellations, and anything from the owner. Classification
#: itself is the adapter's job (see the Telegram adapter's
#: ``classify_message`` for the protection signals it checks);
#: the queue only consumes the result. A record with no
#: classification (legacy state, or an adapter that does not
#: classify) is treated as protected, never as conversation:
#: chat type is not request classification, and when the class
#: is unclear, not dropping the item is the safe side.
CLASS_CONVERSATION = "conversation"
CLASS_REQUEST = "request"

#: Chat types whose unclaimed items expire under ``group_ttl``.
#: Private (owner DM) items are deliberately NOT in this set: they
#: have no default TTL (see ``pending_ttl``).
GROUP_CHAT_TYPES = ("group", "supergroup")

PENDING = "pending"
CLAIMED = "claimed"
SENDING = "sending"
DONE = "done"

#: Statuses that keep a batch in flight (block a further claim on
#: the same conversation lane).
IN_FLIGHT = (CLAIMED, SENDING)

#: Quarantined items (v4): a send whose outcome is unknown past its
#: reconcile deadline, a stale refusal, or a twice-rejected send.
#: Quarantine is not a queue status that can be claimed and it does
#: not block its lane; it is a holding area for operator
#: reconciliation only.
QUARANTINED = "quarantined"


def ensure_state(state: dict) -> dict:
    state.setdefault("queue", [])
    return state


def _now(now: float | None) -> float:
    return time.time() if now is None else now


def _key(platform: str, external_id) -> tuple[str, str]:
    return (platform, str(external_id))


def find_item(state: dict, platform: str, external_id) -> dict | None:
    key = _key(platform, external_id)
    for item in state.get("queue", []):
        if _key(item["platform"], item["external_id"]) == key:
            return item
    return None


def enqueue(
    state: dict,
    *,
    platform: str,
    external_id,
    chat_id=None,
    chat_type: str | None = None,
    sender_id=None,
    sender_name: str | None = None,
    is_bot: bool = False,
    text: str = "",
    date=None,
    item_class: str | None = None,
    now: float | None = None,
) -> dict | None:
    """Append an item unless (platform, external_id) is already known.

    Returns the new item, or ``None`` when it was a duplicate delivery.

    ``item_class`` is the adapter's intake classification
    (CLASS_CONVERSATION or CLASS_REQUEST); it decides pending-expiry
    eligibility and nothing else. ``ever_claimed`` starts False and
    is set permanently at the first claim: it is the record that
    this work was already taken once, which excludes it from the
    expiry sweep forever (see ``expire_stale_pending``).
    """
    ensure_state(state)
    if find_item(state, platform, external_id) is not None:
        return None
    item = {
        "platform": platform,
        "external_id": str(external_id),
        "chat_id": chat_id,
        "chat_type": chat_type,
        "sender_id": sender_id,
        "sender_name": sender_name,
        "is_bot": bool(is_bot),
        "text": text,
        "date": date,
        "item_class": item_class,
        "ever_claimed": False,
        "received_at": _now(now),
        "status": PENDING,
        "claimed_at": None,
        "claim_token": None,
        "sending_at": None,
        "sending_deadline": None,
        "auto_resends": 0,
        "quarantine_reason": None,
        "quarantined_at": None,
        "replied_at": None,
        "reply_message_id": None,
        "done_at": None,
    }
    state["queue"].append(item)
    return item


def _recycle_stale(state: dict, stale_ttl: float, now: float) -> None:
    # Only CLAIMED items are candidates. SENDING items are excluded by
    # construction: their send outcome is unknown, so they must never
    # be recycled into a possible duplicate send. Replied items are
    # excluded too — the reply already went out.
    for item in state["queue"]:
        if (
            item["status"] == CLAIMED
            and item["replied_at"] is None
            and item["claimed_at"] is not None
            and now - item["claimed_at"] > stale_ttl
        ):
            item["status"] = PENDING
            item["claimed_at"] = None
            item["claim_token"] = None
            # ever_claimed deliberately survives the recycle: the
            # claim history is what keeps a recycled item out of the
            # first-pending expiry sweep on every later poll.


def pending_ttl(
    item: dict,
    *,
    group_ttl: float | None = DEFAULT_GROUP_PENDING_TTL,
    private_ttl: float | None = None,
) -> float | None:
    """The expiry TTL (seconds) for an unclaimed item, or None.

    Eligibility starts with the intake classification: only an item
    explicitly classified CLASS_CONVERSATION can expire at all.
    Requests and unclassified/legacy records return None whatever
    their chat type — chat type is not request classification.

    For a conversation item, group/supergroup chats expire under
    ``group_ttl`` and private chats under ``private_ttl`` — None
    (never expire) unless an operator explicitly opted the owner's
    DMs into expiry. Items with any other (or no) chat type never
    expire. A negative TTL disables the limit it tunes, matching
    the adapter layer's documented convention.
    """
    if item.get("item_class") != CLASS_CONVERSATION:
        return None
    chat_type = item.get("chat_type")
    if chat_type in GROUP_CHAT_TYPES:
        ttl = group_ttl
    elif chat_type == "private":
        ttl = private_ttl
    else:
        return None
    if ttl is not None and ttl < 0:
        return None
    return ttl


def _validate_ttl(name: str, ttl: float | None) -> None:
    """Reject a non-finite TTL before anything is mutated.

    A NaN TTL compares false against every age, which would make
    ``age > ttl`` true for all eligible items and expire the whole
    class at once; an infinite TTL silently disables expiry. Both
    are configuration errors, not limits — fail loudly instead.
    Finite values, including the negative disable convention, pass.
    """
    if ttl is not None and not math.isfinite(ttl):
        raise ValueError(f"{name} must be finite or None, got {ttl!r}")


def expire_stale_pending(
    state: dict,
    *,
    platform: str | None = None,
    group_ttl: float | None = DEFAULT_GROUP_PENDING_TTL,
    private_ttl: float | None = None,
    dry_run: bool = False,
    now: float | None = None,
) -> list:
    """Close unclaimed pending items older than their class TTL.

    An expired item becomes ``done`` with ``done_reason`` "expired":
    it is never woken and never replied to, but its record (and the
    ``counts`` totals) stays in state for audit — nothing vanishes
    silently.

    Only items still in ``pending`` with no recorded reply are
    eligible, and only with an explicit intake classification of
    CLASS_CONVERSATION under their chat class TTL (see
    ``pending_ttl``). Requests and unclassified/legacy records are
    never expired. Neither is an item that was ever claimed:
    ``ever_claimed`` survives the stale-claim recycle, so work a
    turn already took is preserved for reassessment instead of
    being swept on a later poll. Claimed, ``sending`` and replied
    items are NEVER expired either: a replied item's answer already
    went out, and a ``sending`` item's outcome may be unknown, so
    expiring either could resurrect it for a duplicate send. A
    ``pending`` item with a recorded reply (legacy or hand-edited
    state) is likewise left for operator reconciliation, exactly as
    ``claim_batch`` leaves it unclaimable.

    Non-finite TTLs (NaN, infinities) raise ValueError before
    anything is mutated.

    With ``dry_run`` the eligible items are returned but nothing is
    mutated. Returns the expired (or, for a dry run, expirable)
    items, in queue order.
    """
    _validate_ttl("group_ttl", group_ttl)
    _validate_ttl("private_ttl", private_ttl)
    ensure_state(state)
    now = _now(now)
    expired = []
    for item in state["queue"]:
        if item["status"] != PENDING or item["replied_at"] is not None:
            continue
        if item.get("ever_claimed"):
            continue
        if platform is not None and item["platform"] != platform:
            continue
        ttl = pending_ttl(item, group_ttl=group_ttl, private_ttl=private_ttl)
        if ttl is None or now - item["received_at"] <= ttl:
            continue
        expired.append(item)
        if not dry_run:
            item["status"] = DONE
            item["done_at"] = now
            item["claim_token"] = None
            item["done_reason"] = EXPIRED_REASON
    return expired


def expire_passive_window(state, *, platform=None, ttl=PASSIVE_REPLY_TTL, now=None):
    """Close pending items too old for a QQ passive reply.

    Unlike expire_stale_pending this applies to addressed/request
    items too: protection from conversation expiry must not preserve
    an item whose only reply path (passive msg_id) is already dead
    -- claiming it just makes reply-cycle hit 40034005. Ever-claimed
    recycled items are included for the same reason. Claimed/sending
    items are untouched (fence discipline).
    """
    _validate_ttl("passive_reply_ttl", ttl)
    if ttl is None or ttl < 0:
        return []
    ensure_state(state)
    now = _now(now)
    closed = []
    for item in state["queue"]:
        if item["status"] != PENDING or item["replied_at"] is not None:
            continue
        if platform is not None and item["platform"] != platform:
            continue
        if item.get("chat_type") not in ("group", "supergroup", "private"):
            continue
        if now - item["received_at"] <= ttl:
            continue
        closed.append(item)
        item["status"] = DONE
        item["done_at"] = now
        item["claim_token"] = None
        item["done_reason"] = PASSIVE_EXPIRED_REASON
    return closed


def priority_tier(item: dict) -> int:
    """Claim priority: 0 owner C2C private, 1 @/name addressed,
    2 keyword/context addressed, 3 other. Missing mentioned
    (pre-v1.0.6, claimed under old rules) counts as addressed
    tier 1 so legacy items never starve behind keyword hits."""
    if item.get("platform") == "qq" \
            and item.get("chat_type") == "private":
        return 0
    mentioned = item.get("mentioned")
    if not isinstance(mentioned, dict):
        return 1
    if mentioned.get("at") or mentioned.get("name"):
        return 1
    if mentioned.get("keyword") or mentioned.get("context"):
        return 2
    return 3 if not mentioned.get("addressed") else 2


def claim_batch(
    state: dict,
    *,
    platform: str | None = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    stale_ttl: float = DEFAULT_STALE_TTL,
    group_pending_ttl: float | None = DEFAULT_GROUP_PENDING_TTL,
    private_pending_ttl: float | None = None,
    passive_reply_ttl: float | None = None,
    now: float | None = None,
) -> dict | None:
    """Claim up to ``batch_size`` pending items as one batch.

    The batch is a single conversation lane: when ``platform`` is
    given, only that platform's items are eligible. Eligible items
    are considered owner-C2C (private) first, then in received
    order, and the batch takes the lane
    of the FIRST eligible item whose (platform, chat_id) lane has
    nothing in flight; up to ``batch_size`` items of that lane are
    claimed, in received order.

    The in-flight guard is scoped per lane: a lane is blocked only
    by its OWN in-flight batch (an item ``claimed`` or ``sending``
    in the same lane, not recycled as stale). Busy lanes are
    skipped during selection instead of blocking the whole claim,
    so a newer item in a free lane is claimed even when the oldest
    pending item sits in a busy lane.

    Items with a recorded reply (``replied_at`` set) are never
    eligible, even if one somehow sits in ``pending``: its reply
    already went out, so claiming it could only duplicate the
    answer. It is left for operator reconciliation.

    Before selection, unclaimed pending items past their class TTL
    are expired in the same call (see :func:`expire_stale_pending`),
    so an item the sweep closes is never claimed here either. The
    sweep runs BEFORE the stale-claim recycle, and it can never
    reach a recycled item at all: claiming sets ``ever_claimed``,
    which permanently excludes the item from first-pending expiry,
    so work recycled by this call (or any earlier one) and left
    behind by the batch limit stays claimable on later polls
    instead of expiring.

    Returns ``{"claim_token": str, "items": [item, ...]}`` or
    ``None`` when there is nothing eligible to claim or every
    eligible item's lane still has a batch in flight.
    """
    ensure_state(state)
    now = _now(now)
    expire_stale_pending(
        state,
        platform=platform,
        group_ttl=group_pending_ttl,
        private_ttl=private_pending_ttl,
        now=now,
    )
    expire_passive_window(
        state, platform=platform, ttl=passive_reply_ttl, now=now)
    _recycle_stale(state, stale_ttl, now)
    # v4: overdue unreconciled sends leave the lane via quarantine
    # before selection, so one unknown send can never block a lane.
    quarantine_overdue(state, now=now)
    pending = [
        item
        for item in state["queue"]
        if item["status"] == PENDING
        and item["replied_at"] is None
        and (platform is None or item["platform"] == platform)
    ]
    # Priority lanes (涛爸 2026-12-11 优化三件套): owner C2C
    # private first, then @/name-addressed, then keyword/context
    # addressed, then everything else — tiers never queue behind
    # each other at claim time, however old the lower backlog is.
    # Mesh rides last at the terminal (merged after claim).
    pending.sort(key=lambda item: (priority_tier(item),
                                   item["received_at"]))
    if not pending:
        return None
    busy_lanes = {
        (item["platform"], item["chat_id"])
        for item in state["queue"]
        if item["status"] in IN_FLIGHT
    }
    lane = None
    for item in pending:
        candidate = (item["platform"], item["chat_id"])
        if candidate not in busy_lanes:
            lane = candidate
            break
    if lane is None:
        return None
    # Within the chosen lane keep received order (context), even
    # though lane selection was priority-ordered.
    batch = sorted(
        (item for item in pending
         if (item["platform"], item["chat_id"]) == lane),
        key=lambda item: item["received_at"])[:batch_size]
    token = secrets.token_hex(8)
    for item in batch:
        item["status"] = CLAIMED
        item["claimed_at"] = now
        item["claim_token"] = token
        item["ever_claimed"] = True
    return {"claim_token": token, "items": batch}


def renew_claim(
    state: dict, platform: str, external_ids, token, *,
    now: float | None = None,
) -> int:
    """Roll the lease of claimed items the caller still owns.

    The resident terminal renews every ~30s while its agent is
    still processing a batch, so a slow wake turn (agent wake +
    reasoning routinely exceeds the 120s lease) is never recycled
    mid-flight and re-claimed with a rotated token — that churn
    made the in-flight turn's reply-cycle fail stale. Only
    ``claimed``, unreplied items whose claim token still matches
    are renewed; the token itself never changes, so fence
    discipline is untouched: a stale turn still matches nothing.
    Returns how many items were renewed.
    """
    if token is None:
        return 0
    now = _now(now)
    wanted = {str(e) for e in (external_ids or [])}
    renewed = 0
    for item in state["queue"]:
        if (
            item["platform"] == platform
            and str(item["external_id"]) in wanted
            and item["status"] == CLAIMED
            and item["replied_at"] is None
            and item["claim_token"] == token
        ):
            item["claimed_at"] = now
            renewed += 1
    return renewed


def _owned_item(
    state: dict, platform: str, external_id, token, statuses
) -> dict | None:
    """The item, iff it exists, is in one of ``statuses``, and the
    caller's token matches the item's current claim token.

    The token is always required: a missing or stale token (e.g. from
    a batch that has since been recycled) matches nothing, so a stale
    turn can never move an item it no longer owns.
    """
    item = find_item(state, platform, external_id)
    if item is None or item["status"] not in statuses:
        return None
    if token is None or item["claim_token"] != token:
        return None
    return item


def mark_sending(
    state: dict, platform: str, external_id, token, *, now: float | None = None
) -> bool:
    """Move a claimed item to ``sending`` before the platform send.

    From here the item is never recycled: if the turn dies, the send
    outcome is unknown and an operator reconciles the item instead of
    the queue risking an automatic duplicate.

    Refused when a reply is recorded (``replied_at`` set): a claimed
    item stays ``claimed`` until ``mark_done`` even after its reply
    is recorded, and moving it into the send lifecycle would expose
    an already-answered item to a second send. Same guard as
    ``mark_send_failed``.
    """
    item = _owned_item(state, platform, external_id, token, (CLAIMED,))
    if item is None:
        return False
    if item["replied_at"] is not None:
        return False
    now = _now(now)
    item["status"] = SENDING
    item["sending_at"] = now
    item["sending_deadline"] = now + SENDING_RECONCILE_SECONDS
    return True


def _sending_deadline(item: dict) -> float | None:
    """The reconcile deadline for a sending item.

    Legacy items (and hand-edited state) may lack the field; fall
    back to ``sending_at + SENDING_RECONCILE_SECONDS`` so the
    quarantine sweep still applies to them.
    """
    deadline = item.get("sending_deadline")
    if deadline is not None:
        return deadline
    sending_at = item.get("sending_at")
    if sending_at is None:
        return None
    return sending_at + SENDING_RECONCILE_SECONDS


def quarantine_overdue(state: dict, *, now: float | None = None) -> list:
    """Move overdue unreconciled ``sending`` items to quarantine.

    Quarantine is not a recycle: the item keeps its claim token,
    its text and its timestamps, is never claimed again, never
    re-sent, and no longer blocks its lane. Only an operator
    transition (evidence close or confirmed send-failed) moves it.
    """
    ensure_state(state)
    now = _now(now)
    moved = []
    for item in state["queue"]:
        if item["status"] != SENDING or item["replied_at"] is not None:
            continue
        deadline = _sending_deadline(item)
        if deadline is None or now <= deadline:
            continue
        item["status"] = QUARANTINED
        item["quarantine_reason"] = "send-unknown"
        item["quarantined_at"] = now
        moved.append(item)
    return moved

def sweep_stale(
    state: dict, *, stale_ttl: float = DEFAULT_STALE_TTL,
    now: float | None = None,
) -> dict:
    """Maintenance sweep: recycle stale claims, quarantine overdue
    sends. Never claims anything.

    Root cause (2026-12-11): recycle/quarantine only ran inside
    ``claim_batch``, and the cloud gateway is ingest-only (no claim
    sweep), so a dead or ack-stuck terminal left its lane blocked
    forever — xiaocongming sat ``claimed`` for 5466s with 5 pending
    behind it, and health kept reporting pending that no claim
    could reach. The gateway maintenance thread and the health
    endpoint now run this sweep so a stale lane unblocks within
    one sweep interval regardless of terminal liveness. Sending
    items are quarantined, never recycled (send-unknown discipline
    unchanged; operator reconciliation still required).
    """
    ensure_state(state)
    now = _now(now)
    before = {id(it): it["status"] for it in state["queue"]}
    _recycle_stale(state, stale_ttl, now)
    quarantined = quarantine_overdue(state, now=now)
    recycled = [
        it for it in state["queue"]
        if before.get(id(it)) == CLAIMED and it["status"] == PENDING
    ]
    return {"recycled": recycled, "quarantined": quarantined}



def quarantine_item(
    state: dict, platform: str, external_id, token, reason: str,
    *, now: float | None = None,
) -> bool:
    """Move an owned claimed/sending item to quarantine (v4).

    Used for the stale refusal (the send fence declines an over-age
    item) and for a twice-rejected send. The claim token is kept so
    the operator can still close it (with evidence) or return it to
    pending with --send-failed using the same token. Refused for
    items with a recorded reply: those are answered work, and
    quarantining them could only hide a delivered reply.
    """
    item = _owned_item(
        state, platform, external_id, token, (CLAIMED, SENDING)
    )
    if item is None:
        return False
    if item["replied_at"] is not None:
        return False
    item["status"] = QUARANTINED
    item["quarantine_reason"] = reason
    item["quarantined_at"] = _now(now)
    return True


def mark_send_failed(
    state: dict, platform: str, external_id, token, *, now: float | None = None,
    auto_retry: bool = False,
) -> bool:
    """Return a ``sending`` (or quarantined, v4) item to pending after
    a DEFINITIVE send failure (the platform API said the send did
    not go through).

    This is the only way back from ``sending`` besides ``mark_done``;
    it must never be used when the outcome is merely unknown.

    ``auto_retry`` marks the automatic path (a definitive rejection
    handled by the send fence): the auto-resend counter is
    incremented toward the v4 cap. The operator path (default)
    resets the counter — a human decision starts a fresh cycle.

    Refused when a reply is recorded (``replied_at`` set): the item
    sits in ``sending`` until ``mark_done`` even after a successful
    send, and bouncing it back to pending would let a later claim
    answer it a second time.
    """
    item = _owned_item(
        state, platform, external_id, token, (SENDING, QUARANTINED)
    )
    if item is None:
        return False
    if item["replied_at"] is not None:
        return False
    item["status"] = PENDING
    item["claimed_at"] = None
    item["claim_token"] = None
    item["sending_at"] = None
    item["sending_deadline"] = None
    item["quarantine_reason"] = None
    item["quarantined_at"] = None
    if auto_retry:
        item["auto_resends"] = item.get("auto_resends", 0) + 1
    else:
        item["auto_resends"] = 0
    return True


def mark_done(
    state: dict,
    platform: str,
    external_id,
    token,
    *,
    now: float | None = None,
    reason: str | None = None,
    evidence: str | None = None,
) -> bool:
    """Close a claimed or sending item. A wrong token is a no-op.

    ``reason`` records WHY the item was closed (e.g. "superseded",
    "ack-only"); audit trails use it to tell answered items from
    silently closed ones. It is optional context everywhere.

    Closing a ``sending`` item with no reply record is stricter:
    that item's send outcome is unknown, so the close must cite
    reconciliation ``evidence`` — a non-empty reference to how the
    outcome was established (e.g. the platform message id found in
    history, or a definitive non-delivery confirmation). A reason
    alone does NOT suffice there; without evidence the call returns
    False and changes nothing. Given evidence is stored as
    ``done_evidence``, separate from ``done_reason``. ``claimed``
    items (never sent) and items with a recorded reply need no
    evidence, as before.
    """
    item = _owned_item(
        state, platform, external_id, token, IN_FLIGHT + (QUARANTINED,)
    )
    if item is None:
        return False
    if (
        item["status"] in (SENDING, QUARANTINED)
        and item["replied_at"] is None
        and not evidence
    ):
        return False
    item["status"] = DONE
    item["done_at"] = _now(now)
    item["claim_token"] = None
    if reason:
        item["done_reason"] = reason
    if evidence:
        item["done_evidence"] = evidence
    return True


def release(
    state: dict, platform: str, external_id, token
) -> bool:
    """Return a claimed item to pending (the turn could not handle it).

    Refused for items that were already replied to or are in
    ``sending``: their reply went out (or may have), so putting them
    back in the queue would resurrect them for a duplicate answer.
    """
    item = _owned_item(state, platform, external_id, token, (CLAIMED,))
    if item is None:
        return False
    if item["replied_at"] is not None:
        return False
    item["status"] = PENDING
    item["claimed_at"] = None
    item["claim_token"] = None
    return True


def mark_replied(
    state: dict,
    platform: str,
    external_id,
    message_id,
    token,
    *,
    now: float | None = None,
) -> bool:
    """Record that a reply went out for a claimed or sending item.

    The claim token is required and must match, exactly like
    ``mark_done``: a stale worker that no longer owns the claim cannot
    record a reply. Once recorded, the item is never recycled and
    never released (see module docstring); the turn is expected to
    follow up with ``mark_done``.
    """
    item = _owned_item(state, platform, external_id, token, IN_FLIGHT)
    if item is None:
        return False
    item["replied_at"] = _now(now)
    item["reply_message_id"] = str(message_id)
    item["auto_resends"] = 0
    return True


def counts(state: dict) -> dict:
    result = {
        PENDING: 0, CLAIMED: 0, SENDING: 0, DONE: 0, QUARANTINED: 0,
    }
    for item in state.get("queue", []):
        result[item["status"]] = result.get(item["status"], 0) + 1
    return result
