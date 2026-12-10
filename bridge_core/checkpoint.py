"""Context checkpoint for the QQ bridge (v1.0.4, 2026-12-10 涛爸派活）.

Problem: every @-wake re-reads the context from scratch. The wake
payload's ``context`` is always ``[]`` for QQ — ``group_buffer`` is
only filled by the Telegram adapter, QQ never writes it — and
non-@ group messages are dropped at ingest, so when the bot is @'d
it holds no prior conversation. The responder/hook then re-read the
whole ``state.json`` (a growing queue of done items) to reconstruct
context, wasting input tokens and time on every wake.

Fix: a checkpoint. Everything processed up to the checkpoint is
compressed into a rule-based summary (counts, per-sender counts,
last N raw items); only items after the checkpoint are read in full.
The wake payload carries ``context_summary`` (the checkpoint) plus
the new batch (the increment), so the agent reads summary + increment
instead of the full queue.

Checkpoint file: ``~/.local/state/qq-bridge/checkpoint.json``
(independent of state.json so a queue rewrite never takes the
checkpoint with it). Fields::

    version            int, 1
    last_external_id   str, high-water mark: every queue item up to
                       and including this one is done
    updated_at         ISO timestamp of the last advance
    processed_count    int, done items covered by the summary
    senders            {sender_name: count} over covered done items
    by_chat            {chat_id: count} over covered done items
    recent             last N covered done items, chronological,
                       {external_id, sender_name, text, date,
                       chat_type}, text truncated
    first_date / last_date  ISO timestamps of the covered range

Advance rule: the checkpoint only moves forward over items that are
DONE (``maybe_advance`` computes the high-water mark: the latest
queue item such that every item before it is done). A batch that is
still claimed/pending/sending never advances the checkpoint, so a
failed batch is never skipped. Advancing never raises: a checkpoint
failure is logged and ignored, the caller falls back to a full read.

Fallback: a missing, corrupt, or non-dict checkpoint file loads as
None, and a checkpoint whose ``last_external_id`` is not in the
current queue is treated as unusable. In both cases the caller reads
the full context (the old behaviour) and ``maybe_advance`` rebuilds
a fresh checkpoint from the current queue. No message is ever lost
because of the checkpoint.
"""
from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone

CHECKPOINT_VERSION = 1
RECENT_N = 5
TEXT_MAX = 200


def default_checkpoint_path() -> str:
    """Independent file under ~/.local/state/qq-bridge/."""
    return os.path.expanduser("~/.local/state/qq-bridge/checkpoint.json")


def load_checkpoint(path: str | None = None) -> dict | None:
    """Load the checkpoint, or None when missing/corrupt/unusable.

    Never raises: a bad checkpoint means "fall back to a full read",
    not a crash.
    """
    path = path or default_checkpoint_path()
    try:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    if data.get("version") != CHECKPOINT_VERSION:
        return None
    if not isinstance(data.get("last_external_id"), str):
        return None
    return data


def save_checkpoint(checkpoint: dict, path: str | None = None) -> bool:
    """Atomically write the checkpoint (tmp + replace). Never raises.

    Returns True on success. The parent directory is created 0700;
    the file itself is written 0600 via mkstemp.
    """
    path = path or default_checkpoint_path()
    try:
        parent = os.path.dirname(path)
        os.makedirs(parent, mode=0o700, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=parent, prefix="checkpoint.tmp.")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(json.dumps(checkpoint, ensure_ascii=False))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
        return True
    except OSError:
        return False


def _truncate(text, limit: int = TEXT_MAX) -> str:
    text = text or ""
    if len(text) <= limit:
        return text
    return text[:limit] + "…"


def summarize_queue(queue, upto_external_id=None, recent_n: int = RECENT_N):
    """Rule-based summary of DONE queue items up to ``upto_external_id``.

    Only done items are summarised (they are the processed context).
    ``upto_external_id`` bounds the range (inclusive); None means the
    whole queue. Items after the bound are the increment, not the
    summary. Returns a checkpoint-shaped dict (without ``updated_at``;
    the caller stamps it).
    """
    queue = [it for it in (queue or []) if isinstance(it, dict)]
    covered = []
    last_id = None
    for item in queue:
        if item.get("status") != "done":
            continue
        covered.append(item)
        last_id = str(item.get("external_id") or "")
        if upto_external_id is not None and last_id == str(upto_external_id):
            break
    senders: dict[str, int] = {}
    by_chat: dict[str, int] = {}
    for item in covered:
        name = item.get("sender_name") or "?"
        senders[name] = senders.get(name, 0) + 1
        chat = str(item.get("chat_id") or "?")
        by_chat[chat] = by_chat.get(chat, 0) + 1
    recent = [
        {
            "external_id": str(item.get("external_id") or ""),
            "sender_name": item.get("sender_name") or "",
            "text": _truncate(item.get("text")),
            "date": item.get("date") or "",
            "chat_type": item.get("chat_type") or "",
        }
        for item in covered[-recent_n:]
    ]
    return {
        "version": CHECKPOINT_VERSION,
        "last_external_id": last_id,
        "processed_count": len(covered),
        "senders": senders,
        "by_chat": by_chat,
        "recent": recent,
        "first_date": (covered[0].get("date") or "") if covered else "",
        "last_date": (covered[-1].get("date") or "") if covered else "",
    }


def high_water_done_id(queue):
    """Latest external_id such that every queue item up to it is done.

    Returns None when the first item is not done (nothing safe to
    summarise yet) or the queue is empty. This is the only id the
    checkpoint may advance to: everything up to it is processed, so
    a batch still in flight can never be skipped.
    """
    last = None
    for item in queue or []:
        if not isinstance(item, dict):
            return last
        if item.get("status") != "done":
            return last
        last = str(item.get("external_id") or "") or last
    return last


def items_after_checkpoint(queue, last_external_id):
    """Queue items after ``last_external_id`` (queue order).

    Returns None when the id is not found in the queue (stale
    checkpoint: the caller must fall back to a full read). Returns the
    whole queue when ``last_external_id`` is None (no checkpoint yet).
    """
    queue = [it for it in (queue or []) if isinstance(it, dict)]
    if last_external_id is None:
        return list(queue)
    for index, item in enumerate(queue):
        if str(item.get("external_id") or "") == str(last_external_id):
            return list(queue[index + 1:])
    return None


def checkpoint_usable(state: dict, checkpoint: dict | None) -> bool:
    """True when the checkpoint's mark is still in the current queue.

    A checkpoint whose mark vanished (queue reset/trimmed) does not
    describe the current queue; the caller must fall back to a full
    read instead of trusting its summary.
    """
    if not checkpoint:
        return False
    mark = checkpoint.get("last_external_id")
    if not mark:
        return False
    queue = state.get("queue") or []
    return any(
        isinstance(it, dict) and str(it.get("external_id") or "") == str(mark)
        for it in queue
    )


def maybe_advance(state: dict, path: str | None = None) -> bool:
    """Advance the checkpoint over newly-done items. Never raises.

    Computes the high-water done id from the current queue; if it is
    ahead of the loaded checkpoint, rebuilds the summary up to it and
    saves. Returns True when the checkpoint moved. A batch still in
    flight is never advanced past (its items are not done), so a
    failed batch is never skipped.
    """
    try:
        queue = state.get("queue") or []
        mark = high_water_done_id(queue)
        if not mark:
            return False
        current = load_checkpoint(path)
        if current and current.get("last_external_id") == mark:
            return False
        summary = summarize_queue(queue, upto_external_id=mark)
        summary["updated_at"] = datetime.now(timezone.utc).isoformat()
        return save_checkpoint(summary, path)
    except Exception:
        return False


def incremental_context(state: dict, checkpoint: dict | None,
                        chat_id: str | None = None):
    """Split the queue into checkpoint summary + increment for a chat.

    Returns ``(summary, increment)`` where ``summary`` is the
    checkpoint dict (or None when unusable/missing) and ``increment``
    is a list of small item views (external_id, sender_name, text,
    date, chat_type, status) for queue items after the checkpoint in
    the given chat (all chats when ``chat_id`` is None). When the
    checkpoint is unusable, ``summary`` is None and ``increment`` is
    the full queue (the caller falls back to a full read).
    """
    queue = [it for it in (state.get("queue") or []) if isinstance(it, dict)]
    if not checkpoint_usable(state, checkpoint):
        return None, [
            _item_view(it) for it in queue
            if chat_id is None or str(it.get("chat_id") or "") == str(chat_id)
        ]
    after = items_after_checkpoint(queue, checkpoint.get("last_external_id"))
    if after is None:  # stale mark: fall back to a full read
        return None, [
            _item_view(it) for it in queue
            if chat_id is None or str(it.get("chat_id") or "") == str(chat_id)
        ]
    return checkpoint, [
        _item_view(it) for it in after
        if chat_id is None or str(it.get("chat_id") or "") == str(chat_id)
    ]


def _item_view(item: dict) -> dict:
    return {
        "external_id": str(item.get("external_id") or ""),
        "sender_name": item.get("sender_name") or "",
        "text": _truncate(item.get("text")),
        "date": item.get("date") or "",
        "chat_type": item.get("chat_type") or "",
        "status": item.get("status") or "",
    }
