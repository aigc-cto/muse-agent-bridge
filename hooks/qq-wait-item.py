"""Wait for a new platform=qq status=claimed item in bridge state.

Polls state.json every 1s (tight, in-process). Prints one JSON line for
the first NEW claimed QQ item and exits 0. Prints TIMEOUT and exits 0
if nothing new within MAX_WAIT seconds. Seen external_ids persist in
~/.local/state/qq-responder/seen.json so a restart does not re-emit
old items. Persistent location: this script lives in ~/hooks/scripts
(not /tmp) so a VM restart does not wipe it.
"""
import json
import os
import sys
import time

STATE = os.path.expanduser(
    "~/workspace/muse-agent-bridge/bridge_core/state.json")
SEEN_FILE = os.path.expanduser("~/.local/state/qq-responder/seen.json")
POLL = 0.2
MAX_WAIT = float(os.environ.get("QQ_WAIT_MAX", "300"))

sys.path.insert(0, os.path.expanduser("~/workspace/muse-agent-bridge"))
try:
    from bridge_core import checkpoint as checkpoint_mod
except Exception:  # checkpoint module unavailable: fall back to plain reads
    checkpoint_mod = None
try:
    from bridge_core import qq as qq_adapter
    from bridge_core.store import JsonStateStore
except Exception:  # adapter/store unavailable: skip context-no-reply close
    qq_adapter = None
    JsonStateStore = None


def load_seen():
    try:
        with open(SEEN_FILE, encoding="utf-8") as f:
            return set(json.load(f))
    except Exception:
        return set()


def save_seen(seen):
    try:
        os.makedirs(os.path.dirname(SEEN_FILE), exist_ok=True)
        with open(SEEN_FILE, "w", encoding="utf-8") as f:
            json.dump(sorted(seen), f)
    except OSError:
        pass


def load_state():
    with open(STATE, encoding="utf-8") as f:
        return json.load(f)


def _cloud_client():
    import importlib.util
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                        "qq-cloud-client.py")
    spec = importlib.util.spec_from_file_location("qq_cloud_client", path)
    client = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(client)
    return client


def _cloud_main():
    """Cloud terminal mode (default; QQ_BRIDGE_TERMINAL_MODE=local
    opts out): poll the cloud API /v1/claim and the bot-message
    mesh. Set QQ_BRIDGE_CLOUD_URL=https://... for direct HTTPS
    (no SSH tunnel); unset keeps the legacy SSH-tunnel transport.
    Latency shape: claim runs on the main thread so the
    cloud client's keep-alive connection is actually reused (the
    old per-loop ThreadPool created a fresh thread + connection
    every 0.2s); heartbeat touches at most every 5s instead of
    writing a file every poll.

    Mesh (2026-12-11 ack-starvation fix): mesh is fetched every
    cycle on the same keep-alive connection (no new connection),
    merged into the claimed batch instead of only when the queue
    is empty — the old shape starved mesh behind any queue batch
    and left acking to the agent, so 6 members never acked. The
    resident loop dedupes by message id, writes mesh into the
    inbox batch that wakes the agent, then auto-acks."""
    client = _cloud_client()
    deadline = time.time() + MAX_WAIT
    batch_size = int(os.environ.get("QQ_BRIDGE_BATCH_SIZE", "3"))
    wait_seconds = float(os.environ.get(
        "QQ_BRIDGE_CLAIM_WAIT_SECONDS", "25"))
    wait_seconds = max(0.0, min(wait_seconds, 25.0))
    # Push first (优化三件套, 2026-12-11): immediate claim for any
    # backlog, then hold one SSE connection; the server pushes a
    # wake event the instant pending/mesh lands and we claim at
    # once. Repeated SSE failures fall back to long-poll claim
    # (25s hold) with idle backoff — never busy-loop, never churn
    # connections (one connection per 25s idle cycle either way).
    push = os.environ.get("QQ_BRIDGE_PUSH", "1") != "0"
    backoff = 0.0
    sse_failures = 0
    stop_heartbeat = _start_heartbeat_thread()

    def claim_and_mesh(hold):
        payload = client.call(
            "POST", "/v1/claim",
            {"bot": client.BOT, "batch_size": batch_size,
             "wait_seconds": hold},
            timeout=hold + 15)
        try:
            mesh = client.call(
                "POST", "/v1/bot-message/fetch",
                {"to_bot": client.BOT, "limit": 20})
        except Exception:
            mesh = {}
        messages = mesh.get("messages") or []
        if payload.get("count") or messages:
            payload["terminal_mode"] = "cloud"
            payload["bot_messages"] = messages
            print(json.dumps(payload, ensure_ascii=False),
                  flush=True)
            return True
        return False

    try:
        while time.time() < deadline:
            remaining = deadline - time.time()
            try:
                if claim_and_mesh(0.0):
                    return 0
            except Exception:
                backoff = min(10.0, backoff * 2 or 1.0)
                time.sleep(min(backoff, max(0.0, remaining)))
                continue
            backoff = 0.0
            if push and sse_failures < 3:
                try:
                    woke = False
                    for _event in client.stream_events(
                            max_seconds=min(25.0, remaining)):
                        woke = True
                        break
                    sse_failures = 0
                    if woke:
                        continue  # claim immediately at loop top
                    continue  # clean 25s cycle end: reconnect
                except Exception:
                    sse_failures += 1
                    backoff = min(10.0, backoff * 2 or 1.0)
                    time.sleep(min(
                        backoff,
                        max(0.0, deadline - time.time())))
                    continue
            # Long-poll fallback (old server / SSE down).
            hold = min(wait_seconds,
                       max(0.0, deadline - time.time()))
            started = time.time()
            try:
                if claim_and_mesh(hold):
                    return 0
            except Exception:
                backoff = min(10.0, backoff * 2 or 1.0)
                time.sleep(min(
                    backoff, max(0.0, deadline - time.time())))
                continue
            if time.time() - started < 1.0:
                backoff = min(10.0, backoff * 2 or 1.0)
                time.sleep(min(
                    backoff, max(0.0, deadline - time.time())))
            else:
                backoff = 0.0
    finally:
        stop_heartbeat.set()
    print("TIMEOUT", flush=True)
    return 0


def _start_heartbeat_thread():
    """Touch the intake heartbeat every 5s while a long-poll
    claim is held (the main thread is blocked in the request;
    the watchdog calls >20s stale a dead responder)."""
    import threading
    stop = threading.Event()
    if qq_adapter is None:
        return stop

    def beat():
        while not stop.wait(5):
            try:
                qq_adapter.touch_heartbeat("intake")
            except Exception:
                pass

    try:
        qq_adapter.touch_heartbeat("intake")
    except Exception:
        pass
    threading.Thread(target=beat, daemon=True).start()
    return stop


def main():
    # Cut over to cloud bridge 2026-12-11: cloud is the default.
    # Local mode only when explicitly QQ_BRIDGE_TERMINAL_MODE=local.
    # (Missing env var previously fell back to local and stalled
    # cloud pending items unclaimed.)
    if os.environ.get("QQ_BRIDGE_TERMINAL_MODE", "cloud") != "local":
        return _cloud_main()
    seen = load_seen()
    deadline = time.time() + MAX_WAIT
    while time.time() < deadline:
        try:
            state = load_state()
        except Exception:
            time.sleep(POLL)
            continue
        for item in state.get("queue", []) or []:
            if not isinstance(item, dict):
                continue
            if item.get("platform") != "qq":
                continue
            if item.get("status") != "claimed":
                continue
            eid = str(item.get("external_id") or "")
            if not eid or eid in seen:
                continue
            # Wake determination (v1.0.6 @/name, v1.0.8 + context):
            # only an addressed item wakes — @, name-with-context-
            # pointing-at-the-bot, or context-directed (no @, no
            # name, but the recent thread shows the message is aimed
            # at the bot). Context-only items are closed at ingest as
            # done and never claim; this is a defensive second gate.
            # An item queued before v1.0.6 carries no `mentioned`
            # field — it was claimed under the old rules, so it was
            # addressed.
            mentioned = item.get("mentioned")
            if isinstance(mentioned, dict) \
                    and not mentioned.get("addressed"):
                seen.add(eid)
                save_seen(seen)
                continue
            # Step 2 of the three-step rule (v1.0.8): a claimed
            # context-addressed item that needs no reply is closed
            # here (done, reason context-no-reply) and never woken.
            # The close goes through a transaction so it persists;
            # a failure to close falls through to emitting (never
            # lose a wake over a close error).
            if qq_adapter is not None and JsonStateStore is not None \
                    and isinstance(mentioned, dict) \
                    and mentioned.get("context") \
                    and not mentioned.get("at") \
                    and not mentioned.get("name"):
                closed = False
                try:
                    store = JsonStateStore(STATE)
                    with store.transaction() as _state:
                        qq_adapter._ensure_adapter_state(_state)
                        fresh = [
                            it for it in _state.get("queue", [])
                            if isinstance(it, dict)
                            and str(it.get("external_id") or "") == eid
                        ]
                        if fresh and not qq_adapter.filter_context_no_reply(
                                _state, fresh):
                            closed = True
                except Exception:
                    closed = False
                if closed:
                    seen.add(eid)
                    save_seen(seen)
                    continue
            seen.add(eid)
            save_seen(seen)
            rec = {
                "external_id": eid,
                "claim_token": item.get("claim_token"),
                "text": item.get("text"),
                "sender_name": item.get("sender_name"),
                "chat_id": item.get("chat_id"),
                "chat_type": item.get("chat_type"),
                "date": item.get("date"),
                "item_class": item.get("item_class"),
                # Addressing verdict (v1.0.6 @/name, v1.0.8 + context):
                # {"at", "name", "context", "addressed"} — how this
                # item called the bot. Missing on items queued before
                # v1.0.6.
                "mentioned": mentioned,
                # Inbound images (v1.0.5): metadata + local path per
                # image, so the responder knows a picture arrived and
                # where the file is. Empty for text-only items.
                "images": item.get("images") or [],
            }
            # Context checkpoint (v1.0.4): attach the summary of
            # everything processed before the checkpoint plus the
            # increment (items after the checkpoint in this chat, so
            # the responder reads summary + increment instead of
            # re-reading the full state.json on every wake). A
            # missing/corrupt checkpoint yields None + full increment
            # (fallback to a full read); advancing only ever covers
            # done items, so a failed batch is never skipped.
            rec["context_summary"] = None
            rec["context_increment"] = []
            if checkpoint_mod is not None:
                try:
                    checkpoint_mod.maybe_advance(state)
                    cp = checkpoint_mod.load_checkpoint()
                    # v1.0.8: bounded increment (cap + roll into the
                    # summary, short display ids) with this item
                    # excluded by full id (the increment views carry
                    # short ids, so the comparison happens inside).
                    summary, inc = checkpoint_mod.bounded_incremental_context(
                        state, cp, item.get("chat_id"), exclude={eid})
                    rec["context_summary"] = summary
                    rec["context_increment"] = inc
                except Exception:
                    rec["context_summary"] = None
                    rec["context_increment"] = []
            # Wake heartbeat (v1.0.8 watchdog): the reply path is alive.
            if qq_adapter is not None:
                try:
                    qq_adapter.touch_heartbeat("wake", eid)
                except Exception:
                    pass
            print(json.dumps(rec, ensure_ascii=False), flush=True)
            return 0
        time.sleep(POLL)
    print("TIMEOUT", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
