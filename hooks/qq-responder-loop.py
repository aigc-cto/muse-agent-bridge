#!/usr/bin/env python3
"""Resident responder loop for the cloud QQ bridge terminal.

Root cause of slow replies (measured 2026-12-11): qq-wait-item.py
claims one batch, prints it and exits. The next round only started
when the poll hook noticed a stale heartbeat (>20s) plus its 60s
cooldown and woke the agent, so enqueue->claim median wait was
143s (xiaopingan) / 347s (xiaocongming) while claim->reply itself
was ~28s.

This supervisor is the sole claimer and never exits between
batches:

  loop:
    run qq-wait-item.py (cloud mode) -> one claimed batch
    write batch atomically to ~/.local/state/qq-responder/inbox/
    wait for the agent to ack (delete the inbox file), touching
      the heartbeat every 5s so the watchdog stays quiet
    immediately re-arm qq-wait-item for the next batch

The poll hook (qq-bridge-poll.py) wakes the agent as soon as an
inbox batch appears and respawns this loop if it ever dies.
An flock on loop.lock guarantees a single claimer: a second copy
exits immediately instead of splitting claims.

Lease renewal (2026-12-11 ack-churn fix): agent wake + reasoning
routinely exceeds the 120s claim lease, and the old 100s ack
timeout re-armed the loop while the turn was still processing —
the batch was recycled, re-claimed with a rotated token, and the
in-flight reply-cycle failed stale, repeatedly. Now, while
waiting for ack, the loop renews the batch lease via
POST /v1/renew every QQ_RESPONDER_RENEW_INTERVAL seconds
(default 30) and touches the heartbeat; the claim token never
rotates, so fence discipline is unchanged. Ack timeout defaults
to 900s: only a truly dead turn hits it, the loop then re-arms
and the lease lapses 120s after the last renewal for recycle.

Self-heal standard (2026-12-11, xiaocongming stall + xiaolingguang
VM-replacement death, same root): the waiter subprocess gets a
hard timeout (default 120s) so a half-open connection can never
hang the loop forever; waiter exit code and stderr tail are
logged instead of discarded; the heartbeat runs on its own
thread every 5s (loop-heartbeat.json with pid + last progress),
independent of the main thread blocking in waiter/ack waits.
qq-loop-supervisor.py checks that heartbeat every 5s and
restarts the loop when it is >30s stale, without waiting for an
agent wake; the poll-hook startup guard ensures the supervisor.

Parallel lanes + wake dedupe (优化三件套, 2026-12-11): the loop
no longer waits for one batch's ack before claiming the next —
up to QQ_RESPONDER_MAX_INFLIGHT (default 3) batches sit in the
inbox at once, each lease renewed by its own thread, so an owner
DM is claimed and woken immediately even while a group batch is
being processed (measured before: pending 6 / claimed 0 / oldest
1392s behind 3 unacked batches). Inbox filenames carry the
priority tier (p0 owner DM, p1 @/name, p2 keyword/context,
p3 mesh-only) and the poll hook wakes highest tier first. A
re-claimed batch whose key already sits unacked in the inbox is
dropped without a second wake.

Mesh auto-ack (2026-12-11): bot-to-bot mesh messages ride the
same long-poll cycle (qq-wait-item merges them into the batch,
same keep-alive connection). This loop dedupes them by message
id (mesh-seen.json), writes new ones into the inbox batch that
wakes the agent, and only then auto-acks server-side — ack
means "durably in the inbox", never agent-handled, and never
depends on the agent remembering to ack. A batch whose mesh is
all already-seen (ack lost last cycle) is acked and dropped
without waking the agent again.
"""
import fcntl
import signal
import json
import os
import subprocess
import sys
import threading
import time

STATE_DIR = os.environ.get(
    "QQ_RESPONDER_STATE_DIR",
    os.path.expanduser("~/.local/state/qq-responder"))
INBOX = os.path.join(STATE_DIR, "inbox")
LOCK = os.path.join(STATE_DIR, "loop.lock")
PIDFILE = os.path.join(STATE_DIR, "loop.pid")
LOG = os.path.join(STATE_DIR, "loop.log")
WAIT_ITEM = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                         "qq-wait-item.py")
ACK_TIMEOUT = float(os.environ.get("QQ_RESPONDER_ACK_TIMEOUT", "900"))
RENEW_INTERVAL = float(
    os.environ.get("QQ_RESPONDER_RENEW_INTERVAL", "30"))
CLOUD_CLIENT = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            "qq-cloud-client.py")
MESH_SEEN = os.path.join(STATE_DIR, "mesh-seen.json")
BOT = os.environ.get("QQ_CLOUD_BOT", "xiaopingan")
WAITER_TIMEOUT = float(os.environ.get("QQ_RESPONDER_WAITER_TIMEOUT", "120"))
HEARTBEAT_FILE = os.path.join(STATE_DIR, "loop-heartbeat.json")
MAX_INFLIGHT = max(1, int(os.environ.get(
    "QQ_RESPONDER_MAX_INFLIGHT", "3")))
_PROGRESS = {"state": "starting", "last_progress_at": time.time()}


def log(msg):
    try:
        with open(LOG, "a", encoding="utf-8") as fh:
            fh.write("%s %s\n" % (
                time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
                msg))
    except OSError:
        pass


def mark_progress(state):
    _PROGRESS["state"] = state
    _PROGRESS["last_progress_at"] = time.time()


def write_loop_heartbeat():
    try:
        os.makedirs(STATE_DIR, exist_ok=True)
        tmp = HEARTBEAT_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"pid": os.getpid(), "ts": time.time(),
                       "state": _PROGRESS["state"],
                       "last_progress_at": _PROGRESS["last_progress_at"]},
                      fh)
        os.replace(tmp, HEARTBEAT_FILE)
    except OSError:
        pass


def _heartbeat_thread():
    # Independent thread: beats even while the main thread is
    # blocked in the waiter subprocess or an ack wait, so a stale
    # heartbeat means the process itself is dead/hung, and the
    # supervisor (not an agent wake) restarts it.
    while True:
        write_loop_heartbeat()
        touch_heartbeat()
        time.sleep(5)


def touch_heartbeat():
    try:
        sys.path.insert(0, os.path.expanduser(
            "~/workspace/muse-agent-bridge"))
        from bridge_core import qq as qq_adapter
        qq_adapter.touch_heartbeat("intake")
    except Exception:
        pass


def run_waiter():
    env = dict(os.environ)
    env.setdefault("QQ_BRIDGE_TERMINAL_MODE", "cloud")
    # Waiter self-limits just under the hard timeout; the hard
    # timeout is the kill switch for a waiter hung on a half-open
    # connection (xiaocongming 05:08-05:21 stall: no timeout, no
    # log, no heartbeat, never re-armed).
    env.setdefault("QQ_WAIT_MAX", "30")
    mark_progress("waiting")
    try:
        proc = subprocess.run(
            [sys.executable, WAIT_ITEM],
            capture_output=True, text=True, env=env,
            timeout=WAITER_TIMEOUT)
    except subprocess.TimeoutExpired as exc:
        tail = (exc.stderr or b"")
        if isinstance(tail, bytes):
            tail = tail.decode("utf-8", "replace")
        log("waiter hard timeout %.0fs killed; stderr tail: %s"
            % (WAITER_TIMEOUT, tail.strip()[-500:]))
        mark_progress("waiter-timeout")
        return ""
    if proc.returncode != 0 or (proc.stderr or "").strip():
        log("waiter exit rc=%s stderr tail: %s"
            % (proc.returncode, (proc.stderr or "").strip()[-500:]))
    mark_progress("waiter-returned")
    return (proc.stdout or "").strip()


def renew_lease(batch):
    """Roll the claimed batch lease; token via stdin, never argv.

    Returns True while the batch is still ours, False when the
    server renewed 0 items (batch done/quarantined/recycled — the
    turn finished without acking, or the lease was lost), None on
    transport error (retry next interval; 120s lease tolerates
    several misses). Mesh-only batches carry no claim token.

    Root cause (2026-12-11): processed batches whose inbox file
    was never deleted held this loop for the full 900s ack
    timeout, renewing the lease the whole time, so pending behind
    the lane waited ~15min per batch (oldest 5553s) and claim
    returned mesh only. Renew-0 is the server-side proof the
    batch is terminal: auto-ack and re-arm immediately.
    """
    token = batch.get("claim_token")
    ids = [str(it.get("external_id") or it.get("update_id") or "")
           for it in batch.get("items") or []]
    ids = [i for i in ids if i]
    if not token or not ids:
        return None
    env = dict(os.environ)
    env.setdefault("QQ_BRIDGE_TERMINAL_MODE", "cloud")
    try:
        proc = subprocess.run(
            [sys.executable, CLOUD_CLIENT, "renew"],
            input=json.dumps({"external_ids": ids,
                              "claim_token": token}),
            capture_output=True, text=True, env=env, timeout=10)
        result = json.loads((proc.stdout or "").strip() or "{}")
        if not result.get("ok"):
            log("lease renew not ok: %s" % (result,))
            return False
        return True
    except Exception as exc:
        log("lease renew error %r" % (exc,))
        return None


def load_mesh_seen():
    try:
        with open(MESH_SEEN, encoding="utf-8") as fh:
            return set(int(i) for i in json.load(fh))
    except Exception:
        return set()


def save_mesh_seen(seen):
    try:
        os.makedirs(STATE_DIR, exist_ok=True)
        tmp = MESH_SEEN + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(sorted(seen)[-2000:], fh)
        os.replace(tmp, MESH_SEEN)
    except OSError:
        pass


def ack_mesh(ids):
    """Auto-ack mesh ids already durably written to the inbox
    (or already seen). Failure is logged, never fatal: the ids
    stay unread server-side, are re-fetched next cycle, deduped
    by id here, and acked then."""
    ids = [int(i) for i in ids if i is not None]
    if not ids:
        return
    env = dict(os.environ)
    env.setdefault("QQ_BRIDGE_TERMINAL_MODE", "cloud")
    try:
        proc = subprocess.run(
            [sys.executable, CLOUD_CLIENT, "mesh-ack", BOT]
            + [str(i) for i in ids],
            capture_output=True, text=True, env=env, timeout=20)
        result = json.loads((proc.stdout or "").strip() or "{}")
        if result.get("ok"):
            log("mesh auto-acked ids=%s" % (ids,))
        else:
            log("mesh ack not ok ids=%s: %s" % (ids, result))
    except Exception as exc:
        log("mesh ack error ids=%s %r" % (ids, exc))


def batch_key(batch):
    ids = sorted(str(it.get("external_id") or it.get("update_id") or "")
                 for it in batch.get("items") or [])
    mesh = sorted(str(m.get("id")) for m in
                  batch.get("bot_messages") or []
                  if isinstance(m, dict))
    return ",".join(ids) + "|" + ",".join(mesh)


def batch_tier(batch):
    items = batch.get("items") or []
    if not items:
        return 3  # mesh-only rides last
    tier = 3
    for it in items:
        if it.get("chat_type") == "private":
            return 0
        mentioned = it.get("mentioned")
        if isinstance(mentioned, dict) and (
                mentioned.get("at") or mentioned.get("name")):
            tier = min(tier, 1)
        elif isinstance(mentioned, dict) and (
                mentioned.get("keyword")
                or mentioned.get("context")):
            tier = min(tier, 2)
        else:
            tier = min(tier, 2)
    return tier


def inbox_keys():
    keys = set()
    try:
        names = os.listdir(INBOX)
    except OSError:
        return keys
    for fn in names:
        if fn.startswith("batch-") and fn.endswith(".json"):
            try:
                with open(os.path.join(INBOX, fn),
                          encoding="utf-8") as fh:
                    keys.add(batch_key(json.load(fh)))
            except Exception:
                pass
    return keys


def _renew_thread(path, batch, deadline):
    """Renew one inflight batch lease until ack/deadline; renew-0
    (server terminal) auto-acks by deleting the inbox file."""
    while os.path.exists(path) and time.time() < deadline:
        # Renew fast-retry (2026-12-11): transient stalls killed
        # the 20s renew subprocess and 30s retry spacing let the
        # 120s lease lapse -> recycle -> duplicate re-claim.
        # Errors retry in 5s; success keeps the 30s cadence.
        result = renew_lease(batch)
        if result is False:
            try:
                os.unlink(path)
            except OSError:
                pass
            log("batch %s auto-acked (renew 0)"
                % os.path.basename(path))
            return
        time.sleep(RENEW_INTERVAL if result else 5.0)


def _install_signal_logging():
    """signal logging: record who kills us (loop died ~every
    6min with no log line, 2026-12-12)."""
    def _handler(signum, frame):
        log("received signal %d; exiting" % signum)
        raise SystemExit(128 + signum)
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        try:
            signal.signal(sig, _handler)
        except (OSError, ValueError):
            pass


def main():
    _install_signal_logging()
    os.makedirs(INBOX, exist_ok=True)
    lock_fh = open(LOCK, "w")
    try:
        fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log("another loop holds the lock; exiting (no double claim)")
        return 0
    with open(PIDFILE, "w") as fh:
        fh.write(str(os.getpid()))
    log("loop started pid=%d" % os.getpid())
    write_loop_heartbeat()
    threading.Thread(target=_heartbeat_thread, daemon=True).start()
    # Prune stale unacked batch files from previous runs (they are
    # records of batches long recycled/quarantined server-side;
    # keeping them only confuses ack accounting).
    try:
        cutoff = time.time() - max(ACK_TIMEOUT, 3600.0)
        for fn in os.listdir(INBOX):
            fp = os.path.join(INBOX, fn)
            if fn.startswith("batch-") and os.path.getmtime(fp) < cutoff:
                os.unlink(fp)
    except OSError:
        pass
    inflight = {}  # path -> deadline
    while True:
        # Prune acked / deadline-expired inflight slots. Expired
        # files stay in the inbox (poll re-wakes); only the claim
        # slot frees, and the lease lapses for server recycle.
        for path, dl in list(inflight.items()):
            if not os.path.exists(path):
                log("batch %s acked" % os.path.basename(path))
                del inflight[path]
            elif time.time() >= dl:
                log("ack timeout for %s; freeing slot"
                    % os.path.basename(path))
                del inflight[path]
        if len(inflight) >= MAX_INFLIGHT:
            touch_heartbeat()
            time.sleep(1)
            continue
        try:
            out = run_waiter()
        except Exception as exc:  # waiter crash: re-arm, never die
            log("waiter error %r; re-arming" % (exc,))
            touch_heartbeat()
            time.sleep(2)
            continue
        if not out or out == "TIMEOUT":
            touch_heartbeat()
            continue
        try:
            batch = json.loads(out)
        except ValueError:
            log("waiter emitted non-JSON; re-arming")
            continue
        mesh = batch.get("bot_messages") or []
        mesh_ids = [m.get("id") for m in mesh
                    if isinstance(m, dict) and m.get("id") is not None]
        seen = load_mesh_seen()
        new_mesh = [m for m in mesh
                    if isinstance(m, dict)
                    and int(m.get("id") or 0) not in seen]
        if mesh_ids and not batch.get("count") and not new_mesh:
            ack_mesh(mesh_ids)
            touch_heartbeat()
            continue
        if len(new_mesh) != len(mesh):
            batch["bot_messages"] = new_mesh
            out = json.dumps(batch, ensure_ascii=False)
        # Wake dedupe: same batch key already unacked in inbox ->
        # drop, no second inbox file, no second wake.
        if batch_key(batch) in inbox_keys():
            log("duplicate batch dropped (already in inbox): %s"
                % batch_key(batch)[:80])
            if mesh_ids:
                ack_mesh(mesh_ids)
            continue
        tier = batch_tier(batch)
        batch["priority_tier"] = tier
        out = json.dumps(batch, ensure_ascii=False)
        name = "batch-p%d-%d-%d.json" % (
            tier, int(time.time() * 1000), os.getpid())
        path = os.path.join(INBOX, name)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(out)
        os.replace(tmp, path)
        if mesh_ids:
            seen.update(int(i) for i in mesh_ids)
            save_mesh_seen(seen)
            ack_mesh(mesh_ids)
        count = batch.get("count") or len(batch.get("bot_messages")
                                           or [])
        ack_timeout = ACK_TIMEOUT if batch.get("claim_token") else min(
            ACK_TIMEOUT, 120.0)
        deadline = time.time() + ack_timeout
        inflight[path] = deadline
        if batch.get("claim_token"):
            threading.Thread(
                target=_renew_thread, args=(path, batch, deadline),
                daemon=True).start()
        log("claimed batch %s count=%s tier=%d inflight=%d"
            % (name, count, tier, len(inflight)))


if __name__ == "__main__":
    raise SystemExit(main())
