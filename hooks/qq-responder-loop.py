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
"""
import fcntl
import json
import os
import subprocess
import sys
import time

STATE_DIR = os.path.expanduser("~/.local/state/qq-responder")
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


def log(msg):
    try:
        with open(LOG, "a", encoding="utf-8") as fh:
            fh.write("%s %s\n" % (
                time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
                msg))
    except OSError:
        pass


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
    env.setdefault("QQ_WAIT_MAX", "3600")
    proc = subprocess.run(
        [sys.executable, WAIT_ITEM],
        capture_output=True, text=True, env=env)
    return (proc.stdout or "").strip()


def renew_lease(batch):
    """Roll the claimed batch lease; token via stdin, never argv.

    Mesh-only batches carry no claim token and need no renewal.
    Failure is logged, never fatal: the next interval retries,
    and the 120s lease tolerates several missed renewals.
    """
    token = batch.get("claim_token")
    ids = [str(it.get("external_id") or "")
           for it in batch.get("items") or []]
    ids = [i for i in ids if i]
    if not token or not ids:
        return
    env = dict(os.environ)
    env.setdefault("QQ_BRIDGE_TERMINAL_MODE", "cloud")
    try:
        proc = subprocess.run(
            [sys.executable, CLOUD_CLIENT, "renew"],
            input=json.dumps({"external_ids": ids,
                              "claim_token": token}),
            capture_output=True, text=True, env=env, timeout=20)
        result = json.loads((proc.stdout or "").strip() or "{}")
        if not result.get("ok"):
            log("lease renew not ok: %s" % (result,))
    except Exception as exc:
        log("lease renew error %r" % (exc,))


def main():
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
    while True:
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
        name = "batch-%d-%d.json" % (int(time.time() * 1000),
                                     os.getpid())
        path = os.path.join(INBOX, name)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(out)
        os.replace(tmp, path)
        count = batch.get("count") or len(batch.get("bot_messages")
                                           or [])
        log("claimed batch %s count=%s; waiting ack" % (name, count))
        deadline = time.time() + ACK_TIMEOUT
        last_renew = 0.0
        while os.path.exists(path) and time.time() < deadline:
            touch_heartbeat()
            if time.time() - last_renew >= RENEW_INTERVAL:
                renew_lease(batch)
                last_renew = time.time()
            time.sleep(1)
        if os.path.exists(path):
            log("ack timeout for %s; re-arming anyway" % name)
        else:
            log("batch %s acked; re-arming" % name)


if __name__ == "__main__":
    raise SystemExit(main())
