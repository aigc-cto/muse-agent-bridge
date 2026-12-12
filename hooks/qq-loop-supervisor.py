#!/usr/bin/env python3
"""Loop self-heal supervisor (2026-12-11 team standard).

Root cause shared by xiaocongming's 05:08-05:21 stall and
xiaolingguang's VM-replacement loop death (~18min gap): nothing
outside the agent wake path noticed or restarted a dead/hung
resident loop. Recovery waited on a hook waking the agent.

Standard: this supervisor is a tiny independent resident
process. Every 5s it checks the loop heartbeat
(~/.local/state/qq-responder/loop-heartbeat.json, written by
the loop's own heartbeat thread). Heartbeat >30s stale or loop
pid dead -> kill any hung remainder and respawn the loop
directly. No agent wake, no group message, seconds-scale heal.

Startup hook: `qq-loop-supervisor.py --ensure` is idempotent
(flock single instance) and safe to call from the poll hook,
cron, or shell startup; after a VM replacement the first poll
tick re-ensures the supervisor, which re-ensures the loop.
"""
import fcntl
import json
import os
import signal
import subprocess
import sys
import time

STATE_DIR = os.environ.get(
    "QQ_RESPONDER_STATE_DIR",
    os.path.expanduser("~/.local/state/qq-responder"))
HEARTBEAT_FILE = os.path.join(STATE_DIR, "loop-heartbeat.json")
PIDFILE = os.path.join(STATE_DIR, "loop.pid")
SUP_LOCK = os.path.join(STATE_DIR, "supervisor.lock")
SUP_PIDFILE = os.path.join(STATE_DIR, "supervisor.pid")
LOG = os.path.join(STATE_DIR, "supervisor.log")
LOOP = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                    "qq-responder-loop.py")
CHECK_INTERVAL = float(os.environ.get("QQ_SUPERVISOR_INTERVAL", "5"))
STALE_AFTER = float(os.environ.get("QQ_SUPERVISOR_STALE_AFTER", "30"))


def log(msg):
    try:
        os.makedirs(STATE_DIR, exist_ok=True)
        with open(LOG, "a", encoding="utf-8") as fh:
            fh.write("%s %s\n" % (
                time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
                msg))
    except OSError:
        pass


def heartbeat_age(now=None):
    """Seconds since the loop heartbeat, or None if unreadable."""
    try:
        with open(HEARTBEAT_FILE, encoding="utf-8") as fh:
            ts = float(json.load(fh)["ts"])
    except Exception:
        return None
    return (now or time.time()) - ts


def loop_pid():
    try:
        with open(PIDFILE, encoding="utf-8") as fh:
            return int(fh.read().strip())
    except Exception:
        return None


def pid_is_loop(pid):
    if not pid:
        return False
    try:
        with open("/proc/%d/cmdline" % pid, "rb") as fh:
            return b"qq-responder-loop" in fh.read()
    except OSError:
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False


def needs_restart(now=None):
    """(restart?, reason). Pure decision, unit-tested."""
    age = heartbeat_age(now)
    pid = loop_pid()
    alive = pid_is_loop(pid)
    if age is None:
        return (not alive, "no heartbeat, loop %s"
                % ("alive" if alive else "dead"))
    if age > STALE_AFTER:
        return (True, "heartbeat stale %.0fs (>%.0fs), pid=%s alive=%s"
                % (age, STALE_AFTER, pid, alive))
    if not alive:
        return (True, "loop pid %s dead, heartbeat age %.0fs"
                % (pid, age))
    return (False, "healthy age=%.0fs pid=%s" % (age, pid))


def spawn_loop():
    os.makedirs(os.path.join(STATE_DIR, "inbox"), exist_ok=True)
    env = dict(os.environ, QQ_BRIDGE_TERMINAL_MODE="cloud")
    with open(os.path.join(STATE_DIR, "loop.out"), "ab") as out:
        proc = subprocess.Popen(
            [sys.executable, LOOP], stdout=out, stderr=out,
            stdin=subprocess.DEVNULL, start_new_session=True, env=env)
    log("spawned loop pid=%d" % proc.pid)
    return proc.pid


def restart_loop(reason):
    pid = loop_pid()
    if pid and pid_is_loop(pid):
        log("restarting loop pid=%d: %s" % (pid, reason))
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass
        for _ in range(30):
            if not pid_is_loop(pid):
                break
            time.sleep(0.1)
        if pid_is_loop(pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
    else:
        log("starting loop: %s" % reason)
    spawn_loop()


def ensure():
    """Startup hook: start the supervisor daemon if not running."""
    os.makedirs(STATE_DIR, exist_ok=True)
    fh = open(SUP_LOCK, "a+")
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fh.close()
        return 0  # supervisor already resident
    fcntl.flock(fh, fcntl.LOCK_UN)
    fh.close()
    with open(os.path.join(STATE_DIR, "supervisor.out"), "ab") as out:
        subprocess.Popen(
            [sys.executable, os.path.abspath(__file__)],
            stdout=out, stderr=out, stdin=subprocess.DEVNULL,
            start_new_session=True, env=dict(os.environ))
    log("supervisor ensured via --ensure")
    return 0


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
    if "--ensure" in sys.argv[1:]:
        return ensure()
    os.makedirs(STATE_DIR, exist_ok=True)
    lock_fh = open(SUP_LOCK, "w")
    try:
        fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return 0  # another supervisor resident
    with open(SUP_PIDFILE, "w") as fh:
        fh.write(str(os.getpid()))
    log("supervisor started pid=%d check=%.0fs stale=%.0fs"
        % (os.getpid(), CHECK_INTERVAL, STALE_AFTER))
    grace_until = 0.0
    while True:
        try:
            restart, reason = needs_restart()
            if restart and time.time() >= grace_until:
                restart_loop(reason)
                # Loop writes heartbeat at startup; give it one
                # stale window before judging again.
                grace_until = time.time() + STALE_AFTER + CHECK_INTERVAL
        except Exception as exc:  # supervisor must never die
            log("check error %r" % (exc,))
        time.sleep(CHECK_INTERVAL)


if __name__ == "__main__":
    raise SystemExit(main())
