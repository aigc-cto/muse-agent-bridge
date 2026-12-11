#!/usr/bin/env python3
"""QQ bridge disaster failover (防灾, 涛爸 2026-12-11).

Cloud bridge is primary; the local bridge is kept mechanism-synced
(same bridge_core addressing/keyword/label/quote code) so a cloud
outage (unpaid server, host failure) can cut back to local without
losing comms. One bot AppID must NEVER be logged in twice: every
switch stops the other side first and verifies before starting.

Commands:
  status                 current mode + cloud health + local daemon
  probe                  one cloud health probe; N consecutive
                         failures (default 3) raise an alert
                         (mesh to QQ_FAILOVER_ALERT_BOT if reachable,
                         else alert file + stdout). NEVER switches:
                         switching needs human confirmation.
  to-local --confirm     stop cloud gateway -> stop cloud loop ->
                         start local daemon -> wait READY (timed)
  to-cloud --confirm     stop local daemon -> start cloud gateway ->
                         start cloud loop -> verify health (timed)

Env: QQ_CLOUD_BOT (slug), QQ_BRIDGE_APP_ID, QQ_BRIDGE_BOT_NAMES,
QQ_BRIDGE_CLOUD_URL, QQ_FAILOVER_CLOUD_SSH (e.g. w3@144.202.122.57;
operator only — without it pass --cloud-stopped/--cloud-started to
attest the operator did that side), QQ_FAILOVER_ALERT_BOT.
Mode is recorded in ~/.local/state/qq-bridge/mode.json; the poll
hook reads it when QQ_BRIDGE_TERMINAL_MODE is unset.
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request

HOME = os.path.expanduser("~")
REPO = os.path.join(HOME, "workspace", "muse-agent-bridge")
STATE_DIR = os.path.join(HOME, ".local", "state", "qq-bridge")
MODE_FILE = os.path.join(STATE_DIR, "mode.json")
PROBE_FILE = os.path.join(STATE_DIR, "probe.json")
LOCAL_PID = os.path.join(STATE_DIR, "local-daemon.pid")
LOCAL_LOG = os.path.join(STATE_DIR, "local-daemon.log")
LOOP_PID = os.path.join(HOME, ".local", "state", "qq-responder",
                        "loop.pid")


def _read_json(path, default):
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else default
    except (OSError, ValueError):
        return default


def _write_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False)
    os.replace(tmp, path)


def current_mode():
    return _read_json(MODE_FILE, {}).get("mode", "cloud")


def set_mode(mode):
    _write_json(MODE_FILE, {"mode": mode, "since": time.time()})


def cloud_health(timeout=8):
    url = os.environ.get("QQ_BRIDGE_CLOUD_URL",
                         "https://bridge.dreamweave.tv").rstrip("/")
    token_file = os.path.join(HOME, ".config", "qq-bridge-cloud",
                              "api-token")
    headers = {}
    try:
        with open(token_file, encoding="utf-8") as fh:
            headers["Authorization"] = "Bearer " + fh.read().strip()
    except OSError:
        pass
    req = urllib.request.Request(url + "/v1/health", headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except (OSError, TypeError):
        return False


def _read_pid(path):
    try:
        with open(path, encoding="utf-8") as fh:
            return int(fh.read().strip())
    except (OSError, ValueError):
        return None


def _stop_pid(path, name, timeout=10):
    pid = _read_pid(path)
    if not pid or not _pid_alive(pid):
        return f"{name}: not running"
    os.kill(pid, signal.SIGTERM)
    deadline = time.time() + timeout
    while time.time() < deadline and _pid_alive(pid):
        time.sleep(0.2)
    if _pid_alive(pid):
        os.kill(pid, signal.SIGKILL)
    return f"{name}: stopped pid {pid}"


def _cloud_gateway(action, slug, attested):
    """Stop/start the cloud gateway unit via SSH (operator), or
    require explicit attestation. Returns (ok, detail)."""
    ssh = os.environ.get("QQ_FAILOVER_CLOUD_SSH")
    unit = f"qq-bridge-cloud-{slug}.service"
    if not ssh:
        if attested:
            return True, f"cloud gateway {action}: operator-attested"
        return False, ("QQ_FAILOVER_CLOUD_SSH unset and no "
                       f"--cloud-{'stopped' if action=='stop' else 'started'}"
                       " attestation; refusing (double-login risk)")
    cmd = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
           "-i", os.path.expanduser("~/.ssh/id_ed25519"),
           "-o", "IdentitiesOnly=yes", ssh, f"sudo systemctl {action} {unit} && "
                f"systemctl is-active {unit} || true"]
    out = subprocess.run(cmd, capture_output=True, text=True,
                         timeout=60)
    if out.returncode != 0 and not out.stdout.strip():
        return False, (f"cloud gateway {action}: ssh failed "
                       f"{out.stderr.strip()[:160]}")
    active = "active" in out.stdout and "inactive" not in out.stdout
    ok = (not active) if action == "stop" else active
    return ok, f"cloud gateway {action}: {out.stdout.strip()}"


def _start_local_daemon():
    if _pid_alive(_read_pid(LOCAL_PID)):
        return False, "local daemon already running (double-login guard)"
    env = dict(os.environ, QQ_BRIDGE_TERMINAL_MODE="local")
    site = os.path.join(HOME, ".local", "lib", "python3.12",
                        "site-packages")
    env["PYTHONPATH"] = site + os.pathsep + env.get("PYTHONPATH", "")
    if not env.get("QQ_BRIDGE_APP_ID"):
        return False, "QQ_BRIDGE_APP_ID unset"
    os.makedirs(STATE_DIR, exist_ok=True)
    log = open(LOCAL_LOG, "ab")
    proc = subprocess.Popen(
        [sys.executable, "-m", "bridge_core.qq"], cwd=REPO, env=env,
        stdout=log, stderr=log, stdin=subprocess.DEVNULL,
        start_new_session=True)
    with open(LOCAL_PID, "w", encoding="utf-8") as fh:
        fh.write(str(proc.pid))
    deadline = time.time() + 60
    while time.time() < deadline:
        if not _pid_alive(proc.pid):
            return False, "local daemon exited before READY"
        try:
            with open(LOCAL_LOG, encoding="utf-8",
                      errors="replace") as fh:
                if "READY" in fh.read()[-8000:]:
                    return True, f"local daemon READY pid {proc.pid}"
        except OSError:
            pass
        time.sleep(0.5)
    return False, "local daemon READY timeout 60s"


def _start_cloud_loop():
    loop = os.path.join(HOME, "hooks", "scripts",
                        "qq-responder-loop.py")
    if not os.path.exists(loop):
        loop = os.path.join(REPO, "hooks", "qq-responder-loop.py")
    env = dict(os.environ, QQ_BRIDGE_TERMINAL_MODE="cloud")
    subprocess.Popen([sys.executable, loop], env=env,
                     stdout=subprocess.DEVNULL,
                     stderr=subprocess.DEVNULL,
                     stdin=subprocess.DEVNULL, start_new_session=True)
    return True, "cloud responder loop started (flock-guarded)"


def cmd_probe(args):
    state = _read_json(PROBE_FILE, {"failures": 0})
    try:
        health = cloud_health()
        state = {"failures": 0, "last_ok": time.time(),
                 "version": health.get("version")}
        _write_json(PROBE_FILE, state)
        print(json.dumps({"ok": True, **state}, ensure_ascii=False))
        return 0
    except Exception as exc:  # noqa: BLE001 - probe reports any failure
        state["failures"] = int(state.get("failures", 0)) + 1
        state["last_error"] = repr(exc)[:200]
        _write_json(PROBE_FILE, state)
        alert = state["failures"] >= args.threshold
        result = {"ok": False, "alert": alert, **state,
                  "action": ("human confirm then: qq-failover.py "
                             "to-local --confirm" if alert else
                             "watch")}
        if alert:
            _write_json(os.path.join(STATE_DIR, "alert.json"),
                        {**result, "at": time.time()})
            _mesh_alert(result)
        print(json.dumps(result, ensure_ascii=False))
        return 1


def _mesh_alert(result):
    """Best-effort mesh alert; if cloud is down this fails quietly
    and the alert file + probe stdout are the record. Never switch."""
    target = os.environ.get("QQ_FAILOVER_ALERT_BOT")
    if not target:
        return
    client = os.path.join(HOME, "hooks", "scripts",
                          "qq-cloud-client.py")
    try:
        subprocess.run(
            [sys.executable, client, "mesh-send",
             os.environ.get("QQ_CLOUD_BOT", "xiaopingan"), target],
            input=("云桥健康探测连续失败 "
                   f"{result['failures']} 次：{result.get('last_error')}"
                   "。未自动切换，等人工确认切本地。"),
            text=True, timeout=15, capture_output=True)
    except Exception:  # noqa: BLE001
        pass


def cmd_status(_args):
    try:
        health = cloud_health()
        cloud = {"ok": True, "version": health.get("version")}
    except Exception as exc:  # noqa: BLE001
        cloud = {"ok": False, "error": repr(exc)[:200]}
    print(json.dumps({
        "mode": current_mode(), "cloud": cloud,
        "local_daemon_pid": _read_pid(LOCAL_PID),
        "local_daemon_alive": _pid_alive(_read_pid(LOCAL_PID)),
        "probe": _read_json(PROBE_FILE, {}),
    }, ensure_ascii=False))
    return 0


def cmd_to_local(args):
    if not args.confirm:
        print("refusing: switching needs human confirmation "
              "(--confirm)", file=sys.stderr)
        return 2
    slug = os.environ.get("QQ_CLOUD_BOT", "xiaopingan")
    started = time.time()
    steps = []
    ok, detail = _cloud_gateway("stop", slug, args.cloud_stopped)
    steps.append(detail)
    if not ok:
        print(json.dumps({"ok": False, "steps": steps},
                         ensure_ascii=False))
        return 1
    steps.append(_stop_pid(LOOP_PID, "cloud loop"))
    ok, detail = _start_local_daemon()
    steps.append(detail)
    if ok:
        set_mode("local")
    print(json.dumps({"ok": ok, "mode": current_mode(),
                      "seconds": round(time.time() - started, 1),
                      "steps": steps}, ensure_ascii=False))
    return 0 if ok else 1


def cmd_to_cloud(args):
    if not args.confirm:
        print("refusing: switching needs human confirmation "
              "(--confirm)", file=sys.stderr)
        return 2
    slug = os.environ.get("QQ_CLOUD_BOT", "xiaopingan")
    started = time.time()
    steps = [_stop_pid(LOCAL_PID, "local daemon")]
    ok, detail = _cloud_gateway("start", slug, args.cloud_started)
    steps.append(detail)
    if not ok:
        print(json.dumps({"ok": False, "steps": steps},
                         ensure_ascii=False))
        return 1
    ok, detail = _start_cloud_loop()
    steps.append(detail)
    try:
        health = cloud_health()
        steps.append(f"cloud health ok v{health.get('version')}")
    except Exception as exc:  # noqa: BLE001
        ok = False
        steps.append(f"cloud health failed: {exc!r}")
    if ok:
        set_mode("cloud")
    print(json.dumps({"ok": ok, "mode": current_mode(),
                      "seconds": round(time.time() - started, 1),
                      "steps": steps}, ensure_ascii=False))
    return 0 if ok else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status")
    probe = sub.add_parser("probe")
    probe.add_argument("--threshold", type=int, default=3)
    local = sub.add_parser("to-local")
    local.add_argument("--confirm", action="store_true")
    local.add_argument("--cloud-stopped", action="store_true")
    cloud = sub.add_parser("to-cloud")
    cloud.add_argument("--confirm", action="store_true")
    cloud.add_argument("--cloud-started", action="store_true")
    args = parser.parse_args(argv)
    return {"status": cmd_status, "probe": cmd_probe,
            "to-local": cmd_to_local,
            "to-cloud": cmd_to_cloud}[args.cmd](args)


if __name__ == "__main__":
    raise SystemExit(main())
