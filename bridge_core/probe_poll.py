#!/usr/bin/env python3
"""Independent poll-liveness probe for the Telegram bridge.

Runs outside the poll/hook scheduling layer (cron task, every 5 min).
Reads the bridge state file's ``offset`` and mtime and reports whether
the poll layer is alive:

- ``OK``      -- offset moved, or the state file was written recently.
- ``STALLED`` -- offset unchanged AND the state file untouched for more
  than ``TELEGRAM_BRIDGE_PROBE_STALL_SECONDS`` (default 900s / 15 min).

On a stall the probe alerts once per episode, directly through the
standalone send executable (``TELEGRAM_BRIDGE_SEND_CMD``) to the tech
group (``TELEGRAM_BRIDGE_TECH_CHAT_ID``) -- the same independent path
the watchdog uses, never through the bridge queue. A later run retries
the alert only if the send failed; recovery is log-only.

Probe state lives next to the bridge state file (``probe.json``,
0600): last seen offset, last activity time, and the episode already
alerted on. The probe never imports ``bridge_core``: it must keep
working even if the bridge code or the poll layer is broken.

Exit codes: 0 ok / stalled (alert sent or already sent),
2 on unreadable state or a failed alert send.
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

_CST_OFFSET = 8 * 3600
STALL_SECONDS = int(os.environ.get("TELEGRAM_BRIDGE_PROBE_STALL_SECONDS", "900"))


def _cst(ts: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts + _CST_OFFSET))


def _probe_state_path(state_path: Path) -> Path:
    override = os.environ.get("TELEGRAM_BRIDGE_PROBE_STATE")
    if override:
        return Path(override)
    return state_path.with_name("probe.json")


def _load_json(path: Path):
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return None


def _save_json_atomic(path: Path, data: dict) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(data, handle, ensure_ascii=False, sort_keys=True)
        handle.write("\n")
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def _send_alert(text: str) -> bool:
    send_cmd = os.environ.get("TELEGRAM_BRIDGE_SEND_CMD", "")
    chat_id = os.environ.get("TELEGRAM_BRIDGE_TECH_CHAT_ID", "")
    if not send_cmd or not chat_id:
        print("probe: TELEGRAM_BRIDGE_SEND_CMD/TECH_CHAT_ID not set",
              file=sys.stderr)
        return False
    try:
        proc = subprocess.run(
            [send_cmd, str(chat_id)],
            input=text.encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"probe: alert send failed: {exc}", file=sys.stderr)
        return False
    if proc.returncode != 0:
        print(f"probe: alert send failed: exit {proc.returncode}",
              file=sys.stderr)
        return False
    return True


def main() -> int:
    state_path = Path(
        os.environ.get(
            "TELEGRAM_BRIDGE_STATE_PATH",
            str(Path.home() / ".local/state/telegram-bridge/state.json"),
        )
    )
    now = time.time()
    try:
        mtime = os.path.getmtime(state_path)
        with open(state_path, "r", encoding="utf-8") as handle:
            state = json.load(handle)
        offset = state["offset"]
    except (OSError, ValueError, KeyError) as exc:
        print(f"probe: cannot read state {state_path}: {exc}", file=sys.stderr)
        return 2

    probe_path = _probe_state_path(state_path)
    probe = _load_json(probe_path) or {}
    last_offset = probe.get("last_offset")
    last_activity = probe.get("last_activity")

    if last_offset is None or last_activity is None:
        # First run: seed from the state file itself, so a stall that
        # already predates the probe is caught on this run.
        last_offset = offset
        last_activity = mtime

    if offset != last_offset:
        last_offset = offset
        last_activity = now
        probe["alerted_for"] = None

    probe["last_offset"] = last_offset
    probe["last_activity"] = last_activity
    _save_json_atomic(probe_path, probe)

    idle = now - max(mtime, last_activity)
    if idle <= STALL_SECONDS:
        print(f"OK offset={offset} idle={int(idle)}s")
        return 0

    episode = f"{offset}@{int(max(mtime, last_activity))}"
    if probe.get("alerted_for") == episode:
        print(f"STALLED offset={offset} idle={int(idle)}s (already alerted)")
        return 0

    text = (
        f"桥探针告警：轮询停摆超 15 分钟"
        f"（offset {offset} 自 {_cst(max(mtime, last_activity))} CST 未变，"
        f"state mtime {_cst(mtime)} CST），请检查轮询层。"
    )
    if not _send_alert(text):
        return 2
    probe["alerted_for"] = episode
    _save_json_atomic(probe_path, probe)
    print(f"STALLED offset={offset} idle={int(idle)}s alert-sent")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
