"""Bridge watchdog (v4).

Runs after each poll (best-effort, never fails the poll). Reads the
shared state under a shared lock and alerts the tech group when the
queue looks stuck:

- a ``sending`` item past its reconcile deadline;
- any item sitting in quarantine;
- a quarantined item unreconciled for over 24 hours (reminded once);
- a lane whose oldest pending item is older than 30 minutes AND the
lane is actually stalled -- no claimed/sending item in flight in
that lane, i.e. nobody is working on it. A lane with items in
flight is digesting, not stuck, and never alerts however large the
backlog is. (A wedged worker's claims recycle to pending after the
30-minute stale-claim TTL, so a genuinely stuck lane surfaces as
"no in-flight" on its own.)

Alerts travel on an independent path: the send executable is invoked
directly, never through the queue and never through a lane. An alert
that fails to send is logged to stderr and dropped -- it is never
queued, never retried, and never blocks anything.

Noise rules (2026-12-04, W1 finalised):

- under 30 minutes a backlog is only logged, never sent;
- one backlog wave alerts once: while the wave stays open (lane
still stalled with oldest pending over 30 minutes) no repeat
alert is sent, however long it lasts. The wave closes once a run
finds the lane no longer stalled / oldest back under 30 minutes;
a later wave alerts again;
- every watchdog event is logged as a structured ``WATCHDOG...``
line on stderr (the poll script appends it to
``/tmp/telegram-bridge-watchdog.log``) so the daily report can
count alerts sent and false positives: a false positive is a
backlog wave that digests within 30 minutes of its alert.

Same-key sending/quarantine alerts are still suppressed for
30 minutes; the 24-hour quarantine reminder fires once per item.
Times are reported in CST (UTC+8), per the team's reporting
convention.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from . import queue as queue_core
from .store import JsonStateStore

SEND_CMD_ENV = "TELEGRAM_BRIDGE_SEND_CMD"
TECH_CHAT_ENV = "TELEGRAM_BRIDGE_TECH_CHAT_ID"
STATE_PATH_ENV = "TELEGRAM_BRIDGE_STATE_PATH"

SUPPRESSION_SECONDS = 1800.0
QUARANTINE_REMIND_SECONDS = 86400.0
# Alert bar for a backlog: oldest pending older than this AND the
# lane stalled (no item in flight). Count alone never alerts.
BACKLOG_AGE_SECONDS = 1800.0
# Below-threshold observations and repeat-suppression notices are
# logged at most this often per lane/key, so the log stays readable
# while the poll runs every 10 seconds.
LOG_ONLY_SECONDS = 300.0
# A wave that digests this soon after its alert counts as a false
# positive for the daily report.
FALSE_POSITIVE_MINUTES = 30.0

_CST_OFFSET = 8 * 3600


def cst_now(now: float | None = None) -> str:
    stamp = time.time() if now is None else now
    return time.strftime("%m-%d %H:%M CST", time.gmtime(stamp + _CST_OFFSET))


def _age_minutes(now: float, timestamp: float | None) -> int:
    if timestamp is None:
        return -1
    return max(0, int((now - timestamp) // 60))


def lane_observations(state: dict, *, now: float | None = None) -> list:
    """Per-lane backlog snapshot, pure function of the state.

    Each observation is ``{"key", "platform", "chat_id", "count",
    "oldest_id", "oldest_min", "in_flight", "stalled", "alert"}``:
    ``count`` is pending items in the lane, ``in_flight`` is
    claimed/sending items in the lane, ``stalled`` is true when
    nobody is working on the lane, and ``alert`` is true only when
    the oldest pending item is over 30 minutes old AND the lane is
    stalled.
    """
    now = time.time() if now is None else now
    queue = state.get("queue", [])
    lanes: dict = {}
    for item in queue:
        lane = (item["platform"], item["chat_id"])
        slot = lanes.setdefault(
            lane, {"pending": [], "in_flight": 0}
        )
        if item["status"] == queue_core.PENDING:
            slot["pending"].append(item)
        elif item["status"] in queue_core.IN_FLIGHT:
            slot["in_flight"] += 1
    observations = []
    for (platform, chat_id), slot in lanes.items():
        pending = slot["pending"]
        if not pending:
            continue
        oldest = min(pending, key=lambda i: i.get("received_at") or 0)
        age = now - (oldest.get("received_at") or now)
        stalled = slot["in_flight"] == 0
        observations.append(
            {
                "key": f"backlog:{platform}:{chat_id}",
                "platform": platform,
                "chat_id": chat_id,
                "count": len(pending),
                "oldest_id": oldest["external_id"],
                "oldest_min": _age_minutes(now, oldest.get("received_at")),
                "in_flight": slot["in_flight"],
                "stalled": stalled,
                "alert": age > BACKLOG_AGE_SECONDS and stalled,
            }
        )
    return observations


def check_alerts(state: dict, *, now: float | None = None) -> list:
    """Return the alerts a state snapshot warrants.

    Each alert is ``{"key": str, "text": str}``. Pure function of the
    state: no I/O, no sending, so tests can drive it directly.
    """
    now = time.time() if now is None else now
    alerts = []
    queue = state.get("queue", [])

    sending = [
        item
        for item in queue
        if item["status"] == queue_core.SENDING
        and item.get("replied_at") is None
    ]
    overdue = [
        item
        for item in sending
        if (queue_core._sending_deadline(item) or float("inf")) <= now
    ]
    if overdue:
        oldest = min(overdue, key=lambda i: i.get("sending_at") or 0)
        alerts.append(
            {
                "key": "sending",
                "text": (
                    f"sending 超时未对账："
                    f"{len(overdue)} 条，最老 {oldest['external_id']} "
                    f"已发送未知 {_age_minutes(now, oldest.get('sending_at'))} 分钟。"
                    "已进隔离区待人工对账，lane 已释放。"
                ),
            }
        )

    quarantined = [
        item for item in queue if item["status"] == queue_core.QUARANTINED
    ]
    if quarantined:
        reasons = sorted(
            {item.get("quarantine_reason") or "?" for item in quarantined}
        )
        alerts.append(
            {
                "key": "quarantine",
                "text": (
                    f"隔离区有 {len(quarantined)} 条待对账"
                    f"（原因：{'、'.join(reasons)}），请人工对账。"
                ),
            }
        )
        for item in quarantined:
            entered = item.get("quarantined_at") or item.get("sending_at")
            if entered is not None and now - entered > QUARANTINE_REMIND_SECONDS:
                alerts.append(
                    {
                        "key": f"quarantine-reminder:{item['external_id']}",
                        "text": (
                            f"隔离条目 "
                            f"{item['external_id']} 超 24 小时未对账，"
                            "请人工对账（关闭须凭证据，或确认未发出后退回）。"
                        ),
                    }
                )

    for obs in lane_observations(state, now=now):
        if obs["alert"]:
            alerts.append(
                {
                    "key": obs["key"],
                    "text": (
                        f"{obs['chat_id']} 积压："
                        f"{obs['count']} 条 pending，最老已等 {obs['oldest_min']} 分钟，"
                        "车道已停滞（无在途条目），请检查。"
                    ),
                }
            )
    return alerts


def _suppression_path(state_path: Path) -> Path:
    return state_path.with_name("watchdog-alerts.json")


def _load_suppression(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def _save_suppression(path: Path, data: dict) -> None:
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f"{path.name}.tmp.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle)
        os.replace(tmp, path)
        os.chmod(path, 0o600)
    except OSError:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def send_alert(send_cmd: str, chat_id, text: str) -> bool:
    """Send one alert on the independent path. Never raises."""
    try:
        proc = subprocess.run(
            [send_cmd, str(chat_id)],
            input=text,
            capture_output=True,
            text=True,
            timeout=20,
        )
    except (OSError, subprocess.SubprocessError, UnicodeError) as exc:
        print(f"watchdog alert failed: {exc}", file=sys.stderr)
        return False
    if proc.returncode != 0:
        print("watchdog alert failed: sender nonzero", file=sys.stderr)
        return False
    return True


def _log_throttled(
    suppression: dict, log_key: str, line: str, *, now: float
) -> bool:
    """Print a log line at most once per LOG_ONLY_SECONDS per key.

    Returns True when the line was printed (and the suppression
    record changed, so the caller should persist it).
    """
    last = suppression.get(log_key)
    if isinstance(last, (int, float)) and now - last < LOG_ONLY_SECONDS:
        return False
    print(line, file=sys.stderr)
    suppression[log_key] = now
    return True


def main(argv=None) -> int:
    state_path = Path(
        os.environ.get(STATE_PATH_ENV, "")
        or Path.home() / ".local/state/telegram-bridge/state.json"
    )
    send_cmd = os.environ.get(SEND_CMD_ENV, "")
    chat_id = os.environ.get(TECH_CHAT_ENV, "")
    if not send_cmd or not chat_id:
        return 0
    try:
        state = JsonStateStore(state_path).load()
    except (OSError, ValueError) as exc:
        print(f"watchdog state unreadable: {exc}", file=sys.stderr)
        return 0
    now = time.time()
    alerts = check_alerts(state, now=now)
    observations = {
        obs["key"]: obs for obs in lane_observations(state, now=now)
    }
    suppression_path = _suppression_path(state_path)
    suppression = _load_suppression(suppression_path)
    # Legacy migration: backlog keys used to hold a float timestamp
    # (30-minute suppression). Wave semantics replaced that in
    # 2026-12-04; a stale float is not an open wave.
    for key in [
        k
        for k, v in suppression.items()
        if k.startswith("backlog:") and isinstance(v, (int, float))
    ]:
        del suppression[key]
    changed = False

    # Backlog waves: one alert per wave; close the wave once the lane
    # is digesting again (or the oldest drops under 30 minutes).
    # Below-threshold backlogs are only logged, never sent.
    for key, obs in observations.items():
        wave = suppression.get(key)
        wave_open = isinstance(wave, dict) and wave.get("alerted_at")
        if obs["alert"]:
            if wave_open:
                if _log_throttled(
                    suppression,
                    f"log:{key}:suppressed",
                    f"WATCHDOG alert-suppressed key={key} reason=wave-open "
                    f"pending={obs['count']} oldest_min={obs['oldest_min']} "
                    f"in_flight={obs['in_flight']}",
                    now=now,
                ):
                    changed = True
        else:
            if wave_open:
                digest = (now - float(wave["alerted_at"])) / 60.0
                print(
                    f"WATCHDOG wave-closed key={key} "
                    f"alerted_at={wave['alerted_at']:.0f} "
                    f"digest_minutes={digest:.1f} "
                    f"false_positive={'yes' if digest <= FALSE_POSITIVE_MINUTES else 'no'}",
                    file=sys.stderr,
                )
                del suppression[key]
                changed = True
            elif obs["count"] > 0:
                if _log_throttled(
                    suppression,
                    f"log:{key}:log-only",
                    f"WATCHDOG backlog-log-only key={key} "
                    f"pending={obs['count']} oldest_min={obs['oldest_min']} "
                    f"in_flight={obs['in_flight']} stalled={'yes' if obs['stalled'] else 'no'}",
                    now=now,
                ):
                    changed = True

    # A lane that drained entirely has no observation: close its open
    # wave here, so a later wave can alert again.
    for key in [
        k
        for k, v in suppression.items()
        if k.startswith("backlog:")
        and isinstance(v, dict)
        and v.get("alerted_at")
        and k not in observations
    ]:
        wave = suppression[key]
        digest = (now - float(wave["alerted_at"])) / 60.0
        print(
            f"WATCHDOG wave-closed key={key} "
            f"alerted_at={wave['alerted_at']:.0f} "
            f"digest_minutes={digest:.1f} "
            f"false_positive={'yes' if digest <= FALSE_POSITIVE_MINUTES else 'no'}",
            file=sys.stderr,
        )
        del suppression[key]
        changed = True

    sent_any = False
    for alert in alerts:
        key = alert["key"]
        if key.startswith("backlog:"):
            wave = suppression.get(key)
            if isinstance(wave, dict) and wave.get("alerted_at"):
                continue  # already reported for this wave
            if send_alert(send_cmd, chat_id, alert["text"]):
                obs = observations[key]
                suppression[key] = {
                    "wave_oldest": obs["oldest_id"],
                    "alerted_at": now,
                    "pending": obs["count"],
                    "oldest_min": obs["oldest_min"],
                }
                print(
                    f"WATCHDOG alert-sent key={key} "
                    f"pending={obs['count']} oldest_min={obs['oldest_min']}",
                    file=sys.stderr,
                )
                sent_any = True
                changed = True
        elif key.startswith("quarantine-reminder:"):
            if suppression.get(key):
                continue
            if send_alert(send_cmd, chat_id, alert["text"]):
                suppression[key] = now
                print(
                    f"WATCHDOG alert-sent key={key}",
                    file=sys.stderr,
                )
                sent_any = True
                changed = True
        else:
            if now - float(suppression.get(key, 0) or 0) < SUPPRESSION_SECONDS:
                if _log_throttled(
                    suppression,
                    f"log:{key}:suppressed",
                    f"WATCHDOG alert-suppressed key={key} reason=cooldown",
                    now=now,
                ):
                    changed = True
                continue
            if send_alert(send_cmd, chat_id, alert["text"]):
                suppression[key] = now
                print(
                    f"WATCHDOG alert-sent key={key}",
                    file=sys.stderr,
                )
                sent_any = True
                changed = True
    if changed:
        _save_suppression(suppression_path, suppression)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
