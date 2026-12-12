#!/usr/bin/env python3
"""QQ bridge poll helper for the qq-bridge-poll hook.

Reads the shared bridge state (bridge_core/state.json), finds QQ items
the gateway daemon has claimed but that have not been woken for yet,
and prints one wake payload (same shape as the daemon's
``build_payload``) as a single JSON line. Prints nothing when there is
no new claimed work.

Watermark: the hook state file
``$HATCH_HOOK_STATE_DIR/$HATCH_HOOK_ID.json`` holds
``{"woken": [external_id, ...]}``. On dry runs
(``HATCH_HOOK_DRY_RUN=1``) the watermark is never written, so testing
can never consume a detection the next live poll still needs to make.
"""
import json
import os
import sys

sys.path.insert(0, os.path.expanduser("~/workspace/muse-agent-bridge"))

from bridge_core import checkpoint as checkpoint_mod  # noqa: E402
from bridge_core import qq as qq_adapter  # noqa: E402
from bridge_core.store import JsonStateStore  # noqa: E402

BRIDGE_STATE = os.path.expanduser(
    "~/workspace/muse-agent-bridge/bridge_core/state.json")


def _hook_state_path():
    state_dir = os.environ.get("HATCH_HOOK_STATE_DIR")
    hook_id = os.environ.get("HATCH_HOOK_ID")
    if not state_dir or not hook_id:
        return None
    return os.path.join(state_dir, hook_id + ".json")


def _load_hook_state(path):
    if not path:
        return {}
    try:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _load_watermark(path):
    state = _load_hook_state(path)
    woken = state.get("woken") or []
    return {str(item) for item in woken if isinstance(item, str)}


def _save_watermark(path, woken, watchdog_at=None):
    if not path:
        return
    if os.environ.get("HATCH_HOOK_DRY_RUN") == "1":
        return
    payload = {"woken": sorted(woken)}
    if watchdog_at:
        payload["watchdog_at"] = watchdog_at
    tmp = path + "." + str(os.getpid()) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, ensure_ascii=False) + "\n")
    os.replace(tmp, path)


def _watchdog_quiet_until(path):
    """ISO timestamp of the last watchdog fire, or None. The
    watchdog fires at most once per
    qq_adapter.WATCHDOG_QUIET_SECONDS per stall episode."""
    state = _load_hook_state(path)
    return state.get("watchdog_at")


def _parse_time(value):
    if not isinstance(value, str) or not value:
        return None
    try:
        from datetime import datetime

        return datetime.fromisoformat(
            value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _is_addressed(item):
    """Wake determination (v1.0.6 @/name, v1.0.8 + context): only an
    addressed item may be woken — @-mentioned, name-mentioned with
    context pointing at the bot, or context-directed (no @, no name,
    but the recent thread shows the message is aimed at the bot; see
    qq_adapter.context_addresses_bot). Context-only items are closed
    at ingest as done, so they never reach ``claimed``; this filter
    is a defensive second gate. An item queued before v1.0.6 carries
    no ``mentioned`` field — it was claimed under the old rules,
    which means it was addressed, so it passes."""
    mentioned = item.get("mentioned")
    if not isinstance(mentioned, dict):
        return True
    return bool(mentioned.get("addressed"))


def _filter_batch(store, batch_items):
    """Step 2 of the three-step rule (v1.0.8): drop claimed
    context-addressed items that need no reply from a batch, closing
    them (done, reason context-no-reply) inside a transaction so
    the close persists. Returns the items to keep (the caller's
    original item dicts, matched by external_id)."""
    with store.transaction() as state:
        qq_adapter._ensure_adapter_state(state)
        by_id = {}
        for it in state.get("queue", []):
            if isinstance(it, dict):
                by_id[str(it.get("external_id") or it.get("update_id") or "")] = it
        fresh = [
            by_id[str(it.get("external_id") or it.get("update_id") or "")]
            for it in batch_items
            if str(it.get("external_id") or it.get("update_id") or "") in by_id
        ]
        kept = qq_adapter.filter_context_no_reply(state, fresh)
    kept_ids = {str(it.get("external_id") or it.get("update_id") or "") for it in kept}
    return [
        it for it in batch_items
        if str(it.get("external_id") or it.get("update_id") or "") in kept_ids
    ]


def _ensure_responder_loop():
    """Startup hook (loop self-heal standard 2026-12-11): ensure
    the independent supervisor (qq-loop-supervisor.py --ensure,
    flock-idempotent, throttled to once per 30s). The supervisor
    checks the loop heartbeat every 5s and restarts a dead/hung
    loop itself (>30s stale) without waiting for an agent wake;
    after a VM replacement the first poll tick re-ensures it.
    Falls back to spawning the loop directly if the supervisor
    script is missing."""
    import fcntl
    import subprocess
    import time as _time
    state_dir = os.path.expanduser("~/.local/state/qq-responder")
    os.makedirs(os.path.join(state_dir, "inbox"), exist_ok=True)
    lock_path = os.path.join(state_dir, "loop.lock")
    # Lock probe only. Root cause 2026-12-12: when the loop was
    # alive flock NB raised, the handler closed fh, then LOCK_UN
    # on the closed file raised ValueError (not OSError) and the
    # poll crashed BEFORE _inbox_wake -- wakes only happened on
    # the tick where the loop had just died (~6min cadence).
    try:
        fh = open(lock_path, "a+")
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fh, fcntl.LOCK_UN)
        except OSError:
            pass  # loop alive; still ensure supervisor below
        finally:
            fh.close()
    except OSError:
        return
    marker = os.path.join(state_dir, "supervisor.spawned")
    try:
        if _time.time() - os.path.getmtime(marker) < 30:
            return
    except OSError:
        pass
    try:
        with open(marker, "w") as fh:
            fh.write(str(_time.time()))
        here = os.path.dirname(os.path.abspath(__file__))
        supervisor = os.path.join(here, "qq-loop-supervisor.py")
        if os.path.exists(supervisor):
            subprocess.Popen(
                [sys.executable, supervisor, "--ensure"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                stdin=subprocess.DEVNULL, start_new_session=True,
                env=dict(os.environ))
        else:
            loop = os.path.join(here, "qq-responder-loop.py")
            with open(os.path.join(state_dir, "loop.out"), "ab") as out:
                subprocess.Popen(
                    [sys.executable, loop], stdout=out, stderr=out,
                    stdin=subprocess.DEVNULL, start_new_session=True,
                    env=dict(os.environ, QQ_BRIDGE_TERMINAL_MODE="cloud"))
    except OSError:
        pass


def _inbox_wake():
    """Wake the agent immediately when the resident loop has
    claimed a batch into the inbox. Re-wake every 60s while the
    batch stays unacked (agent deletes the file after handling)."""
    import time as _time
    inbox = os.path.expanduser("~/.local/state/qq-responder/inbox")
    try:
        names = [n for n in os.listdir(inbox)
                 if n.startswith("batch-") and n.endswith(".json")]
    except OSError:
        return False
    if not names:
        return False
    # Priority lanes + wake dedupe (优化三件套): wake highest
    # tier first (p0 owner DM ... p3 mesh-only; legacy names
    # without tier count as p2), oldest within tier. The same
    # batch key wakes at most once per 60s across ALL inbox
    # files, so duplicate files/re-claims never double-wake.
    def _tier(name):
        parts = name.split("-")
        if len(parts) > 1 and parts[1].startswith("p") \
                and parts[1][1:].isdigit():
            return int(parts[1][1:])
        return 2

    names.sort(key=lambda n: (_tier(n), n))
    keys_path = os.path.join(
        os.path.dirname(inbox), "woken-keys.json")
    try:
        with open(keys_path, encoding="utf-8") as fh:
            woken_keys = json.load(fh)
    except (OSError, ValueError):
        woken_keys = {}
    now = _time.time()
    for name in names:
        path = os.path.join(inbox, name)
        try:
            with open(path, encoding="utf-8") as fh:
                batch = json.load(fh)
        except (OSError, ValueError):
            continue
        ids = sorted(str(it.get("external_id") or it.get("update_id") or "")
                     for it in batch.get("items") or [])
        mesh = sorted(str(m.get("id")) for m in
                      batch.get("bot_messages") or []
                      if isinstance(m, dict))
        key = ",".join(ids) + "|" + ",".join(mesh)
        rewake = 30 if _tier(name) == 0 else 180
        if now - float(woken_keys.get(key) or 0) < rewake:
            continue  # duplicate wake dropped
        woken_keys = {k: v for k, v in woken_keys.items()
                      if now - float(v or 0) < 3600}
        woken_keys[key] = now
        try:
            with open(keys_path, "w", encoding="utf-8") as fh:
                json.dump(woken_keys, fh)
        except OSError:
            pass
        break
    else:
        return True  # all batches woken recently; stay quiet
    woken_marker = path + ".woken"
    try:
        with open(woken_marker, "w") as fh:
            fh.write(str(_time.time()))
    except OSError:
        pass
    print(json.dumps({
        "terminal_mode": "cloud",
        "inbox_file": path,
        "batch": batch,
        "note": "resident loop claimed this batch; handle it via "
                "qq-cloud-client.py reply-cycle/done, then delete "
                "inbox_file to ack so the loop claims the next "
                "batch. Never run qq-wait-item.py manually: the "
                "loop is the sole claimer.",
    }, ensure_ascii=False))
    return True


def _cloud_main():
    """Cloud terminal mode (default after cutover): watchdog via the
    cloud API instead of reading local state.json. Transport is
    direct HTTPS when QQ_BRIDGE_CLOUD_URL is set, otherwise the
    legacy SSH tunnel (see qq-cloud-client.py). The local QQ
    gateway daemon must stay stopped in this mode; this hook only
    watches the resident waiter and never starts a local gateway."""
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "qq_cloud_client",
        os.path.join(os.path.dirname(os.path.abspath(__file__)),
                     "qq-cloud-client.py"))
    client = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(client)
    # Resident loop (latency fix v2): qq-responder-loop.py is the
    # SOLE claimer and re-arms itself after every batch; this hook
    # guards its process and wakes the agent the moment a batch
    # lands in the inbox (no stale-heartbeat wait). The watchdog
    # below remains only as a backstop.
    try:
        _ensure_responder_loop()
    except Exception as exc:  # ensure must never block the wake
        print(f"qq poll: ensure failed: {exc!r}", file=sys.stderr)
    if _inbox_wake():
        return 0
    try:
        health = client.call("GET", "/v1/health")
    except Exception as exc:
        print(f"qq poll cloud: health failed: {exc!r}", file=sys.stderr)
        return 0
    bot_health = ((health.get("bots") or {}).get(client.BOT) or {})
    counts = bot_health.get("counts") or {}
    if not counts.get("pending"):
        return 0
    heartbeat = {}
    try:
        heartbeat = qq_adapter.load_heartbeat() or {}
    except Exception:
        heartbeat = {}
    last = heartbeat.get("last_intake_at") or heartbeat.get("last_wake_at")
    stale = True
    if last:
        try:
            from datetime import datetime, timezone
            seen = datetime.fromisoformat(str(last).replace("Z", "+00:00"))
            if seen.tzinfo is None:
                seen = seen.replace(tzinfo=timezone.utc)
            # Latency: 180s meant a dead/busy responder held work
            # for minutes.  The wait loop heartbeats every 5s, so
            # 20s stale + pending work is already a stall.
            stale = (datetime.now(timezone.utc) - seen).total_seconds() > 20
        except Exception:
            stale = True
    if stale:
        # Cooldown: wake at most once a minute per stall episode.
        import time as _time
        hook_path = _hook_state_path()
        last_fire = _parse_time(_watchdog_quiet_until(hook_path))
        now = _time.time()
        if last_fire is not None and now - last_fire <= 60:
            return 0
        print(json.dumps({
            "terminal_mode": "cloud",
            "watchdog": "responder-stalled",
            "pending": counts.get("pending"),
            "pending_addressed": bot_health.get("pending_addressed"),
            "oldest_pending_age_seconds": bot_health.get(
                "oldest_pending_age_seconds"),
            "note": "cloud queue has pending work but the resident "
                    "responder heartbeat is stale (>20s); restart "
                    "the responder (qq-wait-item cloud mode) now.",
        }, ensure_ascii=False))
        _save_watermark(
            hook_path, _load_watermark(hook_path),
            _time.strftime("%Y-%m-%dT%H:%M:%S+00:00",
                           _time.gmtime(now)))
    return 0


def main():
    # Cloud is the default after cutover. Local state/daemon mode is
    # explicit opt-in only, so a missing env var can never revive
    # the local gateway path or split claims with the cloud queue.
    mode = os.environ.get("QQ_BRIDGE_TERMINAL_MODE")
    if not mode:  # failover mode file (防灾切换记录)
        try:
            with open(os.path.expanduser(
                    "~/.local/state/qq-bridge/mode.json"),
                    encoding="utf-8") as fh:
                mode = json.load(fh).get("mode", "cloud")
        except (OSError, ValueError):
            mode = "cloud"
    if mode != "local":
        return _cloud_main()
    store = JsonStateStore(BRIDGE_STATE)
    try:
        state = store.load()
    except Exception as exc:  # corrupt/missing state: stay silent, log it
        print(f"qq poll: cannot load bridge state: {exc!r}", file=sys.stderr)
        return 0
    qq_adapter._ensure_adapter_state(state)
    hook_path = _hook_state_path()
    woken = _load_watermark(hook_path)

    # Claimed QQ items not yet woken for, grouped by claim token.
    # v1.0.6/1.0.8: only addressed items wake; context-only items never
    # claim, but never trust a single gate.
    claimed = [
        item for item in state.get("queue", [])
        if isinstance(item, dict)
        and item.get("platform") == "qq"
        and item.get("status") == "claimed"
        and str(item.get("external_id")) not in woken
        and _is_addressed(item)
    ]
    woken_now = set(woken)
    if claimed:
        # Wake one batch at a time (the earliest claim token first).
        # Step 2 of the three-step rule (v1.0.8): a batch may contain
        # context-addressed items that need no reply — close those
        # and wake only the rest. If a whole batch drops out, try
        # the next token's batch instead of waking nothing.
        tokens = []
        for item in claimed:
            token = item.get("claim_token")
            if token not in tokens:
                tokens.append(token)
        for token in tokens:
            batch_items = [
                it for it in claimed if it.get("claim_token") == token
            ]
            kept = _filter_batch(store, batch_items)
            if not kept:
                woken_now |= {
                    str(it.get("external_id") or it.get("update_id") or "") for it in batch_items
                }
                continue
            batch = {"claim_token": token, "items": kept}
            # Context checkpoint (v1.0.4): advance over newly-done items first
            # (high-water mark only; the claimed batch itself is not done, so
            # it never advances past unprocessed work), then attach the
            # summary + increment to the payload so the woken agent reads
            # summary + increment instead of the full state.json. A checkpoint
            # failure falls back to a full read (build_payload handles None).
            try:
                checkpoint_mod.maybe_advance(state)
            except Exception:
                pass
            checkpoint = checkpoint_mod.load_checkpoint()
            try:
                payload = qq_adapter.build_payload(
                    state, batch, checkpoint=checkpoint)
            except ValueError as exc:
                print(f"qq poll: cannot build payload: {exc!r}",
                      file=sys.stderr)
                return 0
            print(json.dumps(payload, ensure_ascii=False))
            # Wake heartbeat (v1.0.8 watchdog): the reply path is alive.
            try:
                qq_adapter.touch_heartbeat(
                    "wake", kept[0].get("external_id"))
            except Exception:
                pass
            # Record the whole batch as woken, pruning ids that are no longer
            # in the queue so the watermark stays bounded.
            live_ids = {
                str(item.get("external_id"))
                for item in state.get("queue", [])
                if isinstance(item, dict)
            }
            new_woken = (woken_now & live_ids) | {
                str(it.get("external_id")) for it in kept
            }
            _save_watermark(hook_path, new_woken,
                            _watchdog_quiet_until(hook_path))
            return 0
    # No claimed batch to wake (or every batch dropped out above):
    # responder watchdog (v1.0.8). Addressed items stuck pending
    # while the wake heartbeat is stale mean the reply path died —
    # the daemon claims, the hook wakes, and nothing answers. Emit
    # a watchdog payload so the main agent restarts the responder.
    # At most once per WATCHDOG_QUIET_SECONDS per stall episode.
    try:
        import time as _time

        heartbeat = qq_adapter.load_heartbeat()
        report = qq_adapter.responder_stalled(state, heartbeat)
        if report is not None:
            last_fire = _parse_time(_watchdog_quiet_until(hook_path))
            now = _time.time()
            quiet = qq_adapter.WATCHDOG_QUIET_SECONDS
            if last_fire is None or now - last_fire > quiet:
                watchdog_payload = {
                    "platform": "qq",
                    "watchdog": "responder-stalled",
                    **report,
                }
                print(json.dumps(watchdog_payload, ensure_ascii=False))
                print(
                    "qq poll: watchdog responder-stalled: "
                    f"{len(report['pending'])} stale pending, "
                    f"lane_blocked={report['lane_blocked']}, "
                    f"send_failure_streak="
                    f"{report['send_failure_streak']}",
                    file=sys.stderr,
                )
                _save_watermark(
                    hook_path, woken_now,
                    _time.strftime("%Y-%m-%dT%H:%M:%S+00:00",
                                   _time.gmtime(now)),
                )
    except Exception as exc:  # watchdog must never break the poll
        print(f"qq poll: watchdog failed: {exc!r}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
