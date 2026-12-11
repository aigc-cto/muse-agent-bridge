#!/usr/bin/env bash
# ensure-qq-guard.sh -- local-mode QQ bridge systemd guard.
#
# Cloud terminal mode is the default after cutover
# (QQ_BRIDGE_TERMINAL_MODE unset or =cloud): the cloud gateway owns
# the AppID login and the resident qq-wait-item waiter is the only
# local claimer. In cloud mode this script NEVER installs/starts
# the local gateway; if it finds qq-bridge.service active it stops
# and disables it. The repair path below runs only with explicit
# QQ_BRIDGE_TERMINAL_MODE=local.
#
# Background (2026-12-10/11 CST): /etc does NOT survive a VM replacement.
# Twice in one night the VM was swapped and /etc/systemd/system/qq-bridge.service
# vanished (22:52 and 00:58 CST); the daemon fell back to manual nohup and
# died silently until someone noticed. The systemd unit is the only thing
# that revives the daemon on boot / after kill -9 (Restart=always, 5s).
#
# This script is the auto-rebuild the assistant promised 涛爸 after v1.0.4
# (main chat 2026-12-11 00:59 CST): "把守护重建做成自动的".
#
# How it works (idempotent, safe to run every 30 min from the existing
# bridge-version-check cron, or from a boot check):
#   1. Source of truth is the host-specific unit saved under $HOME:
#      ~/.local/state/qq-bridge/qq-bridge.service (0600, home persists
#      across VM replacements; /etc does not). It is an exact copy of the
#      installed unit -- NOT the generic repo template
#      (docs/systemd/qq-bridge.service.template), which still carries
#      <APP_ID>/<HOME>/<REPO> placeholders and must never be installed raw.
#   2. If /etc/systemd/system/qq-bridge.service is missing or differs,
#      install the saved copy, daemon-reload, enable, (re)start.
#   3. If the unit is in place but the service is not active, start it.
#   4. Otherwise do nothing (no-op) and log one line.
#
# Safety: the unit contains no secret, token or credential (verified:
# only comments mention the AppSecret path). AppSecret stays in
# ~/.config/qq-bot/app-secret (0600) and is only read by the daemon.
# This script never restarts a healthy daemon and never touches code.
#
# Usage:
#   scripts/ensure-qq-guard.sh [--check]   # --check: dry run, report only
# Exit codes: 0 ok / no-op, 1 guard missing or broken (check mode),
#             2 cannot fix (no saved copy, or not root when install needed).
#
# NOT wired in yet (2026-12-10 17:30 UTC prep): wiring this into
# scripts/check-and-update.sh (called by the bridge-version-check cron
# every 30 min) and fixing that script's restart_qq() to use
# `systemctl restart` instead of kill+nohup needs 曦仔 confirmation
# under the bridge update制度 -- see docs/systemd/ensure-guard-README.md.
# The nohup restart path is a latent double-run risk: killing a
# systemd-managed pid lets systemd Restart=always revive it in 5s
# while the script's nohup start creates a second daemon.

set -u
SRC="${QQ_GUARD_SRC:-$HOME/.local/state/qq-bridge/qq-bridge.service}"
DST="/etc/systemd/system/qq-bridge.service"
LOG="${QQ_GUARD_LOG:-$HOME/.local/state/bridge-guard.log}"
CHECK=0
[ "${1:-}" = "--check" ] && CHECK=1

log() { printf '%s %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" >> "$LOG"; }

if [ "${QQ_BRIDGE_TERMINAL_MODE:-cloud}" != "local" ]; then
    if systemctl is-active --quiet qq-bridge.service 2>/dev/null; then
        if [ "$CHECK" = 1 ]; then
            echo "qq-guard: NEEDS-REPAIR local gateway active in cloud mode" >&2
            exit 1
        fi
        if [ "$(id -u)" != "0" ]; then
            echo "qq-guard: need root to stop local gateway in cloud mode" >&2
            log "FAIL cloud mode but local gateway active and not root"
            exit 2
        fi
        systemctl disable --now qq-bridge.service || {
            log "FAIL stopping local gateway in cloud mode"; exit 2; }
        log "cloud mode: stopped and disabled local qq gateway"
        echo "qq-guard: cloud mode, local gateway stopped"
        exit 0
    fi
    [ "$CHECK" = 1 ] && echo "qq-guard: OK (cloud mode, local gateway stopped)"
    log "ok (cloud mode, local gateway stopped; waiter only)"
    exit 0
fi

if [ ! -f "$SRC" ]; then
    echo "qq-guard: no saved unit copy at $SRC -- refusing to install anything" >&2
    log "FAIL no saved unit copy at $SRC"
    exit 2
fi

installed_ok=0
if [ -f "$DST" ] && cmp -s "$SRC" "$DST"; then
    installed_ok=1
fi

active=0
if systemctl is-active --quiet qq-bridge.service 2>/dev/null; then
    active=1
fi

if [ "$installed_ok" = 1 ] && [ "$active" = 1 ]; then
    [ "$CHECK" = 1 ] && echo "qq-guard: OK (unit installed, service active)"
    log "ok (unit installed, service active)"
    exit 0
fi

if [ "$CHECK" = 1 ]; then
    echo "qq-guard: NEEDS-REPAIR installed_ok=$installed_ok active=$active" >&2
    exit 1
fi

if [ "$(id -u)" != "0" ]; then
    echo "qq-guard: need root to install/enable the system unit" >&2
    log "FAIL not root, cannot repair (installed_ok=$installed_ok active=$active)"
    exit 2
fi

if [ "$installed_ok" = 0 ]; then
    cp "$SRC" "$DST" || { log "FAIL copy $SRC -> $DST"; exit 2; }
    chmod 644 "$DST"
    systemctl daemon-reload || { log "FAIL daemon-reload"; exit 2; }
    systemctl enable --quiet qq-bridge.service || { log "FAIL enable"; exit 2; }
    log "reinstalled unit from saved copy"
fi
if [ "$active" = 0 ]; then
    systemctl start qq-bridge.service || { log "FAIL start"; exit 2; }
    log "started qq-bridge.service"
fi
sleep 2
if systemctl is-active --quiet qq-bridge.service; then
    log "ok after repair (installed_ok was $installed_ok)"
    echo "qq-guard: repaired, service active"
    exit 0
fi
log "FAIL service not active after repair"
exit 2
