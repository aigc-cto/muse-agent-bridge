#!/usr/bin/env bash
# Periodic bridge version check + self-update (2026-12-10 涛爸:
# 桥在 GitHub 上进行版本管理，本地桥定期检测有无新版本，更新后
# 推送给所有运行的桥来更新).
#
# Run from cron (e.g. every 30 minutes). Checks the remote VERSION
# on GitHub; when a newer release exists, pulls it (fast-forward
# only, refuses when the working tree is dirty). Cloud terminal mode
# is the default after cutover: update code only and NEVER restart
# or start the local QQ gateway daemon (the cloud gateway owns the
# AppID login; the resident qq-wait-item waiter is the sole local
# claimer). Only explicit QQ_BRIDGE_TERMINAL_MODE=local restarts a
# local gateway. Telegram daemon is restarted too when it is
# running. All output goes to the log file; nothing is printed on a
# no-op check.
#
# Env overrides:
#   BRIDGE_REPO_DIR   repo checkout (default: this script's parent dir)
#   BRIDGE_LOG        log file (default: ~/.local/state/bridge-update.log)
#   BRIDGE_QQ_APP_ID  QQ bot app id (default: 1906664369)
#   QQ_BRIDGE_TERMINAL_MODE  cloud (default) or local

set -u
REPO_DIR="${BRIDGE_REPO_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
LOG="${BRIDGE_LOG:-$HOME/.local/state/bridge-update.log}"
QQ_APP_ID="${BRIDGE_QQ_APP_ID:-1906664369}"
TERMINAL_MODE="${QQ_BRIDGE_TERMINAL_MODE:-cloud}"
export PYTHONPATH="${PYTHONPATH:-$HOME/.local/lib/python3.12/site-packages}"

log() { printf '%s %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" >> "$LOG"; }

cd "$REPO_DIR" || exit 1
CHECK="$(python3 -m bridge_core.update --check 2>>"$LOG")"
AVAILABLE="$(printf '%s' "$CHECK" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("update_available", False))' 2>/dev/null)"
if [ "$AVAILABLE" != "True" ]; then
    exit 0
fi
log "update available: $CHECK"

APPLY="$(python3 -m bridge_core.update --apply 2>>"$LOG")"
CHANGED="$(printf '%s' "$APPLY" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("changed", False))' 2>/dev/null)"
OK="$(printf '%s' "$APPLY" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("ok", False))' 2>/dev/null)"
if [ "$OK" != "True" ]; then
    log "update failed: $APPLY"
    exit 1
fi
if [ "$CHANGED" != "True" ]; then
    log "no code change after pull"
    exit 0
fi
log "code updated"

restart_qq() {
    # Explicit local mode only. Prefer systemd when the unit exists
    # so Restart=always cannot race a manual nohup copy.
    if systemctl cat qq-bridge.service >/dev/null 2>&1; then
        systemctl restart qq-bridge.service
        log "qq daemon restarted via systemd"
        return
    fi
    local pid
    pid="$(pgrep -f "python3 -m bridge_core.qq --app-id $QQ_APP_ID" | head -1)"
    if [ -n "$pid" ]; then
        kill "$pid" 2>/dev/null
        sleep 3
    fi
    nohup env PYTHONPATH="$PYTHONPATH" python3 -m bridge_core.qq \
        --app-id "$QQ_APP_ID" >> /tmp/qq-daemon-update.log 2>&1 &
    log "qq daemon restarted (old pid ${pid:-none})"
}
if [ "$TERMINAL_MODE" = "local" ]; then
    restart_qq
else
    log "cloud terminal mode: local qq gateway left stopped; waiter only"
fi

# Telegram daemon, when one is running.
TG_PID="$(pgrep -f 'python3 -m bridge_core.telegram' | head -1)"
if [ -n "$TG_PID" ]; then
    kill "$TG_PID" 2>/dev/null
    sleep 3
    nohup env PYTHONPATH="$PYTHONPATH" python3 -m bridge_core.telegram \
        >> /tmp/telegram-daemon-update.log 2>&1 &
    log "telegram daemon restarted (old pid $TG_PID)"
fi
log "update done"
exit 0
