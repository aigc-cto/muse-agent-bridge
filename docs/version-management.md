# Bridge version management

2026-12-10 涛爸定：桥在 GitHub 上进行版本管理，本地桥定期检测有无
新版本，更新后推送给所有运行的桥来更新。17:00 前落地。

## How it works

- The release version lives in `VERSION` at the repo root
  (e.g. `1.0.0`) and in a matching git tag (`v1.0.0`). Bump the
  version and the tag together when cutting a release.
- Each locally running bridge checks the remote `VERSION` on
  GitHub (raw.githubusercontent.com, repo `aigc-cto/muse-agent-bridge`,
  branch `main`; override with `BRIDGE_VERSION_REPO` /
  `BRIDGE_VERSION_BRANCH`). No central push server is needed: every
  bridge pulls, so all running bridges converge on the latest release
  within one check interval.
- `scripts/check-and-update.sh` is the periodic job: it checks, and
  when a newer release exists it pulls (fast-forward only, and it
  refuses when the working tree has uncommitted changes, so a local
  edit is never silently overwritten), then restarts the QQ gateway
  daemon (and the Telegram daemon when one is running) so the new
  code takes effect. Runs are logged to
  `~/.local/state/bridge-update.log`; a no-op check is silent.

## Commands

```sh
# Check only: prints {"ok": true, "update_available": bool,
# "local": "1.0.0", "remote": "1.0.1"}.
python3 -m bridge_core.update --check

# Pull the latest code when a newer release exists.
python3 -m bridge_core.update --apply

# Periodic check + self-update (what cron runs).
bash scripts/check-and-update.sh
```

## Releasing a new version

```sh
echo "1.0.1" > VERSION
git add VERSION && git commit -m "Release 1.0.1"
git tag v1.0.1
git push fork main v1.0.1
```

Within one check interval every member's bridge pulls `v1.0.1` and
restarts on the new code. Members do not need to do anything by hand.

## Periodic check

A cron job runs `scripts/check-and-update.sh` every 30 minutes
(`bridge-version-check`). It is a no-op when already up to date.
