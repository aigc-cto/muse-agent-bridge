"""GitHub-based version management for the bridge.

The bridge is versioned on GitHub (``VERSION`` file at the repo root,
``vX.Y.Z`` git tags). Each locally running bridge periodically checks
the remote VERSION and, when a newer release exists, pulls it and
restarts its daemon, so every member's bridge converges on the latest
release without a central push server (2026-12-10 涛爸: 桥在 GitHub
上进行版本管理，本地桥定期检测有无新版本，更新后推送给所有运行
的桥来更新).

Remote source: the ``VERSION`` file on the repo's main branch, fetched
over HTTPS from raw.githubusercontent.com. The repo is configurable
via ``BRIDGE_VERSION_REPO`` (default ``aigc-cto/muse-agent-bridge``);
the branch via ``BRIDGE_VERSION_BRANCH`` (default ``main``).

Usage:
    python3 -m bridge_core.update --check   # print local/remote/available
    python3 -m bridge_core.update --apply   # pull latest code if newer
"""

import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request

DEFAULT_REPO = "aigc-cto/muse-agent-bridge"
DEFAULT_BRANCH = "main"


def _repo_root() -> str:
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def parse_version(text: str) -> tuple[int, int, int]:
    """Parse a ``X.Y.Z`` version string into a comparable tuple."""
    match = re.search(r"(\d+)\.(\d+)\.(\d+)", (text or "").strip())
    if not match:
        raise ValueError(f"not a version: {text!r}")
    return tuple(int(g) for g in match.groups())


def local_version(root: str | None = None) -> str:
    """Read the local VERSION file."""
    root = root or _repo_root()
    with open(os.path.join(root, "VERSION"), encoding="utf-8") as fh:
        return fh.read().strip()


def remote_version(repo: str | None = None,
                   branch: str | None = None,
                   timeout: int = 15) -> str:
    """Fetch the VERSION file from the repo's branch on GitHub."""
    repo = repo or os.environ.get("BRIDGE_VERSION_REPO", DEFAULT_REPO)
    branch = branch or os.environ.get("BRIDGE_VERSION_BRANCH",
                                      DEFAULT_BRANCH)
    url = (f"https://raw.githubusercontent.com/{repo}/{branch}/"
           f"VERSION")
    request = urllib.request.Request(url, headers={
        "User-Agent": "muse-agent-bridge-update-check",
    })
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:
            return resp.read().decode("utf-8").strip()
    except (urllib.error.URLError, OSError, ValueError) as exc:
        raise RuntimeError(f"cannot fetch remote VERSION from {url}: "
                           f"{exc}") from exc


def update_available(root: str | None = None) -> tuple[bool, str, str]:
    """Return (available, local, remote) version strings."""
    local = local_version(root)
    remote = remote_version()
    return parse_version(remote) > parse_version(local), local, remote


def apply_update(root: str | None = None) -> dict:
    """Pull the latest code (fast-forward only). Returns a report dict.

    Refuses to pull when the working tree has uncommitted changes,
    so a local edit is never silently overwritten. Returns
    ``{"ok": bool, "changed": bool, "reason": str}``.
    """
    root = root or _repo_root()
    def _run(*argv: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["git", *argv], cwd=root, capture_output=True, text=True,
            timeout=120)
    status = _run("status", "--porcelain")
    if status.returncode != 0:
        return {"ok": False, "changed": False,
                "reason": "not a git checkout"}
    if status.stdout.strip():
        return {"ok": False, "changed": False,
                "reason": "working tree has uncommitted changes"}
    before = _run("rev-parse", "HEAD")
    pull = _run("pull", "--ff-only")
    if pull.returncode != 0:
        return {"ok": False, "changed": False,
                "reason": f"git pull failed: "
                          f"{(pull.stderr or pull.stdout).strip()[:200]}"}
    after = _run("rev-parse", "HEAD")
    changed = before.stdout.strip() != after.stdout.strip()
    return {"ok": True, "changed": changed,
            "reason": "updated" if changed else "already up to date"}


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if "--check" in args:
        try:
            available, local, remote = update_available()
        except (RuntimeError, ValueError, OSError) as exc:
            print(json.dumps({"ok": False, "error": str(exc)}))
            return 1
        print(json.dumps({
            "ok": True, "update_available": available,
            "local": local, "remote": remote,
        }))
        return 0
    if "--apply" in args:
        try:
            available, local, remote = update_available()
        except (RuntimeError, ValueError, OSError) as exc:
            print(json.dumps({"ok": False, "error": str(exc)}))
            return 1
        if not available:
            print(json.dumps({"ok": True, "changed": False,
                              "local": local, "remote": remote,
                              "reason": "already up to date"}))
            return 0
        result = apply_update()
        result.update({"local": local, "remote": remote})
        print(json.dumps(result))
        return 0 if result.get("ok") else 1
    print("usage: python3 -m bridge_core.update [--check | --apply]",
          file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
