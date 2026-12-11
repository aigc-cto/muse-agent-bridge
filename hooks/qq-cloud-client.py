#!/usr/bin/env python3
"""Terminal client for the cloud QQ bridge API.

Two transports:
- HTTPS direct (preferred when SSH egress is blocked): set
  QQ_BRIDGE_CLOUD_URL=https://<host> and the client connects
  directly, with normal TLS certificate verification and no SSH
  tunnel. Plain HTTP is accepted only for loopback development.
- SSH tunnel (legacy/default): the cloud API binds
  127.0.0.1:18080 on zhimeng-cloud; this client ensures an SSH
  tunnel to 127.0.0.1:18080 locally.

QQ_CLOUD_API_BASE remains as a compatibility alias for the direct
URL. The API token is read from the 0600 file
~/.config/qq-bridge-cloud/api-token and never printed.

Commands:
  health
  claim [--batch-size N]
  reply-cycle EXTERNAL_ID CLAIM_TOKEN   (reply text on stdin)
  done EXTERNAL_ID CLAIM_TOKEN [REASON]
  mesh-send FROM_BOT TO_BOT             (content on stdin)
  mesh-fetch TO_BOT [--limit N]
  mesh-ack TO_BOT ID [ID...]
  c2c-send [--to USER_OPENID]           (text on stdin; default owner)
  keywords
  keyword-add-temp WORD [WORD...] [--source SOURCE]
  keyword-add-permanent WORD [WORD...]
  keyword-feedback relevant|irrelevant WORD [WORD...]

Fence discipline is the server's: a reply-cycle "unknown" outcome
must never be retried by the caller.
"""
import argparse
import http.client
import json
import os
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit

_CLOUD_URL = (os.environ.get("QQ_BRIDGE_CLOUD_URL")
              or os.environ.get("QQ_CLOUD_API_BASE") or "").strip()
API_BASE = (_CLOUD_URL or "http://127.0.0.1:18080").rstrip("/")
DIRECT_MODE = bool(_CLOUD_URL)
TOKEN_FILE = os.path.expanduser(
    os.environ.get("QQ_CLOUD_API_TOKEN_FILE",
                   "~/.config/qq-bridge-cloud/api-token"))
SSH_HOST = os.environ.get("QQ_CLOUD_SSH_HOST", "w3@144.202.122.57")
SSH_KEY = os.path.expanduser(
    os.environ.get("QQ_CLOUD_SSH_KEY", "~/.ssh/id_ed25519"))
BOT = os.environ.get("QQ_CLOUD_BOT", "xiaopingan")


def _api_parts():
    """Validate and split API_BASE.

    Direct mode must use HTTPS (certificate verification stays on);
    plain HTTP is allowed only for a loopback development endpoint.
    Credentials, query strings and fragments are rejected so a token
    can never be smuggled into a URL or access log.
    """
    parts = urlsplit(API_BASE)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise RuntimeError("QQ_BRIDGE_CLOUD_URL must be an http(s) URL")
    if parts.username or parts.password or parts.query or parts.fragment:
        raise RuntimeError(
            "QQ_BRIDGE_CLOUD_URL must not contain credentials, "
            "query or fragment")
    if parts.scheme == "http" and parts.hostname not in (
            "127.0.0.1", "localhost", "::1"):
        raise RuntimeError(
            "QQ_BRIDGE_CLOUD_URL must use https for non-loopback hosts")
    return parts


def _request_path(path):
    prefix = _api_parts().path.rstrip("/")
    return prefix + path if prefix else path


def _port_open(host="127.0.0.1", port=18080):
    try:
        with socket.create_connection((host, port), timeout=1):
            return True
    except OSError:
        return False


_TUNNEL_CHECKED_AT = 0.0


def ensure_tunnel():
    """Start the SSH tunnel if the local API port is not listening.

    The wait loop calls this every 0.2s; a socket connect per call
    wasted a round trip, so a successful check is cached 5s.
    Direct HTTPS mode never starts SSH."""
    if DIRECT_MODE:
        _api_parts()
        return True
    global _TUNNEL_CHECKED_AT
    if time.time() - _TUNNEL_CHECKED_AT < 5:
        return True
    if _port_open():
        _TUNNEL_CHECKED_AT = time.time()
        return True
    cmd = [
        "ssh", "-fN", "-i", SSH_KEY,
        "-o", "IdentitiesOnly=yes",
        "-o", "ExitOnForwardFailure=yes",
        "-o", "ServerAliveInterval=30",
        "-o", "ServerAliveCountMax=3",
        "-o", "StrictHostKeyChecking=accept-new",
        "-L", "127.0.0.1:18080:127.0.0.1:18080",
        SSH_HOST,
    ]
    try:
        subprocess.run(cmd, timeout=20, check=False,
                       stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL)
    except (OSError, subprocess.TimeoutExpired):
        return False
    for _ in range(20):
        if _port_open():
            _TUNNEL_CHECKED_AT = time.time()
            return True
        time.sleep(0.25)
    return False


_TOKEN_CACHE = {"mtime": None, "value": ""}


def _token():
    try:
        mtime = os.path.getmtime(TOKEN_FILE)
    except OSError:
        mtime = None
    if _TOKEN_CACHE["value"] and _TOKEN_CACHE["mtime"] == mtime:
        return _TOKEN_CACHE["value"]
    with open(TOKEN_FILE, encoding="utf-8") as handle:
        value = handle.read().strip()
    _TOKEN_CACHE.update(mtime=mtime, value=value)
    return value


_CONN_LOCAL = threading.local()


def _connection():
    """Persistent HTTP(S) connection (keep-alive).

    The wait loop claims every 0.2s; a fresh TCP/TLS+HTTP handshake
    per call wasted a round trip each time. One connection per
    endpoint is reused; it is dropped and rebuilt on any transport
    error. HTTPS uses the system trust store and hostname checks.
    """
    parts = _api_parts()
    port = parts.port or (443 if parts.scheme == "https" else 80)
    key = (parts.scheme, parts.hostname, port)
    conn = getattr(_CONN_LOCAL, "conn", None)
    if conn is None or getattr(_CONN_LOCAL, "key", None) != key:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        if parts.scheme == "https":
            conn = http.client.HTTPSConnection(
                parts.hostname, port, timeout=30,
                context=ssl.create_default_context())
        else:
            conn = http.client.HTTPConnection(
                parts.hostname, port, timeout=30)
        _CONN_LOCAL.conn = conn
        _CONN_LOCAL.key = key
    return conn


def call(method, path, body=None, timeout=None):
    """One API call on the keep-alive connection.

    ``timeout`` (seconds) overrides the socket timeout for this
    call — long-poll claim holds up to 25s server side, so the
    socket must outwait it plus margin or every idle cycle would
    tear the connection down and re-handshake (the high-frequency
    reconnect / egress-approval churn this replaces)."""
    if not ensure_tunnel():
        raise RuntimeError("cloud API endpoint unavailable")
    data = None
    headers = {"Authorization": "Bearer " + _token(),
               "Connection": "keep-alive"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    for attempt in (1, 2):
        try:
            conn = _connection()
            if timeout is not None:
                conn.timeout = timeout
                if conn.sock is not None:
                    conn.sock.settimeout(timeout)
            conn.request(method, _request_path(path), body=data,
                         headers=headers)
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", "replace")
            try:
                return json.loads(raw)
            except ValueError:
                return {"ok": False, "stage": "http", "status": resp.status}
        except (http.client.HTTPException, OSError):
            _CONN_LOCAL.conn = None
            _CONN_LOCAL.key = None
            # Only idempotent GETs retry on a fresh connection; a
            # POST (claim/reply-cycle) whose outcome is unknown is
            # never silently re-sent (fence discipline).
            if method != "GET" or attempt == 2:
                raise


def stream_events(bot=None, max_seconds=25.0, timeout=35.0):
    """SSE push stream (优化三件套之推送): yields wake dicts the
    instant the server sees claimable pending/mesh for this bot.
    One dedicated connection per 25s cycle (under proxy timeouts);
    caller reconnects and falls back to long-poll claim after
    repeated failures. Raises on transport/HTTP error."""
    if not ensure_tunnel():
        raise RuntimeError("cloud API endpoint unavailable")
    parts = _api_parts()
    port = parts.port or (443 if parts.scheme == "https" else 80)
    if parts.scheme == "https":
        conn = http.client.HTTPSConnection(
            parts.hostname, port, timeout=timeout,
            context=ssl.create_default_context())
    else:
        conn = http.client.HTTPConnection(
            parts.hostname, port, timeout=timeout)
    path = _request_path(
        "/v1/events?bot=%s&max_seconds=%s"
        % (bot or BOT, max(0.1, min(float(max_seconds), 25.0))))
    try:
        conn.request("GET", path, headers={
            "Authorization": "Bearer " + _token(),
            "Accept": "text/event-stream",
            "Connection": "close",
        })
        resp = conn.getresponse()
        if resp.status != 200:
            resp.read()
            raise RuntimeError(
                "events stream HTTP %s" % resp.status)
        event = None
        while True:
            line = resp.readline()
            if not line:
                return
            text = line.decode("utf-8", "replace").strip()
            if text.startswith("event:"):
                event = text.split(":", 1)[1].strip()
            elif text.startswith("data:") and event == "wake":
                try:
                    yield json.loads(text.split(":", 1)[1].strip())
                except ValueError:
                    pass
                event = None
    finally:
        try:
            conn.close()
        except Exception:
            pass


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("health")
    p = sub.add_parser("claim")
    p.add_argument("--batch-size", type=int, default=5)
    p.add_argument("--wait-seconds", type=float, default=0,
                   help="long-poll hold, server caps at 25")
    sub.add_parser("renew")  # stdin JSON {external_ids, claim_token}
    p = sub.add_parser("reply-cycle")
    p.add_argument("external_id")
    p.add_argument("claim_token")
    p = sub.add_parser("done")
    p.add_argument("external_id")
    p.add_argument("claim_token")
    p.add_argument("reason", nargs="?", default="done")
    p = sub.add_parser("mesh-send")
    p.add_argument("from_bot")
    p.add_argument("to_bot")
    p = sub.add_parser("mesh-fetch")
    p.add_argument("to_bot")
    p.add_argument("--limit", type=int, default=20)
    p = sub.add_parser("c2c-send")
    p.add_argument("--to", default=None,
                   help="registered owner/contact openid; default owner")
    p = sub.add_parser("mesh-ack")
    p.add_argument("to_bot")
    p.add_argument("ids", nargs="+", type=int)
    sub.add_parser("keywords")
    p = sub.add_parser("keyword-add-temp")
    p.add_argument("words", nargs="+")
    p.add_argument("--source", default="agent-cli")
    p = sub.add_parser("keyword-add-permanent")
    p.add_argument("words", nargs="+")
    p = sub.add_parser("keyword-feedback")
    p.add_argument("verdict", choices=("relevant", "irrelevant"))
    p.add_argument("words", nargs="+")
    args = parser.parse_args(argv)

    if args.cmd == "health":
        result = call("GET", "/v1/health")
    elif args.cmd == "claim":
        wait = max(0.0, min(args.wait_seconds, 25.0))
        result = call("POST", "/v1/claim",
                      {"bot": BOT, "batch_size": args.batch_size,
                       "wait_seconds": wait},
                      timeout=wait + 15)
    elif args.cmd == "renew":
        # Claim token via stdin, never argv (visible in ps).
        req = json.loads(sys.stdin.read() or "{}")
        result = call("POST", "/v1/renew", {
            "bot": BOT, "external_ids": req.get("external_ids") or [],
            "claim_token": req.get("claim_token"),
        })
    elif args.cmd == "reply-cycle":
        result = call("POST", "/v1/reply-cycle", {
            "bot": BOT, "external_id": args.external_id,
            "claim_token": args.claim_token, "text": sys.stdin.read(),
        })
    elif args.cmd == "done":
        result = call("POST", "/v1/done", {
            "bot": BOT, "external_id": args.external_id,
            "claim_token": args.claim_token, "reason": args.reason,
        })
    elif args.cmd == "mesh-send":
        result = call("POST", "/v1/bot-message", {
            "from_bot": args.from_bot, "to_bot": args.to_bot,
            "content": sys.stdin.read().strip(), "kind": "sync",
        })
    elif args.cmd == "mesh-fetch":
        result = call("POST", "/v1/bot-message/fetch",
                      {"to_bot": args.to_bot, "limit": args.limit})
    elif args.cmd == "c2c-send":
        body = {"bot": BOT, "text": sys.stdin.read().strip()}
        if args.to:
            body["user_openid"] = args.to
        result = call("POST", "/v1/c2c-send", body)
    elif args.cmd == "mesh-ack":
        result = call("POST", "/v1/bot-message/ack",
                      {"to_bot": args.to_bot, "ids": args.ids})
    elif args.cmd == "keywords":
        result = call("GET", "/v1/keywords?bot=" + BOT)
    elif args.cmd == "keyword-add-temp":
        result = call("POST", "/v1/keywords/temp", {
            "bot": BOT, "words": args.words, "source": args.source})
    elif args.cmd == "keyword-add-permanent":
        result = call("POST", "/v1/keywords/permanent", {
            "bot": BOT, "words": args.words})
    elif args.cmd == "keyword-feedback":
        result = call("POST", "/v1/keywords/feedback", {
            "bot": BOT, "words": args.words,
            "relevant": args.verdict == "relevant"})
    else:  # pragma: no cover
        result = {"ok": False}
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get("ok", True) else 1


if __name__ == "__main__":
    raise SystemExit(main())
