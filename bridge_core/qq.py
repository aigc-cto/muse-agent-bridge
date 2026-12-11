"""QQ adapter for the bridge (platform ``"qq"``).

Transport (verified 2026-12-10, do not re-derive): the official botpy SDK's
aiohttp WebSocket cannot traverse this VM's egress proxy (SSL
WRONG_VERSION_NUMBER even with trust_env forced), so the gateway transport
here is the verified raw stack: ``urllib`` for REST and ``websocket-client``
for the gateway WebSocket. Message handling, intents and rate-limit logic
follow the official botpy / OpenClaw QQ plugin patterns; only the transport
is raw. botpy is NOT imported and is NOT required to run this adapter.

Runtime shape (per-member local, one bot per process, no central server):
  ``python3 -m bridge_core.qq``  (no args)
    Runs the gateway daemon: connects with the bot's AppID + AppSecret,
    receives group messages and C2C private messages, enqueues them into
    the bridge's shared state/queue, claims a batch when one is ready and
    prints the wake payload JSON (one line) to stdout for the launcher to
    pick up. Reconnects automatically (Resume first, then fresh Identify).
    Group intake is full-enqueue with a ``mentioned`` flag (v1.0.6 @/name,
    v1.0.8 + context): every group message is queued as context; @-mentions,
    name-addressed messages and context-directed messages (no @, no name,
    but the recent thread shows the message is aimed at the bot) are
    claimed, and only those that need a reply are woken (three-step rule:
    recognise → evaluate → decide). Non-owner messages settle briefly
    so a same-sender burst merges into one wake (v1.0.8 coalescing);
    the owner's messages claim immediately on arrival.
  ``python3 -m bridge_core.qq --verify``
    Connects, waits for READY, prints the handshake result and exits.
    Does not send any message.
  ``python3 -m bridge_core.qq --send-fenced <external id> <claim token>``
    Reads the reply text from stdin and sends it via the QQ API, after
    fencing the item (mark_sending) exactly like the Telegram adapter.
    The bot must be online (daemon running) for the send to be accepted.
  ``python3 -m bridge_core.qq --sending | --replied | --done | --release
  | --send-failed | --purge-expired | --adopt <owner openid>``
    Operator commands on the shared queue, same semantics as Telegram's.

Credentials: AppID is passed per call (env ``QQ_BRIDGE_APP_ID`` or
``--app-id``). AppSecret is read ONLY from ``~/.config/qq-bot/app-secret``
(0600) at runtime. Never from the vault surrogate (proven to corrupt long
secrets). Never written to code, docs, logs, or the repo.

QQ identifiers: chat ids are ``group_openid`` (group) / ``user_openid``
(C2C) strings, not numeric chat numbers. The queue item's ``external_id``
is the QQ message id, which is also the ``msg_id`` used for a passive reply.

Intents: only the minimum the bot has enabled, bits 0 and 25
(``guilds`` + ``public_messages``, value 33554433). Subscribing to intents
the bot has not enabled (bits 26, 27, 4) makes the gateway reject Identify
with op 9 (invalid session). The gateway delivers group @-mentions,
full group messages and C2C under these intents; this adapter handles
all three (GROUP_AT_MESSAGE_CREATE, GROUP_MESSAGE_CREATE,
C2C_MESSAGE_CREATE).

Rate limits (QQ, per bot): passive group reply 5/min, proactive group
10/min, proactive C2C 1/day. Passive C2C replies are capped at 5/min as a
defensive bound (the documented constraint is the 5-minute reply window).
Sends are fenced first (mark_sending) and rate-checked before the API call;
a refused send leaves the item claimed for a later retry, never lost.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import fcntl
import json
import os
import re
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

try:
    import websocket  # websocket-client, installed with --user
except ImportError:  # pragma: no cover - import path is environment-specific
    websocket = None  # type: ignore[assignment]

from . import queue as queue_core
from . import checkpoint as checkpoint_mod
from . import inbound as inbound_mod
from . import keywords as keywords_mod
from .store import JsonStateStore

PLATFORM = "qq"

# --- QQ API endpoints (api.sgroup.qq.com; token endpoint is bots.qq.com) ---
TOKEN_URL = "https://bots.qq.com/app/getAppAccessToken"
GATEWAY_URLS = [
    "https://api.sgroup.qq.com/gateway",
    "https://api.bot.qq.com/gateway",
]
API_BASE = "https://api.sgroup.qq.com"
ALLOWED_HOSTS = {"bots.qq.com", "api.sgroup.qq.com", "api.bot.qq.com"}

SECRET_FILE = os.path.expanduser("~/.config/qq-bot/app-secret")

# Intent bits the bot has enabled (minimum). Do not add 26/27/4 unless the
# bot enables them, or the gateway rejects Identify with op 9.
INTENTS = (1 << 0) | (1 << 25)  # 33554433

# Gateway op codes (QQ Bot API, same as botpy's BotWebSocket).
OP_DISPATCH = 0
OP_HEARTBEAT = 1
OP_IDENTIFY = 2
OP_RESUME = 6
OP_RECONNECT = 7
OP_INVALID_SESSION = 9
OP_HELLO = 10
OP_HEARTBEAT_ACK = 11

# Dispatch event types this adapter handles.
EV_GROUP_AT = "GROUP_AT_MESSAGE_CREATE"
EV_GROUP = "GROUP_MESSAGE_CREATE"
EV_C2C = "C2C_MESSAGE_CREATE"

# Rate limits: (max sends, window seconds) per (scope, kind).
RATE_LIMITS = {
    ("group", "passive"): (5, 60),
    ("group", "proactive"): (10, 60),
    ("c2c", "passive"): (5, 60),
    ("c2c", "proactive"): (1, 86400),
}

DEFAULT_HEARTBEAT_INTERVAL = 45.0
RECONNECT_BACKOFF_BASE = 2.0
RECONNECT_BACKOFF_MAX = 60.0

GREETING_WORDS = {
    "hi", "hello", "hey", "你好", "您好", "在吗", "在么", "在", "早", "早上好",
    "中午好", "下午好", "晚上好", "晚安", "谢谢", "感谢", "拜拜", "再见",
    "辛苦了", "收到", "好的", "ok", "OK", "嗯", "嗯嗯", "哈哈", "😀",
}


class QQError(RuntimeError):
    """A QQ-side or transport failure (never carries a credential)."""


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise RuntimeError("redirect refused, verify the endpoint")


# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------

def read_app_secret() -> str:
    """Read the AppSecret from the 0600 file. Never from the vault."""
    try:
        with open(SECRET_FILE, "r", encoding="utf-8") as handle:
            secret = handle.read().strip()
    except OSError as exc:
        raise QQError(f"cannot read secret file {SECRET_FILE}: {exc}") from exc
    if not secret:
        raise QQError(f"secret file {SECRET_FILE} is empty")
    return secret


def read_app_id(explicit: str | None = None) -> str:
    """AppID from the CLI arg, else env QQ_BRIDGE_APP_ID."""
    app_id = explicit or os.environ.get("QQ_BRIDGE_APP_ID") or ""
    app_id = app_id.strip()
    if not app_id:
        raise QQError(
            "no AppID: pass --app-id or set QQ_BRIDGE_APP_ID "
            "(the bot's public AppID; the secret comes from the 0600 file)"
        )
    return app_id


def state_path() -> str:
    """Shared queue state. Same file as Telegram by default so the queue,
    claim and discipline are one shared flow, keyed by platform."""
    return (
        os.environ.get("QQ_BRIDGE_STATE_PATH")
        or os.environ.get("TELEGRAM_BRIDGE_STATE_PATH")
        or os.path.join(os.path.dirname(__file__), "state.json")
    )


def rate_path() -> str:
    """Rate-limit state file, kept next to the queue state file."""
    return state_path() + ".qq-rate.json"


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


# --------------------------------------------------------------------------
# REST (urllib — the verified transport; no aiohttp/botpy here)
# --------------------------------------------------------------------------


def local_version() -> str:
    """Bridge version, from the VERSION file next to bridge_core."""
    try:
        with open(
            os.path.join(os.path.dirname(os.path.dirname(__file__)),
                         "VERSION"),
            "r", encoding="utf-8",
        ) as handle:
            return handle.read().strip()
    except OSError:
        return "unknown"

def _http_json(url: str, *, method: str = "GET", body: dict | None = None,
               headers: dict | None = None, timeout: float = 30.0) -> dict:
    host = urllib.parse.urlparse(url).hostname or ""
    if host.lower() not in ALLOWED_HOSTS:
        raise QQError(f"refusing request to unexpected host {host!r}")
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    try:
        with urllib.request.build_opener(NoRedirect()).open(
            req, timeout=timeout
        ) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:300]
        raise QQError(f"HTTP {exc.code} from {url}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise QQError(f"network failure for {url}: {exc}") from exc


def get_access_token(app_id: str, secret: str) -> tuple[str, int]:
    """Exchange AppID + AppSecret for an access token (7200s).

    Returns (access_token, expires_in). The token is used as
    ``Authorization: QQBot <access_token>``. Never logged.
    """
    result = _http_json(
        TOKEN_URL, method="POST",
        body={"appId": app_id, "clientSecret": secret},
    )
    token = result.get("access_token")
    if not token:
        raise QQError(f"token call failed: {json.dumps(result)[:300]}")
    return token, int(result.get("expires_in") or 7200)


# Access-token cache (latency fix): one token per AppID, refreshed
# 300s before expires_in runs out, instead of a fresh token exchange
# on every reply/placeholder/command send. The token value is never
# logged or persisted; it lives only in this process's memory.
_TOKEN_CACHE: dict = {}
_TOKEN_CACHE_LOCK = threading.Lock()


def cached_access_token(app_id: str, secret: str, *,
                        force: bool = False) -> str:
    now = time.time()
    with _TOKEN_CACHE_LOCK:
        entry = _TOKEN_CACHE.get(app_id)
        if not force and entry and entry[1] > now:
            return entry[0]
        token, expires_in = get_access_token(app_id, secret)
        ttl = max(60.0, float(expires_in) - 300.0)
        _TOKEN_CACHE[app_id] = (token, now + ttl)
        return token


def get_gateway_url(access_token: str) -> str:
    """GET /gateway; returns the wss:// gateway URL."""
    headers = {"Authorization": f"QQBot {access_token}"}
    last_error: Exception | None = None
    for url in GATEWAY_URLS:
        try:
            result = _http_json(url, headers=headers)
            ws_url = result.get("url")
            if ws_url:
                return ws_url
            last_error = QQError(f"gateway call returned no url: {result}")
        except QQError as exc:
            last_error = exc
    raise QQError(f"gateway call failed: {last_error}")


def _auth_headers(access_token: str) -> dict:
    return {"Authorization": f"QQBot {access_token}"}


def api_post(path: str, access_token: str, body: dict) -> dict:
    """POST a JSON body to the QQ Bot API (api.sgroup.qq.com)."""
    return _http_json(
        API_BASE + path, method="POST", body=body,
        headers=_auth_headers(access_token),
    )


# --------------------------------------------------------------------------
# Send layer: mention() + msg_type (v1.0.6)
#
# Replying to someone's question must @ them, or they never see the
# reply (涛爸 2026-12-11 03:57: 「你@他，否则他看不到回复」). The
# send functions build the @ marker themselves — callers pass the
# openid, never hand-write <@...> in the text.
#
# @ rendering needs msg_type 2 (markdown). msg_type 0 (plain text)
# renders an @ as the raw number string — a confirmed bug
# (曦仔 2026-12-10 22:43, msg_type 2 tested); only msg_type 2 makes
# the @ a real mention with a reminder. msg_type 2 is therefore the
# default for text sends; QQ_BRIDGE_MSG_TYPE=0 switches back to
# plain text. NOTE: 涛爸 has not yet personally confirmed 曦仔's
# msg_type 2 render test — this default is set on 涛爸's 「马上」 fix
# order for the @ problem, and is called final only once he confirms
# the rendering. Image sends (msg_type 7) are untouched.
#
# msg_type 2 body shape (v1.0.7 fix): the QQ API takes the text in
# ``markdown.content``, NOT in a top-level ``content`` field — that
# field is only valid for msg_type 0. v1.0.6 sent
# {"msg_type": 2, "content": "..."} and the API rejected every plain
# text send with HTTP 400 「无效 markdown content」 (code 40034011);
# 涛爸's 04:19 name-mention reply got stuck in sending for exactly
# this reason. Correct shape (three independent sources agree —
# Koishi docs, DSH hub plugin docs, linux.do guide):
# {"msg_type": 2, "markdown": {"content": "..."}}.
# Plain text is valid markdown content (markdown is a superset of
# plain text), so no escaping is needed. _text_body() builds the
# body per msg_type so no caller can get the shape wrong again.
# --------------------------------------------------------------------------

def default_msg_type() -> int:
    """msg_type for text sends: 2 (markdown) unless
    QQ_BRIDGE_MSG_TYPE overrides it (0 = plain text)."""
    return _env_int("QQ_BRIDGE_MSG_TYPE", 2)


def _text_body(content: str, msg_type: int, msg_seq: int) -> dict:
    """Request body for a text send, shaped per msg_type.

    msg_type 2 (markdown): {"msg_type": 2, "markdown": {"content": ...}}.
    msg_type 0 (plain text): {"msg_type": 0, "content": ...}.
    A top-level "content" with msg_type 2 is rejected by the API
    (HTTP 400 无效 markdown content) — see the v1.0.7 fix note above.
    """
    body: dict = {"msg_type": msg_type, "msg_seq": msg_seq}
    if msg_type == 2:
        body["markdown"] = {"content": content}
    else:
        body["content"] = content
    return body


def mention(openid: str) -> str:
    """@ marker for a group member, by group member_openid (NOT the
    READY user id — the two differ; the gateway marks the bot's own
    mention with is_you=true and its id is the member_openid).
    Renders as a real @ mention under msg_type 2; under msg_type 0
    it is plain text (see default_msg_type)."""
    return f"<@!{openid}>"


def _already_mentions(text: str, openid: str) -> bool:
    """True when the text already @-mentions this openid, so the
    send layer must not add a second marker."""
    if not text or not openid:
        return False
    oid = str(openid)
    return f"<@!{oid}>" in text or f"<@{oid}>" in text


def _dedupe_mention_markers(content: str, openid: str) -> str:
    """Keep only the first structured @ marker for ``openid``."""
    seen = False
    pattern = re.compile(r"<@!?" + re.escape(str(openid)) + r">")

    def replace(match):
        nonlocal seen
        if seen:
            return ""
        seen = True
        return match.group(0)

    deduped = pattern.sub(replace, str(content or ""))
    return re.sub(r"[ \t]{2,}", " ", deduped).strip() if seen else deduped


def _with_mentions(content: str, mentions) -> str:
    """Prepend each missing @ marker once.

    Duplicate openids in ``mentions``, markers already present in
    the body, and repeated markers in the body are all collapsed;
    this prevents rendered replies such as ``@曦仔 @曦仔`` when the
    agent text and the send layer both add the same mention.
    """
    if not mentions:
        return content
    unique = []
    for raw in mentions:
        openid = str(raw or "").strip()
        if openid and openid not in unique:
            unique.append(openid)
    body = str(content or "")
    for openid in unique:
        body = _dedupe_mention_markers(body, openid)
    missing = [openid for openid in unique
               if not _already_mentions(body, openid)]
    prefix = " ".join(mention(openid) for openid in missing)
    if not prefix:
        return body
    return f"{prefix} {body}" if body else prefix


def _reply_reference_snippet(item: dict | None) -> str:
    """Short, readable key fragment of the message being replied to.

    The send layer prefixes every fenced reply (and its claim-time
    placeholder) with ``回你上一条「…」：`` so a reply can never be
    mistaken for an answer to a different message （涛爸 2026-12-11:
    「你这个回复时回我哪一个？」).  Structured @ markers and a
    leading hand-typed @ of this bot are addressing evidence, not
    content, so they are stripped from the fragment.
    """
    text = str((item or {}).get("text") or "")
    text = re.sub(r"<@[^>]+>", " ", text)
    for name in bot_names():
        if name:
            text = re.sub(
                r"^\s*[@＠]\s*" + re.escape(str(name))
                + r"[\s，：:、]*", "", text, count=1)
    text = " ".join(text.split())
    text = text.replace("`", "'").replace("「", "『").replace("」", "』")
    if not text:
        return "图片消息" if (item or {}).get("images") else "这条消息"
    if len(text) > 36:
        text = text[:36].rstrip() + "…"
    return text


def _labelled_reply_text(item: dict | None, text: str) -> str:
    """Prefix ``text`` with the original-message label, once only."""
    body = str(text or "")
    sender_name = str((item or {}).get("sender_name") or "").strip()
    if sender_name:
        # The send layer adds one structured @ for the sender. Drop
        # leading hand-typed copies of that same @ (including after
        # an existing structured marker) so it never renders twice.
        textual = r"[@＠]\s*" + re.escape(sender_name) + r"[\s，：:、]*"
        body = re.sub(r"^\s*(?:" + textual + r")+", "", body)
        body = re.sub(
            r"^(\s*(?:<@[^>]+>\s*)+)(?:" + textual + r")+",
            r"\1", body)
    if re.match(r"^\s*(?:<@[^>]+>\s*)*回你(上一条|这条)|"
                r"^\s*(?:<@[^>]+>\s*)*回「", body):
        return body
    label = f"回你上一条「{_reply_reference_snippet(item)}」："
    mention_prefix = re.match(r"^(\s*(?:<@[^>]+>\s*)+)(.*)$",
                              body, re.S)
    if mention_prefix:
        return (f"{mention_prefix.group(1)}{label}"
                f"{mention_prefix.group(2)}")
    return f"{label}{body}" if body else label.rstrip("：")


def send_group_message(access_token: str, group_openid: str, content: str,
                       msg_id: str | None = None, msg_seq: int = 1,
                       mentions=None, msg_type: int | None = None) -> dict:
    """POST /v2/groups/{group_openid}/messages.

    With ``msg_id`` this is a passive reply to that message (valid 5 min,
    rate 5/min). Without it, a proactive group message (rate 10/min).
    ``mentions`` (list of group member_openids) is @-prepended to the
    content via :func:`mention` — replying to someone's question @'s
    them so they see it. ``msg_type`` defaults to
    :func:`default_msg_type` (2, markdown; 0 = plain text via
    QQ_BRIDGE_MSG_TYPE=0). The body is shaped per msg_type by
    :func:`_text_body` (msg_type 2 carries ``markdown.content``).
    Returns the created message object
    (has ``id``). The bot must be online (gateway connected) for the
    send to be accepted.
    """
    body: dict = _text_body(
        _with_mentions(content, mentions),
        default_msg_type() if msg_type is None else msg_type,
        msg_seq,
    )
    if msg_id:
        body["msg_id"] = msg_id
    return api_post(f"/v2/groups/{group_openid}/messages", access_token, body)


def send_c2c_message(access_token: str, user_openid: str, content: str,
                     msg_id: str | None = None, msg_seq: int = 1,
                     mentions=None, msg_type: int | None = None) -> dict:
    """POST /v2/users/{openid}/messages. Same passive/proactive split as
    group; proactive C2C is 1/day, so the CLI path is always a passive
    reply (msg_id set). ``mentions`` is accepted for symmetry but
    ignored: there is nobody to @ in a private chat. ``msg_type``
    defaults to :func:`default_msg_type` (2, markdown). The body is
    shaped per msg_type by :func:`_text_body`."""
    body: dict = _text_body(
        content,
        default_msg_type() if msg_type is None else msg_type,
        msg_seq,
    )
    if msg_id:
        body["msg_id"] = msg_id
    return api_post(f"/v2/users/{user_openid}/messages", access_token, body)


# --------------------------------------------------------------------------
# Rich media (images): upload first, then send msg_type 7 with file_info.
# QQ caps a single image at 3MB; the upload endpoint takes base64.
# --------------------------------------------------------------------------

MAX_IMAGE_BYTES = 3 * 1024 * 1024

# Inbound images (v1.0.5): at most this many attachments per message are
# downloaded; the rest are recorded as skipped. The per-image size cap
# mirrors the 3MB send cap.
MAX_IMAGES_PER_MESSAGE = 5

# Filename extensions that count as an image when content_type is
# missing or generic. A content_type starting with "image/" also counts.
IMAGE_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp", ".heic", ".heif",
}

# Host suffixes allowed for attachment downloads (QQ/Tencent CDNs
# only). Attachment URLs come from the gateway payload, but a crafted
# URL must never turn the downloader into an open proxy.
ATTACHMENT_URL_HOST_SUFFIXES = (
    ".qq.com", ".qq.com.cn", ".qpic.cn", ".gtimg.cn", ".myqcloud.com",
)

# file_type for the /files upload endpoint: 1 image, 2 video, 3 voice,
# 4 generic file.
FILE_TYPE_IMAGE = 1


def upload_file(access_token: str, target_openid: str, is_group: bool,
                file_path: str, file_type: int = FILE_TYPE_IMAGE) -> str:
    """Upload a local file, return its ``file_info`` string.

    POST /v2/users/{openid}/files (C2C) or /v2/groups/{group_openid}/files
    (group) with ``{"file_type": ..., "file_data": "<base64>",
    "srv_send_msg": false}``. ``srv_send_msg`` false means "upload only,
    do not send yet" — the caller sends msg_type 7 with the file_info.
    Raises QQError on a missing/oversize file or a failed upload.
    """
    if not os.path.isfile(file_path):
        raise QQError(f"image file not found: {file_path}")
    size = os.path.getsize(file_path)
    if size > MAX_IMAGE_BYTES:
        raise QQError(
            f"image too large: {size} bytes (QQ cap {MAX_IMAGE_BYTES})"
        )
    with open(file_path, "rb") as handle:
        file_data = base64.b64encode(handle.read()).decode("ascii")
    kind = "groups" if is_group else "users"
    result = api_post(
        f"/v2/{kind}/{target_openid}/files", access_token,
        {"file_type": file_type, "file_data": file_data,
         "srv_send_msg": False},
    )
    file_info = result.get("file_info")
    if not file_info:
        raise QQError(
            f"upload returned no file_info: {json.dumps(result)[:300]}"
        )
    return file_info


def send_group_image(access_token: str, group_openid: str, file_info: str,
                     content: str | None = None,
                     msg_id: str | None = None, msg_seq: int = 1) -> dict:
    """POST /v2/groups/{group_openid}/messages with msg_type 7 (media).

    ``content`` is an optional caption. With ``msg_id`` this is a passive
    reply; without it, a proactive group message."""
    body: dict = {
        "msg_type": 7, "media": {"file_info": file_info},
        "msg_seq": msg_seq,
    }
    if content:
        body["content"] = content
    if msg_id:
        body["msg_id"] = msg_id
    return api_post(f"/v2/groups/{group_openid}/messages", access_token, body)


def send_c2c_image(access_token: str, user_openid: str, file_info: str,
                   content: str | None = None,
                   msg_id: str | None = None, msg_seq: int = 1) -> dict:
    """POST /v2/users/{openid}/messages with msg_type 7 (media).

    Same passive/proactive split as the text path; the CLI path is always
    a passive reply (msg_id set)."""
    body: dict = {
        "msg_type": 7, "media": {"file_info": file_info},
        "msg_seq": msg_seq,
    }
    if content:
        body["content"] = content
    if msg_id:
        body["msg_id"] = msg_id
    return api_post(f"/v2/users/{user_openid}/messages", access_token, body)


# --------------------------------------------------------------------------
# Inbound images (v1.0.5): the gateway delivers a picture message with an
# `attachments` list on the dispatch `d` (botpy MessageAttachment /
# QQ open-message shape — verified against botpy 1.2.1's Attachment
# type and three independent SDKs, all agreeing on the fields; the
# exact live-payload shape is still to be confirmed from one real
# image message, so every field here is read defensively):
#   [{content_type, filename, url, size, width, height, ...}]
# `url` is host+path without a scheme (https:// is added) or a full
# https URL. Group and C2C share the shape. Files land under
# ~/.local/state/qq-bridge/images/YYYY-MM-DD/ (home persists across
# VM replacements; never /tmp). Only metadata + the local path are
# stored on the queue item — never the image bytes.
# --------------------------------------------------------------------------

def default_image_dir() -> str:
    """Local download dir for inbound images. Overridable with
    QQ_BRIDGE_IMAGE_DIR (tests point it at a temp dir)."""
    return os.environ.get("QQ_BRIDGE_IMAGE_DIR") or os.path.expanduser(
        "~/.local/state/qq-bridge/images")


def _sanitize_filename(name: str, fallback: str) -> str:
    """Strip directories and unsafe characters from an attachment
    filename so it can never escape the image dir."""
    base = os.path.basename((name or "").strip()) or fallback
    base = re.sub(r"[^A-Za-z0-9_.\-]+", "_", base)
    base = base.strip("._") or fallback
    if len(base) > 100:
        stem, dot, ext = base.rpartition(".")
        base = (stem[:90] + dot + ext) if dot else base[:100]
    return base


def _is_image_attachment(content_type: str, filename: str) -> bool:
    """True when an attachment looks like an image (content_type or
    filename extension). Anything else is recorded, not downloaded."""
    if (content_type or "").strip().lower().startswith("image/"):
        return True
    ext = os.path.splitext((filename or "").lower())[1]
    return ext in IMAGE_EXTENSIONS


def normalize_attachment_url(url) -> str | None:
    """Attachment `url` is host+path without a scheme in the gateway
    payload (botpy's MessageAttachment.download does https://{url});
    some payloads may already carry https://. Returns a full https
    URL, or None when the value is empty/unusable."""
    raw = (url or "").strip() if isinstance(url, str) else ""
    if not raw:
        return None
    if raw.startswith("https://"):
        return raw
    if raw.startswith("http://"):
        return "https://" + raw[len("http://"):]
    if raw.startswith("//"):
        return "https:" + raw
    return "https://" + raw


def _attachment_url_allowed(url: str) -> bool:
    """SSRF guard: only https URLs on QQ/Tencent CDN hosts."""
    try:
        parsed = urllib.parse.urlparse(url)
    except ValueError:
        return False
    if parsed.scheme != "https":
        return False
    host = (parsed.hostname or "").lower()
    if not host:
        return False
    return any(
        host == suffix.lstrip(".") or host.endswith(suffix)
        for suffix in ATTACHMENT_URL_HOST_SUFFIXES
    )


class _AllowlistedRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Follow redirects only onto allowlisted QQ/Tencent hosts.

    Every hop is revalidated (MuseConnect-inspired): the target is
    resolved against the current URL first, so a relative redirect
    cannot smuggle an unchecked host past the allowlist, and the
    hop count is capped well below urllib's default.
    """

    max_redirections = 4

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        resolved = urllib.parse.urljoin(req.full_url, newurl)
        if not _attachment_url_allowed(resolved):
            raise QQError(
                "refusing redirect to non-QQ host: "
                f"{urllib.parse.urlparse(resolved).hostname}"
            )
        return super().redirect_request(
            req, fp, code, msg, headers, resolved)


# Regional mirrors of QQ's NT multimedia CDN. Verified 2026-12-11
# with a real group image (32,146B PNG): the bare host
# multimedia.nt.qq.com.cn blackholes requests from this VM's egress
# (TLS completes through the proxy, then 0 bytes for 90s+), while the
# same signed path on hk./gz. mirrors downloads in ~1.3-1.8s. The
# rkey signature is host-agnostic, so swapping only the host is safe.
MULTIMEDIA_CDN_HOST = "multimedia.nt.qq.com.cn"
MULTIMEDIA_CDN_MIRRORS = ("hk.multimedia.nt.qq.com.cn",
                          "gz.multimedia.nt.qq.com.cn")


def _attachment_url_candidates(url: str) -> list:
    """Download URLs to try, in order. For the NT multimedia CDN the
    regional mirrors come first (the bare host blackholes overseas
    egress — see above) and the original URL last; every other host
    is tried as-is only. All candidates stay on allowlisted hosts."""
    parsed = urllib.parse.urlparse(url)
    if (parsed.hostname or "").lower() != MULTIMEDIA_CDN_HOST:
        return [url]
    candidates = [
        urllib.parse.urlunparse(parsed._replace(netloc=host))
        for host in MULTIMEDIA_CDN_MIRRORS
    ]
    candidates.append(url)
    return candidates


def download_attachment(url: str, dest_path: str,
                        access_token: str | None = None,
                        timeout: float = 30.0) -> dict:
    """Download one attachment URL to dest_path (0600, atomic rename).

    QQ's multimedia CDN (multimedia.nt.qq.com.cn) requires the bot's
    access token (``Authorization: QQBot <token>``); other QQ CDNs
    serve without it, so a 401/403 with the header retries once
    without it. Multimedia URLs are tried on regional mirrors first
    (``_attachment_url_candidates``); each attempt is capped at 12s
    so a blackholed host cannot stall intake for the full timeout.
    Reads in chunks and aborts past MAX_IMAGE_BYTES so a lying
    Content-Length cannot blow up memory. Returns ``{"size": n}``.
    Raises QQError on refusal/failure. Never logs the token.
    """
    if not _attachment_url_allowed(url):
        raise QQError(
            f"refusing attachment download from disallowed host: "
            f"{url[:120]}"
        )
    opener = urllib.request.build_opener(_AllowlistedRedirectHandler())
    headers = {"Accept-Encoding": "identity"}
    if access_token:
        headers["Authorization"] = f"QQBot {access_token}"
    attempt_timeout = min(timeout, 12.0)
    resp = None
    last_error: Exception | None = None
    for candidate in _attachment_url_candidates(url):
        try:
            resp = opener.open(
                urllib.request.Request(candidate, headers=headers),
                timeout=attempt_timeout)
            break
        except urllib.error.HTTPError as exc:
            if access_token and exc.code in (401, 403):
                # Retry once without the auth header (public CDN URL).
                try:
                    resp = opener.open(
                        urllib.request.Request(
                            candidate,
                            headers={"Accept-Encoding": "identity"}),
                        timeout=attempt_timeout)
                    break
                except Exception as exc2:  # noqa: BLE001
                    last_error = exc2
            else:
                last_error = QQError(
                    f"attachment download failed: HTTP {exc.code}")
        except Exception as exc:  # noqa: BLE001 - try next candidate
            last_error = exc
    if resp is None:
        raise QQError(
            f"attachment download failed: {last_error}") from last_error
    # Final-response validation (MuseConnect-inspired): the URL we
    # actually landed on must still be allowlisted, a non-identity
    # Content-Encoding is refused (we asked for identity; anything
    # else is a proxy/CDN surprise we will not decode), and a
    # declared Content-Length past the cap is refused before reading.
    try:
        final_url = resp.geturl() if hasattr(resp, "geturl") else None
        if final_url and not _attachment_url_allowed(final_url):
            raise QQError("refusing attachment from non-QQ host: "
                          f"{urllib.parse.urlparse(final_url).hostname}")
        resp_headers = getattr(resp, "headers", None)
        if resp_headers is not None:
            encoding = (resp_headers.get("Content-Encoding")
                        or "identity").strip().lower()
            if encoding != "identity":
                raise QQError(
                    f"refusing attachment content-encoding: {encoding}")
            declared = resp_headers.get("Content-Length")
            if declared is not None:
                try:
                    declared_size = int(declared)
                except (TypeError, ValueError):
                    declared_size = -1
                if declared_size > MAX_IMAGE_BYTES:
                    raise QQError(
                        f"attachment exceeds {MAX_IMAGE_BYTES} bytes")
    except QQError:
        with contextlib.suppress(Exception):
            resp.close()
        raise
    parent = os.path.dirname(dest_path)
    os.makedirs(parent, mode=0o700, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=parent, prefix=".img.")
    size = 0
    try:
        with os.fdopen(fd, "wb") as handle, resp:
            while True:
                chunk = resp.read(64 * 1024)
                if not chunk:
                    break
                size += len(chunk)
                if size > MAX_IMAGE_BYTES:
                    raise QQError(
                        f"attachment exceeds {MAX_IMAGE_BYTES} bytes")
                handle.write(chunk)
        os.chmod(tmp, 0o600)
        os.replace(tmp, dest_path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)
    return {"size": size}


class AttachmentDownloader:
    """Downloads inbound attachments, fetching a QQ access token lazily.

    The token is fetched once (get_access_token) and reused while it
    is fresh (cached 1h, well inside the 7200s validity; downloads
    for one message happen within seconds). A token failure falls
    back to an unauthenticated attempt instead of failing the
    download outright. Constructed once per daemon; the gateway loop
    never blocks on a token refresh at connect time.
    """

    def __init__(self, app_id: str, secret: str):
        self.app_id = app_id
        self.secret = secret
        self._token: str | None = None
        self._token_at = 0.0

    def _token_or_none(self) -> str | None:
        now = time.time()
        if self._token and now - self._token_at < 3600:
            return self._token
        try:
            token = cached_access_token(self.app_id, self.secret)
            self._token, self._token_at = token, now
        except QQError:
            self._token = None
        return self._token

    def download(self, url: str, dest_path: str) -> dict:
        return download_attachment(
            url, dest_path, access_token=self._token_or_none())


def collect_inbound_images(data: dict, *, downloader=None,
                           image_dir: str | None = None,
                           date_str: str | None = None) -> list:
    """Parse `attachments` from a gateway dispatch `d` and download the
    images (v1.0.5).

    Each attachment becomes one dict::

        {filename, content_type, size, width, height, url,
         local_path, status, error}

    status: downloaded | skipped (not_image / too_large /
    too_many_images / no_downloader) | failed (no_url / download
    error). Non-image attachments are recorded but not downloaded.
    Files land in <image_dir>/YYYY-MM-DD/<external_id>-<n>-<name>.
    Never raises: a download failure must never take down intake —
    the message is still enqueued with its text and the image
    metadata (the URL stays usable by hand). `downloader` is an
    object with ``.download(url, dest_path)`` (see
    AttachmentDownloader); None means "record only, do not fetch".
    """
    attachments = data.get("attachments") if isinstance(data, dict) else None
    if not isinstance(attachments, list):
        return []
    root = image_dir or default_image_dir()
    day = date_str or time.strftime("%Y-%m-%d", time.localtime())
    message_id = str(data.get("id") or "unknown")
    safe_id = re.sub(r"[^A-Za-z0-9_.\-]+", "_", message_id)
    images = []
    for index, raw in enumerate(attachments):
        if not isinstance(raw, dict):
            continue
        filename = _sanitize_filename(
            raw.get("filename"), f"attachment-{index}")
        try:
            declared_size = int(raw.get("size") or 0)
        except (TypeError, ValueError):
            declared_size = 0
        entry = {
            "filename": filename,
            "content_type": (raw.get("content_type") or ""),
            "size": declared_size,
            "width": raw.get("width") or 0,
            "height": raw.get("height") or 0,
            "url": normalize_attachment_url(raw.get("url")),
            "local_path": None,
            "status": "skipped",
            "error": "",
        }
        images.append(entry)
        if index >= MAX_IMAGES_PER_MESSAGE:
            entry["error"] = "too_many_images"
            continue
        if not _is_image_attachment(entry["content_type"], filename):
            entry["error"] = "not_image"
            continue
        if declared_size > MAX_IMAGE_BYTES:
            entry["error"] = "too_large"
            continue
        if entry["url"] is None:
            entry["status"] = "failed"
            entry["error"] = "no_url"
            continue
        if not _attachment_url_allowed(entry["url"]):
            entry["status"] = "failed"
            entry["error"] = "disallowed_host"
            continue
        if downloader is None:
            entry["error"] = "no_downloader"
            continue
        dest = os.path.join(root, day, f"{safe_id}-{index}-{filename}")
        try:
            result = downloader.download(entry["url"], dest)
            entry["local_path"] = dest
            entry["size"] = result.get("size", entry["size"])
            entry["status"] = "downloaded"
        except Exception as exc:  # noqa: BLE001 - record, don't crash
            entry["status"] = "failed"
            entry["error"] = str(exc)[:200]
    return images


def _image_marker(images: list) -> str:
    """Display text for a message whose body is empty but which carried
    images, so the responder sees the picture arrived instead of blank
    text: "[图片：a.jpg、b.png]" (undownloaded ones marked 未下载）.
    Empty string when there are no images."""
    if not images:
        return ""
    parts = []
    for image in images:
        name = image.get("filename") or "图片"
        if image.get("status") != "downloaded":
            name += "（未下载）"
        parts.append(name)
    return "[图片：" + "、".join(parts) + "]"


def _attach_images(item: dict | None, images: list | None) -> None:
    """Record inbound images on an enqueued item (mutates in place;
    the item is the same object appended to state["queue"]). When the
    message has no real text besides @ markers (an image-only
    message), the "[图片：...]" marker is appended so the responder
    sees the picture arrived instead of a bare @ marker — the @
    marker itself is kept, it is the addressing evidence (v1.0.3)."""
    if item is None or not images:
        return
    item["images"] = images
    text = item.get("text") or ""
    bare = re.sub(r"<@[^>]+>", "", text).strip()
    if not bare:
        marker = _image_marker(images)
        item["text"] = (text.strip() + " " + marker).strip() if text.strip() \
            else marker


# --------------------------------------------------------------------------
# Rate limiting (file-backed, shared by daemon and CLI sends)
# --------------------------------------------------------------------------

class RateLimiter:
    """Sliding-window rate limiter persisted to a JSON file next to the
    queue state, so the daemon and the send CLI share one budget.

    ``allow(scope, kind)`` returns True and records the send, or False
    when the window is full (the caller must NOT send and must leave the
    item claimed for a later retry). The file holds per-key timestamp
    lists, pruned on every check. A lock file serialises read-modify-write
    across processes.
    """

    def __init__(self, path: str | None = None):
        self.path = path or rate_path()
        self.lock_path = self.path + ".lock"

    @contextlib.contextmanager
    def _locked(self):
        fd = os.open(self.lock_path, os.O_CREAT | os.O_WRONLY, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def _load(self) -> dict:
        try:
            with open(self.path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
            return data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            return {}

    def _save(self, data: dict) -> None:
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(data, handle)
        os.replace(tmp, self.path)

    def allow(self, scope: str, kind: str, *, now: float | None = None) -> bool:
        limit = RATE_LIMITS.get((scope, kind))
        if limit is None:
            return True
        max_sends, window = limit
        now = time.time() if now is None else now
        key = f"{scope}:{kind}"
        with self._locked():
            data = self._load()
            stamps = [t for t in data.get(key, []) if now - t < window]
            if len(stamps) >= max_sends:
                return False
            stamps.append(now)
            data[key] = stamps
            self._save(data)
            return True



# --------------------------------------------------------------------------
# Slash commands + proactive-push subscriptions (MuseConnect-inspired)
#
# /status, /push here, /push off and /push status are handled at the
# gateway layer and never enter the agent wake queue.  Group commands
# require an @ (selected or hand-typed, which are equivalent); private
# commands trigger directly.  /status and /push status are readable by
# anyone who can address the bot; changing a subscription is limited
# to the owner (涛爸) and configured admins (曦仔), via state
# ``admin_ids`` or QQ_BRIDGE_ADMIN_IDS (comma-separated openids; QQ
# openids are app-scoped, so each bot configures its own values).
# Subscriptions persist in the cloud SQLite state, or in a 0600 side
# file next to the local JSON state.
# --------------------------------------------------------------------------

def _admin_ids(state: dict) -> set[str]:
    ids = {str(state.get("owner_id"))} if state.get("owner_id") else set()
    raw_admins = state.get("admin_ids") or []
    if isinstance(raw_admins, (list, tuple, set)):
        ids.update(str(item) for item in raw_admins if item)
    ids.update(
        part.strip()
        for part in os.environ.get("QQ_BRIDGE_ADMIN_IDS", "").split(",")
        if part.strip()
    )
    return ids


def _push_subscriptions_in_state(explicit: bool | None = None) -> bool:
    if explicit is not None:
        return explicit
    env = os.environ.get("QQ_BRIDGE_PUSH_SUBSCRIPTIONS_IN_STATE", "")
    if env.strip():
        return env.strip().lower() in ("1", "true", "yes", "on")
    return state_path().lower().endswith((".db", ".sqlite", ".sqlite3"))


def push_subscriptions_path() -> str:
    """Side file for push subscriptions next to the local JSON state."""
    return (
        os.environ.get("QQ_BRIDGE_PUSH_SUBSCRIPTIONS_PATH")
        or state_path() + ".push-subscriptions.json"
    )


@contextlib.contextmanager
def _push_subscription_container(state: dict, *, in_state: bool | None = None):
    """Yield the dict holding ``push_subscriptions``, persisting on exit.

    In-state mode mutates the caller's state dict (the surrounding
    store transaction persists it — SQLite on the cloud).  Side-file
    mode loads/saves a 0600 JSON file next to the local state under
    an flock, so the daemon and CLI cannot lose each other's writes.
    """
    if _push_subscriptions_in_state(in_state):
        yield state
        return
    path = push_subscriptions_path()
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, mode=0o700, exist_ok=True)
    lock_fd = os.open(path + ".lock", os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        container: dict = {}
        try:
            with open(path, "r", encoding="utf-8") as handle:
                loaded = json.load(handle)
            if isinstance(loaded, dict):
                container = loaded
        except (OSError, ValueError):
            container = {}
        yield container
        fd, tmp = tempfile.mkstemp(dir=parent or ".", prefix=".push.")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(container, handle, ensure_ascii=False)
            os.chmod(tmp, 0o600)
            os.replace(tmp, path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


def _queue_status_counts(state: dict) -> dict:
    counts = {"pending": 0, "claimed": 0, "sending": 0, "quarantined": 0}
    for item in state.get("queue", []):
        status = item.get("status")
        if status in counts:
            counts[status] += 1
    return counts


def bridge_status_text(state: dict, *, ready: bool = False,
                       subscribed: bool | None = None) -> str:
    counts = _queue_status_counts(state)
    keyword_counts = keywords_mod.keyword_summary(
        state, bot_names=bot_names(), prune=True)
    lines = [
        f"桥状态：版本 {local_version()}，网关 {'READY' if ready else '未确认 READY'}",
        "队列：pending {pending}，claimed {claimed}，"
        "sending {sending}，quarantined {quarantined}".format(**counts),
        "关键词：永驻 {permanent_count}，临时 {temp_count}"
        "（/keywords 查看剩余时长）".format(**keyword_counts),
    ]
    if subscribed is not None:
        lines.append(
            "主动推送：当前会话已订阅" if subscribed
            else "主动推送：当前会话未订阅（/push here 订阅）"
        )
    return "\n".join(lines)


def slash_command_reply(store, inbound, command: str, *,
                        ready: bool = False,
                        subscriptions_in_state: bool | None = None) -> str:
    """Compute (and persist, for /push changes) a command reply."""
    with store.transaction() as state:
        _ensure_adapter_state(state)
        with _push_subscription_container(
                state, in_state=subscriptions_in_state) as container:
            subscribed = inbound_mod.push_is_subscribed(
                container, channel=inbound.channel, chat_id=inbound.chat_id)
            if command == inbound_mod.COMMAND_STATUS:
                return bridge_status_text(
                    state, ready=ready, subscribed=subscribed)
            if command == inbound_mod.COMMAND_KEYWORDS:
                return keywords_mod.keyword_status_text(
                    state, bot_names=bot_names())
            if command == inbound_mod.COMMAND_PUSH_STATUS:
                return (
                    "主动推送：当前会话已订阅。" if subscribed
                    else "主动推送：当前会话未订阅。涛爸/曦仔可用 /push here 订阅。"
                )
            if inbound.user_id not in _admin_ids(state):
                return "主动推送订阅变更只限涛爸和曦仔。"
            if command == inbound_mod.COMMAND_PUSH_HERE:
                added = inbound_mod.push_subscribe(
                    container, channel=inbound.channel,
                    chat_id=inbound.chat_id, scope=inbound.scope,
                    subscribed_by=inbound.user_id)
                return (
                    "主动推送已订阅当前会话。" if added
                    else "主动推送：当前会话已订阅，无需重复订阅。"
                )
            if command == inbound_mod.COMMAND_PUSH_OFF:
                removed = inbound_mod.push_unsubscribe(
                    container, channel=inbound.channel,
                    chat_id=inbound.chat_id)
                return (
                    "主动推送已取消当前会话订阅。" if removed
                    else "主动推送：当前会话原本未订阅。"
                )
    return "未知命令。可用：/status、/keywords、/push here、/push off、/push status。"


def _send_command_reply(inbound, text: str, app_id: str, secret: str,
                        limiter: RateLimiter | None = None) -> dict:
    limiter = limiter or RateLimiter()
    scope = "group" if inbound.scope == "group" else "c2c"
    if not limiter.allow(scope, "passive"):
        return {"ok": False, "stage": "rate_limited"}
    try:
        access_token = cached_access_token(app_id, secret)
        if scope == "group":
            mentions = (
                [inbound.user_id]
                if inbound.user_id
                and not _already_mentions(text, inbound.user_id)
                else None
            )
            result = send_group_message(
                access_token, inbound.chat_id, text,
                msg_id=inbound.message_id or None, msg_seq=1,
                mentions=mentions)
        else:
            result = send_c2c_message(
                access_token, inbound.chat_id, text,
                msg_id=inbound.message_id or None, msg_seq=1)
    except QQError as exc:
        print(f"[qq] slash command reply failed: {exc}", flush=True)
        return {"ok": False, "stage": "unknown"}
    if not result.get("id"):
        return {"ok": False, "stage": "unknown"}
    return {"ok": True, "message_id": result["id"]}


def maybe_handle_slash_command(store, inbound, *, at_mentioned: bool,
                               app_id: str, secret: str,
                               ready: bool = False,
                               limiter: RateLimiter | None = None,
                               subscriptions_in_state: bool | None = None) -> bool:
    """Handle an exact slash command at the gateway layer.

    Returns True when the message was a command (handled or refused)
    and must not be enqueued for the agent.  Group commands require
    an @ (selected or hand-typed); name/context/keyword addressing
    alone never triggers a command, so ordinary conversation cannot
    be swallowed.  Private commands trigger directly.
    """
    if inbound.scope == "group" and not at_mentioned:
        return False
    command = inbound_mod.parse_slash_command(
        inbound.text, bot_names=bot_names())
    if command is None:
        return False
    text = slash_command_reply(
        store, inbound, command, ready=ready,
        subscriptions_in_state=subscriptions_in_state)
    result = _send_command_reply(inbound, text, app_id, secret, limiter)
    print(
        f"[qq] slash command {command} scope={inbound.scope} "
        f"chat_id={inbound.chat_id} ok={result.get('ok')}",
        flush=True,
    )
    return True


def send_to_push_subscribers(store, text: str, app_id: str, secret: str,
                             limiter: RateLimiter | None = None,
                             subscriptions_in_state: bool | None = None) -> dict:
    """Proactively send ``text`` to every subscribed QQ conversation."""
    if not text:
        return {"ok": False, "stage": "input", "sent": 0, "failed": 0}
    with store.transaction() as state:
        _ensure_adapter_state(state)
        with _push_subscription_container(
                state, in_state=subscriptions_in_state) as container:
            subscribers = inbound_mod.push_subscribers(
                container, channel=PLATFORM)
    limiter = limiter or RateLimiter()
    sent = failed = 0
    results = []
    access_token = None
    for row in subscribers:
        scope = "group" if row.get("scope") == "group" else "c2c"
        chat_id = str(row.get("chat_id") or "")
        if not chat_id or not limiter.allow(scope, "proactive"):
            failed += 1
            results.append({"chat_id": chat_id, "ok": False,
                            "stage": "rate_limited"})
            continue
        try:
            if access_token is None:
                access_token = cached_access_token(app_id, secret)
            if scope == "group":
                result = send_group_message(access_token, chat_id, text)
            else:
                result = send_c2c_message(access_token, chat_id, text)
        except QQError as exc:
            failed += 1
            results.append({"chat_id": chat_id, "ok": False,
                            "stage": "unknown", "error": str(exc)})
            continue
        if result.get("id"):
            sent += 1
            results.append({"chat_id": chat_id, "ok": True,
                            "message_id": result["id"]})
        else:
            failed += 1
            results.append({"chat_id": chat_id, "ok": False,
                            "stage": "unknown"})
    return {"ok": failed == 0, "sent": sent, "failed": failed,
            "results": results}


# --------------------------------------------------------------------------
# Intake classification (mirrors the Telegram adapter's protection logic)
# --------------------------------------------------------------------------

def classify_message(*, text: str, is_owner: bool, is_group: bool,
                     mentioned_bot: bool) -> str:
    """Return ``queue_core.CLASS_CONVERSATION`` or ``CLASS_REQUEST``.

    Protection-first, same as Telegram: a bare standalone greeting is the
    only thing that may expire; everything else (owner, a question, a
    command, an @ of anyone, a correction/cancel marker, an in-flight
    context) is a protected request that never silently expires.
    """
    if is_owner:
        return queue_core.CLASS_REQUEST
    stripped = (text or "").strip()
    if not stripped:
        return queue_core.CLASS_REQUEST
    if stripped in GREETING_WORDS:
        return queue_core.CLASS_CONVERSATION
    return queue_core.CLASS_REQUEST


def _group_allowlists() -> set[str]:
    raw = os.environ.get("QQ_BRIDGE_GROUP_IDS", "")
    return {part.strip() for part in raw.split(",") if part.strip()}


def _ensure_adapter_state(state: dict) -> dict:
    """QQ adapter keys on the shared state. ``owner_id`` is the owner's QQ
    user openid (adopted with --adopt, idempotent, same guard as Telegram:
    an established owner cannot be silently replaced). ``group_id`` is the
    primary group openid, adopted from the first group the owner speaks in.
    """
    state.setdefault("owner_id", None)
    state.setdefault("group_id", None)
    keywords_mod.ensure_keyword_state(state)
    return state


_QUOTE_KEYS = (
    "message_reference", "reference", "quote", "quoted_message",
    "reply_to", "reply_to_message", "referenced_message",
)


def _quote_capture(data: dict) -> dict | None:
    """Capture a quoted/referenced message if the QQ dispatch
    carries one (涛爸 2026-12-11: 能否读到引用聊天记录内容）.

    Records the raw top-level field NAMES on every item (names
    only, never credentials) so the live event shape is auditable;
    if a reference-shaped field is present, its id/content/sender
    are lifted into ``quote`` for the agent payload. Absence of
    any such field in live dispatches = QQ Bot API does not
    deliver quoted content to bots (report that, do not guess).
    """
    if not isinstance(data, dict):
        return None
    for key in _QUOTE_KEYS:
        value = data.get(key)
        if isinstance(value, dict) and value:
            return {
                "field": key,
                "message_id": str(value.get("message_id")
                                  or value.get("id") or ""),
                "content": str(value.get("content")
                               or value.get("text") or ""),
                "sender_id": str(value.get("sender_id")
                                 or value.get("author_id") or ""),
            }
        if isinstance(value, str) and value:
            return {"field": key, "message_id": value,
                    "content": "", "sender_id": ""}
    return None


def _attach_quote(item, data: dict) -> None:
    if item is None or not isinstance(data, dict):
        return
    item["raw_field_names"] = sorted(str(k) for k in data.keys())
    quote = _quote_capture(data)
    if quote is not None:
        item["quote"] = quote


def ingest_group_at(state: dict, data: dict, *, now: float | None = None,
                    mentioned_bot: bool = True,
                    images: list | None = None,
                    mentioned: dict | None = None,
                    inbound=None) -> dict | None:
    """Enqueue one GROUP_AT_MESSAGE_CREATE dispatch payload (``d``).

    ``data`` fields (botpy GroupMessage): id, content, timestamp,
    group_openid, author.member_openid, mentions. The bot was @-mentioned,
    so this is addressed to it. Returns the new item or None on duplicate.
    ``images`` (v1.0.5) is the list returned by
    :func:`collect_inbound_images` for this dispatch; it is recorded
    on the item, and an image-only message gets a "[图片：...]"
    display text instead of blank text. ``mentioned`` (v1.0.6) is the
    addressing verdict ``{"at", "name", "addressed"}``; when omitted
    it defaults to ``{"at": True, "name": <name check>, "addressed":
    True}`` (a GROUP_AT event is an @-mention by definition).
    """
    _ensure_adapter_state(state)
    if inbound is None:
        inbound = inbound_mod.normalize_qq_inbound(EV_GROUP_AT, data)
    group_openid = inbound.chat_id
    allowlist = _group_allowlists()
    if allowlist and group_openid not in allowlist:
        return None
    message_id = inbound.message_id
    sender_id = inbound.user_id
    content = inbound.text
    # QQ group @-mentions arrive with the bot's @ stripped by some clients
    # and present in others; the text is used as delivered.
    item_class = classify_message(
        text=content, is_owner=(sender_id == state.get("owner_id")),
        is_group=True, mentioned_bot=mentioned_bot,
    )
    item = queue_core.enqueue(
        state, platform=PLATFORM, external_id=message_id,
        chat_id=group_openid, chat_type="group",
        sender_id=sender_id,
        sender_name=inbound.user_name,
        is_bot=inbound.is_bot,
        text=content, date=data.get("timestamp"),
        item_class=item_class, now=now,
    )
    _attach_images(item, images)
    _attach_quote(item, data)
    if item is not None:
        if mentioned is None:
            mentioned = {
                "at": True,
                "name": name_addresses_bot(content),
                "context": False,
                "keyword": False,
                "keyword_hits": [],
                "addressed": True,
            }
        item["mentioned"] = mentioned
        item["inbound"] = inbound.with_mentioned(mentioned).queue_metadata()
    if item is not None and state.get("group_id") is None \
            and sender_id == state.get("owner_id"):
        state["group_id"] = group_openid
    return item


def _mentions_bot(data: dict, bot_id: str | None) -> bool:
    """True when the dispatch @-mentions the bot.

    is_you needs no bot_id: the gateway marks the bot's own mention
    with is_you=true regardless of whether we know our id yet.
    Falls back to matching the mention id against bot_id, then to
    scanning the content for the <@id> marker.
    """
    for entry in data.get("mentions") or []:
        if isinstance(entry, dict) and entry.get("is_you") is True:
            return True
    if not bot_id:
        return False
    for entry in data.get("mentions") or []:
        if isinstance(entry, dict) and str(entry.get("id")) == str(bot_id):
            return True
    content0 = data.get("content") or ""
    return f"<@!{bot_id}>" in content0 or f"<@{bot_id}>" in content0


# --------------------------------------------------------------------------
# Name addressing (v1.0.6, 涛爸 2026-12-11 03:12 新口径，03:57 「马上」令）
#
# A group message that names the bot (「小平安」) AND whose context
# points at the bot — a question, a task, a direct address — is a call
# and must be answered. A third-person incidental mention (talking
# ABOUT the bot to someone else) is only context, never a call.
# This replaces the v1.0.2 pure @-only rule, under which a bare name
# mention could never wake the bot.
#
# Heuristic (documented, with examples in the tests):
#   addressed when the name is followed, within a few characters, by
#     - a vocative cue: ， ： 、 ？ ！ , : ? ! 你 请
#       （「小平安，这个怎么做？」「小平安你帮我看看」), or
#     - a question word: 吗 呢 么 怎么 如何 能不能 可不可以 是不是
#       会不会 要不要 ？ ? （「小平安怎么做这个？」), or
#     - a task verb: 帮 做 修 改 查 发 报 看 处理 升级 测试 确认
#       回答 回复 解决 弄 写 先 把 （「小平安帮我修一下桥」).
#   NOT addressed when the name carries none of those cues:
#     「小平安还没回」 (status statement), 「问小平安」 (instruction
#     to a human), 「小平安在忙」 (statement), 「刚才小平安说…」
#     (reported speech), 「小平安和小月亮在对需求」 (talking about
#     the bot to someone else).
# The heuristic is deliberately conservative: a missed real address
# degrades to the old @-only behaviour, while a false wake would
# break the 「no butting in」 rule. Borderline phrasing should be
# resolved by @'ing the bot.
# --------------------------------------------------------------------------

def bot_names() -> tuple[str, ...]:
    """Bot names that count as a name-mention. Overridable with
    QQ_BRIDGE_BOT_NAMES (comma-separated); default is the bot's
    display name 小平安."""
    raw = os.environ.get("QQ_BRIDGE_BOT_NAMES", "")
    names = tuple(part.strip() for part in raw.split(",") if part.strip())
    return names or ("小平安",)


_NAME_VOCATIVE_CHARS = "，：、？！,:?!你请"
_NAME_QUESTION_WORDS = (
    "吗", "呢", "么", "怎么", "如何", "能不能", "可不可以",
    "是不是", "会不会", "要不要", "？", "?",
    # v1.0.9: 「什么/啥/哪/谁」 — 涛爸自然人问法「需要我协助
    # 什么？」的疑问词在句末，不补就漏认。
    "什么", "啥", "哪", "谁", "哪里", "哪个", "哪些",
)
# v1.0.9: question-word window after the name, widened 6 -> 12 so
# a sentence-final question word is still seen （「云桥环境需要
# 我协助什么？」里「什么」在名字后第 10 个字）.
_NAME_QUESTION_WINDOW = 12
_NAME_TASK_VERBS = (
    "帮", "做", "修", "改", "查", "发", "报", "看", "处理", "升级",
    "测试", "确认", "回答", "回复", "解决", "弄", "写", "先", "把",
    # NOTE: bare 「需要/要」 are deliberately NOT task verbs: a
    # third-person statement 「小平安要去开会」 must not wake the
    # bot. 「曦仔需要我协助什么？」 still matches via the question
    # word 「什么」.
)


def hand_typed_at_bot(content: str, names=None) -> bool:
    """True when the content hand-types an @ of the bot (``@小平安``).

    涛爸 2026-12-11 定：手打 @ 和选择 @ 等同. Selecting a member in
    the QQ client produces a structured mention (mentions array /
    <@id> marker, see :func:`_mentions_bot`); typing ``@`` plus the
    bot's name by hand produces plain text only, which the name
    heuristic below recognised only when a vocative / question /
    task cue happened to follow the name — 「@小平安 这个先放着」
    (statement after the name) and a bare 「@小平安」 were missed.
    A hand-typed @ is an explicit address exactly like a selected
    @, so it counts unconditionally, whatever follows the name.
    Full-width ``＠`` and a space between ``@`` and the name
    (``@ 小平安``) count too. Structured <@id> markers are stripped
    first so they are never mistaken for hand-typed text.
    """
    text = re.sub(r"<@[^>]+>", "", content or "")
    if "@" not in text and "＠" not in text:
        return False
    candidates = [n for n in (names if names is not None else bot_names()) if n]
    for name in sorted(candidates, key=len, reverse=True):
        if re.search(r"[@＠]\s*" + re.escape(name), text):
            return True
    return False


def name_addresses_bot(content: str, names=None) -> bool:
    """True when the content names the bot AND the surrounding
    context points at the bot (question / task / direct address).
    A bare third-person mention returns False. @ markers are
    stripped before the check (they are not visible text).

    v1.0.9 (涛爸 2026-12-11 06:37 实测「曦仔 曦仔云桥环境需要
    我协助什么？」漏认）: every occurrence of the name is
    checked, not just the first; a space after the name counts as
    a vocative separator (natural-human 「曦仔 升级好了吗」);
    calling the name twice in a row （「曦仔 曦仔…」) counts as
    addressing the bot."""
    # Hand-typed @ （手打 @ 和选择 @ 等同，涛爸 2026-12-11): an
    # explicit address, no following cue needed.
    if hand_typed_at_bot(content, names=names):
        return True
    text = re.sub(r"<@[^>]+>", "", content or "").strip()
    if not text:
        return False
    for name in (names if names is not None else bot_names()):
        if not name:
            continue
        start = 0
        while True:
            idx = text.find(name, start)
            if idx < 0:
                break
            start = idx + len(name)
            after = text[idx + len(name):]
            if not after:
                # Name at the very end: no cue here, but a later
                # occurrence may still address the bot.
                continue
            stripped = after.lstrip(" \t")
            if not stripped:
                continue
            # Repeated calling: the name again right after a space
            # is a vocative, not third person （「曦仔 曦仔…」).
            if stripped.startswith(name):
                return True
            # Vocative: name followed immediately by ， ： 、 ？ ！ 你 请
            # (a space before the cue is fine — check the stripped
            # first character, so 「曦仔 你帮我看看」 also matches).
            if stripped[0] in _NAME_VOCATIVE_CHARS:
                return True
            # Question: a question word within the next few characters.
            if any(word in stripped[:_NAME_QUESTION_WINDOW]
                   for word in _NAME_QUESTION_WORDS):
                return True
            # Task: a task verb right after the name.
            if any(stripped.startswith(verb) for verb in _NAME_TASK_VERBS):
                return True
            # Name glued to the sentence (latency/name fix,
            # 涛爸 2026-12-11「小平安我继续测试」漏认): name at the
            # very start, immediately followed by first person
            # 「我/我们」 plus a task/question cue in the next few
            # characters is a vocative with no separator. A bare
            # statement about the bot （「小平安我觉得他不错」,
            # 「小平安要去开会」) has no such cue and stays
            # third-person.
            if idx == 0 and (stripped.startswith("我")
                             or stripped.startswith("我们")):
                window = stripped[:10]
                cues = _NAME_TASK_VERBS + (
                    "继续", "问", "说", "来", "找", "告诉", "通知")
                if any(cue in window for cue in cues) or any(
                        word in window for word in _NAME_QUESTION_WORDS):
                    return True
    return False


# --------------------------------------------------------------------------
# Context addressing (v1.0.8, 涛爸 2026-12-11 04:36 定：上下文识别三步）
#
# v1.0.6 only read the single message: @ or the literal name
# 「小平安」 with a question/task cue. The context the bridge
# collects (full enqueue, checkpoint summary + increment) was
# stored but never used for the addressing decision — 涛爸:
# 「那去识别上下文干什么？不是脱裤子放屁吗？」
#
# Step 1 of the three-step rule (recognise → evaluate → decide):
# a message with no @ and no name is still addressed to the bot
# when the recent conversation shows it is directed at it.
# The verdict is deliberately conservative and needs BOTH halves:
#
#   (a) a directed content signal — the text speaks TO someone:
#       a second-person 「你」 with a question / task / reply
#       reference （「你到底行不行啊？」「你怎么还没回复我」),
#       or a reply reference without 你 （「怎么还没回复我」);
#   (b) a context signal — the bot is the addressee of this thread:
#       one of the last few items in the same chat was addressed
#       to the bot, or the bot recently replied in this chat
#       (an item with replied_at set).
#
# NOT context-addressed (guards, all documented with tests):
#   - third-person talk ABOUT the bot with no second-person
#     address （「小平安还没回」) or with the bot handed off to
#     a third person （「小平安还没回，你问问他」) — v1.0.9: a
#     failed name check alone no longer blocks the context
#     fallback; a 「你」 that is actually aimed at the bot
#     （「小平安还没回，你倒是说句话啊」) now falls through to
#     the directed/context checks below;
#   - the text names another team member （「小月亮你帮我看看」)
#     — the 「你」 is theirs, not the bot's;
#   - no directed signal at all: a bare statement or exclamation
#     （「这个不错」「哈哈」) with no 你 / question / task;
#   - no context: nothing in the recent thread involves the bot —
#     a stray 「你」 in a conversation the bot is not part of.
# A missed real address degrades to the old @/name behaviour; a
# false wake would break the 「no butting in」 rule. Borderline
# phrasing is resolved by @'ing the bot.
# --------------------------------------------------------------------------

# Other team members' names: when the text names one of them, a
# 「你」 in the same sentence is theirs, not the bot's.
_OTHER_MEMBER_NAMES = (
    "小月亮", "曦仔", "小聪明", "小倔牛", "小星星", "小恶魔",
    "小灵光", "小铁柱", "小旋风", "小喇叭",
)

# Phrases that redirect the 「你」 in a sentence to a third person
# （「你问问他」 — the 「你」 is someone else, not the bot).
# Used by the v1.0.9 relaxed third-person guard in
# context_addresses_bot: a failed name check only blocks the
# context fallback when there is no second-person address at all
# or when the sentence hands the bot off to someone else.
_THIRD_PERSON_REDIRECTS = (
    "问他", "问问他", "找他", "跟他说", "告诉他", "跟他讲",
    "问她", "问问她", "找她", "跟她说", "告诉她", "跟她讲",
)
_REPLY_REFERENCE_WORDS = (
    "回复", "回我", "回一下", "还没回", "没回我", "理我", "回答",
    "回话", "怎么还不", "等你",
)

# Extra question words for the context check (beyond the name
# check's list): 「行不行」「为什么」「多久」「什么时候」.
_CONTEXT_QUESTION_WORDS = (
    "吗", "呢", "么", "怎么", "如何", "能不能", "可不可以",
    "是不是", "会不会", "要不要", "为什么", "多久", "什么时候",
    "行不行", "行吗", "可以吗", "？", "?",
)

_CONTEXT_RECENT_N = 5


def _mentioned_addressed(item: dict) -> bool:
    """True when a queued item's `mentioned` verdict says addressed.

    Missing/non-dict `mentioned` (pre-v1.0.6 items) counts as
    addressed: it was claimed under the old rules, which means it
    was addressed by construction.
    """
    mentioned = item.get("mentioned") if isinstance(item, dict) else None
    if not isinstance(mentioned, dict):
        return True
    return bool(mentioned.get("addressed"))


def context_addresses_bot(content: str, recent: list) -> bool:
    """True when a message with no @ and no name is nevertheless
    directed at the bot, by its recent conversation context.

    ``recent`` is the recent queue items in the same chat
    (chronological, most recent last; see :func:`_recent_context`).
    Needs BOTH a directed content signal and a context signal
    (see the module note above). A bare third-person name mention
    or a message naming another member returns False.
    """
    text = re.sub(r"<@[^>]+>", "", content or "").strip()
    if not text:
        return False
    # Third-person talk ABOUT the bot: the name is present but the
    # name check says it is not addressing the bot. v1.0.9 relaxes
    # this guard: a failed name check no longer blocks the context
    # fallback outright (it used to return False here, which also
    # killed genuine follow-ups such as 「小平安还没回，你倒是说
    # 句话啊」). It still blocks when the sentence shows no
    # second-person address at all — a pure third-person statement
    # （「小平安还没回」) — or when it hands the bot off to a
    # third person （「你问问他」 — the 「你」 is someone else).
    # Anything else falls through to the directed/context checks
    # below, which decide on their own evidence.
    for name in bot_names():
        if name and name in text and not name_addresses_bot(text):
            if "你" not in text and "你们" not in text:
                return False
            if any(marker in text for marker in _THIRD_PERSON_REDIRECTS):
                return False
    # The 「你」 belongs to someone else when another member is named.
    # A bot's own names are not "another member" (on 曦仔's bot,
    # 「曦仔」 is self, not someone else).
    others = [o for o in _OTHER_MEMBER_NAMES if o not in bot_names()]
    if any(other in text for other in others):
        return False
    # (a) Directed content signal: second-person 「你」 with a
    # question / task / reply reference, or a reply reference alone.
    has_you = "你" in text or "你们" in text
    has_question = any(word in text for word in _CONTEXT_QUESTION_WORDS)
    has_task = any(text.startswith(verb) or f"你{verb}" in text
                   for verb in _NAME_TASK_VERBS)
    has_reply_ref = any(word in text for word in _REPLY_REFERENCE_WORDS)
    directed = (has_you and (has_question or has_task or has_reply_ref)) \
        or has_reply_ref
    if not directed:
        return False
    # (b) Context signal: the bot is the addressee of this thread —
    # a recent item was addressed to it, or it recently replied here.
    recent = [it for it in (recent or []) if isinstance(it, dict)]
    recent = recent[-_CONTEXT_RECENT_N:]
    for item in recent:
        if _mentioned_addressed(item):
            return True
        if item.get("replied_at"):
            return True
    return False


def _keyword_obvious_other_addressee(data: dict, text: str) -> bool:
    """True when a headless-looking message is clearly for someone
    else, so a keyword hit must not wake this bot: a structured @
    of another member, a hand-typed @ of another member, another
    member named as vocative, or a third-person hand-off
    （「你问问他」).  Anything less obvious still wakes the agent,
    which reads the context and decides (keyword = trigger to
    evaluate, never a forced reply)."""
    mentions = [entry for entry in (data.get("mentions") or [])
                if isinstance(entry, dict)]
    if mentions and not any(entry.get("is_you") is True
                            for entry in mentions):
        return True
    clean = re.sub(r"<@[^>]+>", "", text or "").strip()
    others = [other for other in _OTHER_MEMBER_NAMES
              if other not in bot_names()]
    for other in others:
        if re.search(r"[@＠]\s*" + re.escape(other), clean):
            return True
        if clean.startswith(other):
            after = clean[len(other):].lstrip(" \t")
            if not after or after[0] in "，：、？！,:?!你请" \
                    or after.startswith(other):
                return True
    if any(marker in clean for marker in _THIRD_PERSON_REDIRECTS):
        return True
    return False


def _group_message_addressed(data: dict, bot_id: str | None,
                             recent: list | None = None,
                             state: dict | None = None,
                             now: float | None = None) -> dict:
    """Addressing verdict for a GROUP_MESSAGE_CREATE dispatch.

    Returns ``{"at", "name", "context", "keyword", "keyword_hits",
    "addressed"}``.  ``at`` = selected @ OR hand-typed @ (the two
    are equivalent, 涛爸 2026-12-11); ``name`` = the bot's name
    with context pointing at it; ``context`` = no @/name but the
    recent thread is directed at the bot; ``keyword`` = a truly
    headless message (no @, no bot name at all) containing a
    permanent or temporary keyword from this bot's library
    (``bridge_core/keywords.py``).  A keyword hit only triggers
    context evaluation by the agent — it does not force a reply.
    Headless context/keyword addressing is owner-only （涛爸
    2026-12-11 定版：无头信息源头只能是涛爸本人）: the sender must
    be ``state["owner_id"]`` (group ``member_openid`` or C2C
    ``user_openid``, the existing owner identity).  Anyone else's
    headless message is context-only; @ (selected/hand-typed) and
    name addressing stay open to everyone, so bot-to-bot chat —
    which always carries an @ — is unaffected.
    ``addressed`` = at or name or context or keyword.  Matching is
    pure here; the caller records the hit (and the temporary
    word's +48h extension) only for an accepted headless item.
    """
    content = data.get("content") or ""
    at = _mentions_bot(data, bot_id) or hand_typed_at_bot(content)
    name = name_addresses_bot(content)
    context = False
    keyword_hits: list = []
    author = data.get("author") if isinstance(
        data.get("author"), dict) else {}
    owner_id = str((state or {}).get("owner_id") or "")
    sender_ids = {
        str(author.get(key) or "")
        for key in ("member_openid", "user_openid")
    }
    owner_headless = bool(owner_id) and owner_id in sender_ids
    if not at and not name and owner_headless:
        context = context_addresses_bot(content, recent or [])
        clean = re.sub(r"<@[^>]+>", "", content)
        # Headless means no @ and no bot name anywhere: a
        # third-person name mention is not a keyword trigger.
        if not any(bot_name and bot_name in clean
                   for bot_name in bot_names()) \
                and not _keyword_obvious_other_addressee(data, content):
            keyword_hits = keywords_mod.match_keywords(
                state, clean, bot_names=bot_names(), now=now)
    keyword = bool(keyword_hits)
    return {"at": at, "name": name, "context": context,
            "keyword": keyword, "keyword_hits": keyword_hits,
            "addressed": bool(at or name or context or keyword)}


def _recent_context(state: dict, chat_id, limit: int = 5) -> list:
    """The most recent ``limit`` queue items in a chat, chronological.

    Used for the context-addressing verdict: the conversation the
    new message lands in. The current message is not in the queue
    yet when this is called from ingest, so no exclusion is needed.
    """
    items = [
        it for it in (state.get("queue") or [])
        if isinstance(it, dict) and str(it.get("chat_id") or "") == str(chat_id)
    ]
    return items[-limit:]


# --------------------------------------------------------------------------
# Reply evaluation (v1.0.8, three-step rule step 2: recognise → evaluate
# → decide). Recognising a message as directed at the bot does NOT mean
# it must be answered: a question / task / direct dialogue needs a
# reply, a pure exclamation / already-answered question / idle chat
# does not. The evaluation only gates CONTEXT-addressed items
# (at=False, name=False, context=True). An explicit @ or name call
# always gets a reply — that is the v1.0.6 contract, unchanged.
# --------------------------------------------------------------------------

def _normalised_text(text: str) -> str:
    """Text with whitespace and punctuation stripped, for the
    already-answered comparison."""
    return re.sub(r"[\s，,。？?！!、；;：:·…~～]+", "", text or "")


def needs_reply(content: str, mentioned, recent: list | None = None) -> bool:
    """Step 2 of the three-step rule: does this addressed item need
    a reply? ``mentioned`` is the item's addressing verdict;
    ``recent`` is the recent queue items in the same chat.

    True for every @/name call (v1.0.6 contract) and for legacy
    items with no verdict. For a context-addressed item, False when
    the content is a bare greeting / exclamation / acknowledgement,
    when the same question was already answered in this chat
    (a recent item with identical normalised text and a recorded
    reply), or when it is a plain statement with no question, task
    or reply reference. True otherwise.
    """
    if not isinstance(mentioned, dict):
        return True
    if mentioned.get("at") or mentioned.get("name"):
        return True
    if mentioned.get("keyword"):
        # Keyword = trigger to evaluate, not a forced reply.  Keep
        # the item for the agent, which reads the context and
        # either replies or closes it keyword-irrelevant (feeding
        # the temporary layer's downgrade/removal rule).
        return True
    if not mentioned.get("context"):
        return True
    text = (content or "").strip()
    if not text:
        return False
    if text in GREETING_WORDS:
        return False
    if re.fullmatch(r"[哦嗯啊哈嘿呵哎~～!！。]+", text):
        return False
    if text in ("好的", "收到", "知道了", "谢谢", "辛苦了", "明白了"):
        return False
    # Already answered: the same question went out and got a reply.
    norm = _normalised_text(text)
    if norm:
        for item in (recent or []):
            if not isinstance(item, dict):
                continue
            if not item.get("replied_at"):
                continue
            if _normalised_text(item.get("text") or "") == norm:
                return False
    # A question, a task, a reply reference, or a direct 「你」:
    # this is a call that wants an answer.
    if any(word in text for word in _CONTEXT_QUESTION_WORDS):
        return True
    if any(word in text for word in _REPLY_REFERENCE_WORDS):
        return True
    if "你" in text and any(
            verb in text for verb in _NAME_TASK_VERBS):
        return True
    return False


def _recent_before(state: dict, item: dict, limit: int = 5) -> list:
    """Recent queue items in the item's chat, before the item itself
    (queue order). Used by the reply evaluation at claim/wake time.
    """
    chat_id = str(item.get("chat_id") or "")
    seen = []
    for other in state.get("queue") or []:
        if not isinstance(other, dict):
            continue
        if str(other.get("chat_id") or "") != chat_id:
            continue
        if str(other.get("external_id") or "") == str(item.get("external_id") or ""):
            break
        seen.append(other)
    return seen[-limit:]


def filter_context_no_reply(state: dict, batch_items: list) -> list:
    """Step 2 applied at claim/wake time: drop context-addressed
    items that need no reply from a claimed batch.

    Each dropped item is closed in place (status ``done``, reason
    ``context-no-reply``) via its claim token, so it can never be
    woken or replied to later. Must be called inside a store
    transaction (the caller holds one). Returns the items to keep.
    @/name items and legacy items are never dropped here.
    """
    kept = []
    for item in batch_items:
        mentioned = item.get("mentioned")
        if (
            isinstance(mentioned, dict)
            and mentioned.get("context")
            and not mentioned.get("at")
            and not mentioned.get("name")
            and not mentioned.get("keyword")
            and not needs_reply(
                item.get("text") or "", mentioned,
                recent=_recent_before(state, item))
        ):
            queue_core.mark_done(
                state, PLATFORM, item.get("external_id"),
                item.get("claim_token"), reason="context-no-reply",
            )
            continue
        kept.append(item)
    return kept


def ingest_group_message(state: dict, data: dict, bot_id: str | None,
                         *, now: float | None = None,
                         images: list | None = None,
                         inbound=None) -> dict | None:
    """Enqueue one GROUP_MESSAGE_CREATE dispatch payload (``d``).

    Full enqueue with a ``mentioned`` flag (v1.0.6, 涛爸 2026-12-11
    03:12 新口径，03:57 「马上」令 — supersedes the v1.0.2 pure
    @-only rule, under which a non-@ message was dropped at ingest
    and the bot held no prior context when it was @'d). EVERY group
    message is now enqueued, with ``mentioned`` =
    ``{"at": bool, "name": bool, "context": bool, "addressed": bool}``
    recorded on the item (see :func:`_group_message_addressed`):
    ``at`` = the bot was @-mentioned; ``name`` = the bot's name
    appears with context pointing at it (question / task / direct
    address); ``context`` = no @ and no name, but the recent thread
    shows the message is directed at the bot (v1.0.8).
    Only an addressed message (at or name or context) may ever be
    claimed, woken, or replied to. A message that is none of those
    — plain chatter, or a third-person incidental name mention — is
    closed right here at ingest as context-only (status ``done``,
    reason ``context-only``, no reply): it stays in the queue as
    context (checkpoint summary + increment cover it), it never
    blocks the checkpoint high-water mark, and it can never be
    claimed.
    ``mentions`` carries the @-mentioned users; the bot's own entry
    has is_you=true (its id here is the group member_openid, NOT
    the READY user id). Falls back to scanning the content for the
    <@!id> marker. Returns the new item, or None (allowlist /
    duplicate only — addressing no longer drops anything).
    """
    _ensure_adapter_state(state)
    # Temporary keyword lifecycle: expired words die at intake.
    keywords_mod.prune_temp_keywords(state, now=now)
    # Debug: log the raw mention shape so the @ format can be verified
    # against a live group message (no credentials in a dispatch).
    print(f"[qq] group message mentions={json.dumps(data.get('mentions'), ensure_ascii=False)} "
          f"content={data.get('content')!r} bot_id={bot_id} "
          f"attachments={len(data.get('attachments') or [])}", flush=True)
    # Addressing verdict (v1.0.6 @/name, v1.0.8 + context): @ OR
    # name-with-context-pointing-at the bot OR context-directed
    # (no @, no name, but the recent thread shows the message is
    # aimed at the bot — see context_addresses_bot). Computed
    # BEFORE the strip below, on the raw content; `recent` is the
    # conversation this message lands in (the message itself is
    # not in the queue yet).
    if inbound is None:
        inbound = inbound_mod.normalize_qq_inbound(EV_GROUP, data)
    mentioned = _group_message_addressed(
        data, bot_id, recent=_recent_context(state, inbound.chat_id),
        state=state, now=now)
    inbound = inbound.with_mentioned(mentioned)
    # Strip a leading <@member_openid> marker ONLY when it is not the
    # bot's own mention. The bot's own @ is addressing evidence: if the
    # bot is @-mentioned first and we strip its marker, the queued text
    # looks like it only @'s someone else, and the responder then
    # misreads the item as not-addressed (2026-12-10 23:55 涛爸漏回：
    # @小平安排第一被剥掉，只剩 @小月亮 @曦仔，误判 not-addressed)。
    # The bot's group member_openid comes from the mentions entry with
    # is_you=true; fall back to bot_id (READY user id) if absent.
    content = data.get("content") or ""
    import re as _re
    bot_member_id = None
    for entry in data.get("mentions") or []:
        if isinstance(entry, dict) and entry.get("is_you") is True:
            bot_member_id = str(entry.get("id"))
            break
    if bot_member_id is None and bot_id:
        bot_member_id = str(bot_id)
    _m = _re.match(r"^<@!?([^>]+)>\s*", content)
    if _m and bot_member_id and str(_m.group(1)) == bot_member_id:
        # Leading marker is the bot's own @: keep it as addressing evidence.
        pass
    else:
        content = _re.sub(r"^<@[^>]+>\s*", "", content, count=1)
    data = dict(data)
    data["content"] = content
    # Same enqueue path as a group @-mention (same GroupMessage shape).
    item = ingest_group_at(state, data, now=now, mentioned_bot=mentioned["at"],
                           images=images, mentioned=mentioned,
                           inbound=inbound.with_text(content))
    if item is not None and mentioned.get("keyword") \
            and not mentioned.get("at") and not mentioned.get("name"):
        # Accepted headless hit: record it and extend each
        # temporary word by exactly 48 hours.  @/name messages
        # never reach this branch, so they never extend life.
        keywords_mod.record_headless_hits(
            state, mentioned.get("keyword_hits") or [], now=now,
            chat_id=inbound.chat_id, sender_name=inbound.user_name)
    if item is not None and not mentioned["addressed"]:
        # Context only: close at ingest so it can never be claimed,
        # woken, or replied to. It stays in the queue as context;
        # replied_at stays None (no reply went out), and done_reason
        # records why it was closed, so the audit trail can tell
        # context-only items from answered ones.
        item["status"] = "done"
        item["done_at"] = now if now is not None else time.time()
        item["done_reason"] = "context-only"
    return item


def ingest_c2c(state: dict, data: dict, *, now: float | None = None,
               images: list | None = None,
               inbound=None) -> dict | None:
    """Enqueue one C2C_MESSAGE_CREATE dispatch payload (``d``).

    Only the adopted owner's DMs are served (same rule as Telegram).
    Returns the new item, or None for a duplicate or a non-owner sender.
    The sender's user_openid is logged (no credentials in a dispatch)
    so the owner can be adopted with --adopt after their first DM.
    ``images`` (v1.0.5) is the list returned by
    :func:`collect_inbound_images` for this dispatch.
    """
    _ensure_adapter_state(state)
    if inbound is None:
        inbound = inbound_mod.normalize_qq_inbound(EV_C2C, data)
    sender_id = inbound.user_id
    print(f"[qq] c2c from user_openid={sender_id!r} "
          f"content={data.get('content')!r} owner={state.get('owner_id')!r} "
          f"attachments={len(data.get('attachments') or [])}",
          flush=True)
    owner_id = state.get("owner_id")
    if owner_id is None or sender_id != owner_id:
        return None
    item = queue_core.enqueue(
        state, platform=PLATFORM, external_id=inbound.message_id,
        chat_id=inbound.chat_id, chat_type="private",
        sender_id=sender_id,
        sender_name=inbound.user_name,
        is_bot=inbound.is_bot,
        text=inbound.text, date=data.get("timestamp"),
        item_class=queue_core.CLASS_REQUEST, now=now,
    )
    _attach_images(item, images)
    _attach_quote(item, data)
    if item is not None:
        # A DM is addressed to the bot by definition (no @ possible
        # in private chat); record the name check for the record.
        item["mentioned"] = {
            "at": False,
            "name": name_addresses_bot(inbound.text),
            "context": False,
            "keyword": False,
            "keyword_hits": [],
            "addressed": True,
        }
        item["inbound"] = inbound.with_mentioned(
            item["mentioned"]).queue_metadata()
    return item


def _expired_external_ids(state: dict) -> set:
    expired = set()
    for item in state.get("queue", []):
        if item.get("platform") == PLATFORM and item.get("status") == "expired":
            expired.add(str(item.get("external_id")))
    return expired



_REFERENTIAL_CUES = (
    "这个", "那个", "这条", "那条", "上面", "引用", "刚才", "你说的",
    "你回复", "回我哪", "哪一个", "哪个", "这句", "那句",
)


def _infer_quote(state: dict, item: dict) -> dict | None:
    """Quote for the agent payload (涛爸 2026-12-11 引用解读规则）.

    API-captured quote wins (source="api"). When the QQ dispatch
    carried no reference field, infer from the recent window of
    the same chat: prefer the bot's own most recent reply text
    (recorded as reply_text at send time), then the most recent
    item the bot replied to, then the most recent message.
    Inferred quotes are labelled source="inferred" — the agent
    must say which message it understood the quote to be when
    unsure, never pretend it read the quote directly. A quote
    never triggers a wake by itself; addressing is unchanged.
    """
    quote = item.get("quote")
    if isinstance(quote, dict) and (quote.get("content")
                                    or quote.get("message_id")):
        return {**quote, "source": "api"}
    chat_id = item.get("chat_id")
    received = item.get("received_at") or 0
    recent = [
        it for it in (state.get("queue") or [])
        if isinstance(it, dict)
        and it.get("chat_id") == chat_id
        and it.get("external_id") != item.get("external_id")
        and (it.get("received_at") or 0) <= received
    ]
    if not recent:
        return None
    text = item.get("text") or ""
    referential = any(cue in text for cue in _REFERENTIAL_CUES)
    for it in reversed(recent):
        if it.get("reply_text"):
            return {"source": "inferred", "basis": "bot-last-reply",
                    "content": it["reply_text"],
                    "in_reply_to": it.get("text") or "",
                    "referential": referential}
    for it in reversed(recent):
        if it.get("replied_at"):
            return {"source": "inferred", "basis": "bot-last-replied-item",
                    "content": it.get("text") or "",
                    "sender_name": it.get("sender_name") or "",
                    "referential": referential}
    last = recent[-1]
    return {"source": "inferred", "basis": "last-message",
            "content": last.get("text") or "",
            "sender_name": last.get("sender_name") or "",
            "referential": referential}

def _recent_context_views(state: dict, item: dict,
                          limit: int = 8) -> list:
    """Bounded recent same-chat context for keyword/context items.

    The checkpoint increment is empty when no usable checkpoint
    exists (the cloud case), which left keyword evaluation with
    no context to judge.  This carries the last few queue items
    (sender, truncated text, verdict, bot reply) directly.
    """
    chat_id = str(item.get("chat_id") or "")
    received = item.get("received_at") or 0
    views = []
    for other in state.get("queue") or []:
        if not isinstance(other, dict):
            continue
        if str(other.get("chat_id") or "") != chat_id:
            continue
        if str(other.get("external_id") or "") == str(
                item.get("external_id") or ""):
            continue
        if (other.get("received_at") or 0) > received:
            continue
        mentioned = other.get("mentioned") or {}
        views.append({
            "sender_name": other.get("sender_name") or "",
            "text": (other.get("text") or "")[:200],
            "status": other.get("status") or "",
            "addressed": bool(mentioned.get("addressed"))
            if isinstance(mentioned, dict) else False,
            "reply_text": (other.get("reply_text") or "")[:200],
        })
    return views[-limit:]


def _payload_item(state: dict, item: dict, expired_ids: set,
                  include_recent: bool = False) -> dict:
    # Defensive field access: a queue item missing a field must not
    # throw and poison the whole batch (2026-12-10 曦仔: 认领停摆时
    # 入站还照常，是这个版本的真 bug — a claim failure must never
    # take down intake). Missing fields fall back to empty values
    # and the item is still delivered; the gap is visible in the log.
    view = {
        "update_id": item.get("external_id", ""),
        "chat_id": item.get("chat_id", ""),
        "chat_type": item.get("chat_type", ""),
        "sender_name": item.get("sender_name", ""),
        "is_bot": item.get("is_bot", False),
        "text": item.get("text", ""),
        # Addressing verdict (v1.0.6 @/name, v1.0.8 + context):
        # {"at", "name", "context", "addressed"}. Items queued
        # before v1.0.6 carry no field; a claimed item was
        # addressed by construction under every rule so far, so
        # the default is addressed=True.
        "mentioned": item.get("mentioned") or {
            "at": True, "name": False, "context": False,
            "keyword": False, "keyword_hits": [], "addressed": True,
        },
        # Inbound images (v1.0.5): metadata + local path per image
        # (never the bytes). Empty for text-only items and for items
        # queued before v1.0.5.
        "images": item.get("images") or [],
        # Quoted-message capture (None/absent when the QQ
        # dispatch carried no reference field) + raw
        # dispatch field names for shape audit.
        "quote": _infer_quote(state, item),
        "raw_field_names": item.get("raw_field_names") or [],
    }
    mentioned = view["mentioned"] if isinstance(
        view["mentioned"], dict) else {}
    view["keyword_hits"] = mentioned.get("keyword_hits") or []
    view["reply_instruction"] = (
        "when replying, @ the sender and identify which message "
        "you are answering; the bridge send layer automatically "
        "prefixes 回你上一条「original key fragment」： and @s the "
        "sender, so do not add a second label")
    if mentioned.get("keyword") and not mentioned.get("at") \
            and not mentioned.get("name"):
        view["addressing_instruction"] = (
            "keyword trigger only: read recent_context/quote, "
            "judge whether this is related to you and needs a "
            "reply; reply @sender only if relevant, otherwise "
            "close done reason=keyword-irrelevant without replying")
    if include_recent or mentioned.get("keyword") \
            or mentioned.get("context"):
        view["recent_context"] = _recent_context_views(state, item)
    if item.get("chat_type") == "group":
        context = [
            entry
            for entry in state.get("group_buffer", [])
            if str(entry.get("external_id")) not in expired_ids
            and (
                entry.get("chat_id") == item["chat_id"]
                or (
                    entry.get("chat_id") is None
                    and item["chat_id"] == state.get("group_id")
                )
            )
        ]
        view["context"] = context
    return view


def build_payload(state: dict, batch: dict,
                    checkpoint: dict | str | None = "auto") -> dict:
    """Shape a claimed QQ batch into the wake payload (same shape as the
    Telegram adapter's, platform qq). Raises on a foreign item.

    Context checkpoint (v1.0.4): the payload carries
    ``context_summary`` (the checkpoint summary of everything
    processed before the checkpoint) plus ``context_increment`` (queue
    items after the checkpoint in the batch's chat, excluding the
    batch items themselves, which are the main increment in
    ``items``). The agent reads summary + increment instead of
    re-reading the full ``state.json``. ``checkpoint`` defaults to
    "auto" (load the checkpoint file, best-effort); pass None to opt
    out, or a checkpoint dict to use it directly. An unusable
    checkpoint (mark not in the queue) yields ``context_summary``
    None and an empty increment: the caller falls back to a full read.
    """
    for item in batch["items"]:
        if item["platform"] != PLATFORM:
            raise ValueError(
                f"refusing to shape a {item['platform']!r} item "
                "into a QQ payload"
            )
    expired_ids = _expired_external_ids(state)
    # Checkpoint context: summary of processed history + increment.
    # v1.0.8: the increment is bounded (bounded_incremental_context
    # caps it at QQ_BRIDGE_INCREMENT_MAX=20 and rolls the excess
    # into a compact "rolled" section on the summary) and the batch
    # items themselves are excluded from it by id.
    summary = None
    increment: list = []
    try:
        if checkpoint == "auto":
            checkpoint = checkpoint_mod.load_checkpoint()
        if isinstance(checkpoint, dict) and checkpoint_mod.checkpoint_usable(
                state, checkpoint):
            batch_ids = {
                str(it.get("external_id") or "") for it in batch["items"]
            }
            chat_id = batch["items"][0].get("chat_id") if batch["items"] else None
            # Latency: explicit @/name wakes carry a smaller
            # increment; keyword/context evaluation keeps the
            # full bounded window it needs to judge relevance.
            needs_context = any(
                isinstance(it.get("mentioned"), dict)
                and (it["mentioned"].get("keyword")
                     or it["mentioned"].get("context"))
                and not it["mentioned"].get("at")
                and not it["mentioned"].get("name")
                for it in batch["items"])
            summary, inc = checkpoint_mod.bounded_incremental_context(
                state, checkpoint, chat_id, exclude=batch_ids,
                max_increment=None if needs_context else 8)
            increment = inc
    except Exception:
        summary = None
        increment = []
    items = [
        _payload_item(state, item, expired_ids,
                      include_recent=not increment)
        for item in batch["items"]
    ]
    payload = {
        "platform": PLATFORM,
        "claim_token": batch["claim_token"],
        "count": len(items),
        "items": items,
    }
    payload.update(items[0])
    payload["context_summary"] = summary
    payload["context_increment"] = increment
    return payload


# --------------------------------------------------------------------------
# Gateway client (websocket-client transport; botpy/OpenClaw protocol)
# --------------------------------------------------------------------------

class QQGateway:
    """A QQ Bot gateway connection over websocket-client.

    Protocol (mirrors botpy's gateway.py / connection.py and the OpenClaw
    QQ plugin; transport is websocket-client, which honours the egress
    proxy from the environment — aiohttp does not here):
      Hello (op 10) -> Identify (op 2, token + intents) -> READY (op 0)
      Heartbeat (op 1, d = last seq) every heartbeat_interval; ack op 11.
      Dispatch (op 0): GROUP_AT_MESSAGE_CREATE / C2C_MESSAGE_CREATE etc.
      Reconnect (op 7) / Invalid session (op 9): Resume (op 6) first,
      then a fresh Identify when the session is invalid.

    ``on_dispatch(event_type, data)`` is called for each dispatch event
    the adapter cares about. ``on_ready(user)`` is called on READY.
    ``run()`` blocks and reconnects until :meth:`stop` is called.
    """

    def __init__(self, app_id: str, secret: str, *,
                 on_dispatch=None, on_ready=None,
                 verify_mode: bool = False):
        if websocket is None:
            raise QQError(
                "websocket-client is not importable; run with "
                "PYTHONPATH=/home/hatch/.local/lib/python3.12/site-packages"
            )
        self.app_id = app_id
        self.secret = secret
        self.on_dispatch = on_dispatch
        self.on_ready = on_ready
        self.verify_mode = verify_mode
        self.access_token: str | None = None
        self.gateway_url: str | None = None
        self.session_id: str | None = None
        self.last_seq: int | None = None
        self.heartbeat_interval = DEFAULT_HEARTBEAT_INTERVAL
        self.ready_user: dict | None = None
        self.heartbeat_acked = False
        self._ws = None
        self._stop = False
        self._ready = False
        # Bounded duplicate-delivery cache in front of intake
        # (MuseConnect-inspired); state-queue dedup still applies.
        self._dedup = inbound_mod.LruDedup(capacity=500)
        self._verify_hb_sent = False
        self._log_prefix = "[qq]"

    def log(self, msg: str) -> None:
        print(f"{self._log_prefix} {msg}", flush=True)

    def stop(self) -> None:
        self._stop = True
        ws = self._ws
        if ws is not None:
            with contextlib.suppress(Exception):
                ws.close()

    # -- connection setup -------------------------------------------------

    def _refresh_token(self) -> None:
        self.access_token = cached_access_token(self.app_id, self.secret)

    def _fetch_gateway(self) -> None:
        assert self.access_token is not None
        self.gateway_url = get_gateway_url(self.access_token)

    def _connect(self) -> None:
        assert self.gateway_url is not None
        self.log(f"connecting to gateway")
        self._ws = websocket.create_connection(self.gateway_url, timeout=15)
        raw = self._ws.recv()
        hello = json.loads(raw)
        if hello.get("op") != OP_HELLO:
            raise QQError(f"expected Hello (op 10), got: {raw[:200]}")
        interval_ms = hello.get("d", {}).get("heartbeat_interval")
        if interval_ms:
            self.heartbeat_interval = interval_ms / 1000.0
        self.log(f"hello ok, heartbeat interval {self.heartbeat_interval}s")

    def _identify(self) -> None:
        assert self._ws is not None and self.access_token is not None
        payload = {
            "op": OP_IDENTIFY,
            "d": {
                "token": f"QQBot {self.access_token}",
                "intents": INTENTS,
                "shard": [0, 1],
                "properties": {
                    "$os": "linux",
                    "$browser": "qq-bridge",
                    "$device": "qq-bridge",
                },
            },
        }
        self._ws.send(json.dumps(payload))
        self.log(f"identify sent (intents {INTENTS})")

    def _resume(self) -> None:
        assert self._ws is not None and self.access_token is not None
        payload = {
            "op": OP_RESUME,
            "d": {
                "token": f"QQBot {self.access_token}",
                "session_id": self.session_id,
                "seq": self.last_seq,
            },
        }
        self._ws.send(json.dumps(payload))
        self.log("resume sent")

    def _heartbeat(self) -> None:
        if self._ws is None:
            return
        self._ws.send(json.dumps({"op": OP_HEARTBEAT, "d": self.last_seq}))

    # -- message handling ---------------------------------------------------

    def _handle(self, msg: dict) -> str:
        """Handle one gateway frame. Returns 'reconnect' or 'invalid'
        when the caller should drop this connection, else 'ok'."""
        op = msg.get("op")
        if op == OP_DISPATCH:
            seq = msg.get("s")
            if seq is not None:
                self.last_seq = seq
            event_type = msg.get("t")
            data = msg.get("d") or {}
            if event_type == "READY":
                self.session_id = data.get("session_id")
                self.ready_user = data.get("user") or {}
                self._ready = True
                self.log(
                    f"READY user={self.ready_user.get('username')} "
                    f"id={self.ready_user.get('id')}"
                )
                if self.on_ready:
                    self.on_ready(self.ready_user)
            elif event_type == "RESUMED":
                self._ready = True
                self.log("resumed")
            elif event_type in (EV_GROUP_AT, EV_GROUP, EV_C2C):
                if self._dedup.duplicate(
                        msg.get("id") or msg.get("event_id"),
                        data.get("id") or data.get("msg_id")):
                    self.log(f"duplicate {event_type} dropped (LRU dedup)")
                    return "ok"
                if self.on_dispatch:
                    self.on_dispatch(event_type, data)
            else:
                self.log(f"dispatch {event_type} (ignored)")
            return "ok"
        if op == OP_HEARTBEAT:
            # Server heartbeat: answer with one of ours.
            self._heartbeat()
            return "ok"
        if op == OP_HEARTBEAT_ACK:
            self.heartbeat_acked = True
            return "ok"
        if op == OP_RECONNECT:
            self.log("gateway asked to reconnect (op 7)")
            return "reconnect"
        if op == OP_INVALID_SESSION:
            self.log("invalid session (op 9)")
            return "invalid"
        if op == OP_HELLO:
            interval_ms = msg.get("d", {}).get("heartbeat_interval")
            if interval_ms:
                self.heartbeat_interval = interval_ms / 1000.0
            return "ok"
        self.log(f"unhandled op {op}")
        return "ok"

    # -- main loop ----------------------------------------------------------

    def _run_once(self) -> None:
        """One connection session: connect, handshake, then the event
        loop until the socket closes or a reconnect is requested."""
        self._refresh_token()
        self._fetch_gateway()
        self._connect()
        resumed = self.session_id is not None and self.last_seq is not None
        if resumed:
            self._resume()
        else:
            self._identify()
        next_heartbeat = time.time() + self.heartbeat_interval
        while not self._stop:
            timeout = max(0.1, next_heartbeat - time.time())
            assert self._ws is not None
            self._ws.settimeout(timeout)
            try:
                raw = self._ws.recv()
            except websocket.WebSocketTimeoutException:
                raw = None
            except (websocket.WebSocketConnectionClosedException,
                    ConnectionError, OSError):
                self.log("gateway socket closed")
                return
            if raw is not None:
                try:
                    msg = json.loads(raw)
                except ValueError:
                    self.log("ignoring non-JSON frame")
                    continue
                verdict = self._handle(msg)
                if verdict == "reconnect":
                    return
                if verdict == "invalid":
                    # Resume failed: drop the session, next connect
                    # does a fresh Identify.
                    if resumed:
                        self.session_id = None
                        self.last_seq = None
                    return
                # Verify mode: send a heartbeat promptly after READY
                # (rather than waiting out the full ~41s interval) so
                # the ack arrives well before the verify timeout.
                if self.verify_mode and self._ready \
                        and not self._verify_hb_sent:
                    self._heartbeat()
                    self._verify_hb_sent = True
                    next_heartbeat = time.time() + self.heartbeat_interval
                if self.verify_mode and self._ready and self.heartbeat_acked:
                    self.log("verify: READY + heartbeat ack received")
                    self.stop()
                    return
            if time.time() >= next_heartbeat:
                self._heartbeat()
                next_heartbeat = time.time() + self.heartbeat_interval

    def run(self) -> None:
        """Block and keep the gateway connected, reconnecting on drops."""
        backoff = RECONNECT_BACKOFF_BASE
        while not self._stop:
            try:
                self._run_once()
            except QQError as exc:
                self.log(f"gateway error: {exc}")
            except Exception as exc:  # keep the daemon alive on surprises
                self.log(f"gateway unexpected error: {exc!r}")
            finally:
                ws, self._ws = self._ws, None
                if ws is not None:
                    with contextlib.suppress(Exception):
                        ws.close()
            if self._stop:
                break
            self.log(f"reconnecting in {backoff:.0f}s")
            time.sleep(backoff)
            backoff = min(backoff * 2, RECONNECT_BACKOFF_MAX)
            # A clean run resets the backoff.
            if self._ready:
                backoff = RECONNECT_BACKOFF_BASE


# --------------------------------------------------------------------------
# Responder self-healing (v1.0.8, 涛爸 2026-12-11 04:36 定）
#
# The resident responder reads a message with the bot's name in it,
# fails to reply, dies, and never comes back on its own — the main
# session has to pull it up by hand （涛爸：「这有点搞笑」). In the
# v1.0.6 incident three consecutive HTTP 400s stopped the responder
# and two pending items hung for 400+/200+ seconds.
#
# Why NOT option A (systemd service, Restart=always): the responder
# is a Muse agent session driven by the runtime/hook, not a
# standalone process — systemd can restart a process, it cannot
# restart an agent session, and a wrapper that drives `muse` CLI
# sessions from a unit would be fragile and outside this repo's
# scope. Option B (hook watchdog) is the safe choice: the
# qq-bridge-poll hook already runs every 5s and is always on, so it
# is the right place to notice a stalled reply path.
#
# How B works: a heartbeat file records the last intake activity
# (the daemon claiming/ingesting) and the last wake activity (the
# hook or the wait script emitting a wake payload). The hook checks,
# on every poll, whether addressed items have sat pending too long
# while the wake heartbeat is stale; when both are true it emits a
# watchdog payload (platform qq, watchdog=responder-stalled) that
# wakes the main agent to restart the responder. The watchdog fires
# at most once per 300s per stall episode (tracked in the hook
# state) so a long stall does not spam a wake every 5 seconds.
#
# Failure discipline is unchanged: after consecutive send failures
# the responder still stops (no infinite retry), but it leaves a
# log trail (responder.log SEND-FAILED lines, counted by
# recent_send_failure_streak) and the stall is discoverable by the
# hook — it never dies silently.
# --------------------------------------------------------------------------

def default_heartbeat_path() -> str:
    """Responder heartbeat file (0600, home persists across VM
    replacements). Overridable with QQ_BRIDGE_HEARTBEAT_PATH."""
    return os.environ.get("QQ_BRIDGE_HEARTBEAT_PATH") or os.path.expanduser(
        "~/.local/state/qq-responder/heartbeat.json")


def touch_heartbeat(kind: str, external_id: str | None = None,
                    path: str | None = None) -> bool:
    """Record activity in the heartbeat file. ``kind`` is "intake"
    (the daemon ingested/claimed) or "wake" (the hook/wait script
    emitted a wake payload). Best-effort, never raises: a heartbeat
    failure must never break intake or waking.
    """
    path = path or default_heartbeat_path()
    try:
        now = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime())
        data: dict = {}
        try:
            with open(path, "r", encoding="utf-8") as handle:
                loaded = json.load(handle)
            if isinstance(loaded, dict):
                data = loaded
        except (OSError, ValueError):
            data = {}
        if kind == "intake":
            data["last_intake_at"] = now
        elif kind == "wake":
            data["last_wake_at"] = now
            if external_id:
                data["last_wake_external_id"] = str(external_id)
        parent = os.path.dirname(path)
        os.makedirs(parent, mode=0o700, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=parent, prefix="heartbeat.tmp.")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(json.dumps(data, ensure_ascii=False))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
        return True
    except OSError:
        return False


def load_heartbeat(path: str | None = None) -> dict | None:
    """Load the heartbeat file, or None when missing/corrupt.
    Never raises."""
    path = path or default_heartbeat_path()
    try:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _parse_heartbeat_time(value) -> float | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        from datetime import datetime

        return datetime.fromisoformat(
            value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def default_responder_log_path() -> str:
    """Responder log (written by the responder agent). Overridable
    with QQ_BRIDGE_RESPONDER_LOG."""
    return os.environ.get("QQ_BRIDGE_RESPONDER_LOG") or os.path.expanduser(
        "~/.local/state/qq-responder/responder.log")


def recent_send_failure_streak(log_path: str | None = None,
                               limit: int = 20) -> int:
    """Trailing SEND-FAILED lines in the responder log (v1.0.6 left
    three in a row before the responder stopped). Counts the
    consecutive failures at the tail of the last ``limit`` non-empty
    lines. 0 when the log is missing/unreadable or the last line is
    not a failure. Never raises."""
    path = log_path or default_responder_log_path()
    try:
        with open(path, "r", encoding="utf-8") as handle:
            lines = [ln.strip() for ln in handle if ln.strip()]
    except OSError:
        return 0
    streak = 0
    for line in reversed(lines[-limit:]):
        if "SEND-FAILED" in line:
            streak += 1
        else:
            break
    return streak


# Watchdog thresholds (seconds). A pending addressed item older than
# PENDING_STALL_SECONDS with a wake heartbeat older than
# WAKE_STALL_SECONDS (or no heartbeat at all) means the reply path
# is stalled. Env-overridable.
PENDING_STALL_SECONDS = 120
WAKE_STALL_SECONDS = 180
WATCHDOG_QUIET_SECONDS = 300


def responder_stalled(state: dict, heartbeat: dict | None,
                      now: float | None = None,
                      pending_stall_seconds: int = PENDING_STALL_SECONDS,
                      wake_stall_seconds: int = WAKE_STALL_SECONDS,
                      log_path: str | None = None) -> dict | None:
    """Watchdog decision (pure function, tested): None when the reply
    path looks alive, else a stall report.

    Fires when at least one addressed item has sat ``pending`` longer
    than ``pending_stall_seconds`` AND the wake heartbeat is stale
    (missing, unparseable, or older than ``wake_stall_seconds``).
    The report lists the stale pending items (short views), whether
    their lane is blocked by an in-flight batch (a stuck send, not
    a dead responder), the last wake/intake times, and the trailing
    send-failure streak from the responder log.
    """
    now = time.time() if now is None else now
    pending = []
    for item in state.get("queue") or []:
        if not isinstance(item, dict):
            continue
        if item.get("platform") != PLATFORM:
            continue
        if item.get("status") != "pending":
            continue
        if item.get("replied_at") is not None:
            continue
        if not _mentioned_addressed(item):
            continue
        received = item.get("received_at") or 0
        if now - received <= pending_stall_seconds:
            continue
        pending.append({
            "external_id": checkpoint_mod.short_id(
                item.get("external_id") or ""),
            "sender_name": item.get("sender_name") or "",
            "text": (item.get("text") or "")[:80],
            "age_seconds": int(now - received),
        })
    if not pending:
        return None
    last_wake = _parse_heartbeat_time(
        (heartbeat or {}).get("last_wake_at"))
    last_intake = _parse_heartbeat_time(
        (heartbeat or {}).get("last_intake_at"))
    wake_stale = last_wake is None or now - last_wake > wake_stall_seconds
    if not wake_stale:
        return None
    busy_lanes = {
        (it.get("platform"), it.get("chat_id"))
        for it in state.get("queue") or []
        if isinstance(it, dict) and it.get("status") in ("claimed", "sending")
    }
    lane_blocked = any(
        (PLATFORM, _lane_of_pending(state, p)) in busy_lanes
        for p in pending
    )
    return {
        "kind": "responder-stalled",
        "pending": pending,
        "lane_blocked": lane_blocked,
        "last_wake_at": (heartbeat or {}).get("last_wake_at"),
        "last_intake_at": (heartbeat or {}).get("last_intake_at"),
        "send_failure_streak": recent_send_failure_streak(log_path),
        "pending_stall_seconds": pending_stall_seconds,
        "wake_stall_seconds": wake_stall_seconds,
    }


def _lane_of_pending(state: dict, short_view: dict):
    """Chat id of a pending item, looked up by its short id (the
    watchdog report only carries short ids)."""
    short = short_view.get("external_id") or ""
    for item in state.get("queue") or []:
        if not isinstance(item, dict):
            continue
        if checkpoint_mod.short_id(item.get("external_id") or "") == short:
            return item.get("chat_id")
    return None


# --------------------------------------------------------------------------
# Burst coalescing (v1.0.8, 曦仔提案 5): one sender firing several
# messages in a few seconds should wake the responder ONCE, not once
# per message — and the owner's messages wake immediately.
#
# How: the daemon no longer claims on dispatch for non-owner senders
# (ingest only); the sweep claims. A non-owner lane is claimable when
# its oldest pending item is old enough to have settled
# (QQ_BRIDGE_COALESCE_SECONDS, default 10s) or when the burst is
# already evident (2+ pending items from the same sender in the
# lane — claim them together now). The owner's items always claim
# immediately (涛爸's messages are never held for coalescing).
# The settle delay is bounded (10s) and far inside the 5-minute
# passive-reply window, so a burst costs one wake instead of several
# at the price of at most ~10s on the first claim. An explicit @
# also bypasses the settle (a deliberate call claims immediately);
# the window applies to the softer name/context calls, where a burst
# is the common shape. The sweep runs
# every QQ_BRIDGE_SWEEP_SECONDS (default 10s) so the settle window
# is honoured promptly.
# --------------------------------------------------------------------------

def coalesce_seconds() -> int:
    """Settle window for burst coalescing (default 3s).

    Latency upgrade: the old 10s settle plus a 10s sweep could
    hold a name/context/keyword call for ~20s before claim.
    Owner and explicit-@ messages still bypass entirely."""
    return _env_int("QQ_BRIDGE_COALESCE_SECONDS", 3)


def _coalesce_ready(state: dict, now: float | None = None) -> bool:
    """True when a claim should proceed now under the coalescing
    rule. Decides on the first pending item in a free lane (the
    same lane claim_batch would pick): owner → now; 2+ pending
    from the same sender in that lane → now (burst evident); oldest
    item older than the settle window → now; otherwise wait for
    the burst to settle or the window to expire. False when there
    is nothing pending or every lane is busy.
    """
    now = time.time() if now is None else now
    queue = [it for it in (state.get("queue") or []) if isinstance(it, dict)]
    pending = [
        it for it in queue
        if it.get("platform") == PLATFORM
        and it.get("status") == "pending"
        and it.get("replied_at") is None
    ]
    if not pending:
        return False
    pending.sort(key=lambda it: it.get("received_at") or 0)
    busy_lanes = {
        (it.get("platform"), it.get("chat_id"))
        for it in queue if it.get("status") in ("claimed", "sending")
    }
    owner_id = state.get("owner_id")
    for item in pending:
        lane = (item.get("platform"), item.get("chat_id"))
        if lane in busy_lanes:
            continue
        sender = item.get("sender_id")
        if owner_id and sender == owner_id:
            return True
        # An explicit @ is a deliberate call: claim immediately, never
        # held for coalescing. The settle window applies to the softer
        # name/context calls, where a burst is the common shape.
        mentioned = item.get("mentioned")
        if isinstance(mentioned, dict) and mentioned.get("at"):
            return True
        lane_items = [
            it for it in pending
            if (it.get("platform"), it.get("chat_id")) == lane
        ]
        same_sender = [
            it for it in lane_items if it.get("sender_id") == sender
        ]
        if len(same_sender) >= 2:
            return True
        age = now - (item.get("received_at") or now)
        if age >= coalesce_seconds():
            return True
        return False
    return False


# --------------------------------------------------------------------------
# Daemon (intake + claim + wake payload)
# --------------------------------------------------------------------------

def _claim_and_payload(store: JsonStateStore,
                       placeholder_sender=None) -> dict | None:
    batch_size = _env_int("QQ_BRIDGE_BATCH_SIZE", 3)
    stale_ttl = float(_env_int("QQ_BRIDGE_STALE_TTL", int(queue_core.DEFAULT_STALE_TTL)))
    placeholder_target = None
    with store.transaction() as state:
        _ensure_adapter_state(state)
        keywords_mod.prune_temp_keywords(state)
        # Context checkpoint (v1.0.4): advance over newly-done items
        # here too (the daemon previously never advanced it — only
        # --done and the hook/wait scripts did — so the increment
        # grew whenever the responder was down). Best-effort.
        try:
            checkpoint_mod.maybe_advance(state)
        except Exception:
            pass
        # Burst coalescing (v1.0.8 proposal 5): hold the claim while
        # a same-sender burst may still be arriving; the sweep
        # retries within seconds. Owner messages bypass the hold.
        if not _coalesce_ready(state):
            return None
        # Claim, drop context-no-reply items, and if a whole lane
        # filtered out, immediately try the next lane instead of
        # waiting for the next sweep/poll tick.
        for _attempt in range(4):
            batch = queue_core.claim_batch(
                state, platform=PLATFORM, batch_size=batch_size,
                stale_ttl=stale_ttl,
                group_pending_ttl=queue_core.DEFAULT_GROUP_PENDING_TTL,
                private_pending_ttl=None,
            )
            if batch is None:
                return None
            touch_heartbeat("intake")
            kept = filter_context_no_reply(state, batch["items"])
            if kept:
                break
        else:
            return None
        placeholder_target = claim_placeholder_target(
            {"items": kept}, state=state)
        payload = build_payload(
            state, {"claim_token": batch["claim_token"], "items": kept})
    if placeholder_target is not None and placeholder_sender is not None:
        try:
            placeholder_sender(placeholder_target)
        except Exception:
            pass
    return payload


def _safe_claim_and_payload(store: JsonStateStore,
                            placeholder_sender=None) -> dict | None:
    """Claim a batch and build its payload, never raising.

    A claim failure must never take down intake: when claiming
    throws (bad state, a malformed item, a transient store error),
    log it and return None so the gateway loop keeps receiving.
    The periodic sweep retries the claim, so a transient failure
    self-heals instead of stalling the lane (2026-12-10 曦仔 bug).
    """
    try:
        return _claim_and_payload(
            store, placeholder_sender=placeholder_sender)
    except Exception as exc:  # noqa: BLE001 - claim must never kill intake
        print(f"[qq] claim failed (will retry on sweep): {exc!r}",
              flush=True)
        return None


def _claim_sweep(store: JsonStateStore, stop: "threading.Event",
                 interval: float, placeholder_sender=None) -> None:
    """Background sweep: claim pending items even when no new
    message arrives.

    The daemon used to claim only inside on_dispatch (on message
    arrival), so a claim failure on arrival — or a gap with no new
    messages — left pending items unclaimed until the next arrival.
    The sweep retries every ``interval`` seconds, so a stalled
    claim self-heals instead of needing a restart.
    """
    while not stop.wait(interval):
        payload = _safe_claim_and_payload(
            store, placeholder_sender=placeholder_sender)
        if payload is not None:
            print(json.dumps(payload, ensure_ascii=False), flush=True)


def run_daemon(app_id: str, secret: str) -> int:
    """Run the gateway daemon: ingest, claim, print wake payloads."""
    import threading

    store = JsonStateStore(state_path())
    # Bot's own user id, from READY; used to spot @-mentions inside
    # GROUP_MESSAGE_CREATE payloads.
    bot_id_holder: dict = {"id": None, "ready": False}
    # One downloader for the daemon lifetime; the token is fetched
    # lazily on the first image download, not at connect time.
    downloader = AttachmentDownloader(app_id, secret)

    def _placeholder_sender(target):
        spawn_claim_placeholder(
            target, app_id, secret, store=store)

    def _should_collect_images(event_type: str, data: dict) -> bool:
        """Gate for inbound image downloads: only fetch images for a
        message that will actually be enqueued. Since v1.0.6 every
        group message is enqueued (addressed ones as work,
        context-only ones as context), images are fetched for every
        group message — a screenshot posted now is context when the
        bot is @'d about it later. Non-owner DMs are still dropped
        at ingest, so their images are never fetched.
        """
        if event_type == EV_GROUP_AT:
            return True
        if event_type == EV_GROUP:
            return True
        if event_type == EV_C2C:
            try:
                state = store.load()
            except Exception:
                return False
            owner_id = state.get("owner_id")
            author = data.get("author") or {}
            return bool(owner_id) and author.get("user_openid") == owner_id
        return False

    def on_dispatch(event_type: str, data: dict) -> None:
        # Normalized inbound boundary: every channel payload becomes
        # an InboundMessage before addressing, commands or queueing.
        inbound = inbound_mod.normalize_qq_inbound(event_type, data)
        # Slash commands are handled at the gateway layer and never
        # enter the agent wake queue.  Group commands require an @
        # (selected or hand-typed — equivalent); private commands
        # trigger directly.
        if event_type in (EV_GROUP_AT, EV_GROUP, EV_C2C):
            at_mentioned = (
                event_type == EV_GROUP_AT
                or _mentions_bot(data, bot_id_holder["id"])
                or hand_typed_at_bot(inbound.text)
            )
            try:
                if maybe_handle_slash_command(
                        store, inbound, at_mentioned=at_mentioned,
                        app_id=app_id, secret=secret,
                        ready=bool(bot_id_holder.get("ready"))):
                    return
            except Exception as exc:  # noqa: BLE001 - never kill intake
                print(f"[qq] slash command failed: {exc!r}", flush=True)
        # Inbound images (v1.0.5): download BEFORE the transaction.
        # The store transaction holds an exclusive flock, so network
        # I/O inside it would block every other bridge process; and
        # a failed download must never take down intake. Images for
        # a message that will be dropped are not fetched at all.
        images = None
        if event_type in (EV_GROUP_AT, EV_GROUP, EV_C2C) \
                and _should_collect_images(event_type, data):
            try:
                images = collect_inbound_images(data, downloader=downloader)
            except Exception as exc:  # noqa: BLE001 - never kill intake
                print(f"[qq] image collect failed: {exc!r}", flush=True)
                images = None
        is_owner_item = False
        with store.transaction() as state:
            _ensure_adapter_state(state)
            if event_type == EV_GROUP_AT:
                item = ingest_group_at(state, data, images=images,
                                       inbound=inbound)
            elif event_type == EV_GROUP:
                item = ingest_group_message(state, data, bot_id_holder["id"],
                                            images=images, inbound=inbound)
            elif event_type == EV_C2C:
                item = ingest_c2c(state, data, images=images,
                                  inbound=inbound)
            else:
                item = None
            if item is not None:
                print(
                    f"[qq] ingested {event_type} "
                    f"external_id={item['external_id']} "
                    f"chat_id={item['chat_id']}",
                    flush=True,
                )
                # Burst coalescing (v1.0.8 proposal 5): only the
                # owner's messages claim immediately on arrival.
                # Everyone else's messages settle in the queue and
                # are claimed by the sweep, so a same-sender burst
                # merges into one wake instead of one wake per
                # message. The owner never waits for coalescing.
                is_owner_item = bool(
                    state.get("owner_id")
                    and item.get("sender_id") == state.get("owner_id")
                )
            # Intake heartbeat (v1.0.8 watchdog): the daemon is
            # alive and receiving. Best-effort, inside the
            # transaction so the timestamp and the queue move
            # together; a heartbeat failure never breaks intake.
            try:
                touch_heartbeat("intake")
            except Exception:
                pass
        # Guarded: a claim failure must not abort the dispatch /
        # gateway loop (that is the 2026-12-10 stall: intake kept
        # working while claiming died). The sweep retries it.
        # v1.0.8: claim on arrival only for the owner's messages;
        # the sweep (default 10s) claims everything else, after
        # the coalesce settle window.
        if is_owner_item:
            payload = _safe_claim_and_payload(
                store, placeholder_sender=_placeholder_sender)
            if payload is not None:
                print(json.dumps(payload, ensure_ascii=False), flush=True)

    def on_ready(user: dict) -> None:
        # The gateway already logs the READY line; record the bot's own
        # user id so GROUP_MESSAGE_CREATE @-mentions can be spotted.
        bot_id_holder["id"] = user.get("id")
        bot_id_holder["ready"] = True

    # Burst coalescing (v1.0.8 proposal 5): the sweep is now the
    # primary claim path for non-owner messages (on-dispatch claims
    # only the owner's), so it must tick faster than the settle
    # window — default 10s (was 30s), still env-overridable.
    sweep_interval = float(_env_int("QQ_BRIDGE_SWEEP_SECONDS", 2))
    sweep_stop = threading.Event()
    sweep_thread = threading.Thread(
        target=_claim_sweep,
        args=(store, sweep_stop, sweep_interval, _placeholder_sender),
        name="qq-claim-sweep", daemon=True,
    )
    sweep_thread.start()
    gateway = QQGateway(app_id, secret, on_dispatch=on_dispatch, on_ready=on_ready)
    gateway.log(f"daemon starting (app_id {app_id}, platform qq)")
    try:
        gateway.run()
    except KeyboardInterrupt:
        gateway.log("stopped")
    finally:
        sweep_stop.set()
    return 0


def verify(app_id: str, secret: str, timeout: float = 30.0) -> int:
    """Connect, wait for READY + one heartbeat ack, print the result and
    exit. Does not send any message."""
    gateway = QQGateway(app_id, secret, verify_mode=True)
    import threading

    timer = threading.Timer(timeout, gateway.stop)
    timer.daemon = True
    timer.start()
    try:
        gateway.run()
    finally:
        timer.cancel()
    result = {
        "hello": gateway.heartbeat_interval > 0,
        "ready": gateway._ready,
        "heartbeat_ack": gateway.heartbeat_acked,
        "ready_user": None,
    }
    if gateway.ready_user:
        result["ready_user"] = {
            "id": gateway.ready_user.get("id"),
            "username": gateway.ready_user.get("username"),
            "bot": gateway.ready_user.get("bot"),
        }
    print(json.dumps(result, ensure_ascii=False))
    return 0 if (gateway._ready and gateway.heartbeat_acked) else 1


# --------------------------------------------------------------------------
# Send path (fenced, like Telegram's --send-fenced)
# --------------------------------------------------------------------------

def send_fenced(store: JsonStateStore, external_id: str, claim_token: str,
                text: str, app_id: str, secret: str,
                limiter: RateLimiter | None = None) -> dict:
    """Fenced send for one claimed QQ item.

    Order (mirrors Telegram): rate-check first (a refusal leaves the item
    claimed for retry), then mark_sending (the fence), then the QQ API
    call. Returns ``{"ok": True, "message_id": ...}`` or
    ``{"ok": False, "stage": ...}`` where stage is one of
    ``config`` / ``stale`` / ``rate_limited`` / ``unknown``.
    ``unknown`` means the send outcome is not established: the item stays
    in ``sending`` for operator reconciliation — never auto-retried.
    """
    if not text:
        return {"ok": False, "stage": "input"}
    limiter = limiter or RateLimiter()
    sender_id = None
    labelled_text = text
    with store.transaction() as state:
        _ensure_adapter_state(state)
        item = queue_core.find_item(state, PLATFORM, external_id)
        if item is None:
            return {"ok": False, "stage": "stale"}
        chat_type = item.get("chat_type")
        chat_id = item.get("chat_id")
        if chat_type not in ("group", "private") or not chat_id:
            return {"ok": False, "stage": "config"}
        scope = "group" if chat_type == "group" else "c2c"
        # Passive reply (msg_id = the incoming message id). Always the
        # case on this path: we only ever reply to a queued item.
        kind = "passive"
        if not limiter.allow(scope, kind):
            return {"ok": False, "stage": "rate_limited"}
        if not queue_core.mark_sending(state, PLATFORM, external_id, claim_token):
            return {"ok": False, "stage": "stale"}
        labelled_text = _labelled_reply_text(item, text)
        item["reply_text"] = labelled_text
        # Who asked, for the auto-@ below: the sender's group
        # member_openid (group items only; C2C has nobody to @).
        sender_id = item.get("sender_id")
    # Fence is in. The send itself is outside the transaction (network).
    try:
        access_token = cached_access_token(app_id, secret)
        if scope == "group":
            # Reply to whoever asked: @ the sender so they see the
            # reply (涛爸 2026-12-11 03:57). Skip the marker when the
            # reply text already @'s them (never double-@).
            mentions = (
                [sender_id] if sender_id
                and not _already_mentions(labelled_text, sender_id)
                else None
            )
            result = send_group_message(
                access_token, chat_id, labelled_text,
                msg_id=external_id, msg_seq=1,
                mentions=mentions,
            )
        else:
            result = send_c2c_message(
                access_token, chat_id, labelled_text,
                msg_id=external_id, msg_seq=1
            )
    except QQError as exc:
        print(f"[qq] send failed (unknown outcome): {exc}", file=sys.stderr)
        return {"ok": False, "stage": "unknown"}
    message_id = result.get("id")
    if not message_id:
        print(
            f"[qq] send returned no message id (unknown outcome): "
            f"{json.dumps(result)[:300]}",
            file=sys.stderr,
        )
        return {"ok": False, "stage": "unknown"}
    try:
        with store.transaction() as state:
            _ensure_adapter_state(state)
            _learn_from_reply_in_state(
                state,
                queue_core.find_item(state, PLATFORM, external_id),
                labelled_text)
    except Exception:
        pass  # learning never turns a delivered reply unknown
    return {"ok": True, "message_id": message_id}


def send_image_fenced(store: JsonStateStore, external_id: str,
                      claim_token: str, image_path: str,
                      caption: str | None, app_id: str, secret: str,
                      limiter: RateLimiter | None = None) -> dict:
    """Fenced image send for one claimed QQ item.

    Same order as send_fenced (rate-check, then mark_sending fence, then
    the QQ API calls), but the send is two steps: upload the file to get
    ``file_info``, then send msg_type 7 with it. The caption (stdin,
    optional) goes as the message ``content``. Returns
    ``{"ok": True, "message_id": ...}`` or ``{"ok": False, "stage": ...}``
    with the same stage meanings as send_fenced. A failed upload before
    any message is sent leaves the outcome unknown (item stays sending).
    """
    if not image_path or not os.path.isfile(image_path):
        return {"ok": False, "stage": "input"}
    if os.path.getsize(image_path) > MAX_IMAGE_BYTES:
        return {"ok": False, "stage": "input"}
    limiter = limiter or RateLimiter()
    sender_id = None
    labelled_caption = caption
    with store.transaction() as state:
        _ensure_adapter_state(state)
        item = queue_core.find_item(state, PLATFORM, external_id)
        if item is None:
            return {"ok": False, "stage": "stale"}
        chat_type = item.get("chat_type")
        chat_id = item.get("chat_id")
        if chat_type not in ("group", "private") or not chat_id:
            return {"ok": False, "stage": "config"}
        scope = "group" if chat_type == "group" else "c2c"
        kind = "passive"
        if not limiter.allow(scope, kind):
            return {"ok": False, "stage": "rate_limited"}
        if not queue_core.mark_sending(state, PLATFORM, external_id, claim_token):
            return {"ok": False, "stage": "stale"}
        sender_id = item.get("sender_id")
        labelled_caption = _labelled_reply_text(item, caption or "")
    # Fence is in. Upload + send are outside the transaction (network).
    try:
        access_token = cached_access_token(app_id, secret)
        file_info = upload_file(
            access_token, chat_id, scope == "group", image_path,
        )
        if scope == "group":
            if sender_id and not _already_mentions(
                    labelled_caption, sender_id):
                labelled_caption = (
                    f"{mention(str(sender_id))} {labelled_caption}")
            result = send_group_image(
                access_token, chat_id, file_info,
                content=labelled_caption or None,
                msg_id=external_id, msg_seq=1,
            )
        else:
            result = send_c2c_image(
                access_token, chat_id, file_info,
                content=labelled_caption or None,
                msg_id=external_id, msg_seq=1,
            )
    except QQError as exc:
        print(f"[qq] image send failed (unknown outcome): {exc}",
              file=sys.stderr)
        return {"ok": False, "stage": "unknown"}
    message_id = result.get("id")
    if not message_id:
        print(
            f"[qq] image send returned no message id (unknown outcome): "
            f"{json.dumps(result)[:300]}",
            file=sys.stderr,
        )
        return {"ok": False, "stage": "unknown"}
    return {"ok": True, "message_id": message_id}




def send_placeholder(chat_type: str, chat_id: str, text: str,
                     app_id: str, secret: str,
                     limiter=None, mentions=None) -> dict:
    """Send a short placeholder proactively, without touching the
    queue. Best effort: failure returns {"ok": False} and the full
    reply still comes via reply_cycle. Never claims."""
    if not text or chat_type not in ("group", "c2c") or not chat_id:
        return {"ok": False, "stage": "input"}
    limiter = limiter or RateLimiter()
    scope = "group" if chat_type == "group" else "c2c"
    if not limiter.allow(scope, "proactive"):
        return {"ok": False, "stage": "rate_limited"}
    try:
        access_token = cached_access_token(app_id, secret)
        if scope == "group":
            result = send_group_message(
                access_token, chat_id, text, mentions=mentions)
        else:
            result = send_c2c_message(access_token, chat_id, text)
    except QQError as exc:
        print(f"[qq] placeholder send failed: {exc}", file=sys.stderr)
        return {"ok": False, "stage": "unknown"}
    message_id = result.get("id")
    if not message_id:
        return {"ok": False, "stage": "unknown"}
    return {"ok": True, "message_id": message_id}


PLACEHOLDER_TEXT = "收到，正在处理…"


_ACK_ONLY_RE = re.compile(
    r"^\s*(?:<@[^>]+>\s*)?[@＠]?\s*\S{0,12}?"
    r"(收到|知悉|确认收到|好的|明白了|谢谢|辛苦了)")
_PLACEHOLDER_TASK_CUES = (
    "?", "？", "吗", "请", "帮", "处理", "升级", "测试", "查",
    "发", "报", "修", "改", "看", "回答", "回复", "解决",
)


def _placeholder_eligible(item: dict, state: dict | None = None) -> bool:
    """A placeholder promises a reply, so only send one when a
    reply is actually expected: explicit @/name or context items
    that need a reply.  Keyword-only items are evaluation-only
    (the agent may close them silently) and ack-only confirmations
    must not be answered with "收到，正在处理…"."""
    mentioned = item.get("mentioned")
    if isinstance(mentioned, dict):
        if not mentioned.get("addressed"):
            return False
        if mentioned.get("keyword") and not mentioned.get("at") \
                and not mentioned.get("name"):
            return False
    text = item.get("text") or ""
    if _ACK_ONLY_RE.search(text) and not any(
            cue in text for cue in _PLACEHOLDER_TASK_CUES):
        return False
    if isinstance(mentioned, dict) and mentioned.get("context") \
            and not mentioned.get("at") and not mentioned.get("name"):
        return needs_reply(text, mentioned, recent=[])
    return True


def claim_placeholder_target(batch: dict, state: dict | None = None):
    """Decide + mark the claim-time placeholder (latency fix).

    Called inside the claim transaction.  Marks
    ``placeholder_marked_at``/``placeholder_sent_at`` so a
    lease-recycle re-claim never double-posts, and returns a
    target dict; the send happens after commit in a thread and
    records ``placeholder_delivered_at``/message id on success,
    which is what claim->placeholder latency is measured from.
    """
    for item in (batch or {}).get("items") or []:
        if not isinstance(item, dict):
            continue
        if item.get("placeholder_sent_at"):
            continue
        if not _placeholder_eligible(item, state=state):
            continue
        now = time.time()
        item["placeholder_marked_at"] = now
        item["placeholder_sent_at"] = now
        return {
            "external_id": str(item.get("external_id") or ""),
            "chat_type": "group" if item.get("chat_type") == "group"
            else "c2c",
            "chat_id": str(item.get("chat_id") or ""),
            "sender_id": str(item.get("sender_id") or ""),
            "text": _labelled_reply_text(item, PLACEHOLDER_TEXT),
            "claimed_at": item.get("claimed_at"),
            "marked_at": now,
        }
    return None


def spawn_claim_placeholder(target, app_id: str, secret: str,
                            limiter=None, store=None) -> None:
    """Fire the claim placeholder in a daemon thread (best effort).

    ``target`` is the dict from :func:`claim_placeholder_target`
    (a legacy ``(chat_type, chat_id, text)`` tuple still works).
    With ``store``, the delivery outcome is recorded on the item
    so claim->placeholder latency is measured, not assumed.
    """
    if not target:
        return
    sender_id = ""
    if isinstance(target, dict):
        chat_type = target.get("chat_type") or "group"
        chat_id = target.get("chat_id") or ""
        text = target.get("text") or PLACEHOLDER_TEXT
        external_id = target.get("external_id") or ""
        sender_id = str(target.get("sender_id") or "")
    else:
        chat_type, chat_id, text = target
        external_id = ""
    if not chat_id:
        return

    def _send():
        result = {"ok": False, "stage": "unknown"}
        try:
            result = send_placeholder(
                chat_type, chat_id, text, app_id, secret,
                limiter=limiter,
                mentions=([sender_id] if chat_type == "group"
                           and sender_id else None))
        except Exception as exc:  # never block the real reply
            print(f"[qq] claim placeholder failed: {exc!r}",
                  file=sys.stderr)
        if store is not None and external_id:
            try:
                with store.transaction() as state:
                    _ensure_adapter_state(state)
                    item = queue_core.find_item(
                        state, PLATFORM, external_id)
                    if item is not None:
                        if result.get("ok"):
                            item["placeholder_delivered_at"] = time.time()
                            item["placeholder_message_id"] = str(
                                result.get("message_id") or "")
                        else:
                            item["placeholder_failed_at"] = time.time()
                            item["placeholder_failure_stage"] = str(
                                result.get("stage") or "unknown")
            except Exception:
                pass

    threading.Thread(target=_send, name="qq-claim-placeholder",
                     daemon=True).start()


def _keyword_hits_of(item: dict | None) -> list:
    mentioned = (item or {}).get("mentioned")
    if isinstance(mentioned, dict):
        return mentioned.get("keyword_hits") or []
    return []


def _learn_from_reply_in_state(state: dict, item: dict | None,
                               reply_text: str) -> None:
    """Self-expand temp keywords + relevant feedback after a reply.

    Runs inside the caller's transaction.  Candidates come from
    the reply and the original message; expansion only ever
    enters the temporary layer.
    """
    if item is None:
        return
    hits = _keyword_hits_of(item)
    if hits:
        keywords_mod.keyword_feedback(
            state, [hit.get("keyword") for hit in hits
                    if isinstance(hit, dict)], relevant=True)
    keywords_mod.learn_from_text(
        state,
        (reply_text or "") + "\n" + (item.get("text") or ""),
        source=f"reply:{str(item.get('external_id') or '')[-8:]}",
        bot_names=bot_names())


def _keyword_feedback_for_done(state: dict, item: dict | None,
                               reason: str | None) -> None:
    """Irrelevant feedback when the agent closes a keyword item
    without replying.  Ack-only is not irrelevant."""
    if item is None:
        return
    if (reason or "") not in ("keyword-irrelevant",
                              "context-no-reply", "not-addressed"):
        return
    hits = _keyword_hits_of(item)
    if hits:
        keywords_mod.keyword_feedback(
            state, [hit.get("keyword") for hit in hits
                    if isinstance(hit, dict)], relevant=False)


def _keyword_cli(store, args) -> int | None:
    """Keyword operator commands; None when not a keyword command.

    These never need the AppSecret: they only touch this bot's
    state (permanent layer is manual, temp layer self-expands).
    """
    if not (getattr(args, "keywords", False)
            or getattr(args, "keyword_add_temp", None)
            or getattr(args, "keyword_add_permanent", None)
            or getattr(args, "keyword_feedback", None)):
        return None
    with store.transaction() as state:
        _ensure_adapter_state(state)
        if args.keyword_add_temp:
            result = keywords_mod.add_temp_keywords(
                state, args.keyword_add_temp,
                source=args.keyword_source or "agent-cli",
                bot_names=bot_names())
        elif args.keyword_add_permanent:
            result = keywords_mod.add_permanent_keywords(
                state, args.keyword_add_permanent)
        elif args.keyword_feedback:
            word, verdict = args.keyword_feedback
            result = keywords_mod.keyword_feedback(
                state, [word], relevant=(verdict == "relevant"))
        else:
            result = keywords_mod.keyword_summary(
                state, bot_names=bot_names(), prune=True)
    _print_json({"ok": True, **result})
    return 0


# --------------------------------------------------------------------------
# CLI (operator commands mirror the Telegram adapter's)
# --------------------------------------------------------------------------

def _print_json(obj: dict) -> None:
    print(json.dumps(obj, ensure_ascii=False))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="QQ adapter for the bridge (platform qq)."
    )
    parser.add_argument("--app-id", default=None,
                        help="Bot AppID (or QQ_BRIDGE_APP_ID).")
    parser.add_argument("--verify", action="store_true",
                        help="Connect, wait for READY, print result, exit.")
    parser.add_argument("--send-fenced", nargs=2, metavar=("EXTERNAL_ID", "TOKEN"),
                        help="Send stdin text as a fenced reply to a claimed item.")
    parser.add_argument("--send-image", nargs=3,
                        metavar=("EXTERNAL_ID", "TOKEN", "IMAGE_PATH"),
                        help="Send an image file as a fenced reply to a claimed item; "
                        "optional caption read from stdin.")
    parser.add_argument("--send-c2c-image", nargs=2,
                        metavar=("USER_OPENID", "IMAGE_PATH"),
                        help="Send an image file proactively to a C2C user "
                        "(1/day limit); optional caption read from stdin.")
    parser.add_argument("--sending", nargs=2, metavar=("EXTERNAL_ID", "TOKEN"),
                        help="Mark a claimed item sending (fence only).")
    parser.add_argument("--replied", nargs=3,
                        metavar=("EXTERNAL_ID", "MESSAGE_ID", "TOKEN"),
                        help="Record that the reply went out.")
    parser.add_argument("--done", nargs="+", metavar="EXTERNAL_ID TOKEN [REASON] [EVIDENCE]",
                        help="Close a claimed/sending item.")
    parser.add_argument("--release", nargs=2, metavar=("EXTERNAL_ID", "TOKEN"),
                        help="Release a claimed item back to pending.")
    parser.add_argument("--send-failed", nargs=2, metavar=("EXTERNAL_ID", "TOKEN"),
                        help="Mark a sending item failed (platform explicitly refused).")
    parser.add_argument("--purge-expired", action="store_true",
                        help="Expire stale pending conversation items.")
    parser.add_argument("--adopt", metavar="OWNER_OPENID",
                        help="Bind the owner QQ user openid once.")
    parser.add_argument("--keywords", action="store_true",
                        help="Show permanent/temp keyword library "
                        "with remaining temp life.")
    parser.add_argument("--keyword-add-temp", nargs="+", metavar="WORD",
                        help="Self-expand temporary keyword(s) "
                        "(7-day life, headless hit +48h).")
    parser.add_argument("--keyword-add-permanent", nargs="+",
                        metavar="WORD",
                        help="Manually add permanent keyword(s).")
    parser.add_argument("--keyword-source", default="agent-cli",
                        help="Source label for --keyword-add-temp.")
    parser.add_argument("--keyword-feedback", nargs=2,
                        metavar=("WORD", "relevant|irrelevant"),
                        help="Agent relevance feedback for a temp word.")
    parser.add_argument("--keyword-state-path", default=None,
                        help="State file for keyword commands "
                        "(cloud: the bot SQLite db).")
    parser.add_argument("--push-subscribed", action="store_true",
                        help="Send stdin text proactively to every "
                        "/push here subscribed conversation.")
    args = parser.parse_args(argv)

    if args.keywords or args.keyword_add_temp \
            or args.keyword_add_permanent or args.keyword_feedback:
        keyword_store = JsonStateStore(
            args.keyword_state_path or state_path())
        return _keyword_cli(keyword_store, args)

    try:
        app_id = read_app_id(args.app_id)
        secret = read_app_secret()
    except QQError as exc:
        _print_json({"ok": False, "stage": "config", "error": str(exc)})
        return 1

    store = JsonStateStore(state_path())

    if args.verify:
        return verify(app_id, secret)

    if args.send_fenced:
        external_id, claim_token = args.send_fenced
        text = sys.stdin.read()
        result = send_fenced(store, external_id, claim_token, text, app_id, secret)
        _print_json(result)
        return 0 if result.get("ok") else 1

    if args.send_image:
        external_id, claim_token, image_path = args.send_image
        caption = sys.stdin.read().strip() or None
        result = send_image_fenced(
            store, external_id, claim_token, image_path, caption,
            app_id, secret,
        )
        _print_json(result)
        return 0 if result.get("ok") else 1

    if args.send_c2c_image:
        user_openid, image_path = args.send_c2c_image
        caption = sys.stdin.read().strip() or None
        if not os.path.isfile(image_path) or \
                os.path.getsize(image_path) > MAX_IMAGE_BYTES:
            _print_json({"ok": False, "stage": "input"})
            return 1
        limiter = RateLimiter()
        if not limiter.allow("c2c", "proactive"):
            _print_json({"ok": False, "stage": "rate_limited"})
            return 1
        try:
            access_token = cached_access_token(app_id, secret)
            file_info = upload_file(
                access_token, user_openid, False, image_path)
            result = send_c2c_image(
                access_token, user_openid, file_info,
                content=caption or None)
        except QQError as exc:
            print(f"[qq] proactive image send failed: {exc}",
                  file=sys.stderr)
            _print_json({"ok": False, "stage": "unknown"})
            return 1
        message_id = result.get("id")
        if not message_id:
            print(
                f"[qq] proactive image send returned no id: "
                f"{json.dumps(result)[:300]}",
                file=sys.stderr,
            )
            _print_json({"ok": False, "stage": "unknown"})
            return 1
        _print_json({"ok": True, "message_id": message_id})
        return 0

    if args.sending:
        external_id, claim_token = args.sending
        with store.transaction() as state:
            _ensure_adapter_state(state)
            ok = queue_core.mark_sending(state, PLATFORM, external_id, claim_token)
        _print_json({"ok": ok})
        return 0 if ok else 1

    if args.replied:
        external_id, message_id, claim_token = args.replied
        with store.transaction() as state:
            _ensure_adapter_state(state)
            ok = queue_core.mark_replied(
                state, PLATFORM, external_id, message_id, claim_token
            )
        _print_json({"ok": ok})
        return 0 if ok else 1

    if args.done:
        if len(args.done) < 2:
            _print_json({"ok": False, "error": "need EXTERNAL_ID TOKEN"})
            return 1
        external_id, claim_token = args.done[0], args.done[1]
        reason = args.done[2] if len(args.done) > 2 else "done"
        evidence = args.done[3] if len(args.done) > 3 else ""
        with store.transaction() as state:
            _ensure_adapter_state(state)
            _done_item = queue_core.find_item(
                state, PLATFORM, external_id)
            ok = queue_core.mark_done(
                state, PLATFORM, external_id, claim_token,
                reason=reason, evidence=evidence,
            )
            if ok:
                _keyword_feedback_for_done(state, _done_item, reason)
                # Context checkpoint (v1.0.4): a batch is processed
                # once its items are done. Advance the checkpoint
                # over newly-done items (high-water mark only); a
                # failed batch never advances. Best-effort: a
                # checkpoint failure must never break --done.
                try:
                    checkpoint_mod.maybe_advance(state)
                except Exception:
                    pass
        _print_json({"ok": ok})
        return 0 if ok else 1

    if args.release:
        external_id, claim_token = args.release
        with store.transaction() as state:
            _ensure_adapter_state(state)
            ok = queue_core.release(state, PLATFORM, external_id, claim_token)
        _print_json({"ok": ok})
        return 0 if ok else 1

    if args.send_failed:
        external_id, claim_token = args.send_failed
        with store.transaction() as state:
            _ensure_adapter_state(state)
            ok = queue_core.mark_send_failed(
                state, PLATFORM, external_id, claim_token
            )
        _print_json({"ok": ok})
        return 0 if ok else 1

    if args.purge_expired:
        with store.transaction() as state:
            _ensure_adapter_state(state)
            expired = queue_core.expire_stale_pending(
                state, platform=PLATFORM,
                group_ttl=queue_core.DEFAULT_GROUP_PENDING_TTL,
                private_ttl=None,
            )
        _print_json({
            "ok": True,
            "expired": len(expired),
            "external_ids": [item["external_id"] for item in expired],
        })
        return 0

    if args.push_subscribed:
        text = sys.stdin.read().strip()
        result = send_to_push_subscribers(store, text, app_id, secret)
        _print_json(result)
        return 0 if result.get("ok") else 1

    if args.adopt:
        requested = args.adopt.strip()
        if not requested:
            _print_json({"ok": False, "error": "invalid-owner-id"})
            return 1
        with store.transaction() as state:
            _ensure_adapter_state(state)
            existing = state.get("owner_id")
            if existing is not None and existing != requested:
                _print_json({"ok": False, "error": "owner-already-adopted"})
                return 1
            state["owner_id"] = requested
        _print_json({"ok": True, "owner_id": requested})
        return 0

    # No operator command: run the gateway daemon.
    return run_daemon(app_id, secret)


if __name__ == "__main__":
    raise SystemExit(main())
