# QQ adapter (`bridge_core/qq.py`)

Per-member local QQ adapter for the bridge. One bot per process, no central
server. It feeds QQ group @-mentions and C2C private messages into the
bridge's shared queue (`bridge_core/state.json`, same file as Telegram), so
the same claim / reply / discipline flow applies, keyed by platform `qq`.

## Why the transport is raw, not botpy

The official botpy SDK's aiohttp WebSocket cannot traverse this VM's egress
proxy: it fails with SSL `WRONG_VERSION_NUMBER` even with `trust_env`
forced (verified 2026-12-10, recorded in MEMORY.md). The raw stack is
verified working on the same bot: `urllib` for REST and `websocket-client`
for the gateway WebSocket (Hello / READY / heartbeat ack all pass, bot
小平安, AppID 1906664369). So this adapter uses that raw stack for
transport, and follows the official botpy / OpenClaw QQ plugin patterns for
message handling, intents and rate limits. botpy is **not** imported and is
**not** required to run the adapter.

## Setup (per member, on their own computer)

1. The bot's AppID is the public identifier. Pass it per call with
   `--app-id <appid>` or set `QQ_BRIDGE_APP_ID`.
2. The AppSecret lives in a 0600 file, never in the repo, logs, or the
   vault surrogate (the surrogate corrupts long secrets):
   `~/.config/qq-bot/app-secret` (one line, no trailing newline needed).
3. Run Python with the user site-packages on the path (websocket-client
   is installed there):
   `PYTHONPATH=/home/hatch/.local/lib/python3.12/site-packages`

## Run

```sh
# Daemon: gateway intake + claim + wake payloads (stdout, one JSON line each).
PYTHONPATH=/home/hatch/.local/lib/python3.12/site-packages \
  python3 -m bridge_core.qq --app-id 1906664369

# Verify only: connect, wait for READY + one heartbeat ack, print result, exit.
# Sends nothing.
PYTHONPATH=/home/hatch/.local/lib/python3.12/site-packages \
  python3 -m bridge_core.qq --app-id 1906664369 --verify
```

The daemon prints `[qq] ...` status lines and, when a batch is claimed, one
wake payload JSON line (same shape as the Telegram adapter's, plus
`"platform": "qq"`). The launcher reads stdout lines and hands the payload
to the agent turn.

## Reply (operator / agent turn)

Same discipline as Telegram: `--send-fenced` → `--replied` → `--done`,
each once. The bot must be online (daemon running) for a send to be
accepted by QQ.

```sh
echo "reply text" | python3 -m bridge_core.qq --app-id 1906664369 \
  --send-fenced <external-id> <claim-token>
python3 -m bridge_core.qq --app-id 1906664369 --replied <external-id> <claim-token>
python3 -m bridge_core.qq --app-id 1906664369 --done <external-id> <claim-token> replied
```

`--send-fenced` returns `{"ok": true, "message_id": ...}` on success, or
`{"ok": false, "stage": ...}` with stage `config` / `stale` /
`rate_limited` / `unknown`. `unknown` means the send outcome is not
established: the item stays in `sending` for operator reconciliation —
never auto-retried. Only use `--send-failed` when QQ explicitly refused
the send.

### Auto-@ and msg_type (v1.0.6)

A reply @'s whoever asked, so they see it (涛爸 2026-12-11 03:57:
「你@他，否则他看不到回复」). The send layer builds the @ marker
itself — `send_group_message` / `send_c2c_message` take a `mentions`
list of group member_openids, and `--send-fenced` passes the queued
item's sender automatically (skipped when the reply text already @'s
them; never double-@). Callers never hand-write `<@...>` in the text.

@ rendering needs `msg_type 2` (markdown). `msg_type 0` (plain text)
renders an @ as the raw number string — a confirmed bug (曦仔
2026-12-10 22:43, msg_type 2 tested). Text sends therefore default
to `msg_type 2`; `QQ_BRIDGE_MSG_TYPE=0` switches back to plain text.
NOTE: 涛爸 has not yet personally confirmed 曦仔's msg_type 2 render
test — the default is set on 涛爸's 「马上」 fix order for the @
problem, and is called final only once he confirms the rendering.
Image sends (`msg_type 7`) are untouched.

Body shape (v1.0.7 fix): `msg_type 2` carries the text in
`markdown.content`, NOT in a top-level `content` field — that field
is only valid for `msg_type 0`. v1.0.6 sent
`{"msg_type": 2, "content": "..."}` and the API rejected every plain
text send with HTTP 400 「无效 markdown content」 (code 40034011).
`_text_body()` builds the body per msg_type so callers cannot get
the shape wrong again. Plain text is valid markdown content
(markdown is a superset of plain text), so no escaping is needed.

Other operator commands (same semantics as Telegram's):
`--sending`, `--release`, `--purge-expired`, `--adopt <owner QQ openid>`.

## Images (rich media)

QQ images are three steps: upload the file to get a `file_info`, then
send `msg_type 7` carrying it. Single image cap is 3MB.

```sh
# Fenced image reply to a claimed item (caption from stdin, optional).
echo "caption" | python3 -m bridge_core.qq --app-id 1906664369 \
  --send-image <external-id> <claim-token> /path/to/image.png
# Proactive image to a C2C user (1/day limit; caption from stdin).
echo "caption" | python3 -m bridge_core.qq --app-id 1906664369 \
  --send-c2c-image <user-openid> /path/to/image.png
```

Both return `{"ok": true, "message_id": ...}` on success, or
`{"ok": false, "stage": ...}` with the same stage meanings as
`--send-fenced`. `--send-image` follows the same fence discipline
(rate-check → mark_sending → upload → send); `--send-c2c-image` is a
one-shot proactive send (no queue item). After a fenced image send,
still run `--replied` and `--done` as usual.

Verified 2026-12-10: the orange Piccolo avatar PNG (1.2MB) was uploaded
and sent to the owner's C2C as `msg_type 7`, message id returned ok.

## Inbound images (v1.0.5)

2026-12-11 涛爸派活（「你把 bug 修复一下，并且升级拉图片的」）：
a group message that is only a picture used to arrive with empty
text, so the responder literally could not see it.

Receive side: the gateway delivers a picture message with an
`attachments` list on the dispatch `d`
(`[{content_type, filename, url, size, width, height, ...}]`; the
`url` is host+path without a scheme, or a full https URL; group and
C2C share the shape). The daemon downloads each image **before**
the queue transaction (network I/O must never hold the store lock,
and a failed download must never take down intake) to
`~/.local/state/qq-bridge/images/YYYY-MM-DD/<external-id>-<n>-<name>`
(0600, home-persisted, never `/tmp`), and records filename,
content_type, size, width, height, URL, local path and status on the
queued item (`images`, never the bytes). Downloads go through the
egress proxy with `Authorization: QQBot <token>` (QQ's multimedia
CDN requires it; a 401/403 retries once without the header). Only
QQ/Tencent CDN hosts are allowed (SSRF guard); per-image cap is the
3MB send cap, at most 5 images per message. Non-image attachments
are recorded, not downloaded.

Only messages that will actually be enqueued are fetched (an @-only
or owner check first) — downloading pictures from messages the bridge
is about to drop would store other people's images for nothing.

The wake payload (`_payload_item`) and the responder's wait record
both carry the item's `images` list. An image-only message gets a
`[图片：a.jpg、b.png]` marker appended to its text (undownloaded
ones marked 未下载）, so the responder knows a picture arrived
instead of seeing blank text. The bot's own @ marker is kept in
front of it — it is the addressing evidence (v1.0.3).

Honest limit: carrying the file path is not visual understanding.
Whether the resident responder can actually *see* the picture
depends on the agent's vision capability; v1.0.5 guarantees the
image is downloaded, saved at a known path, and named in the
payload. Retention (how long downloaded images are kept) is still
open — propose 7 days + a cleanup sweep, to confirm with 曦仔.

## What it receives

- Group @-mentions (`GROUP_AT_MESSAGE_CREATE`): enqueued, classified
  protection-first (bare greeting → conversation, everything else →
  request). Only groups listed in `QQ_BRIDGE_GROUP_IDS` (comma-separated
  `group_openid`s) are served when that variable is set; unset = all groups
  the bot is in. Set it to the test group while verifying.
- C2C private messages (`C2C_MESSAGE_CREATE`): only the adopted owner's
  DMs are enqueued (`--adopt <owner user openid>`); other senders are
  dropped. Owner DMs are always protected requests.
- Full group messages (`GROUP_MESSAGE_CREATE`): **full enqueue with
  a `mentioned` flag** (v1.0.6, 涛爸 2026-12-11 03:12 新口径，
  03:57 「马上」令 — supersedes the v1.0.2 pure @-only rule, under
  which a non-@ message was dropped at ingest and the bot held no
  prior context when it was @'d). EVERY group message is enqueued,
  with `mentioned` = `{"at", "name", "addressed"}` on the item:
  `at` = the bot was @-mentioned; `name` = the bot's name
  (「小平安」) appears with context pointing at it — a question, a
  task, a direct address （「小平安，这个怎么做？」「小平安帮我修
  一下桥」); `addressed` = at or name. Only an addressed message
  may ever be claimed, woken, or replied to. A message that is
  neither — plain chatter, or a third-person incidental name
  mention （「小平安还没回」「问小平安」) — is closed at ingest
  as context-only (status `done`, reason `context-only`, no reply):
  it stays in the queue as context (checkpoint summary + increment
  cover it) and can never be claimed. The wake payload carries
  `mentioned` per item. Private (C2C) messages are unaffected: a DM
  is addressed to the bot by definition, no @ possible or needed,
  and is always replied to. (Supersedes v1.0.2 @-only; the
  2026-12-10 "no @ needed" rule and the "@ someone else → drop"
  narrowing are both subsumed.)
- Images in a message (group or C2C) arrive as `attachments` and
  are downloaded to `~/.local/state/qq-bridge/images/` and recorded
  on the item (see "Inbound images (v1.0.5)" above); an image-only
  message is enqueued with a `[图片：...]` text marker, never dropped
  as blank text.
- Full group messages (`GROUP_MESSAGE_CREATE`) are not delivered by
  botpy 1.2.1's intents and are not handled here; the gateway only sends
  @-mentions and C2C under the minimum intents (bits 0 and 25, value
  33554433). Do not enable bits 26/27/4 unless the bot enables them —
  the gateway rejects Identify with op 9.

## Claim stall fix (v1.0.1)

2026-12-10 曦仔: the claim thread stalled while intake kept working
(messages only came in, never went out), fixed only by restarting.
Root cause: the daemon claimed only inside on_dispatch (on message
arrival), and a claim failure aborted the gateway loop, so claiming
died while intake survived. Fix (v1.0.1):
- `_safe_claim_and_payload` wraps the claim: a failure is logged and
  returns None instead of aborting the dispatch/gateway loop.
- A background sweep thread (`QQ_BRIDGE_SWEEP_SECONDS`, default 30s)
  claims pending items even with no new message arriving, so a
  stalled claim self-heals instead of needing a restart.
- `_payload_item` reads fields defensively (`.get` with defaults),
  so one malformed queue item cannot poison the whole batch.

## Context checkpoint (v1.0.4)

2026-12-10 涛爸派活：每次 @唤醒，回复员/hook 都从头把队列上下文
再读一遍（全量 state.json），白白浪费输入 token 和时间。根因：
QQ 的 wake payload 的 `context` 恒为 `[]`（group_buffer 只在 TG
适配器里填，QQ 从不写），且没 @ 的群消息在 ingest 层直接丢弃，
所以被 @ 时手里无前文。

Fix: a checkpoint file `~/.local/state/qq-bridge/checkpoint.json`
(`bridge_core/checkpoint.py`). Everything processed up to the
checkpoint is compressed into a rule-based summary (counts,
per-sender counts, last 5 raw items); only items after the
checkpoint are read in full. The wake payload carries
`context_summary` (the checkpoint) plus `context_increment`
(post-checkpoint items in the batch's chat, excluding the batch
itself); the responder's wait record carries the same two fields.
The agent reads summary + increment instead of the full queue.

Advance rule: the checkpoint only moves forward over DONE items
(high-water mark). A batch still claimed/pending/sending never
advances it, so a failed batch is never skipped. Advancing happens
in `--done` (after a successful close) and lazily in the hook /
wait script (catch-up over already-done items). A missing, corrupt,
or stale checkpoint (mark not in the queue) falls back to a full
read; no message is ever lost because of the checkpoint.

## Rate limits

Per bot: passive group reply 5/min, proactive group 10/min, proactive
C2C 1/day (passive C2C replies capped at 5/min defensively). The limiter
is file-backed (`<state>.qq-rate.json`, shared by daemon and CLI). A
refused send returns `stage: rate_limited` and leaves the item claimed
for a later retry.

## State files

- Queue: `$QQ_BRIDGE_STATE_PATH` or `$TELEGRAM_BRIDGE_STATE_PATH` or
  `bridge_core/state.json` (shared with Telegram by default).
- Rate limits: `<state path>.qq-rate.json` (+ `.lock`).
- Inbound images: `~/.local/state/qq-bridge/images/YYYY-MM-DD/`
  (0600 files, 0700 dirs; overridable with `QQ_BRIDGE_IMAGE_DIR`).
- Nothing credential-bearing is written to either file.

## Tests

Offline unit tests (no network, no credentials):

```sh
python3 -m unittest discover -s tests
```

`tests/test_qq_adapter.py` covers intake mapping, classification, the
rate limiter, payload shaping, and the gateway's op handling (Hello /
READY / heartbeat / dispatch / invalid-session) with a fake socket.
