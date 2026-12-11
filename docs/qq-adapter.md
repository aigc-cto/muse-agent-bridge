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
CDN requires it; a 401/403 retries once without the header).
Verified 2026-12-11 with a real group image: the bare CDN host
`multimedia.nt.qq.com.cn` blackholes overseas egress (0 bytes,
90s+), so multimedia URLs are fetched from the regional mirrors
`hk.multimedia.nt.qq.com.cn` then `gz.multimedia.nt.qq.com.cn`
(same signed path, ~1.3-1.8s) before falling back to the original
host; each attempt is capped at 12s. Only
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
  prior context when it was @'d; v1.0.8 adds the `context` verdict).
  EVERY group message is enqueued, with `mentioned` =
  `{"at", "name", "context", "addressed"}` on the item: `at` = the
  bot was @-mentioned; `name` = the bot's name (「小平安」) appears
  with context pointing at it — a question, a task, a direct address
  （「小平安，这个怎么做？」「小平安帮我修一下桥」); `context` =
  no @ and no name, but the recent thread shows the message is
  directed at the bot (v1.0.8: a second-person 「你」 with a question
  / task / reply reference, AND a recent item in the same chat that
  was addressed to the bot or that the bot replied to — e.g.
  「你到底行不行啊？」「怎么还没回复我」 in a test thread);
  `addressed` = at or name or context. Only an addressed message
  may ever be claimed, woken, or replied to. A message that is none
  of those — plain chatter, or a third-person incidental name mention
  （「小平安还没回」「问小平安」) — is closed at ingest as
  context-only (status `done`, reason `context-only`, no reply): it
  stays in the queue as context (checkpoint summary + increment cover
  it) and can never be claimed. The wake payload carries `mentioned`
  per item. Private (C2C) messages are unaffected: a DM is addressed
  to the bot by definition, no @ possible or needed, and is always
  replied to. (Supersedes v1.0.2 @-only; the 2026-12-10 "no @ needed"
  rule and the "@ someone else → drop" narrowing are both subsumed.)

  **Three-step rule (v1.0.8, 涛爸 2026-12-11 04:36 定）:** recognising
  a message as directed at the bot does NOT mean it must be answered.
  Step 1 recognises (at / name / context above); step 2 evaluates
  whether it needs a reply — a question / task / direct dialogue
  does, a pure exclamation / already-answered question / idle chat
  does not; step 3 replies (with an @ to whoever asked) only when
  step 2 says yes. The evaluation only gates context-addressed items;
  an explicit @ or name call always gets a reply (the v1.0.6 contract).
  A context item that needs no reply is closed at claim/wake time
  (status `done`, reason `context-no-reply`) and never reaches a wake
  payload. Background: v1.0.6 stored the context but never used it for
  the addressing decision — 涛爸: 「那去识别上下文干什么？不是脱裤子
  放屁吗？」 — so v1.0.8 uses the recent thread (last 5 items in the
  chat) for the verdict instead of reading only the single message.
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
- A background sweep thread (`QQ_BRIDGE_SWEEP_SECONDS`, default 10s
  since v1.0.8, was 30s) claims pending items even with no new
  message arriving, so a stalled claim self-heals instead of needing
  a restart. Since v1.0.8 the sweep is the primary claim path for
  non-owner messages (on-dispatch claims only the owner's, so a
  same-sender burst can settle and merge into one wake).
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
wait script (catch-up over already-done items); v1.0.8 also advances
it in the daemon's claim path, because the daemon previously never
advanced it at all and the increment grew whenever the responder was
down. A missing, corrupt, or stale checkpoint (mark not in the queue)
falls back to a full read; no message is ever lost because of the
checkpoint.

## v1.0.8: context three-step, responder watchdog, token budget

2026-12-11 涛爸定（04:36 对话框）+ 曦仔 token 优化提案（04:09）。

**Context three-step** — see "What it receives" above: step 1 recognises
(at / name / context), step 2 evaluates (needs_reply), step 3 decides.
The context verdict uses the last 5 items in the chat; the evaluation
only gates context-addressed items and closes the no-reply ones as
`context-no-reply` at claim/wake time (daemon `_claim_and_payload`,
hook `qq-bridge-poll.py`, wait script `qq-wait-item.py` — all three
wake paths apply the same filter).

**Responder self-healing (watchdog, option B).** The resident responder
reads a message with the bot's name, fails to reply, dies, and never
comes back on its own — 涛爸: 「这有点搞笑」. Why not option A (a
systemd service with Restart=always)? The responder is a Muse agent
session driven by the runtime/hook, not a standalone process: systemd
can restart a process, it cannot restart an agent session. Option B
is the safe choice: the `qq-bridge-poll` hook already runs every 5s
and is always on, so it watches. A heartbeat file
`~/.local/state/qq-responder/heartbeat.json` records the last intake
activity (daemon ingest/claim) and the last wake activity (hook/wait
emitting a payload). When addressed items have sat pending longer
than 120s while the wake heartbeat is stale (> 180s), the hook emits
a watchdog payload (`{"platform": "qq", "watchdog":
"responder-stalled", ...}` — pending short views, lane_blocked flag,
last wake/intake times, trailing send-failure streak) that wakes the
main agent to restart the responder. At most once per 300s per stall
episode, so a long stall does not spam a wake every 5 seconds. After
consecutive send failures the responder still stops (no infinite
retry), but it leaves a log trail and the stall is discoverable — it
never dies silently.

**Token budget (曦仔提案 1/2/5/6).**
- Increment cap (1): the wake payload's `context_increment` is capped
  at `QQ_BRIDGE_INCREMENT_MAX` (default 20 items).
- Roll-up (2): the excess over the cap rolls into a compact `rolled`
  section on a copy of the summary (`{count, senders, recent: last 3
  excess items}`); the rolling is done by the waker at payload-build
  time (`bounded_incremental_context`), and the checkpoint file itself
  is still advanced only by `maybe_advance` over done items. When the
  checkpoint is unusable the increment is NOT capped (it is the whole
  context then). Measured on the 2026-12-11 snapshot (chars → est.
  tokens at ~2 chars/token, Chinese-heavy text): real snapshot
  5019 chars (~2509 tok) → 3998 chars (~1999 tok), −20%; synthetic
  61-item increment 19935 chars (~9967 tok) → 6913 chars (~3456 tok),
  −65%. The real-snapshot saving is almost all short ids; the
  synth-61 saving is the cap + roll-up + short ids.
- Burst coalescing (5): the daemon no longer claims on dispatch for
  non-owner senders (ingest only); the sweep claims. A non-owner lane
  is claimable when its oldest pending item settled
  (`QQ_BRIDGE_COALESCE_SECONDS`, default 10s) or when the burst is
  already evident (2+ pending from the same sender — claim together
  now). The owner's messages and explicit @-mentions always claim
  immediately. Sweep default is now 10s (was 30s) so the settle window
  is honoured promptly. Worst case a single message waits ~10s + one
  sweep tick, far inside the 5-minute passive-reply window.
- Short ids (6): context views (increment items, checkpoint `recent`)
  carry the last 8 chars of the external id instead of the full
  ~50-char id (they were ~25% of the increment payload). Main payload
  items and the checkpoint high-water mark keep the FULL id — those
  are action targets and must match exactly. Never look an item up
  by a short id.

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
- Responder heartbeat: `~/.local/state/qq-responder/heartbeat.json`
  (v1.0.8 watchdog; overridable with `QQ_BRIDGE_HEARTBEAT_PATH`).
- Nothing credential-bearing is written to either file.

## Tests

Offline unit tests (no network, no credentials):

```sh
python3 -m unittest discover -s tests
```

`tests/test_qq_adapter.py` covers intake mapping, classification, the
rate limiter, payload shaping, and the gateway's op handling (Hello /
READY / heartbeat / dispatch / invalid-session) with a fake socket.

## 被动 keyword 库（主仓 v1.0.16 / 云桥 v2.0.7，涛爸 2026-12-11 定）

无 @、无名字（无头）消息的上下文识别走两层 keyword，`bridge_core/keywords.py`：

- **永驻层**：身份/称呼/头衔/职业/专业/项目核心词，人工维护、每 bot 独立。来源叠加：bot 名 + 环境变量 `QQ_BRIDGE_KEYWORDS_PERMANENT`（逗号分隔）+ 可选文件 `QQ_BRIDGE_KEYWORDS_FILE`（JSON `{"permanent":[...]}` 或逐行）+ state `keyword_permanent`（CLI `--keyword-add-permanent` / 云 API `POST /v1/keywords/permanent` 写入）。小平安 profile 仅当 bot 名含「小平安」时启用（小平安、平安、技术总监、CTO、W3、云桥、桥、织梦、画布、寻址、mesh、claim、fence、QQ bot、QQ机器人、技术群、网关、队列、认领、占位、引用消息、关键词）；其他 bot 不继承，必须按自己的身份/职业/专业/项目细节建库。
- **临时层**：自我拓展产生，存 state `keyword_temp`（来源/创建时间/过期时间/命中计数/权重）。初始生命周期一周（`expires_at = created_at + 7 天`）；**无头消息每命中一次 `expires_at` 加时 48 小时**（不重置为一周）；到期未再命中自动删除（入站与 claim 时清理）。只有无头命中加时，@ /名字消息里出现不加时。容量默认 200（`QQ_BRIDGE_KEYWORD_TEMP_CAPACITY`），溢出淘汰低权重/少命中/最旧。
- **自我拓展**：回复成功后网关从回复正文+原消息自动提取候选词（引号短语、版本号、技术 token、团队人名、模块/系统/故障类短语）入临时层；agent 也可显式写：CLI `--keyword-add-temp 词 --source 来源` / 云 API `POST /v1/keywords/temp`。拓展只进临时层，永驻层不自动改。单字/通用词/凭证类词（token/secret/密码/验证码等）永不入库。
- **触发（源头收紧）**：无头 context/keyword 只认 owner（涛爸本人，按 state `owner_id` 对群 `member_openid`/`user_openid`）发送的消息。涛爸无头消息含永驻或临时 keyword → verdict 记 `keyword=True` + `keyword_hits`（词/层级），唤醒 agent 读上下文评估：相关才 @对方回，无关关账 `keyword-irrelevant` 不回。其他任何人（含 bot 与真人）的无头消息不触发唤醒，入队即静默关账 `context-only`，只留作上下文窗口，也不给临时词加时；找 bot 请 @（选择/手打等同）或喊名字，bot 互聊本身带 @ 不受影响。keyword 只触发阅读评估，不等于必须回复（涛爸三步口径）。明确对别人说（结构化 @ 他人、手打 @ 他人、他人名字呼格、第三人称转交）时，context 与 keyword 一律不触发。
- **回复标明原句**：群回复 @ 发送者，正文由发送层统一加 `⟦回你上一条「原句关键片段」⟧：` 前缀，agent 不要重复加标签。
- **防误触发**：临时词权重低于永驻；agent 判定无关累计降权，连续 3 次无关自动移除（`--done ... keyword-irrelevant` / 云 API done 自动反馈，也可 `--keyword-feedback 词 relevant|irrelevant` / `POST /v1/keywords/feedback`）。
- **可观测**：`@bot /keywords`（群须 @、私聊直达）显示永驻数、临时数、每个临时词剩余时长与最近命中；`/status` 带两层计数；CLI `--keywords`、云 API `GET /v1/keywords?bot=<slug>`、health 带 keyword 计数。

- **私聊无标签＋优先通道**（主仓 v1.0.30/云桥 v2.0.19，涛爸 2026-12-11 定版）：C2C 私聊回复不带 `⟦回你上一条⟧` 标签，群聊保留变量符标签；owner 私聊（private）claim 排在普通群消息之前。
