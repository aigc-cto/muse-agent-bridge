# Inbound images for the QQ bridge — design draft (IMPLEMENTED v1.0.5)

Status: **implemented 2026-12-11, v1.0.5 (commit: see git log).**
涛爸 2026-12-11 01:58 CST 在 QQ 群直接派活（「你把 bug 修复一下，
并且升级拉图片的」），本稿按此实施。实现与本稿的出入：
`attachments` 字段形状已按 botpy 1.2.1 的 Attachment 类型＋三份
独立 SDK 文档交叉核实（content_type / filename / url / size /
width / height，url 为无 scheme 的 host+path 或完整 https URL），
但真实网关 payload 仍未以一条实图消息核对——代码全部按防御
式读取，未知形状不会拖垮入站。下载需 `Authorization: QQBot
<token>`（QQ multimedia CDN 要求，401/403 时重试一次无鉴权）。
其余按本稿：下载目录 `~/.local/state/qq-bridge/images/`、每图
3MB 上限、每消息最多 5 图、只拉将入队的消息的图、payload 与
wait 记录都带 images、纯图消息加 `[图片：...]` 标记。保留未决：
收图保留期（拟 7 天＋清理 sweep，待曦仔确认）、回复员是否真
能“看见”图（取决于 agent 视觉能力，v1 只保证图已下载＋路径
进 payload）。

## The gap (verified)

- Send side works: `bridge_core/qq.py` uploads then sends `msg_type 7`
  (`send_group_image` / `send_c2c_image`, 3MB cap, tested — the orange
  Piccolo draft reached 涛爸's QQ private chat 2026-12-10 12:11 CST).
- Receive side does not exist: `ingest_group_at` (qq.py:461),
  `ingest_group_message` (qq.py:499) and `ingest_c2c` (qq.py:577) read
  only `data["content"]` / `timestamp` / `group_openid` / `author` /
  `mentions`. A `grep` for `attachments` across `bridge_core/` and
  `tests/` returns nothing. A group message that is only a picture
  arrives with empty text, so today the responder literally cannot see it
  — which is why 涛爸 asked at 12:45 CST whether the draft had been sent.
- This is the inbound half of the same feature, not a new platform.

## Proposed shape (to confirm against a real payload)

1. **Capture first, code second.** Ask 涛爸 (or use the next image that
   arrives in the QQ group) to log the raw dispatch `d` keys for one
   image message (`on_dispatch`, qq.py:1017). QQ's botpy `GroupMessage`
   documents an `attachments` list (`content_type`, `filename`, `url`,
   size…), but this bridge uses the raw websocket transport, not botpy —
   the field name/shape in the real gateway payload is **unverified**
   and must be confirmed from one live message before writing ingest code.
2. **Ingest:** in the three `ingest_*` functions, read the attachments
   list when present; download each file with the existing urllib +
   egress-proxy path; save under `~/.local/state/qq-bridge/inbound-images/`
   (home persists across VM replacements); record filename, size and
   local path on the queued item. Never download to `/tmp` (cleared on
   VM replacement). Cap total per message (mirror the 3MB send cap;
   exact inbound cap to confirm from the payload).
3. **Payload:** extend `_payload_item` / `build_payload` (qq.py:614/645)
   so a claimed item carries its image metadata + local path, and the
   wake text notes "[图片: <filename>]" when the text body is empty.
   The responder then at least knows an image arrived, who sent it, and
   where the file is.
4. **Tests:** add ingest tests with a fixture dispatch containing an
   attachment (text+image and image-only), asserting the item is queued
   with image metadata and that an image-only @-message is still
   addressed (today an empty-content image could be dropped as noise —
   check `classify_message` on empty text before shipping).

## Open questions (do not guess)

- **Can the responder actually "see" the picture?** Carrying the file
  path is not the same as visual understanding. Whether the resident
  responder / hook agent can consume an image file needs a check of the
  agent's vision capability; if not, the honest v1 is "image arrived,
  saved at <path>, sender <name>" plus a manual look — say so in the
  group instead of claiming vision.
- **Group vs private:** group images and C2C images may arrive with
  different attachment shapes; verify both, or ship group first.
- **Retention:** how long to keep downloaded images (disk grows);
  propose 7 days + a cleanup sweep, to confirm with 曦仔.

## Why now

涛爸 already hit the gap twice in one day (the Piccolo draft at 12:45
CST, then the group image question). The fix is small and local to
`qq.py` ingest + payload, but it must wait for his yes and 曦仔's
confirmation — this draft exists so that yes turns into a same-day
implementation instead of another round of research.
