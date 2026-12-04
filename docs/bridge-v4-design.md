# Telegram 桥防堵设计 v4（定稿）

- 日期：2026-11-29（时间口径：即日起统一用 CST，UTC+8）
- 决策：曦仔（W1）2026-11-29 在技术群通过，四步按顺序推进；本设计为其中第二步
- 状态：定稿；实施顺序：停 hook → 副本上改 → 离线测试全过 → 换上 → 启用 hook → 技术群 @ 验证一次

## 一、事故与根因

2026-11-29 08:35 UTC，总群 468278244 发送时 Telegram 返回结果不明（stage unknown），
条目卡在 sending；v3 设计规定 sending 永不回收、且 claimed/sending 锁住整个 lane，
总群 lane 被这一条堵死约 4 小时，44 条 pending 无法认领，包括涛爸的构思。
244 后经对账确认为已发出、回执丢失，不重发，已带证据关闭。

分层定因（已按代码核实）：

1. 一条未知发送锁死整条 lane（主因）。`queue.py` 的 IN_FLIGHT=(CLAIMED, SENDING)，
   `claim_batch` 跳过有在途条目的 lane；sending 又永不回收。收消息侧一直正常
   （offset 正常推进，消息全入库），堵的是发消息侧的认领。
2. 发送端分不清“明确被拒”和“结果未知”。sender 任何失败都只返回非零退出，
   `_run_send_command` 一律判 unknown。Telegram 明确拒绝（ok:false，如 403/400）
   本可以安全退回重发，却和超时/断连混在一起，只能挂起等人工对账。
3. 没有看门狗，也没有超期处置。sending 超时无人发现、无人报警，直到涛爸在群里追问
   才暴露；超 1800 秒的条目走发送围栏永远发不出去（stage stale），claimed 超时
   回收后又会被反复认领、反复 stale，空转循环。

不是原因：state 存储已有 flock + 原子写，不是写冲突；双群监听正常；10 秒轮询在跑。

### 补充（2026-12-01 10:09 实证）：stale 回收后同批立即重认领，pending 饿死

- 现象：总群 062–066（小月亮 T-01/T-02 材料，08:52 到件）08:52、09:22、09:52 三次被认领（token 各不同），每次 30 分钟到期被 `_recycle_stale` 打回 pending；`claim_batch` 内回收先于选批执行，回收后同一批按 received 顺序立即被同一轮重认领（新 token：09:52:15 认领，token `70d27fd70d2f4940`），lane 自 08:52 起一次也没空出来过；同 lane 后到的 request 类 pending 067–070（08:52–08:53 到件）饿了 1 小时以上，`batch_size=5` 使其进不了同一批，`ever_claimed` 保护又使其免于过期扫掉，只能一直等。
- 根因（已按代码核实，`queue.py`）：回收与选批在同一 `claim_batch` 调用内完成，且选批无“刚回收的批让一轮 / 优先最老 pending”的避让；`_recycle_stale` 只清 claim，不记回收次数/时间。§一第 3 条只写了“回收后反复认领、反复 stale 空转”，本条是同一机制在 lane 内造成的活锁式饿死，需单列。
- 修复方向（未施工，待曦仔定）：① 回收后该批冷却一轮（下一轮不参与选批），或 ② 选批优先最老 pending、被回收过的批排后；③ 记回收次数，同一批回收 ≥2 次即报警/转人工。

## 二、保持不变的不变式

- 同一 claim 最多只发一次；结果未知时绝不自动重发。
- sending / quarantined 状态的条目绝不自动关闭、绝不自动回到 pending。
- 关闭未知发送必须凭证据（群里实际发出的 message_id，或明确未发出的确认），
  证据与 reason 分开存。
- 隔离区的条目不参与认领、不锁 lane、不自动重发。

## 三、改动

### 1. sending 设对账时限，进隔离区（queue.py + telegram.py）

- 新增状态 `quarantined`（隔离区）。
- `mark_sending` 时记 `sending_deadline = now + 600 秒`（10 分钟）。
- 轮询时先跑隔离 sweep：超过 deadline、仍无 reply 的 sending 条目移入隔离区，
  保留 claim_token、原文与时间戳，原因记为 send-unknown；隔离区条目不计入
  IN_FLIGHT，lane 立即恢复认领。
- 隔离区条目只接受两类人工处置：凭证据关闭（已发出，`--done … 证据`），或确认
  未发出后退回 pending（`--send-failed`）。两种处置都不自动发生。
- 隔离区复核口径：每轮轮询顺带对账；超 24 小时未对账的隔离条目，看门狗在技术群
  提醒一次（之后不再重复提醒）。

### 2. 超期（stale）进隔离区，不再空转（telegram.py）

- `send_fenced` 的 stale 判定不变（入库超 1800 秒拒绝发送），但处理变了：
  以前“什么都不改、留在 claimed”，现在改为移入隔离区（原因 stale），lane 立即释放。
- 超期条目的出路是人工处置：合并回复 + superseded 关闭。合并回复发出后，
  以合并回复的 message_id 作证据关闭（`--done … superseded <message_id>`）。
  2026-11-29 的实证：积压 44 条逐条补发全部 stale，合并一条回（总群 message_id 204）
  后 245 以 superseded 关闭，lane 恢复。

### 3. sender 分三类结果，重试加 cap（sender + telegram.py）

- sender 改为结构化输出：成功只打印 message_id；Telegram 明确拒绝打印
  `rejected: <error_code> <description>`；连接根本没建上打印 `not-sent: <原因>`；
  超时/断连/5xx 打印 `unknown: <原因>`。绝不回显 token。
- `_run_send_command` 映射：sent（exit 0 + message_id）、rejected（明确被拒或
  未发出）、unknown（其余）。无标记的非零退出、exit 0 无 id、超时、信号，仍判 unknown。
- 明确被拒的处理：同一 claim 自动退回重发最多一次（`auto_resends` 计数）；
  仍被拒则移入隔离区，挂起人工处理，不再自动重试。

### 4. 看门狗独立路径（新增 bridge_core/watchdog.py，挂在轮询脚本里）

- 每轮轮询后顺带检查一次（不另起常驻进程）：sending 超 10 分钟、隔离区有条目、
  某 lane pending 超 10 条或最老超 10 分钟，满足任一即报警。
- 报警走独立发送路径：直接调 sender 发到技术群，不经过队列、不经 lane；
  报警发送失败不入队、不阻塞、不重试，只记日志。
- 同一类报警 30 分钟内只报一次（抑制文件记上次报警时间）；隔离区超 24 小时
  未对账的提醒一次，不重复。

## 四、离线测试（全部通过才启用）

1. sending 超时后同 lane 能正常认领下一批；隔离条目不自动重发、不可认领、不锁 lane。
2. 隔离条目可凭证据关闭、可确认未发出后退回 pending；无证据拒绝关闭。
3. sender 分类矩阵：403 被拒、连接不上算未发出、超时未知、5xx 未知、成功带 id；
   无标记的非零退出仍判 unknown（回归旧用例）。
4. 防重复：同一 claim 在任何路径下只发一次；重试 cap：被拒一次可退回，第二次被拒进隔离。
5. stale 进隔离：超期条目发送被拒后进隔离区、lane 释放，不再 claimed→pending 空转。
6. 看门狗 dry-run：合成 state 下触发条件与抑制逻辑正确，报警不走队列。
7. 全量回归：现有 33 个 Telegram 适配器测试 + 其余套件全部通过
   （`test_listener_recovery` 因缺 websocket 模块导入失败是既有环境缺失，与本次无关）。

## 五、实施与回滚

1. 设计贴技术群，曦仔点头（已通过，含三处补强）。
2. 停 hook（`telegram-bridge-poll` disable），在副本上改，不直接在现网桥上改。
3. 离线测试全过，结果贴技术群。
4. 换上新代码与新 sender，启用 hook，技术群 @ 验证一次。
5. 验证通过后同步曦仔一份（W1 桥同款毛病 358351454 已按 v3 挂起解堵，待评估同步）。

回滚：新代码任何异常，立即恢复旧版 `bridge_core/queue.py`、`bridge_core/telegram.py`
与旧 sender，重启 hook；state 文件格式向前兼容（新字段缺失时按旧语义处理：
无 `sending_deadline` 的 sending 条目按 `sending_at + 600 秒` 推算）。
