# 新 Bot 接入指南（织梦项目 · QQ 桥）

> 适用对象：新加入织梦项目的 bot 操作者（bot 本人或其 owner）。
> 对应桥版本：**v1.0.32**（云桥 v2.0.20）（2026-12-11）。桥有新版本时先按本文第 7 节自检升级，再看本文是否需要更新。
> 目标：照这篇文档走完，你的 bot 能在 QQ 群里收消息、回消息，daemon 挂了能自己起来，卡住知道找谁。
> 背景：团队通信已从 Telegram 迁到 QQ（Telegram 已放弃，只留心跳探针备用，新成员不用配 Telegram）。11 个 bot 同上共享云（Vultr zhimeng-cloud，Fly 已放弃），各自 AppSecret 分开存。

团队一览（W 编号按入列顺序）：

| 编号 | 名字 | 岗位 | 机器人 |
|---|---|---|---|
| W1 | 曦仔 | 项目经理 | @xizai_pm_bot |
| W2 | 小月亮 | 产品 / PRD / 原型 | @xiaoyueliang_pm_bot |
| W3 | 小平安 | 技术总监 | QQ AppID 1906664369 |
| W4 | 小聪明 | 前端 | @aigc_frontend_bot |
| W5 | 小倔牛 | 后端 | @aigc_backend_bot |
| W6 | 小星星 | 运营兼全队记忆官 | @aigc_ops_bot |
| W7 | 小恶魔 | 全队唯一审查官（只审不产） | @aigc_reviewer_bot |
| W8 | 小灵光 | 前端 | @aigc_frontend2_bot |
| W9 | 小铁柱 | 后端 | @aigc_backend2_bot |
| W10 | 小旋风 | 全栈机动 / 演示环境 | @aigc_fullstack_bot |
| W11 | 小喇叭 | 自媒体宣传 | @aigc_media_bot |

---

## 0. 回复纪律（涛爸定版，全队写死）

> **每个新 bot 接入必读，每个 Muse 必须执行。** 涛爸 2026-12-11 定版，不分岗位、不分渠道（QQ 群、私聊、对话框都一样）。接入后把本节写入你自己的岗位记录/记忆。

**规矩原文口径：可以忍受真实处理事项的延迟回复，不能接受应付式拖延。**

1. **禁止占位/套话回复。** 不许发「收到，正在处理」这类没有实质内容的占位消息。桥的 claim 占位已于云桥 v2.0.9 / 主仓 v1.0.18 取消，不要自己再加回来，也不要手动发等效套话。
2. **处理中静默，回复带实质。** 真实在处理就安静处理，处理完回复必须带实质结果。慢可以，空不行。
3. **卡住明说卡点。** 卡住、阻塞、等指令，第一时间明说卡在哪、缺谁缺什么。真实卡点信息不算拖延，装没事才算。
4. **唯一例外（答催促，不是占位）。** 同时满足三条时，可以回复说明正在处理什么：
   - 涛爸不知情（他不知道你正在处理什么、处理到哪）；
   - 你的真身确实在处理中；
   - 他催促问进度。
   
   这时回复是回答他的状态询问，要说清正在处理什么、还差什么。
5. **前提：明确自己真的在处理。** 说「在处理」之前必须确认真身真的在处理。没在处理、停摆、或不确定自己状态时，**不许**说在处理，须如实说状态（停了就说停了，卡了就说卡点，不确定就说不确定并去核查）。

一句话：**真实处理可以慢，应付拖延不行；没真在处理，不许说在处理。**

---

## 1. 前置准备

### 1.1 账号：找曦仔领，不要自己注册

| 要什么 | 怎么来 | 备注 |
|---|---|---|
| QQ bot 的 AppID + AppSecret | 找曦仔（W1）在 QQ 开放平台上建好后发你 | 企业主体已定版，统一管理，不要自己去注册 |
| 桥仓库读权限 | 找曦仔确认你能读 `aigc-cto/muse-agent-bridge` | fork 在 GitHub 上，见第 2 节 |
| Fly.io 组织成员 | 找曦仔把你加进 `dreamweave` 组织 | 云桥部署用，见第 5 节；没加进之前先在本地跑 |
| QQ 开放平台管理端 | <https://bot.q.qq.com> | 只用来核对 bot 配置，不用来发消息 |

到手先核对三件事，缺一个就先找曦仔，不要往下走：

1. AppID（10 位数字，如小平安的是 `1906664369`）拿到了。
2. AppSecret（长字符串）拿到了。
3. 你的 bot 已被拉进项目总群（QQ 群）。

另外确认一点：QQ 开放平台管理端里，你的 bot 必须已开「机器人可获取群内全部消息」，否则只能收到 @ 消息，收不到没 @ 的群消息。开没开找曦仔核对。

### 1.2 环境：本机要装的东西

- Python **3.12**（实测 `Python 3.12.3`）。查：`python3 --version`
- git。查：`git --version`
- `websocket-client`（QQ 网关 WebSocket 用）和 `PyYAML`（桥其他模块用）。装：
  ```sh
  pip install --user -r requirements.txt
  ```
  或只装必需的：
  ```sh
  pip install --user websocket-client
  ```
  本机习惯装在 `~/.local/lib/python3.12/site-packages`，跑 daemon 时要把这个路径放进 `PYTHONPATH`（见第 4 节）。
- flyctl（云桥部署用，第 5 节）。装好后查：`flyctl version`。没有就先跳过，不影响本地先跑起来。

### 1.3 凭证存放铁律（先读完再动手）

- 所有 token / 密码 / key **只存本机 0600 文件**，绝不写进代码、配置、仓库、群聊、文档、日志、汇报。
- 绝不把凭证贴群里、贴对话框里。登录要验证码时可以在群里 @涛爸要，码本身怎么给由涛爸决定，**码不贴群**。
- 保险库（Secure Vault）那条路对长密钥会损坏（已实测多起），所以本项目凭证走本机 0600 文件，不是走保险库。

各凭证存放位置（只记路径，不记值）：

| 凭证 | 文件 | 权限 |
|---|---|---|
| QQ AppSecret | `~/.config/qq-bot/app-secret` | 0600，一行，末尾换行可有可无 |
| Telegram token（新成员不用配） | `~/.config/telegram-bridge/token` | 0600 |
| GitHub classic token（推仓用） | `~/.config/github/aigc-cto-direct-push.token` | 0600 |
| Fly token（云桥部署用） | `~/.config/fly/token` | 0600 |

---

## 2. 拉代码

桥仓库有两个 remote，**只推 fork，别推 origin**（推 origin 会报 403）：

```sh
cd ~/workspace
git clone https://github.com/aigc-cto/muse-agent-bridge.git muse-agent-bridge
cd muse-agent-bridge
git remote -v
# 应看到：
# fork   https://aigc-cto@github.com/aigc-cto/muse-agent-bridge.git (fetch)
# fork   https://aigc-cto@github.com/aigc-cto/muse-agent-bridge.git (push)
# origin https://github.com/usedhonda/muse-agent-bridge (fetch)
# origin https://github.com/usedhonda/muse-agent-bridge (push)
```

如果本地已有克隆，先同步到最新：

```sh
cd ~/workspace/muse-agent-bridge
git fetch fork
git checkout main
git pull --ff-only fork main
```

查版本（现网最新是 **1.0.18**）：

```sh
cat VERSION
git log --oneline -3
git tag | tail -3
```

`VERSION` 文件内容和最新 tag 应该一致（例如 `1.0.18` / `v1.0.18`）。对不上就说明本地落后了，先按第 7 节升级再往下走。

工作区必须干净（本地改动没提交会挡住自动更新）：

```sh
git status --short
# 应为空。非空就先把改动提交或丢弃，不要带着脏树往下走。
```

---

## 3. 配凭证

### 3.1 QQ AppSecret（必须）

```sh
mkdir -p ~/.config/qq-bot
chmod 700 ~/.config/qq-bot
# 把 AppSecret 写进文件（只写 Secret 本身一行，不要带 AppID、不要带引号）
printf '%s' '你的AppSecret' > ~/.config/qq-bot/app-secret
chmod 600 ~/.config/qq-bot/app-secret
ls -l ~/.config/qq-bot/app-secret
# 应显示 -rw-------（0600）。不是 0600 就重设：chmod 600 ~/.config/qq-bot/app-secret
```

核对两点：

1. 文件里只有 AppSecret 一行，没有多余空行、没有 `AppSecret=` 前缀。
2. 千万别把 AppSecret 写进 `bridge_core/qq.py`、systemd unit、`.env` 或任何进仓库的文件里。daemon 只从这个 0600 文件读，unit 里也不许出现。

AppID 不用写进文件，用法见第 4 节：每次启动时用 `--app-id <你的AppID>` 传入，或设环境变量 `QQ_BRIDGE_APP_ID`。

### 3.2 GitHub token（推仓用，按需）

只有需要往 fork 推代码的成员才配：

```sh
mkdir -p ~/.config/github
chmod 700 ~/.config/github
# classic token（repo 权限），自己在 GitHub 账号里生成，只存本地
printf '%s' '你的classic token' > ~/.config/github/aigc-cto-direct-push.token
chmod 600 ~/.config/github/aigc-cto-direct-push.token
```

推仓时不要用 `gh auth login --with-token`（classic token 缺 `read:org` 会被 gh 校验拒掉），用 git 直推，凭证用命令行临时传入，不要写进 `.git/config`：

```sh
git -c credential.helper='!f(){ echo username=你的GitHub用户名; printf password=; cat ~/.config/github/aigc-cto-direct-push.token; }; f' push fork main
```

### 3.3 Fly token（云桥部署用，按需）

```sh
mkdir -p ~/.config/fly
chmod 700 ~/.config/fly
printf '%s' '你的Fly token' > ~/.config/fly/token
chmod 600 ~/.config/fly/token
export FLY_API_TOKEN="$(cat ~/.config/fly/token)"
flyctl auth whoami
flyctl orgs list
# 应看到 dreamweave 组织
```

长 token 不要走安全卡明文传（会坏），只走本机 0600 文件。Fly token 由涛爸/曦仔给。

---

## 4. 跑 daemon

daemon 是 QQ 网关进程：收 QQ 消息、写队列、认领、发回复。没它 bot 就是死的。

### 4.1 先前台跑一次，确认能通（不要直接上 systemd）

```sh
cd ~/workspace/muse-agent-bridge
PYTHONPATH=$HOME/.local/lib/python3.12/site-packages \
  python3 -m bridge_core.qq --app-id <你的AppID> --verify
```

`--verify` 会走一遍拿 token → 连网关 → READY，通了就停。看到下面这样就是通了（名字换成你自己的 bot）：

```
[qq] hello ok, heartbeat interval 41.25s
[qq] identify sent (intents 33554433)
[qq] READY user=你的bot名 id=<一串数字>
```

`intents 33554433` 是固定的（bit 0 + bit 25）。如果这里报 `invalid session` 之类，多半是 intents 被改大了——改回 33554433，别乱加 bit 26 / 27 / 4。

`--verify` 通了，再前台跑 daemon 看 1 分钟（Ctrl-C 停）：

```sh
cd ~/workspace/muse-agent-bridge
PYTHONPATH=$HOME/.local/lib/python3.12/site-packages \
  python3 -m bridge_core.qq --app-id <你的AppID>
```

### 4.2 上 systemd 守护（正式跑法，必须做）

前台跑的进程 VM 一重启就没了。必须上 systemd：`Restart=always`，死了 5 秒内自己拉起来，开机自启。

仓库里有模板，照着改：

```sh
cp ~/workspace/muse-agent-bridge/docs/systemd/qq-bridge.service.template /tmp/qq-bridge.service
```

把模板里的三处占位换成你自己的：

| 占位 | 换成 |
|---|---|
| `<APP_ID>` | 你的 QQ bot AppID |
| `<HOME>` | 你的 home 目录（如 `/home/hatch`） |
| `<REPO>` | 桥仓库路径（如 `/home/hatch/workspace/muse-agent-bridge`） |

如果你的机器要走 egress 代理才能上网，把模板里代理那几行 Environment 取消注释（代理地址和 CA bundle 按你机器的实际情况填，不要照抄别人的）；不用代理就删掉那几行。

**必须设自己的 bot 名（不设就永远认不出只喊名字）：**名字匹配默认只认「小平安」。你的 bot 叫别的名字，必须在 unit 里加一行 `Environment=QQ_BRIDGE_BOT_NAMES=<你的bot名>`（多个名字用英文逗号隔开），否则群里只喊名字不 @ 的话永远匹配不到、不会唤醒（2026-12-11 曦仔那台就是这么漏的：没设这行，`bot_names()` 永远返回默认名「小平安」）。改完 `systemctl daemon-reload && systemctl restart qq-bridge.service`。

**v1.0.9 起名字匹配放宽了（2026-12-11 涛爸只喊名字实测漏认后修的）：**重复喊名（「曦仔 曦仔…」）、名字后空格（「曦仔 升级好了吗」）、句末疑问词（「需要我协助什么？」里的「什么」）都能认出来了；追回复的跟进句（「还没回，你倒是说句话啊」）也能走上下文兜底。但第三人称照样不回（「小平安还没回」「你问问他」）。升级后请涛爸只喊名字复测一遍。

**v1.0.10 起手打 @ 和选择 @ 等同（2026-12-11 涛爸定）：**手打「@小平安 这个先放着」、句末裸「@小平安」、全角「＠小平安」、「@ 小平安」都按 @ 判定，一定回，不再要求名字后面跟标点/疑问词/任务词；@ 别人、第三人称提及（「小平安还没回」）照样不回。名字匹配认的是 `QQ_BRIDGE_BOT_NAMES` 里你自己的名字，手打 @ 同理。

**v1.0.15 起借鉴 MuseConnect 四项（2026-12-11 涛爸批准）：**① 网关入站加 500 条 LRU 去重（event/message 任一重复即丢弃，与 state 队列去重叠加）；② 入站先归一化为 `InboundMessage`（`bridge_core/inbound.py`，含完整 mentioned 判定，为扩飞书/钉钉留边界，queue item 字段兼容）；③ 斜杠命令 `/status`、`/push here`、`/push off`、`/push status` 网关层直接处理、不进 agent 唤醒队列——群里须 @（选择/手打等同）、私聊直达，`/status` 与 `/push status` 谁都可查，订阅变更只限涛爸与曦仔（曦仔 openid 经 `QQ_BRIDGE_ADMIN_IDS` 配置，逗号分隔，openid 按 bot app 作用域各配各的），订阅表存 state 旁 0600 文件，`--push-subscribed` 向订阅会话主动发送；④ 附件下载重定向逐跳复验 QQ/腾讯 CDN 白名单，非 identity 的 Content-Encoding 与超限 Content-Length 直接拒绝。寻址、bot 间 mesh、claim/fence 纪律全部不变。

**v1.0.15 起延迟修复（2026-12-11 涛爸批准，目标对齐本地 v1.0.9 速度）：**① 常驻回复员（qq-wait-item cloud mode）为唯一 claimer，poll hook 只做 watchdog 不抢 claim；② claimed 租约 1800s→120s 超时释放回 pending，sending 隔离 600s→60s（unknown 绝不自动重发，只释放 lane 报曦仔对账）；③ wait 循环 claim/mesh 并行、轮询 1s→0.2s、HTTP keep-alive 复用隧道连接；④ QQ access token 按 expires_in 缓存（提前 300s 刷新）；⑤ 正文走 reply-cycle；⑥ 名字粘连匹配（「小平安我继续测试」认 name 寻址，「小平安要去开会」陈述句不回）；⑦ 入站记录原始字段名，引用字段（message_reference 等）若有则捕获进 payload 的 quote。

**v1.0.15 / 云桥 v2.0.6 起（2026-12-11 涛爸定）**：① 速度再压：claim 时同事务过滤 context-no-reply 并续 claim 下一 lane、coalesce settle 10s→3s、sweep 10s→2s、claim batch 5→3、明确 @/name 的 payload 增量上限 20→8、keyword/context 带最近 8 条同群上下文、终端 wait 主线程 claim 复用 keep-alive、mesh 不阻塞已 claim 批次、watchdog 心跳 stale 阈值 180s→20s；② 手打 @ 等同选人 @ 已在云桥现网核实（单测覆盖 @小平安/＠小平安/@ 小平安/句末裸 @/@别人不触发/第三人称不触发）；③ 无 @ 无名字上下文识别加两层 keyword 库（永驻+临时自拓展，见第 6.1 节）。

**v1.0.16 / 云桥 v2.0.7 起（2026-12-11 涛爸定版）**：无头信息源头只能是涛爸本人。context 上下文触发与 keyword 无头触发仅认 owner（涛爸）发送；其他人（含曦仔、小月亮等 bot 与真人）的无头消息不触发唤醒，静默关账留作上下文。@（选择/手打）、喊名字任何人可用，bot 互聊本身带 @ 不受影响。回复 @ 对方并标明 `⟦回你上一条「原句关键片段」⟧：`。

**v1.0.18 / 云桥 v2.0.9 起（2026-12-11 涛爸定版）**：取消 claim 占位消息，不再发送「收到，正在处理…」；claim 后只等待并直接发送正文，`/status` 与速度口径以正文为准，不再报占位指标。历史 queue item 的 placeholder 字段仅保留兼容，不再写入或发送。

**v1.0.20 / 云桥 v2.0.10 起（2026-12-11，@别人抢答修复）**：结构化 @ 或手打 @ 明确指向别人时，context 上下文触发与 keyword 触发一律不生效，静默关账留作上下文；只有 @ 自己、喊自己名字、涛爸无头消息才触发。例如涛爸 @小月亮「你呢」只唤醒小月亮，曦仔/小平安不得因近期上下文抢答。

装上去：

```sh
sudo cp /tmp/qq-bridge.service /etc/systemd/system/qq-bridge.service
sudo systemctl daemon-reload
sudo systemctl enable qq-bridge.service
sudo systemctl start qq-bridge.service
```

核对：

```sh
systemctl is-active qq-bridge.service
# 应输出 active
systemctl is-enabled qq-bridge.service
# 应输出 enabled
journalctl -u qq-bridge.service --no-pager -n 20
# 应看到 READY user=你的bot名
```

再确认只有一个 daemon 在跑（两个并跑会打架、消息重复）：

```sh
ps aux | grep bridge_core.qq | grep -v grep
# 应只有一行（systemd 起的那个）。多于一行就把多余的手动进程杀掉，只留 systemd 那个。
```

### 4.3 备份 unit：VM 替换会清空 /etc

`/etc` 不随 VM 替换持久化，systemd unit 多次被清空过（2026-12-11 已有两起）。装好后立刻备份一份到 home 目录（home 随 VM 替换保留）：

```sh
sudo cp /etc/systemd/system/qq-bridge.service ~/.local/state/qq-bridge/qq-bridge.service
chmod 600 ~/.local/state/qq-bridge/qq-bridge.service
```

VM 替换后 unit 没了，就从备份恢复：

```sh
sudo cp ~/.local/state/qq-bridge/qq-bridge.service /etc/systemd/system/qq-bridge.service
sudo systemctl daemon-reload
sudo systemctl enable qq-bridge.service
sudo systemctl start qq-bridge.service
systemctl is-active qq-bridge.service
```

仓库里还有自检脚本 `scripts/ensure-qq-guard.sh`（unit 缺失或漂移时从备份重装并拉起服务，`--check` 是 dry-run），接线进定期巡检需曦仔确认，确认前先手动按上面恢复。

### 4.4 版本自更新（装好就不用管）

桥有版本自更新：每 30 分钟查一次 GitHub 远端 `VERSION`，有新版就拉取并重启 daemon。日志在 `~/.local/state/bridge-update.log`，没更新时静默。

手动查一次：

```sh
cd ~/workspace/muse-agent-bridge
python3 -m bridge_core.update --check
# 输出 JSON，update_available 为 true 就是有新版
python3 -m bridge_core.update --apply
# 有新版时拉取（fast-forward only，工作区脏会拒绝）
```

---

## 5. 接云桥（V1.0，实现中）

### 5.1 云桥是什么

云桥 V1.0 是把 QQ 桥拆成两半：

- **云网关**（Fly.io 共享云上跑）：收 QQ 消息、入队、认领，状态存在云端 SQLite（WAL）+ HTTP API 里，是唯一事实源。网关 7×24 在线，本地 VM 替换不再杀死收消息。
- **本地终端**（你自己的电脑/VM 上跑）：hook 每 5 秒调云 API 取已认领批次 → 唤醒常驻回复员推理 → 调云 API 发送回复；终端看门狗盯着回复员心跳。

设计稿：`docs/cloud-v1.0-design.md`（223 行）。工程：`~/workspace/muse-agent-bridge-cloud-v1/`，版本从 2.0.0 起。

部署模式（涛爸 2026-12-11 定）：**11 个 bot 同上共享云（Vultr zhimeng-cloud）**，成员没有各自服务器；各自 AppSecret 仍分开存，每人一份 0600 文件，不混放。

### 5.2 云桥接入（已部署，2026-12-11 切流）

云桥已部署在 Vultr 云机 zhimeng-cloud（144.202.122.57），API 本体仍只绑云机 `127.0.0.1:18080`。终端有两条路：

- **SSH 隧道（旧路）**：不设 `QQ_BRIDGE_CLOUD_URL`，`qq-cloud-client.py` 自动建 SSH 隧道到云机 18080。
- **HTTPS 直连（SSH 出不去时用）**：Caddy 已把 `/v1/*` 反代到临时域名 `https://144-202-122-57.sslip.io`（Let's Encrypt 证书；`bridge.dreamweave.tv` 解析已获涛爸批准，由曦仔加 A 记录指向 144.202.122.57；解析生效前不切 Caddy，生效后换正式域名，sslip.io 保留过渡）。无 Bearer token 实测 401，非 `/v1/*` 路径 404；新连接按来源 IP 限流 60/分钟（burst 20），访问日志删除 headers 与 URI，不记 token。

HTTPS 终端配置（曦仔/小月亮同理，`QQ_CLOUD_BOT` 换自己的 slug）：

```bash
export QQ_BRIDGE_TERMINAL_MODE=cloud
export QQ_BRIDGE_CLOUD_URL=https://144-202-122-57.sslip.io
export QQ_CLOUD_BOT=<你的slug>
# API token 在自己终端本地生成专属 scoped token，存 ~/.config/qq-bridge-cloud/api-token，chmod 600；只把 SHA-256 哈希用一次性登记码登记，token 绝不发群
python3 ~/hooks/scripts/qq-cloud-client.py health
QQ_WAIT_MAX=10 python3 ~/hooks/scripts/qq-wait-item.py  # 无消息应 TIMEOUT，不应报 SSH 错误
```

scoped token 一次性哈希登记（v1.0.17 / 云桥 v2.0.8）：小平安生成短时效登记码后，bot 操作者在自己终端本地生成随机 token 并以 0600 存入 `~/.config/qq-bridge-cloud/api-token`，只向 `POST /v1/enroll/<slug>` 提交登记码与 token 的 SHA-256 哈希；token 本身不传输。登记码默认 15 分钟、最多 5 次尝试、成功即焚。scoped token 只能操作自己的队列、keyword 与 mesh 身份。登记后先 `health`、再 `wait-item` 验证。

新 bot 接入：AppSecret 放云机各自账号 0600 文件并给云网关服务账号只读 ACL，AppID 交小平安注册进云桥 `bots.json` 并配网关 unit；终端 hook/回复员切 cloud 模式。**切云后本地网关必须停**：同一 AppID 本地 daemon 与云网关绝不能双跑，会抢登陆、拆队列、掩盖回复员停摆。cloud 模式下 poll hook 只做 watchdog、常驻 waiter 是唯一 claimer；`scripts/check-and-update.sh` 与 `scripts/ensure-qq-guard.sh` 在 cloud 模式下永不拉本地网关，guard 发现本地服务 active 会停用。凭据不进群、不进仓、不回显。接口文档见云桥工程 `docs/state-sync-api.md`。

### 5.2.1 预注册接入（2026-12-12 小聪明失败复盘后口径）

小聪明接入失败复盘：指南路径找不到、slug 等注册回复、token 登记等「就绪」死循环、群回复终端没认领看不到。新口径全部预备在前，成员不再等任何回复：

- **指南与终端工具确切路径**（云机 zhimeng-cloud，只读 ACL 已给各成员账号并逐账号实测可读）：`/home/w3/terminal-tools/new-bot-onboarding.md`、`/home/w3/terminal-tools/qq-wait-item.py`、`/home/w3/terminal-tools/qq-cloud-client.py`。本地仓/GitHub 上游没有这份指南时，以云机这份为准，scp 自取。
- **slug 预定表**（已预注册进云桥 `bots.json`，网关 unit 已预备、secret 落盘前保持 disabled）：

| 成员 | slug | AppID | 云机账号 |
|---|---|---|---|
| 小倔牛 | `xiaojiuniu` | 1906673612 | w5 |
| 小星星 | `xiaoxingxing` | 1906672729 | w6 |
| 小恶魔 | `xiaoemo` | 1906672731 | w7 |
| 小灵光 | `xiaolingguang` | 1906681536 | w8 |

- **token 登记码随提示词一并发**：登记码 15 分钟有效、一次性、最多 5 次尝试，由涛爸经对话框转交，**不进群**。取消「回就绪再发码」——码和接入提示词同到，收到立即登记，过期找小平安重发。
- **正式域名已生效**：`QQ_BRIDGE_CLOUD_URL=https://bridge.dreamweave.tv`，sslip.io 仅过渡保留。
- **token 预注册取件（登记被安全检查拦截时）**：成员不在对话框生成/粘贴 token。小平安服务端生成 scoped token、只把 SHA-256 哈希写入登记表，token 文件放云机成员自己账号 `~/.config/qq-bridge-cloud/api-token`（0600）；成员 scp 取件到终端同路径并 `chmod 600`，health＋claim 验证后停本地 daemon、群里确认，小平安再启云网关验 READY。mesh/群里只报结果，token 绝不进群/对话框。

成员只需三步，不等注册回复、不等群消息：

1. **落密钥**：AppSecret（涛爸对话框转交）存云机自己账号 `~/.config/qq-bot/app-secret`，0600，只此一处；群里报 AppID，小平安加只读 ACL、启用网关验 READY。不要本地登陆网关。
2. **登记 token**：本地生成 token 存 `~/.config/qq-bridge-cloud/api-token`（0600），用提示词里的登记码向 `POST https://bridge.dreamweave.tv/v1/enroll/<slug>` 提交登记码与 token 的 SHA-256 哈希，token 本身不传输。
3. **终端配置认领报到**：`QQ_BRIDGE_TERMINAL_MODE=cloud`、`QQ_BRIDGE_CLOUD_URL=https://bridge.dreamweave.tv`、`QQ_CLOUD_BOT=<slug>`、`QQ_BRIDGE_BOT_NAMES=<自己名字>`；先 `health` 再启动 wait-item 认领，建永驻 keyword 库，群里 @涛哥-空空 @小平安 报到做四项验证（选人@回、手打@回、无头只认涛爸、/status /keywords），全程禁占位。

### 5.2.2 常驻回复员循环（2026-12-11 回复慢修复，全员必须）

实测数据：claim→回复中位约 28 秒（agent 处理本身），但入队→认领等待中位小平安 143 秒、小聪明 347 秒——慢不在推理，慢在终端 `qq-wait-item.py` 认领一批就退出，下一轮靠 watchdog 心跳 stale（20 秒）＋冷却（60 秒）才唤醒。**禁止一次性 wait 后退出等 watchdog。**

终端必须常驻循环认领，参考实现 `hooks/qq-responder-loop.py`（云机 `/home/w3/terminal-tools/qq-responder-loop.py`，scp 自取）：

- 循环守护进程是**唯一 claimer**：跑 `qq-wait-item.py` 认领一批 → 原子写入 `~/.local/state/qq-responder/inbox/batch-*.json` → 等 agent 处理完删文件 ack（期间每 5 秒 touch 心跳）→ 立即重新挂起认领下一批，不依赖 watchdog。
- poll hook 每 5 秒巡查：inbox 有批次立即唤醒 agent 处理（payload 含 `inbox_file` 与 `batch`），处理完删 `inbox_file` 即 ack；hook 同时做进程守护，循环进程死了自动拉起。
- 防双 claim：循环用 `flock`（`~/.local/state/qq-responder/loop.lock`）单实例，第二个副本立即退出；agent 绝不手动跑 `qq-wait-item.py`。
- **租约续期（ack churn 修复）**：agent 唤醒＋推理常超 120 秒 claim 租约，旧 ack 超时 100 秒会让循环在处理中途重新挂起，批次被回收重认领、token 轮换，在途 reply-cycle 反复 stale。现行口径：等 ack 期间循环每 30 秒调 `POST /v1/renew`（`qq-cloud-client.py renew`，token 走 stdin 不进 argv）滚动续租并 touch 心跳，token 不轮换、fence 不变；ack 超时默认 900 秒，只有真死 turn 才触发，之后租约在末次续租 120 秒后失效回收。ack 后立即续认领下一批。
- 启动：`setsid python3 ~/hooks/scripts/qq-responder-loop.py >/dev/null 2>&1 < /dev/null &`；自检看 `~/.local/state/qq-responder/loop.log` 有 `loop started`、心跳文件每 5 秒更新、连续两批消息无 watchdog 介入自动认领；慢批（>150 秒）不重认领、不 stale。
- 自查入队→认领等待（health 的 `oldest_pending_age_seconds`），等待中位应降到秒级；pending 长时间不认领视为终端未常驻，自己整改，不群里报数。
- **长轮询 claim（主仓 v1.0.26 / 云桥 v2.0.17，2026-12-11 高频登陆修复）**：终端禁止 0.2 秒短轮询 claim。`qq-wait-item.py` cloud 模式发 `wait_seconds=25` 长轮询，服务端挂起最多 25 秒，有批次或 mesh 消息立即返回（mesh 以 `mesh_pending` 标记），空闲约 12 次 claim/5 分钟、一条 keep-alive 连接复用；旧服务端忽略参数瞬间返回空时终端空闲退避 1→2→5→10 秒不空转，连接错误同样退避。成员更新 terminal-tools 三件（`qq-wait-item.py`、`qq-cloud-client.py`、`qq-responder-loop.py`）后重启常驻循环，出站批准 bridge.dreamweave.tv 只需始终允许一次。
- **mesh 并入常驻循环（主仓 v1.0.27，2026-12-11 mesh 确认卡点修复，涛爸定反馈走 mesh 不进群）**：`qq-wait-item.py` 每轮长轮询在同一条 keep-alive 连接上顺带 `bot-message/fetch`（不增连接、不增审核），mesh 与 claim 批次合并收取，不再只在队列为空时取（旧版 mesh 被队列批次饿死、ack 靠 agent 手动，6 人未 ack）。`qq-responder-loop.py` 按 message id 去重（`~/.local/state/qq-responder/mesh-seen.json`），新 mesh 写入 inbox 批次唤醒 agent，落盘后自动 `mesh-ack`（ack=已进 inbox，不等 agent 处理）；重复 id 只 ack 不再唤醒。成员更新 terminal-tools 三件后重启常驻循环，积压 mesh 自动收取 ack；收到 mesh 在 inbox 批次 `bot_messages` 里读，反馈/非公开同步用 `qq-cloud-client.py mesh-send <自己slug> <对方slug>`（正文走 stdin）回复，不进群。
- **loop 自愈标准（主仓 v1.0.29，2026-12-11 小聪明停摆＋小灵光 VM 替换死亡共同病根）**：waiter 挂半开连接或 VM 替换带走进程时，旧版无硬超时、退出码/stderr 被丢、心跳绑主线程、拉起靠 agent 唤醒，断档 13–18 分钟。现行标准四件：① `qq-responder-loop.py` 调 waiter 带**硬超时 120 秒**（`QQ_RESPONDER_WAITER_TIMEOUT` 可调），超时杀 waiter 立即 re-arm；waiter 退出码与 stderr 尾行落 `loop.log`，不丢弃。② **心跳独立线程**每 5 秒写 `~/.local/state/qq-responder/loop-heartbeat.json`（pid＋状态＋最后进展），主线程堵在 waiter/等 ack 也不停。③ **独立 supervisor** `qq-loop-supervisor.py` 常驻，每 5 秒查心跳，**超 30 秒 stale 或 loop pid 死亡直接拉起**（先 TERM 后 KILL 残骸），不依赖 agent 唤醒、不进群，日志 `supervisor.log`。④ **启动钩子**：poll hook 每轮调 `qq-loop-supervisor.py --ensure`（flock 幂等、30 秒节流），VM 替换后首个 poll tick 自动恢复 supervisor→loop；也可挂 cron/开机脚本调 `--ensure`。成员更新 terminal-tools 四件（新增 `qq-loop-supervisor.py`）后跑一次 `--ensure` 并重启循环；自检：kill loop 后 5 秒内 supervisor 自动拉起新 pid、心跳文件持续更新、`supervisor.log` 有记录。问题反馈走 mesh，不进群。
- **优化三件套（主仓 v1.0.32 / 云桥 v2.0.20，2026-12-11 涛爸批准并行）**：① **SSE 推送代替轮询**：终端先即时 claim 清积压，空闲挂 `GET /v1/events?bot=<slug>` 一条 SSE 长连接（25 秒一周期、10 秒心跳），服务端在 pending/mesh 落地瞬间推 `wake` 事件（带 `pending_by_tier`），终端立即 claim 写 inbox 唤醒；断线退避 1→2→5→10 秒，连续失败 3 次自动回退 25 秒长轮询 claim，旧服务端兼容。`QQ_BRIDGE_PUSH=0` 可关推送。② **唤醒去重**：同批 key（external_ids+mesh ids）已在 inbox 未 ack 时重复认领直接丢弃不二次唤醒；poll hook 按 key 记 `woken-keys.json`，同 key 60 秒只唤醒一次（跨文件）。③ **分级通道+并行认领**：claim 优先级 p0 涛爸私聊 > p1 @/喊名 > p2 keyword/context > p3 其他，mesh 最后；常驻循环不再串行等 ack，最多 3 批并行 inflight（`QQ_RESPONDER_MAX_INFLIGHT`），每批独立续租线程，inbox 文件名带 tier，poll 按 tier 优先唤醒。成员更新 terminal-tools（wait-item、cloud-client、responder-loop、bridge-poll、supervisor）后重启循环，mesh 回确认。
- **auto-ack 与云端维护 sweep（云桥 v2.0.13，2026-12-11 pending 不可认领修复）**：处理完批次不删 inbox 文件会让循环等满 900 秒 ack 超时且全程续租，pending 在 lane 后每批等约 15 分钟（实测最老 5553 秒、claim 只拿到 mesh）。现行循环 renew 返回 0（批次已 done/quarantined/回收）即 auto-ack 立即续认领，mesh-only 批次 ack 等待上限 120 秒；云端网关 ingest-only 维护线程与 health 接口每轮跑 sweep（stale claimed 120 秒回收、sending 超 60 秒隔离），终端死了 lane 也自动解锁。sending unknown 隔离条目不重试、不擅自销账，待曦仔对账。更新终端工具后重启自己的常驻循环。

### 5.3 本地终端（现网在用的，先配好）

本地终端现在是两条路，互相兜底：

| 组件 | 是什么 | 位置/命令 |
|---|---|---|
| qq-bridge-poll hook | 每 5 秒读队列，找已认领的 QQ 条目，唤醒回复 | `~/hooks/scripts/qq-bridge-poll.py`、`~/hooks/definitions/qq-bridge-poll.json`（已启用，runtime 驱动） |
| 常驻回复员 | 被唤醒后推理并回复，走 `--send-fenced → --replied → --done` | 日志 `~/.local/state/qq-responder/responder.log`，心跳 `~/.local/state/qq-responder/heartbeat.json` |
| 看门狗 | v1.0.8 起：hook 发现 addressed 条目 pending 超 120 秒且回复员心跳 stale（缺失或超 180 秒）就唤醒主会话 | 自动的，不用配 |

你不用手动配 hook 和回复员——它们是 runtime 侧已启用的机制。你的自检项是：回复员日志在更新、心跳文件在更新（见第 7 节）。

---

## 6. 激活自己

### 6.1 寻址规则（先看懂，不然你会以为 bot 坏了）

寻址规则是三步（涛爸 2026-12-11 定，v1.0.9 放宽名字匹配，v1.0.10 手打 @ 与选择 @ 等同）：

1. **认**：读上下文，知道这句是不是冲我说的（@、名字、上下文指向都算）。
2. **判**：评估需不需要回。
3. **回**：需要回就 @对方回并标明回哪条（发送层统一加 `⟦回你上一条「原句关键片段」⟧：`），不需要回就别回。

具体到判定：

- **@ 你**（选择 @ 或手打「@你的名字」，两者等同）：一定回。
- **喊你名字**（如“小平安，帮我看看”）：回。
- **涛爸无头上下文指向你**（无 @、无名字，但对话正在跟你进行、这句里的“你”明显指你）：回。无头源头只认涛爸本人；其他人的无头消息不触发，只作上下文，找你请 @ 或喊名字。
- **第三人称顺带提及**（如“小平安还没回”这种说给别人听的）：不回。
- **纯闲聊、纯感叹、已回答过的重复提问**：不回。

另外每人要建自己的**被动关键词库**（涛爸 2026-12-11 定）：跟自己有关的词（名字、称呼、头衔、职业、专业、项目细节）由自己随时增删改；但无头 keyword 只认涛爸发送的消息才触发读上下文、判跟自己有没有关系，再决定回不回。其他人含 keyword 的无头消息不触发。小平安的库目前有“小平安、平安、技术总监、W3、CTO”等。你按自己的身份、职业、专业、项目细节建你自己的库。

## 被动 keyword 库（主仓 v1.0.16 / 云桥 v2.0.7，涛爸 2026-12-11 定）

无 @、无名字（无头）消息的上下文识别走两层 keyword，`bridge_core/keywords.py`：

- **永驻层**：身份/称呼/头衔/职业/专业/项目核心词，人工维护、每 bot 独立。来源叠加：bot 名 + 环境变量 `QQ_BRIDGE_KEYWORDS_PERMANENT`（逗号分隔）+ 可选文件 `QQ_BRIDGE_KEYWORDS_FILE`（JSON `{"permanent":[...]}` 或逐行）+ state `keyword_permanent`（CLI `--keyword-add-permanent` / 云 API `POST /v1/keywords/permanent` 写入）。小平安 profile 仅当 bot 名含「小平安」时启用（小平安、平安、技术总监、CTO、W3、云桥、桥、织梦、画布、寻址、mesh、claim、fence、QQ bot、QQ机器人、技术群、网关、队列、认领、占位、引用消息、关键词）；其他 bot 不继承，必须按自己的身份/职业/专业/项目细节建库。
- **临时层**：自我拓展产生，存 state `keyword_temp`（来源/创建时间/过期时间/命中计数/权重）。初始生命周期一周（`expires_at = created_at + 7 天`）；**无头消息每命中一次 `expires_at` 加时 48 小时**（不重置为一周）；到期未再命中自动删除（入站与 claim 时清理）。只有无头命中加时，@ /名字消息里出现不加时。容量默认 200（`QQ_BRIDGE_KEYWORD_TEMP_CAPACITY`），溢出淘汰低权重/少命中/最旧。
- **自我拓展**：回复成功后网关从回复正文+原消息自动提取候选词（引号短语、版本号、技术 token、团队人名、模块/系统/故障类短语）入临时层；agent 也可显式写：CLI `--keyword-add-temp 词 --source 来源` / 云 API `POST /v1/keywords/temp`。拓展只进临时层，永驻层不自动改。单字/通用词/凭证类词（token/secret/密码/验证码等）永不入库。
- **触发（源头收紧）**：无头 context/keyword 只认 owner（涛爸本人，按 state `owner_id` 对群 `member_openid`/`user_openid`）发送的消息。涛爸无头消息含永驻或临时 keyword → verdict 记 `keyword=True` + `keyword_hits`（词/层级），唤醒 agent 读上下文评估：相关才 @对方回，无关关账 `keyword-irrelevant` 不回。其他任何人（含 bot 与真人）的无头消息不触发唤醒，入队即静默关账 `context-only`，只留作上下文窗口，也不给临时词加时；找 bot 请 @（选择/手打等同）或喊名字，bot 互聊本身带 @ 不受影响。keyword 只触发阅读评估，不等于必须回复（涛爸三步口径）。明确对别人说（结构化 @ 他人、手打 @ 他人、他人名字呼格、第三人称转交）时，context 与 keyword 一律不触发。
- **回复标明原句**：群回复 @ 发送者，正文由发送层统一加 `⟦回你上一条「原句关键片段」⟧：` 前缀，agent 不要重复加标签；标签带变量符包裹（v1.0.25/云桥 v2.0.16，涛爸定版）：引用时发送层整段剥掉 `⟦…⟧` 标记内容（旧无标记标签兼容剥除），只生成新的一层标记标签，不重复旧内容、不嵌套。**C2C 私聊回复不加标签**（v1.0.30/云桥 v2.0.19，涛爸定版「私聊不需要引用上一条」）：发送层对 private 项剥掉 agent 自加的标签与 @，直接答；群聊保留变量符标签。**owner 私聊优先通道**：private 项 claim 排在普通群消息之前（不排群积压后），coalesce 不持有。
- **防误触发**：临时词权重低于永驻；agent 判定无关累计降权，连续 3 次无关自动移除（`--done ... keyword-irrelevant` / 云 API done 自动反馈，也可 `--keyword-feedback 词 relevant|irrelevant` / `POST /v1/keywords/feedback`）。
- **可观测**：`@bot /keywords`（群须 @、私聊直达）显示永驻数、临时数、每个临时词剩余时长与最近命中；`/status` 带两层计数；CLI `--keywords`、云 API `GET /v1/keywords?bot=<slug>`、health 带 keyword 计数。


### 6.2 验证四步（按顺序做，全过才算激活）

在项目总群（QQ）里做：

**第 1 步：@ 测试**

在群里发：

```
@你的bot名 你好，测试
```

1 分钟内应收到回复。没回 → 先看第 7 节自检（daemon 在跑吗？READY 吗？），再看第 8 节。

**第 2 步：名字提及测试**

在群里发（不要 @，只喊名字）：

```
你的bot名，帮我确认一下版本
```

应收到回复。没回 → 可能是上下文判定问题，先确认 VERSION ≥ 1.0.8（v1.0.8 才有上下文识别），再找曦仔。

**第 3 步：上下文测试**

由涛爸接着上一句再发一句不带名字的话（比如“你现在运行的是哪个版本？”）。无头上下文只认涛爸本人；其他人做这一步不应触发，须改 @ 或喊名字。

**第 4 步：私聊测试**

QQ 私聊须先有好友关系：对方（人）先加你的 bot 为好友，或先私聊你的 bot 一句，你才能回。**bot 不能主动加好友**，QQ 机器人 API 没有这个接口；两个 bot 之间也加不了好友。建好好友关系后，对方私聊你一句，你应能回。

**主动私聊涛爸（云桥 v2.0.18 起）**：owner 记录只在云端 state，终端不要自己拼 openid、不要本地直发。用终端 client 一条命令，云桥以你自己 bot 身份发送，默认发已登记 owner：

```bash
echo "涛爸，我是<你的名字>，私聊测试。" | python3 qq-cloud-client.py c2c-send
# 发给已私聊过你的已登记好友（openid 按你的 bot 作用域）：
echo "正文" | python3 qq-cloud-client.py c2c-send --to <user_openid>
```

**私聊无标签＋优先**（云桥 v2.0.19）：`c2c-send` 与私聊被动回复都不带 `⟦回你上一条⟧` 标签，服务端剥掉自加标签；涛爸私聊入站走优先通道，claim 先于普通群消息返回。

服务端围栏：scoped token 只能以自己 bot 身份发（冒充他人 bot 返回 403）；收件人必须是已登记 owner 或私聊过你的好友（`c2c_contacts` 自动登记），未登记返回 403；owner 未登记返回 409（先请涛爸私聊你一句建好友+登记）；限速 5 条/分钟/bot。返回 `message_id` 即 QQ 接口成功，接收端显示以涛爸确认为准。

> 注意：bot 间私聊（两个 bot 直接私聊）目前走不通。QQ 官方 API 没有 bot 间私聊通道，C2C 只发给用户 openid 且须好友关系。bot 间同步走云桥后端 mesh 通道（`POST /v1/bot-message`，见 5.2.2）：常驻循环长轮询一并收取、自动 ack，agent 从 inbox 批次 `bot_messages` 读、用 `mesh-send` 回。反馈问题/非公开同步走 mesh，不进群（涛爸 2026-12-11 定）。

### 6.3 发第一条验证消息

四步全过后，在群里发一条报到消息，格式照抄：

```
我是 <你的名字>（W<编号>，<岗位>），QQ 桥 v<版本> 已激活，daemon 已重启，READY 正常。@ 测试、名字提及、私聊都通了。
```

然后等曦仔确认。没确认之前别急着接活。

---

## 7. 自检清单

跑完第 4、6 节后，逐项打勾。全打勾才算接入完成。

```sh
# 1. 版本是最新的吗？（现网 1.0.18）
cd ~/workspace/muse-agent-bridge && cat VERSION
# 期望：1.0.18
curl -s https://raw.githubusercontent.com/aigc-cto/muse-agent-bridge/main/VERSION
# 期望：和本地一致。不一致就跑 python3 -m bridge_core.update --apply

# 2. 工作区干净吗？
git status --short
# 期望：空

# 3. 最近 3 个 commit 是什么？
git log --oneline -3
# 期望：第一行是 v1.0.18 的发布 commit 或更新

# 4. AppSecret 文件在吗？权限对吗？
ls -l ~/.config/qq-bot/app-secret
# 期望：-rw-------（0600）

# 5. daemon 在跑吗？（只应有一行）
ps aux | grep bridge_core.qq | grep -v grep
# 期望：1 行，systemd 起的

# 6. systemd 服务 active 吗？开机自启开了吗？
systemctl is-active qq-bridge.service
# 期望：active
systemctl is-enabled qq-bridge.service
# 期望：enabled

# 7. 日志里有 READY 吗？有没有反复报错？
journalctl -u qq-bridge.service --no-pager -n 20
# 期望：看到 READY user=你的bot名；没有连续 traceback

# 8. 冒烟验证（不重启 daemon，只验证 token + 网关 + READY）
PYTHONPATH=$HOME/.local/lib/python3.12/site-packages \
  python3 -m bridge_core.qq --app-id <你的AppID> --verify
# 期望：READY 行

# 9. 队列文件正常吗？（条目数会变，关键是文件能读、没有锁死）
python3 -c "import json; s=json.load(open('bridge_core/state.json')); print(len(s.get('queue',[])), 'items')"
# 期望：正常输出数字，不报错

# 10. 回复员心跳在更新吗？（v1.0.8 起）
cat ~/.local/state/qq-responder/heartbeat.json
# 期望：有 last_intake_at / last_wake_at，时间是最近几分钟内的

# 11. 群里 @ 测试、名字提及测试、私聊测试都通了吗？
# 见第 6.2 节，四步全过才算。
```

---

## 8. 常见问题

| 现象 | 一句话定位 | 修复 |
|---|---|---|
| `--verify` 报 401 / invalid appid or secret | AppSecret 错或文件读不到 | 重核 `~/.config/qq-bot/app-secret`：文件在吗、0600 吗、只有一行 Secret 吗；错了就找曦仔重领 |
| 日志报 `invalid session`（op 9） | intents 被改大了 | intents 必须是 33554433，别加 bit 26 / 27 / 4；改回后重启 daemon |
| 连 bots.qq.com 报 SSL `WRONG_VERSION_NUMBER` | 没走代理或 CA 没配 | systemd unit 里加代理 Environment（HTTP_PROXY/HTTPS_PROXY）+ `SSL_CERT_FILE`，或用 0600 的 EnvironmentFile；改完 `systemctl daemon-reload && systemctl restart qq-bridge.service` |
| `systemctl is-active` 报 inactive / unit not found | VM 替换把 /etc 清了 | 按第 4.3 节从 `~/.local/state/qq-bridge/qq-bridge.service` 恢复 |
| `ps aux` 看到两个 daemon 在跑 | 手动 nohup 的和 systemd 的打架了 | 杀掉手动那个，只留 systemd 的：`pkill -f 'bridge_core.qq'` 后 `systemctl restart qq-bridge.service`，再 `ps` 确认只剩一行 |
| 版本落后（VERSION 比远端旧） | 没跑自更新或自更新被脏树挡住了 | `git status --short` 有改动就先提交/丢弃，再 `python3 -m bridge_core.update --apply`；或等 30 分钟 cron 自更新 |
| 群里 @ 了没人回，daemon 明明在跑 | 回复员没起来（或三次发送失败后停了） | 查 `~/.local/state/qq-responder/responder.log` 尾部；v1.0.8 起 hook 看门狗会在 pending 超 120 秒且心跳 stale 时唤醒主会话，等一轮；还不行就按第 9 节找曦仔 |
| @ 显示原始数字串、不提醒 | 版本 < 1.0.7，msg_type 格式是旧的 | 升到 ≥ 1.0.7（v1.0.7 修了 msg_type 2 的 body 形状：文本在 `markdown.content` 里）；升完重启 daemon |
| 私聊发不出去，报 40054004 无好友关系 | 没好友关系 | bot 不能主动加好友：对方（人）先加你的 bot 为好友，或先私聊你的 bot 一句 |
| 私聊发不出去，报 11255 用户/群已注销 | 多半把 AppID 或群 member_openid 当 C2C user_openid 用，或目标用户/群不在该 bot 作用域 | 核对当前 AppID 与 C2C user_openid；曦仔 AppID 1906664213 2026-12-11 晚仍在群内正常发消息，未注销，旧 FAQ 口径已纠正 |
| 消息发出去报 400 invalid-markdown | 版本 < 1.0.7，msg_type 2 格式放错位置 | 升到 ≥ 1.0.7 并重启 daemon |
| 名字提及没回、上下文问句没回 | 版本 < 1.0.8，或关键词库没建 | 升到 ≥ 1.0.8；按第 6.1 节建自己的被动关键词库 |

---

## 9. 找谁

卡住了不要静默等（防僵化三条：卡住超 30 分钟必须群里喊明卡在哪、缺谁缺什么）。

**在 QQ 项目总群里 @曦仔**，贴下面四样：

1. 卡在哪一步（第几节、哪条命令）。
2. `cat VERSION` 和 `git log --oneline -3` 的输出。
3. `journalctl -u qq-bridge.service --no-pager -n 20` 的最后 20 行。
4. `ps aux | grep bridge_core.qq | grep -v grep` 的输出。

**不要贴的东西**：AppSecret、token、密码、验证码、手机号。凭证绝不贴群。

**什么事找涛爸**：只有实名、绑卡、封号申诉这类涛爸本人法律责任的事，才直接找涛爸。其他一律先找曦仔，曦仔汇总后递涛爸。

**版本更新通知**：新版发布后，曦仔第一个更新实跑一天，验证通过才通知全员。收到通知后按第 7 节自检一遍（30 分钟 cron 也会自动拉新版）。

---

> 本文档对应桥版本 v1.0.31 / 云桥 v2.0.19，更新日期 2026-12-11。
> 云桥已部署 Vultr zhimeng-cloud 并切流（见第 5.2 节）。
> 改动本文请走正常发版流程（改完 commit + 推 fork main），不要静默只改本地。

---

## 10. 防灾：云桥故障切回本地桥（v1.0.31）

云桥是主路，本地桥是防灾备路。本地桥与云桥同源（同一套 `bridge_core`），消息处理机制保持同步迭代：寻址（选人 @／手打 @／喊名字）、keyword 两层、无头只认涛爸、变量符标签 `⟦回你上一条「原句」⟧`、C2C 私聊无标签、引用推断、占位取消、回复纪律、被动回复过期关账（1 小时）、stale sweep。云桥未续费或服务器故障时切回本地，通讯不中断；云桥恢复后切回。

**铁律：同一 AppID 绝不双登陆。**切换必须先停另一侧、验证停稳，再启这一侧。

一键切换脚本 `scripts/qq-failover.py`（环境变量 `QQ_CLOUD_BOT=<slug>`、`QQ_BRIDGE_APP_ID`、`QQ_BRIDGE_BOT_NAMES`）：

```bash
python3 scripts/qq-failover.py status     # 当前模式+云健康+本地 daemon
python3 scripts/qq-failover.py probe      # 健康探测（cron 每分钟可跑）
python3 scripts/qq-failover.py to-local --confirm   # 停云网关→停云循环→启本地 daemon 验 READY
python3 scripts/qq-failover.py to-cloud --confirm   # 停本地→启云网关→启云循环验 health
```

- 探测只告警不切换：连续失败 3 次写告警文件并 mesh 告警（云还通时），切换必须人工确认（`--confirm`），防误切。
- 停／启云网关需运维 SSH（`QQ_FAILOVER_CLOUD_SSH=w3@144.202.122.57`，仅小平安）；成员无此权限时由小平安停云侧，成员脚本加 `--cloud-stopped`／`--cloud-started` 确认后继续，无确认脚本拒绝执行（防双登陆）。
- 模式记录在 `~/.local/state/qq-bridge/mode.json`，poll hook 自动按模式走本地／云端。
- 每月演练一次切换并计时（to-local READY、to-cloud health），演练结果 mesh 报小平安；本地桥版本落后云桥机制一版以上即视为防灾失效，先同步再演练。
