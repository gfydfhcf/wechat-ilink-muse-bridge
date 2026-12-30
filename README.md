# wechat-ilink-muse-bridge

[![CI](https://github.com/gfydfhcf/wechat-ilink-muse-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/gfydfhcf/wechat-ilink-muse-bridge/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/gfydfhcf/wechat-ilink-muse-bridge)](https://github.com/gfydfhcf/wechat-ilink-muse-bridge/releases)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
![Python](https://img.shields.io/badge/python-3.10%2B-blue.svg)

[中文](README.md) | [English](README.en.md) | [日本語](README.ja.md)

**把 Muse（Meta 的个人 AI 助理）接进微信。**

基于腾讯官方 iLink / ClawBot 协议（`ilinkai.weixin.qq.com`），扫码授权后，
你的 Muse 分身就能在微信里实时收发消息：你发微信，它秒回；它也能
主动给你推送提醒（快递、服务器告警、日程……），实现 App + 微信双通道。

核心客户端 `ilink.py` 不依赖任何框架，单独拿走就是一个极简 iLink 客户端；
仓库同时给出两种长轮询接法：独立 `daemon.py`，和生产在用的 Muse hook 方案。

<p align="center">
  <img src="docs/demo-chat-1.jpg" alt="真实使用截图：日常对话与发送视频" width="300">
  <img src="docs/demo-chat-2.jpg" alt="真实使用截图：课程推送与每日摘要" width="300">
  <br><em>真实使用截图：每日推送、日常对话、发送视频（敏感信息已打码）</em>
</p>

## 社区改编

- [wechat-ilink-grokbot-bridge](https://github.com/JiahaoZhang2001/wechat-ilink-grokbot-bridge)（JiahaoZhang2001）— Grok Bot 改编版：`ilink.py` 不动，只加 driver 层，用签名 webhook 唤醒 Grok Bot 回复

## 在 Muse 里快速部署

把这句话发给你的 Muse：

```
帮我用 wechat-ilink-muse-bridge 把微信接入你：https://github.com/gfydfhcf/wechat-ilink-muse-bridge
```

它会按仓库根目录的 [`AGENTS.md`](AGENTS.md) 自己完成部署，你只需要
在扫码那一步拿出微信扫一下。

登录后它还会请你在 **10 分钟内给机器人发第一条消息**完成主人绑定：
第一个发信的账号即成为 Owner，并会收到四条欢迎消息（含一条订阅更新提醒的提问）；超时没发，
它会再次提醒你并重开绑定窗口。

部署完成后还有一个日常流程值得知道：**添加新发信人**。名单外的人
（比如你自己的另一个微信号）给机器人发消息时不会被理会，但其 ID
会记进 `data/unknown_senders.json`（待批名单）。想放行时，直接在
Muse 的主聊天里说一句"把待批名单里的加进白名单"，它会把待批 ID
连同出现次数列给你确认，再写入 `owner.json`，下一轮轮询即生效。
批准只能从主聊天发起——微信对话里说得再好听也不算数，这是防陌生人
把自己"聊进"白名单的锁。

## 特性

- **官方协议，扫码登录** — 不用逆向、不用挂个人号，走腾讯 iLink 官方通道
- **长轮询实时收消息** — 服务端 hold 住连接最长 35s，有消息立即返回，
  延迟秒级（同类项目清一色这个做法，本仓库的参数与退避策略可直接抄）
- **连发消息合并** — 用户连发几条会被 iLink 拆成多个响应；本仓库的做法是
  **发送前复查**：回复组织好、真正发出之前再看一眼有没有新消息进来，
  有就合并成一轮、按最新上下文回，只回一条。**调研过的所有同类 SDK
  都不做这个**，直接逐条回复的机器人会显得很机械，还会慢一拍答非所问
- **发送图片/文件/视频** — 走 `getuploadurl` 申请上传 → AES-128-ECB 加密 →
  CDN 上传 → `sendmessage` 带媒体 item，图片、文件、视频都支持（回复和主动
  推送两种模式）。协议细节有坑（两处枚举/编码不一致），代码里有注释。
  ECB 为协议要求，仅做传输加密，不提供完整性，敏感文件不建议走此通道。
- **"正在输入"状态** — 回复生成期间自动亮起 typing 指示
  （`getconfig` 取 `typing_ticket` + `sendtyping` 开关，票据缓存 9 分钟），
  等待不干等，对方能看到机器人"活着"
- **主动推送** — 协议“文档”没写，但 `sendmessage` 配合缓存的
  `context_token` 可以主动给用户发消息（token 失效时有无 token 兜底重试）
- **媒体下载断点续传** — 图片/文件走加密 CDN，下载中断用 HTTP Range
  续传 + 指数退避重试（弱网下整图重下经常死在 90%）
- **发送防重复** — 发送失败绝不手动重试（服务端偶尔收了消息却不回
  回执，盲目重试 = 用户收到两条）
- **入站去重** — 服务端偶尔会重复投递同一条消息；poll 按 `message_id`
  过滤（最近 500 条落盘记录），同一条消息不会被回复两遍
- **主人白名单** — 只有 `owner.json` 名单内的微信号能唤醒机器人
  （代码层强制；单桥一次只能连一个微信号，多号请各跑独立实例）；名单外消息在 poll 阶段
  直接丢弃、不入队不唤醒，发信人 ID 只进待批名单等你人工确认；
  没配名单时默认拒绝所有人
- **告警闭环** — 不只报坏也报好：授权过期先报一次、每小时复报；
  轮询连续失败满 10 分钟才报（防抖动误报）；恢复正常后报一句平安；
  worker 处理卡住超 10 分钟会自动回收队列并告警
- **health 自检** — `ilink.py health` 一条命令看全状态：登录时长、
  token 在线探活、队列积压、最近轮询错误，退出码 0/1/2 可直接接监控。
  注意：OK 只代表本地检查通过，不等于 token 仍有效——无缓存
  context_token 时探活会跳过并报 warning；隔离的损坏批次
  （`ilink-pending.json.corrupt-*`）会判 BAD，需人工处理。
- **token 过期只吵一次** — 过期后落一个标记文件，只通知用户重扫一次
- **引用消息还原** — 微信里引用一条消息再提问时，机器人能看到被引的原文
  （文字、文件都行）：poll 保留服务端下发的引用关系，本地缓存 id→原文
  30 天/1 万条，机器人自发消息也进缓存；缓存建立之前的旧消息无法事后
  补（服务端没有按 id 取原文的接口）
- **订阅更新提醒 + 一句话安装** — `version-check` 查上游最新 Release；
  主人回“订阅”即开通，通知只发已订阅主人、每版本一次；回“安装更新”
  即在后台装新版（先全部校验、再全部替换，失败回滚，状态文件不碰）
- **存活看门狗** — hook 每轮 touch 心跳，`ilink.py watchdog` 判 30 分钟
  过期，15 分钟 cron 首报 + 恢复报、重复过期静默；桥有意停用时 touch
  维护标记即可静音
- **运维命令** — `rollback`（从最新 .bak-* 备份恢复）、`stats`（纯本地
  快照，不调服务端）、`preflight`（登录前环境预检）、`smoke-test`
  （端到端冒烟自检）、`prune-media`（媒体保留清理）、`rotate-chatlog`
  （往月对话记录归档），详见下方速查表
- **打磨拟人化的回复** — 回复先像人打字：长句拆成短句，先给结论
  再说细节，说大白话、不用模板套话；内容自然分段时拆成 2~3 个短
  气泡（先接一句、再说正事、最后问一句），不把一句话硬切成两半；
  情绪不跳变、隔夜隔天自然接续；发之前按语气、长度、用词、结构、
  情感直接度自检一遍。复杂技术内容仍允许长句保真，短句默认不压
  倒准确。详见 `AGENTS.md` 回复形态条款

## 出站消息的 Markdown 渲染

机器人发出的文本消息，微信客户端会按 Markdown 渲染，不用特意转纯文本
（2026-10-25 在 Android 微信客户端上实测三轮确认）：

能渲染：多级标题、粗体、行内代码、代码块（带语言标签、“复制”按钮、
语法高亮）、无序 / 有序 / 嵌套列表、链接、表格、删除线、引用、分割线。

不能渲染：任务列表（退化成圆点 + 原样 `[ ]` / `[x]`）、图片语法
（只剩 alt 文字，不出图——想发图请用 `send-image` / `proactive-image`）、
公式（`$` 被去掉、内容原样显示，不成数学式）。

斜体已用英文确认：`*...*` 与 `_..._` 均渲染，`***...***` 为粗斜体；
中文下斜体效果不明显。以上为 Android 微信客户端实测，其他客户端 /
版本可能有差异。

## 和同类项目的区别

GitHub 上 iLink 项目已经不少：SDK 类（[corespeed-io/wechatbot](https://github.com/corespeed-io/wechatbot)、
[epiral/weixin-bot](https://github.com/epiral/weixin-bot)）给开发者当库用；
Claude Code 类（[crazynomad/weixin-claude-bot](https://github.com/crazynomad/weixin-claude-bot)）
是拿微信遥控编程工具。

这个仓库接的是 **Muse 个人助理本体**——一个有长期记忆、会管目标和
提醒、能主动汇报的助理，而不是一个编程 CLI 或裸 LLM API。所以它的
重点不在“库设计”，而在**一个真实助理跑在微信上会踩的坑**：连发合并、
防重复发送、过期单次提醒、消息队列至少一次、可能重复、绝不静默丢失。欢迎对着抄。

## 架构

```
微信 ──> iLink 服务器 ──getupdates 长轮询──> ilink.py poll
                                                  │ 新消息落盘
                                                  ▼
                                          pending 队列 ──> 助理/worker
                                                  │ 合并连发、生成回复
                                                  ▼
                                          ilink.py send ──> 微信
主动推送：任意程序 ──> ilink.py proactive（缓存 context_token）──> 微信
```

两种轮询驱动（hook 为生产级，`daemon.py` 为示例驱动）：

| 方式 | 适合 | 入口 |
| --- | --- | --- |
| 独立守护进程（示例） | 任何服务器/VPS | `daemon.py` |
| Muse hook | Muse 运行时（生产在用） | `examples/muse-hook/` |
| Hybrid（daemon + hook 分工） | hook 调度会被压住的环境 | `ilink.py daemon` + `examples/muse-hook/` |

> 注：`daemon.py` 是**示例驱动**，为展示协议与最小可运行实现而写：处理完成
> 后才提交游标，崩溃或 handler 异常的窗口内同一批消息会被重投（至少一次、
> 可能重复），不承诺生产级可靠。需要生产级投递（落盘队列、崩溃恢复、告警
> 闭环）请用 hook 驱动。Hybrid 里的 `ilink.py daemon` 不是示例驱动：它只做
> 轮询+落盘+点亮 typing（不回消息、不唤醒 worker），与 hook 共用同一套
> pending 队列和两段式提交，可靠性与 hook 驱动相同。

两种驱动只能二选一跑，本仓库用共享驱动锁（状态目录下的
`ilink-driver.lock`）强制执行：先跑起来的驱动赢，后到的安静让路
（hook 被挡时不 touch 心跳、不 poll、不 wake；daemon 被挡时拒绝启动）。
Hybrid 是例外：daemon 与 hook 同时跑，但分工不同——daemon 常驻轮询落盘，
hook 只干唤醒 worker、告警和自检；daemon 死了（锁空闲）hook 当轮接管拉消息。
`ilink-watch.lock` 只防 hook 自己重叠，与驱动锁分工不同。

## 生产部署：hook + daemon（Hybrid）与维护分发器

上面是两种驱动的通用说明，下面是生产实际在跑的组合（2026-12 起）：

**Hybrid 分工**：`ilink.py daemon` 常驻轮询（systemd 服务
`ilink-daemon`，`Restart=always`），只做轮询、落盘、点亮 typing、
提交游标——不唤醒 worker、不回消息；hook（`ilink-watch.sh`，每
~5 秒）见 daemon 心跳新鲜（<60 秒）就跳过拉消息，只干唤醒
worker、告警和自检。daemon 死了（锁空闲）hook 当轮接管拉消息；
daemon 占着锁但心跳过期时只告警 `daemon_stale`、不接管。回滚
就是停 daemon（`systemctl stop ilink-daemon`）+ 撤分发器，
hook 下一轮自动恢复拉消息。

**共享驱动锁**：`ilink-driver.lock`（状态目录下）强制“二选一”，
先跑起来的驱动赢，后到的安静让路；`ilink-watch.lock` 只防 hook
自己重叠，与驱动锁分工不同。两个驱动必须指向同一个状态目录，
锁才共享。

**维护任务分发器**：桥的 8 个维护定时任务并成一个 cron 入口
（`ilink-dispatch`，每 2 分钟跑 `examples/muse-hook/ilink-dispatch.sh`）：
keeper 每轮、pending 看门狗与 warm-typing 每 5 分钟、存活看门狗
每 15 分钟、提醒巡查每 15 分钟、快照每小时、事件合并每天 07:54、
chatlog 轮转每月 1 号。分发器只负责“到没到时间、该跑哪个、跑完
汇总”，不重写子任务逻辑；到期的动脑任务打印 `DUE:<task>` 由
agent 执行，执行完调 `--mark-done <task>` 更新时间戳。一轮里
某个子任务失败不堵后面的（打印 `DISPATCH_FAIL` 继续跑）。
新部署只建这一个 cron，不要再建 8 个分开的任务；老部署按
`AGENTS.md` §2.5 迁移（先建分发器、验证跑起来一轮、再删 8 个旧任务）。

**keeper**（`ilink-keeper.sh`，由分发器每轮调用）：unit 丢了从
home 备份恢复并拉起服务，服务 inactive 就 start；pending 积压
超 60 秒无人认领、且无 warm worker 时经 cron 输出告警
`KEEPER_WAKE`。`ilink-daemon-off` 标记可暂停恢复。systemd unit
模板在 `examples/muse-hook/ilink-daemon.service`，home 里留一份
编辑过的副本——`/etc` 不随 VM 替换保留，丢了靠 keeper / cron
锚点从备份恢复。

**systemd 出网注意**：systemd 服务不继承 agent shell 的代理环境，
daemon 须直连出网；若轮询一直报
`POLL_ERROR:<urlopen error [SSL: WRONG_VERSION_NUMBER] wrong version number>`，
而同机 hook 与手动命令轮询正常，就是代理环境没进 unit。两条路：
unit 里显式写免密代理的环境变量（`Environment=https_proxy=http://<免密代理地址>`，
http/https 大小写四行；带密码的代理地址绝不能写进 unit），或改由
agent shell 拉起 daemon（nohup 后台进程）+ 分发器每轮幂等启动器保活
（见 issue #25；`ilink-daemon-off` 可暂停 keeper 恢复 systemd unit，
避免两套打架）。

细节见 `examples/muse-hook/README.md` 与 `AGENTS.md` §2、§2.5、§4。

## 快速开始

```bash
pip install -r requirements.txt

# 1. 扫码登录（打印二维码图片路径，用微信扫）
python3 ilink.py qrcode
python3 ilink.py login <qrcode-id>     # 登录态存入 data/session.json

# 2. 绑定主人（必需）：开启 10 分钟绑定窗口，然后给机器人发一条任意消息。
#    第一个发信的账号即成为 Owner，机器人会连发四条欢迎消息确认绑定（含一条订阅更新提醒的提问）；
#    超时没人发消息会输出 BIND_TIMEOUT，再次运行本命令重开窗口即可。
python3 ilink.py bind

# 3. 起长轮询（--echo 是演示 handler，收到什么回什么）
python3 daemon.py --echo

# 之后给机器人发条微信试试——连发两条，只会收到一条合并回复
```

想让回复来自大模型（OpenAI 兼容接口，OpenAI / DeepSeek / 通义 / Moonshot / 本地 Ollama 都行），换 `--llm` 模式，配置走环境变量：

```bash
LLM_API_KEY=sk-... python3 daemon.py --llm
# 可选：LLM_BASE_URL（默认 https://api.openai.com/v1）、LLM_MODEL（默认 gpt-4o-mini）、LLM_SYSTEM_PROMPT
```

`--llm` 是示例 handler：带每用户最近 10 条上下文、纯标准库实现。需要工具调用/长期记忆的 Agent 接法见 `examples/muse-hook/`。

也可以用 Docker 部署——这条路线主要面向**在自己 VPS / NAS 上自托管**
的用户：把独立 `daemon.py` 挂在服务器上 24 小时跑，不依赖 Muse 环境。
（在 Muse 里部署走上面的 AGENTS.md 方式即可，不需要 Docker——
Muse 的运行环境里通常也没有 Docker。）登录态和媒体存在 `./data` 卷里：

```bash
docker compose run --rm bot python3 ilink.py qrcode        # 扫码登录一次
docker compose run --rm bot python3 ilink.py login <qrcode-id>
docker compose run --rm bot python3 ilink.py bind          # 10 分钟内发条消息绑定主人
docker compose up -d                                        # 默认 --echo 模式
```

单条命令速查：

```bash
python3 ilink.py bind                                   # 绑定主人（10 分钟窗口，首个发信人成为 Owner）
python3 ilink.py poll                                   # 拉一轮新消息（JSON）
python3 ilink.py send <user_id> <context_token> -       # 发回复（正文走 stdin）
python3 ilink.py proactive <user_id> -                  # 主动推送（正文走 stdin）
python3 ilink.py typing <user_id> <start|stop>          # 显示/取消"正在输入"
python3 ilink.py send-image <user_id> <ctx> <图片路径>   # 回复一张图片
python3 ilink.py send-file <user_id> <ctx> <文件路径>    # 回复一个文件
python3 ilink.py send-video <user_id> <ctx> <视频路径>   # 回复一个视频
python3 ilink.py proactive-image <user_id> <图片路径>    # 主动推送图片
python3 ilink.py proactive-file <user_id> <文件路径>     # 主动推送文件
python3 ilink.py proactive-video <user_id> <视频路径>    # 主动推送视频
python3 ilink.py version-check [--notify]              # 查上游最新 Release（--notify 只发已订阅主人）
python3 ilink.py subscribe <owner_id>                  # 开通更新提醒
python3 ilink.py unsubscribe <owner_id>                # 取消更新提醒
python3 ilink.py update-to <tag> [--hook-dir <dir>]    # 装指定 Release（两阶段、失败回滚）
python3 ilink.py rollback [--hook-dir <dir>]           # 从最新 .bak-* 备份恢复
python3 ilink.py watchdog [--max-age-mins N]           # hook 心跳看门狗（默认 30 分钟）
python3 ilink.py warm-typing                           # 预热 typing 票据（只刷新缓存，不亮提示）
python3 ilink.py stats                                 # 本地快照（不调服务端）
python3 ilink.py preflight                             # 登录前环境预检
python3 ilink.py rotate-chatlog                        # 往月对话记录归档
python3 ilink.py prune-media [--dry-run]               # 媒体保留清理（默认 30 天 + 500MB）
python3 ilink.py smoke-test [--no-send]                # 端到端冒烟自检
```

数据目录默认 `./data/`，可用环境变量 `ILINK_DATA_DIR` 覆盖。数据目录
必须落在 VM 替换后仍保留的位置（例如 home 目录下；`/tmp` 或临时盘
不行）：发送账本、审计日志、pending 队列、contacts 缓存都在里面，
丢了它们就丢了去重历史（账本丢了但审计还在时 `health` 会告警）。

生产移植：`python3 port_from_repo.py [目标目录]` 把仓库版 `ilink.py`
移植到生产式部署（只改 BRIDGE 硬编码，其余逐字节一致；流程是
备份→替换→编译→一致性检查→`health` 门禁→只留最近 10 个备份）。
它只覆盖 `ilink.py` 一个文件，不覆盖 hook 脚本——hook 脚本走
`ilink.py update-to --hook-dir <dir>`，五个脚本（`ilink-watch.sh`、
`ilink-warm-wait.sh`、`ilink-dispatch.sh`、`ilink-keeper.sh`、
`ilink-pending-watchdog.sh`）都在更新覆盖范围里，见下节。

## 已知限制（先说丑话）

- **发不出语音条（官方限制，等官方支持）**：机器人可以**收**语音
  （带微信自动转写），但**发**语音条目前不行——iLink 通道会在服务端
  静默丢弃机器人发出的语音消息（接口返回成功、客户端永不显示），
  本项目与多个独立 SDK 均已实测复现。这是腾讯通道侧的限制，
  不是实现问题；社区已在腾讯官方仓库提出需求
  （Tencent/openclaw-weixin #91、#282），至今未开放。语音条的
  SILK 编码全链路仍在代码里（`_media_item`），但
  `send-voice` / `proactive-voice` 已禁用：通道会静默丢弃语音、
  API 却返回成功，继续开放等于假成功；官方一旦支持再恢复这两个
  命令。在此之前想让机器人“出声”，可把音频当文件或视频发送。
- **send/proactive 不校验收件人** — 本地 CLI 调用者即被信任主体（须
  持有本机 shell 与 `session.json`），`send` / `proactive`（含媒体版）
  命令本身不对收件人做 owner 白名单校验；不要把这些命令暴露给非本地
  调用方，再假设存在收件人鉴权。
- **工具调用进度消息发不出去（接口有、通道不用）**：iLink 协议里
  确实定义了这东西——消息类型 11（`tool_call_start_item`）和 12
  （`tool_call_result_item`），腾讯官方插件也会在模型每次调工具时
  各发一条（开始一条、结束一条，带工具名和 completed/failed/blocked
  状态），本意是让微信里显示“正在调某某工具…”的进度。实测
  （2026-10）：按官方 `reply-progress-sender.ts` 的原样构造发送，
  信封与官方 `send.ts` 逐项一致（message_type=2、message_state=2，
  带 run_id 与不带 run_id 两种都试过），服务端两次都回 HTTP 200
  但包体为空、不给 message_id；同一套信封发普通文本则正常返回
  message_id。结论：服务端根本没给这类消息建消息，微信客户端也就
  无从渲染——不是客户端不支持，是通道侧直接没接。跟发语音条的
  区别：语音是接口回成功、客户端不显示；工具进度是更早一步，连
  消息都没生成。此项目前无解，worker 干活时仍只能用“正在输入”
  圆点表示进度。
- **出站引用发不出去（通道侧不支持，实测）**：机器人能还原你引用
  的消息（本地引用缓存），但机器人自己发消息时带引用不行。实测
  （2026-10-26）：往 sendmessage 里加 `ref_msg`，入站一侧出现过的
  两种形式都试过（`message_item.msg_id` 嵌套形式、直接放 `msg_id` 的
  平铺形式），服务端两次都返回 message_id、照常投递，但微信里只
  显示成普通消息、上方没有被引原文；三家独立 SDK 的 sendmessage
  结构里也没有引用字段。结论：发送结构里根本没有引用这个概念，
  不是格式问题。入站与出站不对称：入站完整引用只带被引消息的
  msg_id（svr_id 只是备用查找路径），出站则完全没有对应字段。本
  项目因此不实现出站引用，也不用“正文前贴原文”冒充引用。
- **登录态寿命不确定**：社区早期经验说约 24 小时，但本项目生产实测
  一次登录已稳定运行 60 天以上未过期（2026-12），可能因账号而异；
  真过期时需重新扫码（本仓库做了“过期只通知一次”，重扫还得人来）。
- **主动推送依赖缓存的 context_token，约一天过期**：`context_token`
  只跟着入站消息来，官方没写 TTL，生产实测约一天（非精确 24 小时）；
  过期后主动推送失败（`ret=-2`），去 token 兜底重试与空游标
  `getupdates` 拿新 token 均已实测无效——只能等主人在微信发一条
  消息，下一轮询刷新 token 后推送才恢复。不用重新扫码。
- **只能收到主动发给机器人的消息**：iLink 是独立的机器人身份，
  看不到你主号的消息、通讯录、朋友圈——官方协议里根本没有这些端点，
  谁说有谁就是在用逆向协议（有封号风险）。
- **出口网络要稳**：长轮询连接会被跨国链路偶发切断，客户端需退避重连
  （本仓库已处理，日志里 `POLL_ERROR` 是常客，不影响使用）。
- **更新：代码可自动升，契约（AGENTS.md）不行**：订阅更新提醒后，
  有新版时机器人会在微信里发通知并附更新摘要，回“安装更新”即可在
  后台把 ilink.py 和 hook 脚本换成新版（先全部校验、再全部替换，
  失败回滚，状态文件一律不碰）。但 AGENTS.md 目前无法实现自动升级，
  需要手动去改——凡是改了契约的版本，更新程序会把新版 AGENTS.md
  下载到部署目录的 AGENTS.md.new 备查，对照改一下定义才能生效；
  更新完的消息里也会写明这一点。只装 Release tag，不装 main 的
  最新代码，也不认任意链接。更新校验的信任锚是 GitHub 账号安全：
  hash 与代码同出一个 release，无签名（sigstore/GPG 是后续方向）。
- **微信内斜杠命令：不做**：微信不像 Telegram，输入 / 不会弹出
  命令菜单，斜杠命令发出去只是普通文字、没有发现入口；分身是
  LLM，自然语言已覆盖同类意图（“状态怎么样”“忘掉上面说的”
  直接说就行）；必须精确执行的动作（订阅/取消订阅/安装更新）
  用精确关键词匹配实现，不走斜杠。

## 事故手记：分身有天半夜发了句 --key

2026-10-27 凌晨 00:11，主人睡前跟分身说“a 醇我涂完了，我要睡觉了，
晚安”，分身想回“涂完就好，晚安，好好睡”，结果发出去的却是下面这句：

  <img src="docs/key-incident.jpg" alt="分身误发 --key 的截图：主人说晚安，分身回了 --key" width="300">

原因：worker 拼发送命令时漏了正文占位符 `-`，防重复的 `--key`
滑进正文位置，而桥当时对正文没有任何校验，就原样发出去了。
事后补的守卫：send/proactive 在真正发出去之前先验正文，空正文、
或以 `--` 开头的，一律拒绝、不发、只记一条拒绝审计。传错只会
报错，不会再把标志当消息发出来。

## 安全说明

`data/session.json` 是**登录凭证**，等同于密码：只留在本地，已写进
`.gitignore`，**永远不要提交、不要分享**。聊天记录、联系人缓存同理。

**主人白名单（代码层强制）**：`data/owner.json` 的 `owner_ids` 是唯一
能唤醒机器人的发信人名单（`owner_id` 是主号）。注意：单桥一次只能
连一个微信号，`owner_ids` 里填多个号也不会让第二号上线——第二号
扫码会把第一号顶掉；多号请各跑独立实例。名单外的消息在 poll 阶段就被丢弃：不入队、不唤醒、不写
联系人缓存、媒体不下载；发信人的 ID 只会记进
`data/unknown_senders.json` 待你人工确认添加。没配 `owner.json` 时
**默认拒绝所有人**，先按快速开始第 2 步用 `bind` 完成绑定。绑定窗口
只在部署时当场开启、限时 10 分钟——不要无人值守地开着窗口等人来。

## 致谢与参考

拟人化回复的打磨参考了以下项目的思路（只借思路，本仓库没有直接复用
它们的代码；未采纳的部分也一并注明，免得后人误以为是照搬）：

- [ElmerAlan-an/human_chat_operit](https://github.com/ElmerAlan-an/human_chat_operit) — 短句口语、自检清单、反重复的思路；未采纳其斜杠命令体系与人格扮演设定
- [oaa529/zhichi](https://github.com/oaa529/zhichi) — 拟真引擎的分条、打字节奏、情绪连续性思路；未采纳故意错别字、说漏嘴撤回等表演项
- [huihuihenqiang/WeClone-llm](https://github.com/huihuihenqiang/WeClone-llm) — 逐句回复的思路；未采纳按标点硬切并删标点的做法
- [Napus-BackendDev/GenieAi-ChatBOT](https://github.com/napus-backenddev/genieai-chatbot/blob/HEAD/CLAUDE.md) — 分隔符分气泡 + 按长度停顿的 dispatcher 思路；停顿档位尚未实现，仅作参考
- [freestylefly/openclaw-wechat](https://deepwiki.com/freestylefly/openclaw-wechat/4.5-reply-dispatcher) — Reply Dispatcher 的分段与发送时序思路
- [molang163/chinese-natural-reply](https://github.com/molang163/chinese-natural-reply) — 先给结论、说大白话、去防御性套话
- [speak-human-tw](https://www.typingmind.com/skills/raymondhou0917-speak-human-tw) — 先保事实、再去 AI 味、最后加人味
- [Treasure-hub-agent/ai-with-u](https://github.com/Treasure-hub-agent/ai-with-u) — 时间差感知：隔夜隔天自然接续
- [kroxchan/xinyi](https://github.com/kroxchan/xinyi) — 情绪状态机（情绪别跳变、负面消退慢、过渡自然）与真实性自检五维；未采纳其学人/解密聊天记录的整套路线

协议本身来自腾讯官方 iLink / openclaw-weixin 生态。微信解密、桌面自动化、
聊天记录微调克隆等路线均未采用。

## License

MIT

## How it uses Archil

Built for the Archil Holiday Hackathon: the bridge gets a durable vault on
[Archil](https://archil.com). Media downloads, logs and state backups that
used to live only on the host's local disk sync to an Archil disk
(`wechat-bridge-vault`, aws-us-east-1), so the bridge survives host loss.

`archil_vault_demo.py` is the integration: it creates/reuses the disk via
the Archil Python SDK, writes a redacted bridge manifest with
`put_object`, then verifies it from an Archil sandbox with `disk.exec`
(`ls` + `cat`). No secrets or message contents in the payload.

Run it:

```bash
pip install archil
ARCHIL_API_KEY=... python3 archil_vault_demo.py
```

Starting point disclosure: the bridge core was built in November 2026;
the Archil vault integration was built during the hackathon.
