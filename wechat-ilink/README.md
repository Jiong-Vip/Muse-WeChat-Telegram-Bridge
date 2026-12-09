# WeChat iLink 桥接原型 — ilink.py

用微信官方 iLink（ClawBot）通道收发个人微信消息，再把消息交给 Muse 处理。
只用 Python 标准库，不依赖任何第三方包。

## 这是什么、不是什么

- **是**：微信侧的收发层。扫码登录 → 长轮询 `getupdates` → 合并连发 →
  写入 `data/pending.jsonl`；再把 `data/outbox.jsonl` 里的回复发回微信。
- **不是**：Muse 原生支持微信。Muse 目前官方只支持 Muse App / 网页 /
  WhatsApp，没有微信入口。这个原型是在你自己的机器（这里就是我的 VM）
  上跑一个桥，再由 Muse 的 hook 唤醒 worker 读队列、写回复。
- **Bot 身份**：登录后得到的是一个单独的 `@im.bot` 身份，不是你的个人微信号。
  好友要加这个 Bot 才能跟它说话；普通微信群基本收不到、也加不进去。

```
微信 ──> iLink 服务器 ──getupdates 长轮询──> ilink.py poll
                                                  │ 新消息落盘
                                                  ▼
                                          pending 队列 ──> Muse（hook 唤醒 worker 生成回复）
                                                  │ 回复写入 outbox
                                                  ▼
                                          ilink.py send ──> 微信
主动推送：任意程序 ──> ilink.py proactive（缓存 context_token）──> 微信
```

协议依据：2026 年 3 月腾讯通过 ClawBot 插件开放个人账号 Bot API，
底层协议 iLink，域名 `ilinkai.weixin.qq.com`；开源实现
`@tencent-weixin/openclaw-weixin@1.0.2`、Python 版 `wechat-clawbot`。
接口细节以官方最新发布为准，协议可能随版本变化。

## 快速开始

```bash
cd ~/workspace/wechat-ilink
python3 ilink.py status    # 先看状态：此时应提示 NO — run setup first
python3 ilink.py setup     # 打印二维码链接，用手机微信扫码、点确认
```

扫码成功后会把凭证存到 `data/credentials.json`（权限 0600），包含
`bot_token`、`base_url`（注意：登录返回的 `baseurl` 可能和默认域名不同，
以后都用这个）、`ilink_bot_id`。**不要把这个文件发给任何人、不要提交到 git。**

先用回声模式验证收发，不需要 Muse：

```bash
python3 ilink.py poll --echo
# 在微信里给 Bot 发消息，应收到 “收到：<你的原文>”
# Ctrl+C 停止
```

收发通了，再跑正常模式，让 Muse 接管回复：

```bash
python3 ilink.py poll
```

轮询由常驻进程 `poll --daemon` 完成，hook 只做看门狗（保活、告警、唤醒）；
hook 由系统托管，部署重启后自动恢复并拉起常驻进程。

## Muse 是怎么接进来的（设计 A，已接通）

1. `poll` 把合并后的消息追加到 `data/pending.jsonl`，一行一条：
   ```json
   {"id": "a1b2...", "ts": "2026-12-08T03:10:00Z", "from_user_id": "xxx@im.wechat",
    "text": "你好\n帮我查一下明天天气", "merged_count": 2,
    "context_token": "…", "notes": []}
   ```
2. 常驻轮询进程 `poll --daemon` 一直挂着 `getupdates` 长轮询，消息落盘就立刻
   点亮“正在输入”（有待处理或正在处理的消息时每 4 秒补一次）；Hook
   `wechat-pending`（`~/hooks/scripts/wechat-pending.sh`）每 5 秒检查常驻进程的
   心跳，死了就重拉，有新消息落盘就唤醒 worker；token 过期、轮询失败时按告警
   状态机报给主人。pending 超过 60 秒没人认领会强制重唤。Worker 先用 `mv` 把 pending 原子认领
   成 `data/processing.jsonl`（两个 worker 抢的时候只有一个能拿到，
   防重复回复），生成回复写到 `data/outbox.jsonl`，处理完的行移到
   `data/processed.jsonl`，对话记到 `data/chat_history.jsonl`。要图片时
   生成图存到 `outgoing/`，outbox 行带 `image_path`。回复行必须带
   `"key": "<pending 消息的 id>"`，作为 `client_id` 幂等键，重试不会
   双发（多块长回复按块加 `-1`、`-2` 后缀）。写 outbox 之前 worker
   会复查 pending，把刚到的消息合并进同一条回复；回完后守候（3600 秒没人说话
   或满 14400 秒退出，守候时用 `wait-pending.sh` 阻塞等消息），
   新消息来了直接处理，不用重新冷启动。
3. `poll --daemon` 每轮顺带 `drain-outbox`（会话过期 exit 2 时触发 token 过期告警），
   worker 写完 outbox 后自己跑一次 `drain-outbox`，把 outbox 发出去，成功后记到
   `data/sent.jsonl`，失败最多重试 3 次（`drain_outbox` 用文件锁，
   poll 和 drain 循环不会抢同一行）。白名单在 `config.json` 的
   `allow_from` 里，由 `setup` 在每次扫码登录时自动写成当前登录的微信号，旧的会被删掉，不用手改。消息落盘时常驻进程会立即点亮
   “正在输入”（`ilink.py typing --to … start`，需要 `getconfig` 的
   `typing_ticket`；`getconfig`/`sendtyping` 都要在请求里带
   `ilink_user_id`，否则服务端报 `ret=-2`）。

主动推送（比如定时提醒）不用等对方先说话，但有个前提：

```bash
python3 ilink.py proactive --to xxx@im.wechat --text "提醒：明天 9 点开会"
# 或任意程序往 outbox.jsonl 追加一行，poll 会在下一轮发出
```

前提是 `data/context_tokens.json` 里缓存过这个人的 `context_token`，
也就是对方之前发过消息。没有缓存时推不出去——这是 iLink 的设计，
不是 bug。

## 图片发送（已跑通 2026-12-08）

```bash
python3 ilink.py send-image --to xxx@im.wechat --image test-cat.jpg --caption "测试图片"
# 或写进 outbox.jsonl，让 poll 下一轮发：
{"to_user_id": "xxx@im.wechat", "image_path": "test-cat.jpg", "text": "caption，可空"}
```

流程：`getuploadurl`（`media_type=1`，`no_need_thumb=true`）→
AES-128-ECB 加密 → POST 到 CDN（优先用返回的 `upload_full_url`，
没有就用 `https://novac2c.cdn.weixin.qq.com/c2c/upload?encrypted_query_param=…&filekey=…`）
→ 取响应头 `x-encrypted-param` → `sendmessage` 发 `image_item`
（`media.aes_key` = base64(32 位 hex 密钥)，`mid_size` = 加密后大小）。
实测：`getuploadurl` 和 CDN 上传都偶发 `Remote end closed connection`，
代码里各重试 3 次；2026-12-08 第一次实测第二次 CDN 上传成功，
`sendmessage` 返回成功。

需要 `pip install cryptography`（已写进 requirements.txt）。
视频还没做，图片先跑通。

复制 `config.example.json` 为 `config.json`：

```json
{
  "allow_from": ["你的微信号对应的 id@im.wechat"],
  "merge_window_seconds": 3
}
```

- `allow_from`：白名单。`setup` 扫码登录成功后自动写成当前登录的微信号，并删掉旧的，换绑后不用手改。空着等于不允许任何人（fail-closed，2026-12-09 审计改的；以前是空着等于任何人都能进队列）。
- `merge_window_seconds`：同一人连续发消息，多久内合并成一条 pending
  记录，默认 3 秒（原先 8 秒，配合即时回复改小了）。

## 参考过的开源项目（只借思路，没有照搬代码）

- `gfydfhcf/wechat-ilink-muse-bridge`：同一个 iLink + Muse hook 架构。
  采纳了：mv 原子认领 pending（防重复回复）、发送前复查合并连发、
  回复带幂等 key、消息落盘即亮 typing、回完守候（warm wait）、
  hook 单实例锁 + 心跳、10 分钟卡住回收。没采纳：它那套
  daemon/hook 双驱动 + commit 两段式游标（我们的游标在处理完才推进，
  已够用）、订阅更新/版本自升、告警状态机（以后需要再加）。
- `yincongcyincong/MuseBot`（Go）：多渠道机器人框架，Telegram /
  Discord / Slack / 微信等渠道注册表 + LLM API。采纳了思路：
  渠道只是适配器，核心是“收消息 → 队列 → 助手 → 发回”同一套管线，
  所以 Telegram 可以按同一模式接（Bot API `getUpdates` 长轮询 +
  `sendMessage`/`sendPhoto`，比 iLink 简单，不用 AES 和 context_token）。
  没用它的代码：它接的是 DeepSeek/OpenAI 等 LLM API，不是这个 Muse
  本体，整套换过来就不是同一个人了。

## 命令一览

| 命令 | 作用 |
|---|---|
| `setup` | 扫码登录，保存凭证 |
| `poll [--echo] [--once] [--daemon] [--merge-window N]` | 长轮询主循环（--daemon 为常驻模式） |
| `drain-outbox` | 把 outbox 发一次就退出（常驻轮询每轮顺带跑，worker 写完也跑一次） |
| `typing --to … start\|stop` | 亮/灭“正在输入”（尽力而为，失败不报错） |
| `send --to … --text … [--context-token …]` | 发一条消息 |
| `proactive --to … --text …` | 用缓存的 context_token 主动推一条 |
| `status` | 看登录 / 队列 / 缓存状态（token 会打码） |

长回复会自动按 1000 字分块，在段落、句尾处断开，多块之间间隔 300ms。
图片 / 文件 / 视频目前只记一个占位符（`[图片]` 等），不下载——
要下载得走 CDN + AES-128-ECB 解密，是第二阶段的工作。

## 关键细节（踩坑点都写在代码注释里了）

- **必须过滤 `message_type != 1`**：Bot 自己发出的消息也会出现在
  `getupdates` 里，不过滤会自己回自己，死循环。
- **`context_token` 必须原样带回**：缺了它消息可能发出去却不在对方
  对话窗口里显示。每次收到新消息就更新缓存，重启后等第一条新消息
  会自动重新拿到。
- **`get_updates_buf` 要落盘**：`data/sync_buf.txt` 存着游标，重启后
  续传，不重复处理。丢了游标会重复收到历史消息（有去重，但别依赖它）。
- **`errcode -14` = 会话过期**：`poll` 会直接退出并提示重新 `setup`，
  不会死循环重试。
- **扫码状态拼写**：服务端返回的是 `scaned`（少一个 n），代码里两种
  拼写都认。
- **`X-WECHAT-UIN`**：每次请求随机生成一个 uint32 → 十进制字符串 →
  base64，按上游源码实现。

## 故障排查

- `no credentials yet` → 先跑 `setup`。
- `send failed / no context_token` → 对方还没发过消息，或重启后缓存丢了，
  等对方发一条再试。
- `session expired (errcode -14)` → 重新 `setup` 扫码。
- `poll` 没收到消息 → 先确认微信里发消息的对象是 Bot（`@im.bot`），
  不是你的个人号；再看 `status` 里 pending 是不是 0、日志有没有
  `skip: ... not in allow_from`（白名单填错了）。
- 二维码过期 → `setup` 最多自动刷新 3 次，超过就重新跑。

## 文件清单

```
ilink.py               主程序（标准库 only）
README.md              本文件
config.example.json    配置示例
requirements.txt       空：无第三方依赖
.gitignore             忽略 data/credentials.json 等敏感文件
data/                  运行时数据（credentials / 游标 / 队列 / 缓存）
```

## 延迟（实测）

- 像微信原生那样 1-2 秒回做不到：每次回复都要等模型生成，至少 10 秒左右。
- 管线现在是：常驻 `poll --daemon` 长轮询（有待处理消息时改 2 秒短轮询，
  合并缓冲最多等 ~5 秒）→ 消息 1 秒内进 pending 并立刻点亮“正在输入”
  （有待处理或正在处理的消息时每 4 秒补一次）→ hook 每 5 秒唤醒 worker →
  drain 每轮发回。体感上 2-3 秒内就有反应。
- 值班 worker：回完守候，用 `wait-pending.sh` 阻塞等消息，3600 秒没人说话
  或满 14400 秒退出；hook 自带的告警状态机做兜底。实测 ping（旧架构）：
  冷启动约 67 秒（Telegram /start），提速后稳定约 30-35 秒；新架构待实测后补。

## 架构变更（2026-12-08）：hook 自己轮询，不再用常驻进程

参考 gfydfhcf/wechat-ilink-muse-bridge 的做法（只借思路）：`run_poll.sh`
已退役（改名 run_poll.sh.retired），轮询改由 hook `wechat-pending` 每轮
自己跑 `ilink.py poll --once`（12 秒长轮询）完成，顺带 drain outbox。
好处是 hook 由系统托管、机器重启后自动恢复，不用再手动拉起常驻进程；
代价是两轮之间最多约 12-17 秒没有轮询在跑。hook 脚本同时带了精简版
告警状态机：token 过期立即报、每小时复报一次；轮询连续失败满 10 分钟
才报、每小时复报；恢复后报一次平安。worker 写完 outbox 后自己跑一次
drain-outbox，不用等下一轮。

## 架构变更（2026-12-09）：常驻轮询 + hook 看门狗

首次响应慢（冷启动 30-60 秒 + typing 只闪一次 + 唤醒失败会卡住）→ 改回常驻
轮询：`ilink.py poll --daemon` 一直挂着 getupdates 长轮询，消息 1 秒内进
pending 并立刻点亮 typing（有待处理或正在处理的消息时每 4 秒补一次）；
有待处理消息时轮询改 2 秒短超时，合并缓冲最多等 ~5 秒。hook `wechat-pending`
退为看门狗，每 5 秒检查常驻进程心跳（pid + 60 秒内心跳），死了重拉（10 分钟内
最多 5 次），token 过期不重拉（凭证更新后或每小时重探一次才重拉）。pending
超过 60 秒没人认领强制重唤；stale processing 回收时同时清掉唤醒去重 hash。
常驻进程单实例（文件锁）。worker 守候放宽到 3600 秒闲置 / 14400 秒上限，
用 `wait-pending.sh` 阻塞等消息。hook 由系统托管，机器重启后自动恢复并拉起
常驻进程。部署时曾踩坑：看门狗启动常驻进程时没关掉 hook 锁的 fd，常驻进程
继承了排他锁，导致之后每轮 hook 都抢不到锁直接退出——修法是在启动命令后加
`9>&-`。

## 代码审计修复（2026-12-09）

2026-12-09 下午做了一次只读代码审计，发现 3 个严重 + 5 个重要 + 8 个轻微
问题，全部已修（备份在 `~/workspace/.backup-20261209-auditfix/`）：

- 看门狗死锁：stale processing 恢复以前只在 pending 为空时才做，而
  handle_pending 看到 processing 存在就直接返回——worker 死后又有新消息进来
  就永久卡死。现在恢复改成追加（`cat >>`，不用 `mv`）且不限 pending 是否为空，
  还加了“没有 warm worker 在岗”才回收的保护。
- drain 竞态：drain 以前用旧快照全量重写 outbox，worker 同一刻追加的回复会被
  覆盖掉。现在 worker 只能用 `ilink.py append-outbox`（持 outbox 锁追加）写
  outbox；drain 重写前会重读文件，只删自己实际发出或丢弃的行。
- 游标窗口：消息在 3 秒合并窗口内还只在内存里，游标已经保存了，进程这时死掉
  就永久丢消息。现在合并缓冲落盘（`data/merge_buffer.json`，0600），重启后
  恢复；pending 记录带 `dedup_keys`，重启后重取的消息能被去重；游标每推进一
  次就清空内存去重集，同一会话里重复发相同文字不会再被误杀。
- 白名单 fail-closed：`allow_from` 为空现在拒绝所有人（以前是允许所有人）。
- 看门狗假重启：心跳过期但 poller 锁还在，说明进程活着只是慢（长 drain 或
  typing 刷新拖住了循环），不再重启、不烧 burst 配额；启动后 2 秒验证进程是
  否真的起来了；typing 的 getconfig/sendtyping 超时从 10 秒改成 5 秒，心跳
  在 drain 之前先写一次。
- 静默丢弃：没 context_token 的行重试 3 次后现在会记一条 dropped 到 sent.jsonl
  再消失；游标文件改成原子写；日志不再拼服务端完整响应。
- 日志和历史文件现在会轮转：poller.log 超 2MB 留最后 2000 行，sent /
  processed / chat_history 超 2000 行留最后 1000 行（常驻进程每小时检查一次）。
- worker 提示词：stale processing 判断改成 ctime（不要用 mtime），恢复用追加
  不用 mv；写 outbox 必须用 `append-outbox` 命令。
