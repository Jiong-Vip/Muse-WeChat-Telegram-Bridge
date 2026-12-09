# Telegram 桥接 — telegram.py

用 Telegram Bot API 把这个 Muse 接进 Telegram，和微信 iLink 桥接同一套
管线：长轮询收消息 → `data/pending.jsonl` → Muse worker 生成回复 →
`data/outbox.jsonl` → 发回 Telegram。

Bot token 不在这个项目里：存在 Secure Vault 的 `custom.telegram`
连接里，`telegram_api.py` 每次调用时通过 surrogate 换到 URL 路径里。

## 机器人

- 用户名：`@YourBotUsername`（在 @BotFather 创建机器人时得到）
- 在 Telegram 里搜这个用户名，点 Start / 发一条消息，就能开始聊。

## 快速开始

```bash
cd ~/workspace/telegram-bridge
python3 telegram.py status    # 看 owner 有没有绑定、队列状态
# 轮询由常驻进程 poll --daemon 完成，hook 只做看门狗；run_tg.sh 已退役
```

## 主人绑定

- `config.json` 里的 `owner_chat_id` 一开始是 null。
- 第一个给机器人发消息的人自动成为 owner，写进 `config.json`。
- 之后非 owner 发来的消息会被跳过，只记到
  `data/unknown_senders.json`（等主人在主聊天里确认要不要放行）。

## Muse 是怎么接进来的

和微信桥一样的协议，只是换了渠道和文件位置：

1. `poll` 用 `getUpdates` 长轮询（10 秒），`offset` 存在
   `data/offset.txt`，同一人 3 秒内的连发合并成一条 pending。
2. 常驻轮询进程 `poll --daemon` 一直挂着 `getUpdates` 长轮询，消息落盘就立刻
   点亮“正在输入”（有待处理或正在处理的消息时每 4 秒补一次）；Hook
   `telegram-pending` 每 5 秒检查常驻进程的心跳，死了就重拉，有新消息落盘
   就唤醒 worker；token 失效、轮询失败时按告警状态机报给主人。pending
   超过 60 秒没人认领会强制重唤。Worker 先用 `mv` 把 pending 原子认领成 `data/processing.jsonl`，
   生成回复写到 `data/outbox.jsonl`，处理完移到 `data/processed.jsonl`，
   对话记到 `data/chat_history.jsonl`。回复行必须带
   `"key": "<pending 消息的 id>"`。
3. `poll --daemon` 每轮顺带 `drain-outbox` + worker 写完就跑 `drain-outbox`，
   文字走 `sendMessage`（超 4000 字自动分块），图片走 `sendPhoto`，
   视频走 `sendVideo`。成功记到 `data/sent.jsonl`，失败最多重试 3 次。

图片 / 视频：worker 生成后存到 `outgoing/`，outbox 行带
`image_path` 或 `video_path`（绝对路径）。视频约 10 秒、一次 1 段，
`sendVideo` 尚未实测。

## 命令一览

| 命令 | 作用 |
|---|---|
| `poll [--once] [--daemon] [--merge-window N]` | 长轮询主循环（--daemon 为常驻模式） |
| `drain-outbox` | 把 outbox 发一次就退出 |
| `send --chat-id … --text …` | 发一条消息 |
| `send-photo --chat-id … --photo … [--caption …]` | 发一张图片 |
| `typing --chat-id …` | 亮“正在输入” |
| `status` | 看 owner / offset / 队列状态 |

## 文件清单

```
telegram.py            主程序（标准库 only，调 telegram_api.py）
run_tg.sh.retired        已退役（轮询改由常驻进程 poll --daemon）
config.json            owner_chat_id / merge_window_seconds
README.md              本文件
data/                  运行时数据（offset / 队列 / 缓存）
outgoing/              worker 生成的图片、视频
```

## 故障排查

- `owner 还没绑定` → 在 Telegram 里给机器人发一条消息，等 poll 认领。
- 收不到消息 → 确认发消息的对象是你创建的机器人，
  不是别的号；再看 `status` 里 pending 是不是 0。
- `401 Unauthorized` → token 错了或被吊销，重新在 @BotFather 拿
  token，走安全链接重新接一次。
- `404 Not Found` → 凭证没送到 Telegram，检查
  `telegram_api.py` 是不是还在用裸 surrogate 拼 URL（不要换成
  `url_with_surrogate_path_segment`，它会把 surrogate 编码坏）。

## 延迟（实测）

- 像 Telegram 原生那样 1-2 秒回做不到：每次回复都要等模型生成，至少 10 秒左右。
- 管线现在是：常驻 poll --daemon 长轮询（有待处理消息时改 2 秒短轮询，
  合并缓冲最多等 ~5 秒）→ 消息 1 秒内进 pending 并立刻点亮“正在输入”
  （有待处理消息时每 4 秒补一次）→ hook 每 5 秒唤醒 worker → drain 每轮发回。
  体感上 2-3 秒内就有反应。
- 值班 worker：回完守候，用 wait-pending.sh 阻塞等消息，3600 秒没人说话
  或满 14400 秒退出；hook 自带的告警状态机做兜底。实测 ping（旧架构）：
  提速后稳定约 30-35 秒（ping3 34 秒，ping4 32 秒）；新架构待实测后补。

## 架构变更（2026-12-08）：hook 自己轮询，不再用常驻进程

参考 gfydfhcf/wechat-ilink-muse-bridge 的做法（只借思路）：`run_tg.sh`
已退役（改名 run_tg.sh.retired），轮询改由 hook `telegram-pending` 每轮
自己跑 `telegram.py poll --once`（10 秒长轮询）完成，顺带 drain outbox。
实测确认 hook 脚本里也能调通 Telegram API（凭证经 authd 换取）。
好处是 hook 由系统托管、机器重启后自动恢复，不用再手动拉起常驻进程。
注意：同一时间只能有一个 getUpdates 在跑，否则 Telegram 会报 409
Conflict——不要再手动起第二个 poll 进程。hook 脚本同时带了精简版
告警状态机：token 失效（401）立即报、每小时复报一次；轮询连续失败满
10 分钟才报、每小时复报；恢复后报一次平安。worker 写完 outbox 后自己
跑一次 drain-outbox，不用等下一轮。

## 架构变更（2026-12-09）：常驻轮询 + hook 看门狗

首次响应慢（冷启动 30-60 秒 + typing 只闪一次 + 唤醒失败会卡住）→ 改回常驻
轮询：`telegram.py poll --daemon` 一直挂着 getUpdates 长轮询，消息 1 秒内进
pending 并立刻点亮 typing（有待处理消息时每 4 秒补一次）；有待处理消息时
轮询改 2 秒短超时，合并缓冲最多等 ~5 秒。hook `telegram-pending` 退为看门狗，
每 5 秒检查常驻进程心跳（pid + 60 秒内心跳），死了重拉（10 分钟内最多 5 次），
token 过期不重拉（每小时重探一次）。pending 超过 60 秒没人认领强制重唤；
stale processing 回收时同时清掉唤醒去重 hash。常驻进程单实例（文件锁），
不会 409。worker 守候放宽到 3600 秒闲置 / 14400 秒上限，用 wait-pending.sh
阻塞等消息。hook 由系统托管，机器重启后自动恢复并拉起常驻进程。部署时曾踩坑：
看门狗启动常驻进程时没关掉 hook 锁的 fd，常驻进程继承了排他锁，导致之后每轮
hook 都抢不到锁直接退出——修法是在启动命令后加 `9>&-`。
