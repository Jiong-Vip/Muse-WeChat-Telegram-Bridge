<p align="center"><strong>简体中文</strong> | <a href="README.en.md">English</a></p>

# 个人 Muse 的微信 / Telegram 桥接

把个人的 Muse 接进微信和 Telegram，个人自用。两个渠道都只回主人一个人。

- **微信**：走腾讯官方 iLink / ClawBot 通道（个人微信号扫码登录成 bot 身份），见 `wechat-ilink/`。
- **Telegram**：走官方 Bot API（@BotFather 建 bot），见 `telegram-bridge/`。

> 注意：微信和 Telegram 不是 Muse 官方支持的渠道，这是个人桥接方案。
> 仅供自己用，别给别人用、别商用、别群发。

## 目录结构

```
wechat-ilink/      微信 iLink 桥接（ilink.py：扫码登录 / 收发 / 图片 / typing）
telegram-bridge/   Telegram 桥接（telegram.py + telegram_api.py：收发 / 图片 / 视频）
hooks/             部署时用的看门狗脚本 + hook 定义（Muse 环境的 hook，每 5 秒检查一次常驻进程）
INSTALL.md         给另一个 Muse 的安装 / 更新说明
```

## 工作原理

```
收到消息 → 常驻 poll --daemon（长轮询不断线）→ data/pending.jsonl（3 秒合并窗口）
           → 立刻亮“正在输入”（有待处理或正在处理的消息时每 4 秒补一次）
           → worker 生成回复 → data/outbox.jsonl → drain-outbox 发出
           → 回完守候（3600 秒闲置 / 14400 秒上限），新消息来了直接处理
```

- 两个渠道共用同一套队列模式：`pending → processing → outbox → processed`，
  用 `mv` 原子认领、outbox 行带幂等 key、发之前再检查一次有没有新消息进来。
- 只有白名单里的主人才会收到回复：微信看 `allow_from`，Telegram 看
  `owner_chat_id`；陌生人发来的消息会被跳过并记下来。
- 回复生成本身由你自己的 Muse agent（worker）完成，本仓库提供的是通道
  适配层：收消息、排队、发消息。

## 微信快速开始

```bash
cd wechat-ilink
pip install -r requirements.txt   # 图片发送需要 cryptography
cp config.example.json config.json  # 填入自己的微信号
python3 ilink.py setup            # 打印二维码，微信扫码登录
python3 ilink.py poll             # 开始收消息（或用 hooks/ 的看门狗脚本 + 常驻进程）
```

setup 成功后会自动把白名单设为当前扫码登录的账号，旧的删掉，不用手改。
换绑微信号就是重新跑一遍 `setup` 扫码；换绑后要清掉旧的
`data/sync_buf.txt` 和 `data/context_tokens.json`，再给新 bot 发一句消息
重建会话。详见 `wechat-ilink/README.md`。

## Telegram 快速开始

```bash
cd telegram-bridge
export TELEGRAM_BOT_TOKEN="从 @BotFather 拿到的 token"
cp config.example.json config.json  # owner_chat_id 填自己的 Telegram 数字 ID
python3 telegram.py poll           # 开始收消息（或用 hooks/ 的看门狗脚本 + 常驻进程）
```

第一次给 bot 发消息的人会自动成为 owner，之后只回这一个人。
自己的数字 ID 可以问 @userinfobot 拿到。

## hooks/ 说明

`wechat-pending.sh` / `telegram-pending.sh` 是部署在 Muse 环境里的看门狗脚本：
每 5 秒检查常驻轮询进程（`poll --daemon`）的心跳，死了就重拉；有新消息落盘
就唤醒 worker 读队列、写回复。带单实例锁、心跳、token 过期和轮询失败告警，
pending 超过 60 秒没人认领会强制重唤。`wechat-pending.json` /
`telegram-pending.json` 是对应的 hook 定义（含 worker 提示词），供另一个 Muse
注册 hook 时直接用（见 INSTALL.md）。路径是按这台机器写的（`~/workspace/...`），
搬到别的环境要先改里面的绝对路径。只想手动跑的话，直接跑 `poll` 命令就行，不用 hook。

## 安全必读

- **绝不要提交这些东西**：`data/`（登录凭证、会话 token、聊天记录都在里面）、
  `config.json`（含个人 ID）、`TELEGRAM_BOT_TOKEN`。两个子目录的
  `.gitignore` 都已包含它们，提交前请用 `git status` 再确认一遍。
- token 只放环境变量，微信只走扫码登录，不要把任何凭证写进代码或配置文件。
- 这个包是打包时从正在运行的部署里导出的干净快照，不含任何真实凭证、
  聊天记录和个人 ID（白名单由配置文件提供，脚本里不再硬编码）。

## 和原部署的区别

打包时只改了一处，让仓库不依赖 Muse 也能跑：`telegram-bridge/telegram.py`
里的 `TG_API` 原来指向 Muse 凭证库里的 helper，这里改成同目录的
`telegram_api.py`（standalone 版，读 `TELEGRAM_BOT_TOKEN` 环境变量）。
另外还附带了 `hooks/*.json`（hook 定义，里面的主人名字已换成通用称呼
“主人”，用之前改成你自己的名字）和 `INSTALL.md`（给另一个 Muse 的
安装 / 更新说明），以及两个桥接各一个 `wait-pending.sh`（worker 守候时
阻塞等消息用）。其余代码和正在跑的版本一致。

## 联系方式

问题与反馈可通过 Telegram 双向机器人联系：[@Drzo_Talk_Bot](https://t.me/Drzo_Talk_Bot)
（消息会转发给我本人；请勿发送密码、Token 等敏感信息。回复不保证时效。）

## 免责声明

本项目与 Meta、腾讯、Telegram 无任何关联，微信与 Telegram 也不是 Muse 官方支持的渠道。自动化个人微信号存在账号风险，使用风险自负；作者不对账号限制或数据损失负责。

## 许可

[MITNC-1.1](LICENSE)（MIT + No Capture License，source-available，非 OSI 开源许可）。
