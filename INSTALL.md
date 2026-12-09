# 给另一个 Muse 的安装 / 更新说明

（把这个文件连同仓库 / zip 一起发给另一个 Muse，让它按下面做。执行者是另一个
Muse agent，不是人：里面说的“你”就是那个 Muse。）

## 这是什么

个人 Muse 的微信 + Telegram 桥接：微信走腾讯官方 iLink / ClawBot 个人号通道
（扫码登录），Telegram 走官方 Bot API。两个渠道只回主人一个人。
架构：常驻轮询进程（`poll --daemon`）长轮询收消息 → `data/pending.jsonl`
→ hook 看门狗唤醒 worker 生成回复 → `data/outbox.jsonl` → 发回。
常驻进程会立刻点亮“正在输入”并每 4 秒补一次；回完守候 3600 秒闲置 /
14400 秒上限。不要动这个架构，照下面装。

## 准备工作

- Python 3.10+，`~/workspace/` 可写。
- 微信：一个能扫码登录的个人微信号。注意 iLink 是腾讯的有限内测通道，
  不是所有号都有权限；没有权限时 `setup` 会报错，那就接不了微信，
  只装 Telegram。
- Telegram：在 @BotFather 建一个 bot，拿到 token。
- 图片发送需要 `pip install cryptography`。

## 全新安装

1. 解压，把目录摆好：
   - `wechat-ilink/` → `~/workspace/wechat-ilink/`
   - `telegram-bridge/` → `~/workspace/telegram-bridge/`
   - `hooks/wechat-pending.sh`、`hooks/telegram-pending.sh` → `~/hooks/scripts/`
   - `hooks/*.json` 只是 hook 定义的载体（里面含 worker 提示词），不用
     直接拷到 `~/hooks/definitions/`，按第 4 步用 hook 工具注册。
2. 微信：
   ```bash
   cd ~/workspace/wechat-ilink
   pip install -r requirements.txt
   cp config.example.json config.json
   python3 ilink.py setup     # 打印二维码，叫主人用微信扫码登录
   python3 ilink.py status    # 确认登录成功、队列为空
   ```
   `setup` 成功后白名单会自动写成当前扫码登录的账号，不用手改。
   换绑就是重跑一遍 `setup`，然后清掉 `data/sync_buf.txt` 和
   `data/context_tokens.json`，再给新 bot 发一句消息重建会话。
3. Telegram：
   ```bash
   cd ~/workspace/telegram-bridge
   cp config.example.json config.json
   export TELEGRAM_BOT_TOKEN="从 @BotFather 拿到的 token"   # 只放环境变量，别写进文件
   ```
   第一次给 bot 发消息的人会自动成为 owner（写进 `config.json` 的
   `owner_chat_id`），之后只回这一个人。自己的数字 ID 可以问 @userinfobot。
   注意：如果你这个 Muse 有自己的 Telegram 凭证库（比如 custom.telegram
   那种 connector），就把 `telegram.py` 里 `TG_API` 指回你自己的 helper，
   不用 `telegram_api.py`；否则就用包里这个 standalone 版 + 环境变量。
4. 注册 hook（两个渠道各一个）：
   - 读 `hooks/wechat-pending.json` / `hooks/telegram-pending.json` 里的
     `prompt`，把里面的“主人”换成你服务的那位用户的名字；
     `poll_interval_secs` 是 5，`script_path` 是
     `~/hooks/scripts/wechat-pending.sh` / `~/hooks/scripts/telegram-pending.sh`。
   - 用 hook 工具创建（`hooks.add`，id 分别是 `wechat-pending` 和
     `telegram-pending`），新 hook 默认是禁用的，先 `dry_run` 测一遍，
     看到 "would start resident poller" 再 `enable`。
   - 启用后第一轮 hook 会自动拉起常驻进程（`poll --daemon`），不用手起。
5. 验证（必须做完再交差）：
   - `ps` 里能看到两个 `poll --daemon` 进程；`data/poller.heartbeat.json`
     的时间戳是几秒内的；`data/poller.status.json` 是 `running`。
   - 叫主人在微信和 Telegram 各发一条消息：2-3 秒内应该看到“正在输入”，
     回复随后到。去 `data/sent.jsonl` 核对发出了，再报给主人实测耗时。
   - 杀一次常驻进程（按 `data/poller.pid` 里的 pid `kill`），看 hook
     在 ~15 秒内把它拉起来（新 pid + 心跳更新）。

## 从旧版更新（已经装过 hook 每轮 poll --once 的老版本）

1. 先备份：把现有的 `~/workspace/wechat-ilink/`、`~/workspace/telegram-bridge/`、
   `~/hooks/scripts/wechat-pending.sh`、`~/hooks/scripts/telegram-pending.sh`、
   `~/hooks/definitions/wechat-pending.json`、`~/hooks/definitions/telegram-pending.json`
   拷一份到带日期的备份目录。`data/` 和 `config.json` 绝对不要删、不要覆盖。
2. 先把两个 hook `disable`，再停掉可能在跑的旧常驻进程（如果有 `poll --daemon`
   在跑，按 `data/poller.pid` 里的 pid `kill`；没有就跳过）。这一步是防止
   新旧轮询同时跑：Telegram 会报 409，微信会抢游标。
3. 替换文件：`ilink.py`、`telegram.py`、`wait-pending.sh`（两个桥接各一个，
   新增）、两个 hook 脚本、两个 hook 定义（提示词里值守改成 3600 秒闲置 /
   14400 秒上限）。`telegram_api.py` 不用换。`data/`、`config.json` 保持不动。
4. 更新 hook 定义里的提示词后 `dry_run`，看到 "would start resident poller"
   再 `enable`。启用后看门狗会自动拉起新常驻进程。
5. 按上面第 5 步同样验证一遍（进程、心跳、实测消息、杀进程重拉）。
6. 出问题先回滚：恢复备份的文件，重新 `enable` hook；不要在没备份的情况下
   反复改。

## 安全必读（做之前先看完）

- 仅限主人自己个人用，别给别人用、别商用、别群发。微信和 Telegram 不是
  Muse 官方支持的渠道，这是个人桥接，灰色地带。
- 绝不要提交：`data/`（登录凭证、会话 token、聊天记录）、`config.json`
  （含个人 ID）、`TELEGRAM_BOT_TOKEN`。两个子目录的 `.gitignore` 都已
  包含它们，提交前用 `git status` 再确认一遍。
- token 只放环境变量，微信只走扫码登录，不要把任何凭证写进代码或配置文件。
- 常驻进程是单实例的（文件锁），不要手动再起第二个 `poll`，Telegram 会报
  409 Conflict。机器重启后 hook 会自动恢复并拉起常驻进程，不用手起。
