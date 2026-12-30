<p align="center"><a href="README.md">简体中文</a> | <strong>English</strong></p>

# Personal Muse WeChat / Telegram Bridge

Connects a personal Muse to WeChat and Telegram, for personal use.
Both channels reply only to the owner.

- **WeChat**: via Tencent's official iLink / ClawBot channel (a personal
  WeChat account signs in by QR code as a bot identity), see `wechat-ilink/`.
- **Telegram**: via the official Bot API (bot created with @BotFather),
  see `telegram-bridge/`.

> Note: WeChat and Telegram are not officially supported Muse channels;
> this is a personal bridge. For your own use only — do not offer it to
> others, use it commercially, or send bulk messages.

## Layout

```
wechat-ilink/      WeChat iLink bridge (ilink.py: QR login / send & receive / images / typing)
telegram-bridge/   Telegram bridge (telegram.py + telegram_api.py: send & receive / images / video)
hooks/             watchdog scripts + hook definitions for deployment (checks resident processes every 5s)
INSTALL.md         install / update guide for another Muse
```

## How it works

```
message arrives → resident poll --daemon (long polling, never drops)
                → data/pending.jsonl (3s merge window)
                → typing indicator on immediately (refreshed every 4s while busy)
                → worker generates reply → data/outbox.jsonl → drain-outbox sends it
                → worker stands by (3600s idle / 14400s cap) for the next message
```

- Both channels share one queue pattern:
  `pending → processing → outbox → processed`, with atomic `mv` claiming,
  idempotency keys on outbox lines, and a re-check for newer messages
  before sending.
- Only the allowlisted owner gets replies: WeChat checks `allow_from`,
  Telegram checks `owner_chat_id`; strangers are skipped and logged.
- Reply generation is done by your own Muse agent (the worker); this repo
  provides the channel adapter: receive, queue, send.

## WeChat quick start

```bash
cd wechat-ilink
pip install -r requirements.txt   # cryptography, needed for image sending
cp config.example.json config.json  # fill in your own WeChat ID
python3 ilink.py setup            # prints a QR code; scan with WeChat
python3 ilink.py poll             # start receiving (or use hooks/ watchdog + resident process)
```

After setup, the allowlist is automatically set to the account that scanned
the code. To rebind a different WeChat account, run `setup` again, clear the
old `data/sync_buf.txt` and `data/context_tokens.json`, then send the new
bot a message to rebuild the session. See `wechat-ilink/README.md`.

## Telegram quick start

```bash
cd telegram-bridge
export TELEGRAM_BOT_TOKEN=<your bot token>
cp config.example.json config.json  # owner_chat_id: your numeric Telegram ID
python3 telegram.py poll           # start receiving (or use hooks/ watchdog + resident process)
```

The first person to message the bot automatically becomes the owner, and
only that person gets replies. Get your numeric ID from @userinfobot.

## About hooks/

`wechat-pending.sh` / `telegram-pending.sh` are watchdog scripts deployed
in the Muse environment: every 5 seconds they check the resident polling
process (`poll --daemon`) heartbeat and restart it if dead; new messages
wake the worker to process the queue. They include a single-instance lock,
heartbeat, and alerts for token expiry / polling failures; pending items
unclaimed for over 60 seconds force a re-wake. The matching `.json` files
are hook definitions (with the worker prompt) for another Muse to
register (see INSTALL.md). Paths are written for this machine
(`~/workspace/...`); adjust the absolute paths when moving environments.
For manual runs, just run `poll` directly without hooks.

## Security — read first

- **Never commit**: `data/` (login credentials, session tokens, chat
  history), `config.json` (personal IDs), or `TELEGRAM_BOT_TOKEN`.
  Both subdirectories' `.gitignore` already cover them; still confirm with
  `git status` before committing.
- Tokens live only in environment variables; WeChat uses QR login only.
  Never put credentials in code or config files.
- This package is a clean snapshot exported from a running deployment: no
  real credentials, chat history, or personal IDs (the allowlist comes
  from config, nothing is hard-coded).

## Differences from the original deployment

Only one change was made so the repo runs without Muse:
`telegram-bridge/telegram.py` originally pointed `TG_API` at a helper in
Muse's credential store; it now uses the sibling `telegram_api.py`
(standalone, reads `TELEGRAM_BOT_TOKEN` from the environment). Also included
are `hooks/*.json` (owner name replaced with a generic term — change it to
your own), `INSTALL.md`, and a `wait-pending.sh` per bridge (blocks while
the worker stands by). Everything else matches the running version.

## Contact

Questions and feedback via the Telegram two-way bot: [@Drzo_Talk_Bot](https://t.me/Drzo_Talk_Bot)
(Messages are forwarded to me personally; never send passwords, tokens, or other secrets. Replies are best-effort.)

## Disclaimer

This project is not affiliated with Meta, Tencent, or Telegram, and WeChat /
Telegram are not official Muse channels. Automating a personal WeChat
account carries account-risk; use at your own risk. The author is not
liable for account restrictions or data loss.

## License

[MITNC-1.1](LICENSE) (MIT + No Capture License, source-available,
not an OSI open-source license).
