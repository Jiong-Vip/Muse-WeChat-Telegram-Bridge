#!/usr/bin/env python3
"""Telegram bridge for this Muse — same queue pattern as the WeChat iLink bridge.

Telegram Bot API (via the custom.telegram connector helper) long-polls
getUpdates, merges consecutive messages, queues them to data/pending.jsonl;
a Muse worker (hook + warm duty worker) writes replies to
data/outbox.jsonl, and the hook/worker drains them back via sendMessage /
sendPhoto / sendVideo.

The bot token is never in this file: telegram_api.py gets it as a surrogate
from authd. Owner binding: the first person to message the bot becomes the
owner (recorded in config.json); everyone else is skipped and logged to
data/unknown_senders.json.
"""
import hashlib
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

try:
    sys.stdout.reconfigure(line_buffering=True)
except Exception:
    pass

TG_API = Path.home() / "workspace/custom-connectors/custom.telegram/bin/telegram_api.py"
BASE_DIR = Path(os.environ.get("TG_HOME", Path(__file__).resolve().parent))
DATA_DIR = BASE_DIR / "data"
CONFIG_PATH = BASE_DIR / "config.json"
OFFSET_PATH = DATA_DIR / "offset.txt"
PENDING_PATH = DATA_DIR / "pending.jsonl"
PROCESSING_PATH = DATA_DIR / "processing.jsonl"
OUTBOX_PATH = DATA_DIR / "outbox.jsonl"
PROCESSED_PATH = DATA_DIR / "processed.jsonl"
SENT_PATH = DATA_DIR / "sent.jsonl"
HISTORY_PATH = DATA_DIR / "chat_history.jsonl"
UNKNOWN_PATH = DATA_DIR / "unknown_senders.json"
MERGE_BUFFER_PATH = DATA_DIR / "merge_buffer.json"

DEFAULT_MERGE_WINDOW_SECONDS = 3
DEFAULT_CHUNK_SIZE = 4000
MAX_RETRIES = 3

# Resident poller ("serve" mode) state files. `poll --daemon` holds one
# getUpdates long-poll continuously; the hook watchdog supervises it via
# the pidfile + heartbeat and restarts it when it dies.
POLLER_PIDFILE = DATA_DIR / "poller.pid"
POLLER_LOG = DATA_DIR / "poller.log"
POLLER_LOCK = DATA_DIR / "poller.lock"
POLLER_HEARTBEAT = DATA_DIR / "poller.heartbeat.json"
POLLER_STATUS = DATA_DIR / "poller.status.json"
DAEMON_SHORT_POLL_TIMEOUT = 2   # long-poll hold while work is pending, so
                                # merge flush + typing refresh stay fast
DAEMON_TYPING_REFRESH_SECONDS = 4


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


# ---------------------------------------------------------------- utilities

def _read_jsonl(path: Path) -> list[dict]:
    try:
        rows = []
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                rows.append(json.loads(line))
        return rows
    except FileNotFoundError:
        return []
    except (json.JSONDecodeError, UnicodeDecodeError):
        return []


def _append_jsonl(path: Path, row: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")


def _rewrite_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows),
                   encoding="utf-8")
    os.replace(tmp, path)


def _load_json(path: Path, default):
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        return obj if obj is not None else default
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def _save_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def load_config() -> dict:
    cfg = _load_json(CONFIG_PATH, {})
    return cfg if isinstance(cfg, dict) else {}


def split_text(text: str, chunk_size: int = DEFAULT_CHUNK_SIZE) -> list[str]:
    if len(text) <= chunk_size:
        return [text]
    chunks: list[str] = []
    rest = text
    while len(rest) > chunk_size:
        cut = chunk_size
        for sep in ("\n\n", "\n", "。", "！", "？", ". ", " "):
            idx = rest.rfind(sep, 0, chunk_size)
            if idx > chunk_size // 2:
                cut = idx + len(sep)
                break
        chunks.append(rest[:cut])
        rest = rest[cut:]
    if rest:
        chunks.append(rest)
    return chunks


# ---------------------------------------------------------------- Telegram API

def call_api(method: str, payload: dict | None = None, timeout: int = 40) -> dict:
    """Call telegram_api.py (credential handled there). Returns parsed JSON."""
    cmd = [sys.executable, str(TG_API), method]
    if payload is not None:
        cmd.append(json.dumps(payload, ensure_ascii=False))
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"telegram_api.py {method} timed out")
    try:
        result = json.loads(out.stdout.strip().splitlines()[-1])
    except (IndexError, json.JSONDecodeError):
        raise RuntimeError(f"telegram_api.py {method} bad output: {out.stdout[:200]} {out.stderr[:200]}")
    if not result.get("ok"):
        raise RuntimeError(f"Telegram {method} failed: {result.get('description')}")
    return result.get("result")


def send_message(chat_id: int, text: str) -> None:
    chunks = split_text(text)  # split once, not once per chunk (audit #12)
    for chunk in chunks:
        call_api("sendMessage", {"chat_id": chat_id, "text": chunk})
        if len(chunks) > 1:
            time.sleep(0.3)


def send_photo(chat_id: int, photo_path: Path, caption: str | None = None) -> None:
    cmd = [sys.executable, str(TG_API), "sendPhoto",
           "--chat-id", str(chat_id), "--photo", str(photo_path)]
    if caption:
        cmd += ["--caption", caption[:1024]]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
    try:
        result = json.loads(out.stdout.strip().splitlines()[-1])
    except (IndexError, json.JSONDecodeError):
        raise RuntimeError(f"sendPhoto bad output: {out.stdout[:200]} {out.stderr[:200]}")
    if not result.get("ok"):
        raise RuntimeError(f"Telegram sendPhoto failed: {result.get('description')}")


def send_video(chat_id: int, video_path: Path, caption: str | None = None) -> None:
    cmd = [sys.executable, str(TG_API), "sendVideo",
           "--chat-id", str(chat_id), "--video", str(video_path)]
    if caption:
        cmd += ["--caption", caption[:1024]]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    try:
        result = json.loads(out.stdout.strip().splitlines()[-1])
    except (IndexError, json.JSONDecodeError):
        raise RuntimeError(f"sendVideo bad output: {out.stdout[:200]} {out.stderr[:200]}")
    if not result.get("ok"):
        raise RuntimeError(f"Telegram sendVideo failed: {result.get('description')}")


def send_typing(chat_id: int) -> None:
    try:
        # Typing is cosmetic: keep the timeout short so a slow network
        # cannot stall the poll loop and starve the heartbeat (audit #7).
        call_api("sendChatAction", {"chat_id": chat_id, "action": "typing"}, timeout=5)
    except Exception:
        pass  # typing is cosmetic


# ---------------------------------------------------------------- queues

def _outbox_row_sig(row: dict) -> str:
    """Stable identity for one outbox row: its idempotency key, or the whole
    row content when no key is present."""
    return str(row.get("key") or json.dumps(row, sort_keys=True, ensure_ascii=False))


def drain_outbox() -> tuple[int, int]:
    """Send everything in data/outbox.jsonl. Returns (sent, failed-kept).

    Takes an exclusive file lock so the hook's drain and the worker's
    drain after writing outbox can never read/send the same rows twice.
    Appends by the worker must go through `append-outbox`, which takes
    the same lock; the re-read below is the second line of defence.
    """
    import fcntl
    lock_path = DATA_DIR / "outbox.lock"
    with open(lock_path, "w") as lock_f:
        fcntl.flock(lock_f, fcntl.LOCK_EX)
        try:
            return _drain_outbox_inner()
        finally:
            fcntl.flock(lock_f, fcntl.LOCK_UN)


def _drain_outbox_inner() -> tuple[int, int]:
    rows = _read_jsonl(OUTBOX_PATH)
    if not rows:
        return 0, 0
    sent_sigs: set[str] = set()
    dropped_sigs: set[str] = set()
    mutated: dict[str, dict] = {}  # kept rows, with updated retry counts
    sent = 0
    for row in rows:
        sig = _outbox_row_sig(row)
        chat_id = row.get("chat_id")
        text = row.get("text") or ""
        image_path = row.get("image_path") or row.get("media_path") or ""
        video_path = row.get("video_path") or ""
        if not chat_id:
            # Was a silent `continue` — the row vanished with no trace
            # (audit #8). Log it and record the drop.
            dropped_sigs.add(sig)
            _append_jsonl(SENT_PATH, {**row, "sent_at": utcnow_iso(), "status": "dropped"})
            log(f"outbox: dropping row with no chat_id: {str(row)[:200]}")
            continue
        try:
            if video_path:
                p = Path(video_path)
                if not p.is_absolute():
                    p = BASE_DIR / p
                send_video(chat_id, p, caption=text or None)
                log(f"outbox: sent video to {chat_id} ({p.name})")
            elif image_path:
                p = Path(image_path)
                if not p.is_absolute():
                    p = BASE_DIR / p
                send_photo(chat_id, p, caption=text or None)
                log(f"outbox: sent photo to {chat_id} ({p.name})")
            else:
                send_message(chat_id, text)
                log(f"outbox: sent to {chat_id} ({len(text)} chars)")
            sent += 1
            sent_sigs.add(sig)
            _append_jsonl(SENT_PATH, {**row, "sent_at": utcnow_iso(), "status": "sent"})
        except Exception as e:  # noqa: BLE001 — one bad row must not kill the loop
            log(f"outbox: send to {chat_id} failed ({e}); keeping for retry")
            row["retries"] = int(row.get("retries") or 0) + 1
            row["last_error"] = str(e)[:200]
            if row["retries"] <= MAX_RETRIES:
                mutated[sig] = row
            else:
                dropped_sigs.add(sig)
                _append_jsonl(SENT_PATH, {**row, "sent_at": utcnow_iso(), "status": "dropped"})
    # Re-read the file instead of rewriting from the snapshot: a row the
    # worker appended while this drain was sending must survive (audit #2).
    # Only rows this drain actually sent or dropped are removed; kept rows
    # keep their updated retry counts from `mutated`.
    current = _read_jsonl(OUTBOX_PATH)
    remaining: list[dict] = []
    for r in current:
        s = _outbox_row_sig(r)
        if s in sent_sigs or s in dropped_sigs:
            continue
        remaining.append(mutated.get(s, r))
    _rewrite_jsonl(OUTBOX_PATH, remaining)
    return sent, len(remaining)


class MergeBuffer:
    """Merge consecutive messages from the same chat within a short window.

    The slot is DURABLE (audit #3/#5): it is persisted to
    data/merge_buffer.json on every mutation and reloaded on startup, so
    a message that arrived but is still inside the merge window survives
    a crash or VM restart even though the offset may already have moved
    past it. A re-delivered update whose message_id is already in the
    slot is skipped instead of being merged twice.
    """

    def __init__(self, window_seconds: float, persist_path: Path | None = None):
        self.window = window_seconds
        self.persist_path = persist_path
        self.slot: dict | None = None
        self.slot_until: float = 0.0
        self._load()

    def _load(self) -> None:
        if not self.persist_path:
            return
        try:
            data = json.loads(self.persist_path.read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return
        if isinstance(data, dict) and isinstance(data.get("slot"), dict):
            self.slot = data["slot"]
            self.slot_until = float(data.get("slot_until") or 0)
            log("merge buffer restored: 1 message slot pending")

    def _save(self) -> None:
        if not self.persist_path:
            return
        try:
            tmp = self.persist_path.with_suffix(self.persist_path.suffix + ".tmp")
            tmp.write_text(json.dumps(
                {"slot": self.slot, "slot_until": self.slot_until},
                ensure_ascii=False), encoding="utf-8")
            os.chmod(tmp, 0o600)
            os.replace(tmp, self.persist_path)
        except OSError as e:
            log(f"WARN: could not persist merge buffer ({e})")

    def empty(self) -> bool:
        return self.slot is None

    def add(self, msg: dict) -> dict | None:
        now = time.time()
        if self.slot and self.slot["chat_id"] == msg["chat_id"] and now < self.slot_until:
            # Re-delivery of an update already in the slot (offset had
            # moved past it before the crash): skip, don't merge twice.
            if msg.get("message_id") in (self.slot.get("message_ids") or []):
                return None
            self.slot["text"] += "\n" + msg["text"]
            self.slot["merged_count"] += 1
            self.slot["message_ids"].append(msg["message_id"])
            self.slot_until = now + self.window
            self._save()
            return None
        flushed = self.slot
        self.slot = {**msg, "merged_count": 1, "message_ids": [msg["message_id"]]}
        self.slot_until = now + self.window
        self._save()
        return flushed

    def due(self) -> list[dict]:
        if self.slot and time.time() >= self.slot_until:
            out, self.slot = self.slot, None
            self._save()
            return [out]
        return []

    def flush_all(self) -> list[dict]:
        if self.slot:
            out, self.slot = self.slot, None
            self._save()
            return [out]
        return []


def extract_text(message: dict) -> tuple[str, list[str]]:
    """Return (display text, notes). Non-text content becomes placeholders."""
    text = message.get("text") or message.get("caption") or ""
    notes: list[str] = []
    if message.get("photo"):
        notes.append("[图片]")
    if message.get("voice"):
        notes.append("[语音]")
    if message.get("video"):
        notes.append("[视频]")
    if message.get("document"):
        name = (message.get("document") or {}).get("file_name") or "文件"
        notes.append(f"[文件：{name}]")
    if message.get("sticker"):
        notes.append("[贴纸]")
    if text:
        return text, notes
    return " ".join(notes) if notes else "", notes


def load_offset() -> int:
    try:
        return int(OFFSET_PATH.read_text(encoding="utf-8").strip() or 0)
    except (FileNotFoundError, ValueError):
        return 0


def save_offset(offset: int) -> None:
    # Atomic write (tmp + os.replace): a crash mid-write must not leave a
    # truncated offset behind (audit #9). A corrupt offset used to reset
    # to 0 and re-deliver everything.
    OFFSET_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = OFFSET_PATH.with_suffix(OFFSET_PATH.suffix + ".tmp")
    tmp.write_text(str(offset), encoding="utf-8")
    os.replace(tmp, OFFSET_PATH)


# ---------------------------------------------------------------- resident poller (daemon mode)

def _file_nonempty(path: Path) -> bool:
    try:
        return path.stat().st_size > 0
    except OSError:
        return False


def _daemon_write_json(path: Path, obj: dict) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    try:
        tmp.write_text(json.dumps(obj, ensure_ascii=False), encoding="utf-8")
        tmp.replace(path)
    except OSError:
        pass


def _daemon_acquire_lock() -> object | None:
    """Single-instance lock for the resident poller. Returns the lock file
    object to keep open for the process lifetime, or None if another
    poller already holds it (a second getUpdates poller would cause
    Telegram 409 Conflict)."""
    import fcntl
    lock_f = open(POLLER_LOCK, "w")
    try:
        fcntl.flock(lock_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        lock_f.close()
        return None
    try:
        POLLER_PIDFILE.write_text(str(os.getpid()), encoding="utf-8")
    except OSError:
        pass
    return lock_f


def _daemon_heartbeat() -> None:
    _daemon_write_json(POLLER_HEARTBEAT, {
        "pid": os.getpid(), "ts": time.time(), "iso": utcnow_iso(),
    })


def _daemon_status(state: str, detail: str = "") -> None:
    _daemon_write_json(POLLER_STATUS, {
        "state": state, "detail": detail[:200],
        "pid": os.getpid(), "ts": time.time(), "iso": utcnow_iso(),
    })


def _daemon_typing_target() -> int | None:
    """Which chat to show typing for: first queued message, else the
    batch a worker is currently handling."""
    for path in (PENDING_PATH, PROCESSING_PATH):
        for row in _read_jsonl(path):
            chat_id = row.get("chat_id")
            if chat_id:
                return int(chat_id)
    return None


def _daemon_refresh_typing(last: float) -> float:
    """Re-light typing while work is pending or being handled (the
    indicator only lasts a few seconds, so a single flash on enqueue
    leaves a long silence while the worker spins up). Best-effort;
    returns the (possibly updated) last-refresh timestamp."""
    now = time.time()
    if now - last < DAEMON_TYPING_REFRESH_SECONDS:
        return last
    chat_id = _daemon_typing_target()
    if not chat_id:
        return last
    send_typing(chat_id)  # best-effort inside
    return now


def _trim_jsonl(path: Path, keep_lines: int = 1000) -> None:
    """Keep only the last keep_lines rows of a JSONL file (bounded growth,
    audit #10). No-op unless the file is well over the cap, so the common
    case costs one read. Readers re-open the file each time, so replacing
    the inode here is safe."""
    rows = _read_jsonl(path)
    if len(rows) <= keep_lines * 2:
        return
    _rewrite_jsonl(path, rows[-keep_lines:])
    log(f"trimmed {path.name}: kept last {keep_lines} rows")


def _rotate_poller_log(max_bytes: int = 2 * 1024 * 1024, keep_lines: int = 2000) -> None:
    """In-place rotation of data/poller.log (audit #10). The poller writes
    it via shell `>>` redirect (O_APPEND), so truncating in place is safe:
    the writer's fd keeps appending at the new end. Replacing the inode
    (mv) would NOT be safe — writes would go to the deleted file."""
    try:
        if POLLER_LOG.stat().st_size <= max_bytes:
            return
        lines = POLLER_LOG.read_text(encoding="utf-8", errors="replace").splitlines()
    except (FileNotFoundError, OSError):
        return
    try:
        POLLER_LOG.write_text("\n".join(lines[-keep_lines:]) + "\n", encoding="utf-8")
        log(f"rotated poller.log: kept last {keep_lines} lines")
    except OSError:
        pass


def _daemon_install_stop_handler(stop_flag: dict) -> None:
    """SIGTERM/SIGINT set a flag instead of killing mid-poll, so the loop
    can flush the merge buffer and exit cleanly."""
    import signal

    def _handler(signum, frame):
        stop_flag["stop"] = True
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handler)
        except (ValueError, OSError):
            pass


def load_seen_ids() -> set[str]:
    seen: set[str] = set()
    for path in (PENDING_PATH, PROCESSING_PATH, PROCESSED_PATH):
        for row in _read_jsonl(path):
            for mid in row.get("message_ids") or ([row.get("message_id")] if row.get("message_id") else []):
                seen.add(str(mid))
    return seen


def cmd_poll(args) -> int:
    cfg = load_config()
    owner = cfg.get("owner_chat_id")
    if not owner:
        log("no owner bound yet — the first person to message the bot becomes the owner")
    merge_window = float(args.merge_window or cfg.get("merge_window_seconds")
                         or DEFAULT_MERGE_WINDOW_SECONDS)
    merge = MergeBuffer(merge_window, persist_path=MERGE_BUFFER_PATH)
    seen = load_seen_ids()
    offset = load_offset()
    # Daemon mode: hold one long-poll continuously (started and supervised
    # by the hook watchdog). --once always wins over --daemon.
    daemon = bool(getattr(args, "daemon", False)) and not args.once
    stop_flag = {"stop": False}
    last_typing = 0.0
    last_trim = 0.0
    status_state = ""
    if daemon:
        lock_f = _daemon_acquire_lock()
        if lock_f is None:
            log("another resident poller is already running; exiting")
            return 2
        _daemon_install_stop_handler(stop_flag)
        _daemon_status("running", "started")
        _daemon_heartbeat()
        status_state = "running"
    log(f"polling started (merge_window={merge_window}s, owner={owner}) — Ctrl+C to stop")
    try:
        while not stop_flag["stop"]:
            try:
                # While work is pending (merge slot, queued or being
                # handled), poll with a short hold so merges flush and
                # typing refreshes stay fast; idle polls hold the full 10s.
                busy = (merge.slot is not None or _file_nonempty(PENDING_PATH)
                        or _file_nonempty(PROCESSING_PATH))
                poll_timeout = DAEMON_SHORT_POLL_TIMEOUT if (daemon and busy) else 10
                updates = call_api("getUpdates", {"offset": offset, "timeout": poll_timeout,
                                                  "allowed_updates": ["message"]},
                                   timeout=20) or []
            except Exception as e:  # noqa: BLE001 — poll loop must never die on network
                log(f"getUpdates error: {e}; retrying in 3s")
                for record in merge.due():
                    _enqueue_pending(record)
                if daemon and "Unauthorized" in str(e):
                    # Bot token revoked/invalid: no point retrying forever.
                    # Flush the merge buffer so the messages stay queued.
                    for record in merge.flush_all():
                        _enqueue_pending(record)
                    _daemon_status("token_expired", str(e))
                    return 2
                if daemon and status_state != "error":
                    _daemon_status("error", str(e))
                    status_state = "error"
                if args.once:
                    return 1
                time.sleep(3)
                continue
            if daemon and status_state != "running":
                _daemon_status("running", "recovered")
                status_state = "running"
            for upd in updates:
                offset = max(offset, int(upd.get("update_id", 0)) + 1)
                message = upd.get("message") or {}
                chat = message.get("chat") or {}
                chat_id = chat.get("id")
                sender = message.get("from") or {}
                if not chat_id or not message:
                    continue
                msg_id = str(message.get("message_id"))
                if msg_id in seen:
                    continue
                seen.add(msg_id)
                text, notes = extract_text(message)
                if not text:
                    # Was a silent skip (audit #12): a location, contact
                    # or sticker-only message was dropped without a trace.
                    log(f"skip: no text in message {msg_id} (location/contact/sticker?)")
                    continue
                if not owner:
                    owner = chat_id
                    cfg["owner_chat_id"] = owner
                    _save_json(CONFIG_PATH, cfg)
                    log(f"owner bound: chat_id={owner} "
                        f"(@{sender.get('username') or sender.get('first_name') or '?'})")
                if chat_id != owner:
                    log(f"skip: chat {chat_id} is not the owner")
                    unknown = _load_json(UNKNOWN_PATH, {})
                    key = str(chat_id)
                    entry = unknown.get(key, {"count": 0, "username": sender.get("username")})
                    entry["count"] = int(entry.get("count") or 0) + 1
                    entry["last_seen"] = utcnow_iso()
                    unknown[key] = entry
                    _save_json(UNKNOWN_PATH, unknown)
                    continue
                record = {
                    "id": uuid.uuid4().hex[:16],
                    "ts": utcnow_iso(),
                    "channel": "telegram",
                    "chat_id": chat_id,
                    "from_user_id": sender.get("id"),
                    "username": sender.get("username"),
                    "text": text,
                    "merged_count": 1,
                    "message_id": msg_id,
                    "notes": notes,
                }
                flushed = merge.add(record)
                if flushed:
                    _enqueue_pending(flushed)
            for record in merge.due():
                _enqueue_pending(record)
            if args.once:
                # Flush whatever is still buffered so --once is observable.
                for record in merge.flush_all():
                    _enqueue_pending(record)
            # Only advance the offset when the merge slot is empty: an
            # update whose message is still inside the merge window must
            # not be skipped over (audit #3/#5). Holding the offset costs
            # a re-fetch, not a loss — re-delivery is deduped by `seen`
            # and by the slot's own message_ids.
            if merge.empty():
                save_offset(offset)
            if daemon:
                # Fresh heartbeat BEFORE the drain: a slow drain must not
                # starve the heartbeat and make the watchdog think this
                # poller died (audit #7).
                _daemon_heartbeat()
                now = time.time()
                if now - last_trim >= 3600:
                    last_trim = now
                    _trim_jsonl(SENT_PATH)
                    _trim_jsonl(PROCESSED_PATH)
                    _trim_jsonl(HISTORY_PATH)
                    _rotate_poller_log()
            sent, kept = drain_outbox()
            if sent or kept:
                log(f"drained outbox: sent {sent}, kept {kept}")
            if daemon:
                _daemon_heartbeat()
                last_typing = _daemon_refresh_typing(last_typing)
            if args.once:
                return 0
    except KeyboardInterrupt:
        log("poll stopped")
    for record in merge.flush_all():
        _enqueue_pending(record)
    if daemon:
        _daemon_status("stopped", "shutdown")
    return 0


def _enqueue_pending(record: dict) -> None:
    _append_jsonl(PENDING_PATH, record)
    log(f"queued pending {record['id']} from chat {record['chat_id']} "
        f"({record['merged_count']} msg(s), {len(record['text'])} chars)")
    try:
        send_typing(record["chat_id"])  # user sees "typing..." within seconds
    except Exception:
        pass


def cmd_append_outbox(_args) -> int:
    """Append one row to data/outbox.jsonl UNDER the outbox lock.

    The row (a JSON object) is read from stdin. This is the ONLY way the
    hook worker may append to outbox: a bare shell append races with a
    concurrent drain, whose rewrite would silently drop the new row
    (audit #2). Usage:
        python3 telegram.py append-outbox <<'EOF'
        {"chat_id": 123456789, "text": "...", "key": "<pending id>"}
        EOF
    """
    import fcntl
    try:
        row = json.loads(sys.stdin.read())
    except Exception as e:  # noqa: BLE001
        print(f"append-outbox: invalid JSON on stdin ({e})", file=sys.stderr)
        return 1
    if not isinstance(row, dict) or not row.get("key") or not row.get("chat_id"):
        print("append-outbox: row needs 'key' and 'chat_id'", file=sys.stderr)
        return 1
    lock_path = DATA_DIR / "outbox.lock"
    with open(lock_path, "w") as lock_f:
        fcntl.flock(lock_f, fcntl.LOCK_EX)
        try:
            _append_jsonl(OUTBOX_PATH, row)
        finally:
            fcntl.flock(lock_f, fcntl.LOCK_UN)
    log(f"append-outbox: queued {row['key']} for chat {row['chat_id']}")
    return 0


def cmd_drain_outbox(_args) -> int:
    sent, kept = drain_outbox()
    if sent or kept:
        log(f"drain-outbox: sent {sent}, kept {kept}")
    return 0


def cmd_send(args) -> int:
    cfg = load_config()
    chat_id = args.chat_id or cfg.get("owner_chat_id")
    if not chat_id:
        print("no chat_id given and no owner bound yet")
        return 1
    send_message(int(chat_id), args.text)
    log(f"sent to {chat_id} ({len(args.text)} chars)")
    return 0


def cmd_send_photo(args) -> int:
    cfg = load_config()
    chat_id = args.chat_id or cfg.get("owner_chat_id")
    if not chat_id:
        print("no chat_id given and no owner bound yet")
        return 1
    send_photo(int(chat_id), Path(args.photo), caption=args.caption or None)
    log(f"sent photo to {chat_id} ({args.photo})")
    return 0


def cmd_typing(args) -> int:
    cfg = load_config()
    chat_id = args.chat_id or cfg.get("owner_chat_id")
    if chat_id:
        send_typing(int(chat_id))
    return 0


def cmd_status(_args) -> int:
    cfg = load_config()
    print(f"owner_chat_id: {cfg.get('owner_chat_id') or 'not bound yet'}")
    print(f"offset: {load_offset()}")
    print(f"pending: {len(_read_jsonl(PENDING_PATH))} message(s) in data/pending.jsonl")
    print(f"outbox:  {len(_read_jsonl(OUTBOX_PATH))} message(s) in data/outbox.jsonl")
    print(f"sent log: {len(_read_jsonl(SENT_PATH))} message(s) in data/sent.jsonl")
    return 0


def main(argv: list[str] | None = None) -> int:
    import argparse
    parser = argparse.ArgumentParser(
        prog="telegram.py",
        description="Telegram bridge for this Muse — see README.md",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_poll = sub.add_parser("poll", help="long-poll getUpdates; queue inbound, send outbox")
    p_poll.add_argument("--once", action="store_true", help="one getUpdates round, then exit")
    p_poll.add_argument("--daemon", action="store_true",
                        help="resident poller: hold the long-poll continuously, "
                        "write pid/heartbeat/status files, refresh typing while "
                        "work is pending (supervised by the hook watchdog)")
    p_poll.add_argument("--merge-window", type=float, default=None,
                        help="seconds to merge consecutive messages (default 3)")

    sub.add_parser("drain-outbox", help="send everything in data/outbox.jsonl once, then exit")

    sub.add_parser("append-outbox", help="append one JSON row from stdin to "
                   "data/outbox.jsonl under the outbox lock (worker use only)")

    p_send = sub.add_parser("send", help="send one text message")
    p_send.add_argument("--chat-id", type=int, default=None)
    p_send.add_argument("--text", required=True)

    p_photo = sub.add_parser("send-photo", help="send one photo")
    p_photo.add_argument("--chat-id", type=int, default=None)
    p_photo.add_argument("--photo", required=True)
    p_photo.add_argument("--caption", default=None)

    p_typ = sub.add_parser("typing", help="show 'typing...' indicator (best-effort)")
    p_typ.add_argument("--chat-id", type=int, default=None)

    sub.add_parser("status", help="show owner / offset / queue status")

    args = parser.parse_args(argv)
    try:
        if args.cmd == "poll":
            return cmd_poll(args)
        if args.cmd == "drain-outbox":
            return cmd_drain_outbox(args)
        if args.cmd == "append-outbox":
            return cmd_append_outbox(args)
        if args.cmd == "send":
            return cmd_send(args)
        if args.cmd == "send-photo":
            return cmd_send_photo(args)
        if args.cmd == "typing":
            return cmd_typing(args)
        if args.cmd == "status":
            return cmd_status(args)
    except KeyboardInterrupt:
        return 0
    except Exception:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
