#!/usr/bin/env python3
"""
ilink.py — WeChat iLink (ClawBot) bridge prototype.

Text: stdlib-only. Images: + `cryptography` (AES-128-ECB, PKCS7)
  pip install cryptography

Protocol (verified 2026-12-08 from public sources + live check):
  * Tencent opened the personal-account Bot API in March 2026 via the
    WeChat ClawBot plugin. Underlying protocol is called iLink.
  * Base URL: https://ilinkai.weixin.qq.com
    (login may return a different per-account `baseurl` — use that.)
  * GET  /ilink/bot/get_bot_qrcode?bot_type=3
  * GET  /ilink/bot/get_qrcode_status?qrcode=<id>   (long-poll, ~35s)
  * POST /ilink/bot/getupdates      {"get_updates_buf": buf, ...} (long-poll, ~35s)
  * POST /ilink/bot/sendmessage    {"msg": {...}, "base_info": {...}}
  * POST /ilink/bot/getconfig      (typing_ticket)
  * POST /ilink/bot/sendtyping     (typing indicator, best-effort)
  * POST /ilink/bot/getuploadurl   (media upload params, no_need_thumb=true)
    -> CDN POST <cdn>/upload?encrypted_query_param=<upload_param>&filekey=<key>
       Content-Type: application/octet-stream, body = AES-128-ECB ciphertext
       Response header x-encrypted-param = download param for sendmessage
    -> POST /ilink/bot/sendmessage with image_item:
       {"type": 2, "image_item": {"media": {"encrypt_query_param": <dl>,
         "aes_key": base64(hex_key_string), "encrypt_type": 1},
         "mid_size": <ciphertext size>}}
    (per weixin-ilink 0.3.1 / openclaw-weixin docs; aes_key is base64 of the
     32-char hex string, NOT base64 of the raw 16 bytes — the two encodings
     are both seen in the wild, this is the one the working Python SDK uses.)
  * Headers on every call:
        Content-Type: application/json
        AuthorizationType: ilink_bot_token
        Authorization: Bearer <bot_token>   (after login only)
        X-WECHAT-UIN: base64(str(random_uint32))
    Every POST body carries {"base_info": {"channel_version": "1.0.2"}}.

  * Inbound WeixinMessage:
        from_user_id: "<xxx@im.wechat>", to_user_id: "<xxx@im.bot>"
        message_type: 1 = user, 2 = bot echo (MUST filter out type 2)
        message_state: 0=NEW, 1=GENERATING, 2=FINISH
        context_token: must be echoed back verbatim in sendmessage
        item_list: [{type:1, text_item:{text}}, {type:2, image_item...},
                    {type:3, voice_item:{text (ASR), ...}}, ...]
    Outbound: message_type=2, message_state=2, same context_token.

  * errcode -14 = session expired (bot_token dead). Stop polling and
    re-run `setup` — do NOT tight-loop retry.

What this file is / is not:
  * IS: the WeChat side of the bridge. It logs in, long-polls, merges
    rapid consecutive messages, writes them to data/pending.jsonl,
    and sends anything in data/outbox.jsonl back to WeChat.
  * IS NOT: Muse itself. The "assistant/worker" in the diagram is a
    separate step that reads pending.jsonl and appends replies to
    outbox.jsonl (see README.md — the Muse hook design). In --echo
    mode it replies to itself for end-to-end testing, no Muse needed.

Usage:
  python3 ilink.py setup                 # print QR URL, scan in WeChat, save credentials
  python3 ilink.py poll                  # long-poll forever (queues + outbox)
  python3 ilink.py poll --echo           # poll + auto-reply "收到：..." (test only)
  python3 ilink.py poll --once           # one getupdates round (run by the hook each round)
  python3 ilink.py send --to <user@im.wechat> --text "hi"
  python3 ilink.py proactive --to <user@im.wechat> --text "hi"   # same as send,
                                          # but fails if no cached context_token
  python3 ilink.py send-image --to <user@im.wechat> --image /path/to.jpg [--caption "hi"]
  python3 ilink.py status                # credentials / queues / cached tokens (redacted)

Files (all under this script's directory):
  config.json            optional: {"allow_from": [...], "merge_window_seconds": 8}
  config.example.json    example config
  data/credentials.json  bot_token + base_url + ids, chmod 0600 — NEVER share / commit
  data/sync_buf.txt      get_updates_buf cursor, persisted across restarts
  data/context_tokens.json  {user_id: {context_token, updated_at}} — session state
  data/pending.jsonl     one JSON object per merged inbound message
  data/outbox.jsonl      one JSON object per reply to send: {"to_user_id","text"}
  data/sent.jsonl        log of successfully sent messages
  data/ilink.log         (not used yet — logs go to stdout for now)

Python: 3.10+, no third-party dependencies.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import http.client
import json
import math
import os
import random
import re
import secrets
import signal
import sys
import time
import traceback
import urllib.error
import urllib.request
import fcntl
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

# Line-buffer stdout even when piped, so the QR URL appears immediately
# while setup is long-polling for the scan (otherwise prints sit in the
# buffer until the process exits).
try:
    sys.stdout.reconfigure(line_buffering=True)
except Exception:
    pass

CHANNEL_VERSION = "1.0.2"
DEFAULT_BASE_URL = "https://ilinkai.weixin.qq.com"
CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c"
BOT_TYPE = "3"
LONG_POLL_TIMEOUT = 38          # server holds ~35s; client a little longer
POLL_TIMEOUT = 12               # client aborts the held long-poll early so
                                # merged messages flush to pending promptly
                                # (a 38s hold would park a message in the
                                # merge buffer for up to ~38s before anyone
                                # sees it)
SHORT_TIMEOUT = 15
MAX_QR_REFRESH = 3
SESSION_EXPIRED_ERRCODE = -14
DEFAULT_MERGE_WINDOW_SECONDS = 8
DEFAULT_CHUNK_SIZE = 1000

BASE_DIR = Path(os.environ.get("ILINK_HOME", Path(__file__).resolve().parent))
DATA_DIR = BASE_DIR / "data"
CONFIG_PATH = BASE_DIR / "config.json"
CREDENTIALS_PATH = DATA_DIR / "credentials.json"
SYNC_BUF_PATH = DATA_DIR / "sync_buf.txt"
CONTEXT_TOKENS_PATH = DATA_DIR / "context_tokens.json"
PENDING_PATH = DATA_DIR / "pending.jsonl"
PROCESSING_PATH = DATA_DIR / "processing.jsonl"
PROCESSED_PATH = DATA_DIR / "processed.jsonl"
OUTBOX_PATH = DATA_DIR / "outbox.jsonl"
SENT_PATH = DATA_DIR / "sent.jsonl"
CHAT_HISTORY_PATH = DATA_DIR / "chat_history.jsonl"
MERGE_BUFFER_PATH = DATA_DIR / "merge_buffer.json"

# Resident poller ("serve" mode) state files. `poll --daemon` holds one
# getupdates long-poll continuously; the hook watchdog supervises it via
# the pidfile + heartbeat and restarts it when it dies.
POLLER_PIDFILE = DATA_DIR / "poller.pid"
POLLER_LOG = DATA_DIR / "poller.log"
POLLER_LOCK = DATA_DIR / "poller.lock"
POLLER_HEARTBEAT = DATA_DIR / "poller.heartbeat.json"
POLLER_STATUS = DATA_DIR / "poller.status.json"
DAEMON_SHORT_POLL_TIMEOUT = 2   # long-poll hold while work is pending, so
                                # merge flush + typing refresh stay fast
DAEMON_TYPING_REFRESH_SECONDS = 4


# ---------------------------------------------------------------- utilities

def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def redact(token: str | None, keep: int = 6) -> str:
    if not token:
        return "<none>"
    if len(token) <= keep + 3:
        return token[:keep] + "***"
    return token[:keep] + "***" + token[-3:]


def _atomic_write_json(path: Path, obj, sensitive: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    if sensitive:
        os.chmod(tmp, 0o600)
    os.replace(tmp, path)
    if sensitive:
        os.chmod(path, 0o600)


def _load_json(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def _append_jsonl(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out: list[dict] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            log(f"WARN: skipping bad JSONL line in {path}: {line[:120]}")
    return out


def _rewrite_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows),
        encoding="utf-8",
    )
    os.replace(tmp, path)


def random_uin() -> str:
    """X-WECHAT-UIN: random uint32 -> decimal string -> base64 (per upstream)."""
    n = random.getrandbits(32)
    return base64.b64encode(str(n).encode("utf-8")).decode("ascii")


def split_text(text: str, chunk_size: int = DEFAULT_CHUNK_SIZE) -> list[str]:
    """Split a long reply at semantic boundaries: paragraph, sentence, space."""
    if len(text) <= chunk_size:
        return [text]
    chunks: list[str] = []
    rest = text
    while len(rest) > chunk_size:
        cut = chunk_size
        # Prefer a paragraph break, then sentence punctuation, then a space.
        for sep_pattern in (r"\n\n", r"[。！？!?；;\n]", r"\s"):
            candidates = [m.end() for m in re.finditer(sep_pattern, rest[:chunk_size])]
            if candidates:
                cut = candidates[-1]
                break
        # Avoid a degenerate tiny cut.
        if cut < chunk_size // 3:
            cut = chunk_size
        chunks.append(rest[:cut].rstrip())
        rest = rest[cut:].lstrip()
    if rest:
        chunks.append(rest)
    return [c for c in chunks if c]


# ---------------------------------------------------------------- AES-128-ECB (images)

def aes_ecb_padded_size(plaintext_size: int) -> int:
    """Ciphertext size after PKCS7 padding (always adds 1-16 bytes)."""
    return math.ceil((plaintext_size + 1) / 16) * 16


def aes_ecb_encrypt(plaintext: bytes, key: bytes) -> bytes:
    """AES-128-ECB + PKCS7. Requires `cryptography` (pip install cryptography)."""
    try:
        from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
        from cryptography.hazmat.primitives.padding import PKCS7
    except ImportError as e:
        raise ILinkError("sending images needs the 'cryptography' package: "
                         "pip install cryptography") from e
    padder = PKCS7(128).padder()
    padded = padder.update(plaintext) + padder.finalize()
    cipher = Cipher(algorithms.AES(key), modes.ECB())
    enc = cipher.encryptor()
    return enc.update(padded) + enc.finalize()


def _aes_key_field(aeskey_hex: str) -> str:
    """media.aes_key = base64 of the 32-char hex string (per weixin-ilink)."""
    return base64.b64encode(aeskey_hex.encode("ascii")).decode("ascii")


# ---------------------------------------------------------------- HTTP client

class ILinkError(Exception):
    def __init__(self, message: str, errcode=None):
        super().__init__(message)
        self.errcode = errcode


class SessionExpired(ILinkError):
    pass


def _unwrap(data: dict) -> dict:
    """Some endpoints nest the payload under 'data'; tolerate both shapes."""
    if isinstance(data, dict) and isinstance(data.get("data"), dict):
        merged = dict(data["data"])
        for k, v in data.items():
            merged.setdefault(k, v)
        return merged
    return data


class ILinkClient:
    def __init__(self, base_url: str = DEFAULT_BASE_URL, token: str | None = None,
                 ilink_user_id: str | None = None):
        self.base_url = (base_url or DEFAULT_BASE_URL).rstrip("/")
        self.token = token
        self.ilink_user_id = ilink_user_id

    def url(self, path: str) -> str:
        return self.base_url + "/" + path.lstrip("/")

    def _headers(self, extra: dict | None = None) -> dict:
        h = {
            "Content-Type": "application/json",
            "AuthorizationType": "ilink_bot_token",
            "X-WECHAT-UIN": random_uin(),
        }
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        if extra:
            h.update(extra)
        return h

    def _request_json(self, method: str, path: str, payload: dict | None,
                      timeout: int, extra_headers: dict | None = None) -> dict:
        body = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            self.url(path), data=body, headers=self._headers(extra_headers),
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as e:
            raise ILinkError(f"HTTP {e.code} on {path}: {e.read()[:300]!r}") from e
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError,
                http.client.HTTPException) as e:
            # Includes http.client.RemoteDisconnected ("Remote end closed
            # connection without response") — the long-poll server drops
            # idle connections sometimes. This must become an ILinkError,
            # never a raw crash of the poll loop.
            raise ILinkError(f"network error on {path}: {e}") from e
        try:
            data = json.loads(raw.decode("utf-8", errors="replace"))
        except json.JSONDecodeError as e:
            raise ILinkError(f"non-JSON response on {path}: {raw[:200]!r}") from e
        if not isinstance(data, dict):
            raise ILinkError(f"unexpected response shape on {path}: {data!r}")
        return data

    def _get(self, path: str, timeout: int, extra_headers=None) -> dict:
        return self._request_json("GET", path, None, timeout, extra_headers)

    def _post(self, path: str, payload: dict, timeout: int) -> dict:
        return self._request_json("POST", path, payload, timeout)

    def _check(self, data: dict, where: str) -> dict:
        data = _unwrap(data)
        errcode = data.get("errcode")
        ret = data.get("ret")
        if errcode == SESSION_EXPIRED_ERRCODE or ret == SESSION_EXPIRED_ERRCODE:
            raise SessionExpired(f"session expired (errcode -14) at {where}; re-run setup")
        if errcode not in (None, 0) or ret not in (None, 0):
            # Log only ret/errcode, never the full response body: a server
            # could echo sensitive fields into it and they would land in
            # the log (audit #17).
            raise ILinkError(f"{where} failed: ret={ret} errcode={errcode}", errcode)
        return data

    # ---- auth ----
    def get_bot_qrcode(self) -> dict:
        data = self._get(f"ilink/bot/get_bot_qrcode?bot_type={BOT_TYPE}", SHORT_TIMEOUT)
        return self._check(data, "get_bot_qrcode")

    def get_qrcode_status(self, qrcode: str) -> dict:
        # Long-poll: server holds the connection until the status changes.
        data = self._get(
            f"ilink/bot/get_qrcode_status?qrcode={qrcode}",
            LONG_POLL_TIMEOUT,
            extra_headers={"iLink-App-ClientVersion": "1"},
        )
        return self._check(data, "get_qrcode_status")

    # ---- messaging ----
    def get_updates(self, buf: str = "", timeout: int = POLL_TIMEOUT) -> dict:
        payload = {"get_updates_buf": buf, "base_info": {"channel_version": CHANNEL_VERSION}}
        try:
            data = self._post("ilink/bot/getupdates", payload, timeout)
        except Exception as e:  # noqa: BLE001 — any transport failure = empty poll
            # Timeout / disconnect == no new messages. Treat as an empty
            # poll, keep the cursor. Must not crash the loop.
            log(f"getupdates timeout/empty ({e}); treating as no messages")
            return {"ret": 0, "msgs": [], "get_updates_buf": buf}
        return self._check(data, "getupdates")

    def send_message(self, to_user_id: str, text: str, context_token: str,
                     client_id: str | None = None) -> list[dict]:
        if not context_token:
            raise ValueError("send_message requires context_token (from an inbound message)")
        if not to_user_id or not text:
            raise ValueError("send_message requires to_user_id and non-empty text")
        results: list[dict] = []
        chunks = split_text(text)
        for i, chunk in enumerate(chunks):
            # Idempotency key: same client_id on retry must not double-send.
            # Multi-chunk replies get a per-chunk suffix so chunk 2+ is not
            # mistaken for a duplicate of chunk 1.
            cid = client_id
            if cid and len(chunks) > 1:
                cid = f"{cid}-{i + 1}"
            payload = {
                "msg": {
                    "to_user_id": to_user_id,
                    "client_id": cid or f"ilink-py-{uuid.uuid4().hex[:12]}",
                    "message_type": 2,   # 2 = Bot
                    "message_state": 2,  # 2 = FINISH
                    "context_token": context_token,
                    "item_list": [{"type": 1, "text_item": {"text": chunk}}],
                },
                "base_info": {"channel_version": CHANNEL_VERSION},
            }
            data = self._post("ilink/bot/sendmessage", payload, SHORT_TIMEOUT)
            results.append(self._check(data, "sendmessage"))
            if len(chunks) > 1:
                time.sleep(0.3)
        return results

    def send_items(self, to_user_id: str, items: list[dict], context_token: str,
                   client_id: str | None = None) -> dict:
        """Send one message carrying arbitrary MessageItems (text/image/...)."""
        if not context_token:
            raise ValueError("send_items requires context_token (from an inbound message)")
        payload = {
            "msg": {
                "to_user_id": to_user_id,
                "client_id": client_id or f"ilink-py-{uuid.uuid4().hex[:12]}",
                "message_type": 2,
                "message_state": 2,
                "context_token": context_token,
                "item_list": items,
            },
            "base_info": {"channel_version": CHANNEL_VERSION},
        }
        data = self._post("ilink/bot/sendmessage", payload, SHORT_TIMEOUT)
        return self._check(data, "sendmessage")

    # ---- images ----
    def get_upload_url(self, to_user_id: str, filekey: str, rawsize: int,
                       rawfilemd5: str, filesize: int, aeskey_hex: str,
                       media_type: int = 1) -> dict:
        payload = {
            "filekey": filekey,
            "media_type": media_type,  # 1=IMAGE, 2=VIDEO, 3=FILE, 4=VOICE
            "to_user_id": to_user_id,
            "rawsize": rawsize,
            "rawfilemd5": rawfilemd5,
            "filesize": filesize,
            "no_need_thumb": True,
            "aeskey": aeskey_hex,
            "base_info": {"channel_version": CHANNEL_VERSION},
        }
        # getuploadurl is idempotent for a given filekey, and the iLink
        # server occasionally drops a connection without responding
        # (same RemoteDisconnected seen on getupdates). Retry it.
        last_err: Exception | None = None
        for attempt in range(1, 4):
            try:
                data = self._post("ilink/bot/getuploadurl", payload, SHORT_TIMEOUT)
                return self._check(data, "getuploadurl")
            except Exception as e:  # noqa: BLE001
                last_err = e
                log(f"getuploadurl attempt {attempt}/3 failed ({e}); retrying")
                time.sleep(2)
        raise ILinkError(f"getuploadurl failed after 3 attempts: {last_err}") from last_err

    def _upload_to_cdn(self, plaintext: bytes, aeskey: bytes, filekey: str,
                       upload_full_url: str | None, upload_param: str | None) -> str:
        """Encrypt + POST to CDN. Returns x-encrypted-param (download param)."""
        ciphertext = aes_ecb_encrypt(plaintext, aeskey)
        if upload_full_url and upload_full_url.strip():
            url = upload_full_url.strip()
        elif upload_param:
            url = (f"{CDN_BASE_URL}/upload"
                   f"?encrypted_query_param={quote(upload_param, safe='')}"
                   f"&filekey={quote(filekey, safe='')}")
        else:
            raise ILinkError("CDN upload URL missing (need upload_full_url or upload_param)")
        for attempt in range(1, 4):
            req = urllib.request.Request(
                url, data=ciphertext,
                headers={"Content-Type": "application/octet-stream"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=60) as resp:
                    dl = resp.headers.get("x-encrypted-param")
                    if not dl:
                        raise ILinkError("CDN upload response missing x-encrypted-param header")
                    return dl
            except urllib.error.HTTPError as e:
                body = e.read()[:300] if hasattr(e, "read") else b""
                if 400 <= e.code < 500:
                    raise ILinkError(f"CDN upload client error {e.code}: {body!r}") from e
                log(f"CDN upload attempt {attempt}/3 failed (HTTP {e.code}); retrying")
                time.sleep(2)
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError,
                    http.client.HTTPException) as e:
                log(f"CDN upload attempt {attempt}/3 failed ({e}); retrying")
                time.sleep(2)
        raise ILinkError("CDN upload failed after 3 attempts")

    def send_image(self, to_user_id: str, image_path: str | Path, context_token: str,
                   caption: str | None = None, client_id: str | None = None) -> dict:
        """Full image pipeline: getuploadurl -> AES encrypt -> CDN -> sendmessage.

        Caption (if any) is sent first as its own text message, mirroring
        the official plugin.
        """
        path = Path(image_path)
        if not path.exists():
            raise FileNotFoundError(f"image not found: {path}")
        plaintext = path.read_bytes()
        if not plaintext:
            raise ValueError(f"image is empty: {path}")
        rawsize = len(plaintext)
        rawfilemd5 = hashlib.md5(plaintext).hexdigest()
        filesize = aes_ecb_padded_size(rawsize)
        filekey = secrets.token_hex(16)
        aeskey = secrets.token_bytes(16)
        log(f"image: {path.name} {rawsize} bytes, md5 {rawfilemd5[:8]}…, "
            f"ciphertext {filesize} bytes")
        resp = self.get_upload_url(to_user_id, filekey, rawsize, rawfilemd5,
                                   filesize, aeskey.hex(), media_type=1)
        log(f"getuploadurl ok: full_url={'yes' if resp.get('upload_full_url') else 'no'}")
        dl = self._upload_to_cdn(plaintext, aeskey, filekey,
                                 resp.get("upload_full_url"), resp.get("upload_param"))
        log("CDN upload ok, got download param")
        if caption:
            self.send_message(to_user_id, caption, context_token,
                              client_id=f"{client_id}-caption" if client_id else None)
        item = {
            "type": 2,
            "image_item": {
                "media": {
                    "encrypt_query_param": dl,
                    "aes_key": _aes_key_field(aeskey.hex()),
                    "encrypt_type": 1,
                },
                "mid_size": filesize,
            },
        }
        return self.send_items(to_user_id, [item], context_token, client_id=client_id)

    def get_config(self) -> dict:
        """Best-effort: returns typing_ticket etc. May vary by server version."""
        payload: dict = {"base_info": {"channel_version": CHANNEL_VERSION}}
        if self.ilink_user_id:
            # Server requires ilink_user_id for getconfig (ret=-2 otherwise).
            payload["ilink_user_id"] = self.ilink_user_id
            payload["base_info"]["ilink_user_id"] = self.ilink_user_id
        data = self._post("ilink/bot/getconfig", payload, 5)
        return self._check(data, "getconfig")

    def send_typing(self, to_user_id: str, context_token: str, status: int = 1) -> dict | None:
        """Best-effort typing indicator (1 = typing, 2 = stop). Non-fatal on failure."""
        try:
            cfg = self.get_config()
            ticket = cfg.get("typing_ticket") or cfg.get("typingTicket")
        except Exception as e:  # noqa: BLE001 — typing is cosmetic
            log(f"send_typing: getconfig failed ({e}), skipping typing indicator")
            return None
        payload: dict = {
            "msg": {"to_user_id": to_user_id, "context_token": context_token},
            "typing_ticket": ticket,
            "status": status,
            "base_info": {"channel_version": CHANNEL_VERSION},
        }
        if self.ilink_user_id:
            payload["ilink_user_id"] = self.ilink_user_id
            payload["base_info"]["ilink_user_id"] = self.ilink_user_id
        try:
            # Typing is cosmetic: keep the timeout short so a slow network
            # cannot stall the poll loop for ~20s and starve the heartbeat
            # (audit #7). The refresh is best-effort anyway.
            data = self._post("ilink/bot/sendtyping", payload, 5)
            return self._check(data, "sendtyping")
        except Exception as e:  # noqa: BLE001
            log(f"send_typing: failed ({e}), continuing anyway")
            return None


# ---------------------------------------------------------------- local state

def load_config() -> dict:
    cfg = _load_json(CONFIG_PATH, {})
    if not isinstance(cfg, dict):
        return {}
    return cfg


def load_credentials() -> dict | None:
    creds = _load_json(CREDENTIALS_PATH, None)
    return creds if isinstance(creds, dict) and creds.get("bot_token") else None


def save_credentials(creds: dict) -> None:
    _atomic_write_json(CREDENTIALS_PATH, creds, sensitive=True)
    log(f"saved credentials to {CREDENTIALS_PATH} (0600) — bot_token {redact(creds.get('bot_token'))}")


def apply_login_whitelist(ilink_user_id: str | None) -> bool:
    """Replace config.json allow_from with the account that just scanned in.

    The login response's ilink_user_id is the WeChat account that scanned the
    QR — and that same account is the one that talks to the bot (verified:
    after the 2026-12-08 re-bind, ilink_user_id equalled the sender's
    from_user_id). A stale whitelist silently drops the first message after a
    re-bind, so every successful login rewrites it and deletes old entries.
    Other config keys (e.g. merge_window_seconds) are preserved.
    Returns True when the whitelist was written.
    """
    uid = (ilink_user_id or "").strip()
    if not uid:
        log("setup: no ilink_user_id in login response, whitelist left unchanged")
        return False
    if "@" not in uid:
        uid = uid + "@im.wechat"
    cfg = load_config()
    cfg["allow_from"] = [uid]
    cfg.setdefault("merge_window_seconds", DEFAULT_MERGE_WINDOW_SECONDS)
    try:
        _atomic_write_json(CONFIG_PATH, cfg)
    except OSError as e:
        log(f"setup: failed to write whitelist to {CONFIG_PATH}: {e}")
        return False
    log(f"setup: whitelist set to the login account {uid} (old entries removed)")
    return True


def make_client_from_credentials() -> ILinkClient:
    creds = load_credentials()
    if not creds:
        raise SystemExit("no credentials yet — run: python3 ilink.py setup")
    return ILinkClient(base_url=creds.get("base_url") or DEFAULT_BASE_URL,
                       token=creds["bot_token"],
                       ilink_user_id=creds.get("ilink_user_id"))


def load_sync_buf() -> str:
    try:
        return SYNC_BUF_PATH.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return ""


def save_sync_buf(buf: str) -> None:
    # Atomic write (tmp + os.replace): a crash mid-write must not leave a
    # truncated cursor behind (audit #9).
    SYNC_BUF_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = SYNC_BUF_PATH.with_suffix(SYNC_BUF_PATH.suffix + ".tmp")
    tmp.write_text(buf or "", encoding="utf-8")
    os.replace(tmp, SYNC_BUF_PATH)


def load_context_tokens() -> dict:
    data = _load_json(CONTEXT_TOKENS_PATH, {})
    return data if isinstance(data, dict) else {}


def save_context_token(user_id: str, context_token: str) -> None:
    if not user_id or not context_token:
        return
    data = load_context_tokens()
    data[user_id] = {"context_token": context_token, "updated_at": utcnow_iso()}
    _atomic_write_json(CONTEXT_TOKENS_PATH, data, sensitive=True)


def cached_context_token(user_id: str) -> str | None:
    entry = load_context_tokens().get(user_id)
    return entry.get("context_token") if isinstance(entry, dict) else None


# ---------------------------------------------------------------- message parsing

def extract_text(msg: dict) -> tuple[str, list[str]]:
    """Return (display_text, notes). Non-text items become placeholders."""
    parts: list[str] = []
    notes: list[str] = []
    for item in msg.get("item_list") or []:
        if not isinstance(item, dict):
            continue
        t = item.get("type")
        if t == 1 and isinstance(item.get("text_item"), dict):
            parts.append(item["text_item"].get("text") or "")
        elif t == 3 and isinstance(item.get("voice_item"), dict):
            v = item["voice_item"]
            if v.get("text"):
                parts.append(v["text"])
                notes.append("voice-asr")
            else:
                parts.append("[语音消息]")
                notes.append("voice-no-asr")
        elif t == 2:
            parts.append("[图片]")
            notes.append("image-not-downloaded-in-prototype")
        elif t == 4:
            name = (item.get("file_item") or {}).get("file_name") or "文件"
            parts.append(f"[文件：{name}]")
            notes.append("file-not-downloaded-in-prototype")
        elif t == 5:
            parts.append("[视频]")
            notes.append("video-not-downloaded-in-prototype")
        else:
            parts.append(f"[未知类型 type={t}]")
            notes.append(f"unknown-item-type-{t}")
    return "".join(parts).strip(), notes


def is_allowed(from_user_id: str, allow_from: list[str]) -> bool:
    """Fail-CLOSED: an empty allow_from allows NOBODY. A missing or broken
    config.json must never open the bridge to strangers (audit #6).
    Exact match, or prefix match when the entry has no '@im.wechat' suffix."""
    if not allow_from:
        log("SECURITY: allow_from is empty — refusing all senders (fail-closed)")
        return False
    short = from_user_id.split("@")[0]
    for entry in allow_from:
        if entry == from_user_id or entry == short:
            return True
    return False


def dedup_key_for(from_user_id: str, context_token: str, text: str) -> str:
    """Stable dedup key for one inbound message. Shared by _process_msgs
    and MergeBuffer so a re-fetched message and the pending record it
    produced always compute the same key (audit #4)."""
    return hashlib.sha256(
        f"{from_user_id}|{context_token}|{text}".encode("utf-8")
    ).hexdigest()


class MergeBuffer:
    """Merge rapid consecutive messages from the same sender before queueing.

    Rationale: people send "你好" / "帮我..." / "明天..." as 3 bubbles in
    a few seconds. Answering each separately is noisy and wastes a round-trip.

    The buffer is DURABLE (audit #3): every mutation is persisted to
    data/merge_buffer.json (0600) and reloaded on startup, so a message
    that arrived but is still inside the merge window survives a crash or
    VM restart — the cursor may already have advanced past it, and the
    in-memory-only buffer used to be the one place it could be lost.
    """

    def __init__(self, window_seconds: float, persist_path: Path | None = None):
        self.window = window_seconds
        self.persist_path = persist_path
        self.buf: dict[str, dict] = {}  # user_id -> {texts, first_ts, last_ts, context_token, count, notes, dedup_keys}
        self._load()

    def _load(self) -> None:
        if not self.persist_path:
            return
        try:
            data = json.loads(self.persist_path.read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return
        if isinstance(data, dict):
            buf = data.get("buf")
            if isinstance(buf, dict) and all(isinstance(v, dict) for v in buf.values()):
                self.buf = buf
                log(f"merge buffer restored: {len(self.buf)} sender(s) pending")

    def _save(self) -> None:
        if not self.persist_path:
            return
        try:
            _atomic_write_json(self.persist_path, {"buf": self.buf}, sensitive=True)
        except OSError as e:
            log(f"WARN: could not persist merge buffer ({e})")

    def empty(self) -> bool:
        return not self.buf

    def add(self, msg: dict) -> list[dict]:
        """Add a message. Returns the list of records flushed because a
        different sender arrived (possibly empty)."""
        user = msg.get("from_user_id") or ""
        text, notes = extract_text(msg)
        now = time.time()
        flushed: list[dict] = []
        if user not in self.buf:
            # A different sender arrived: flush ALL other pending buffers
            # first (audit #18 — the old code only flushed the first one).
            for other in list(self.buf):
                rec = self.flush(other)
                if rec:
                    flushed.append(rec)
            self.buf[user] = {"texts": [], "first_ts": now, "last_ts": now,
                              "context_token": msg.get("context_token") or "",
                              "count": 0, "notes": [], "dedup_keys": []}
        slot = self.buf[user]
        if text:
            slot["texts"].append(text)
        slot["notes"].extend(notes)
        slot["last_ts"] = now
        slot["count"] += 1
        slot.setdefault("dedup_keys", []).append(
            dedup_key_for(user, msg.get("context_token") or "", text))
        if msg.get("context_token"):
            slot["context_token"] = msg["context_token"]
        self._save()
        return flushed

    def due(self, now: float | None = None) -> list[dict]:
        now = now or time.time()
        return [self.flush(u) for u in list(self.buf)
                if now - self.buf[u]["last_ts"] >= self.window]

    def flush(self, user_id: str) -> dict | None:
        slot = self.buf.pop(user_id, None)
        if not slot:
            return None
        self._save()
        return {
            "id": uuid.uuid4().hex[:16],
            "ts": utcnow_iso(),
            "from_user_id": user_id,
            "text": "\n".join(slot["texts"]),
            "merged_count": slot["count"],
            "context_token": slot["context_token"],
            "notes": sorted(set(slot["notes"])),
            "dedup_keys": sorted(set(slot.get("dedup_keys") or [])),
        }

    def flush_all(self) -> list[dict]:
        out = [r for r in (self.flush(u) for u in list(self.buf)) if r]
        self._save()
        return out


def enqueue_pending(record: dict) -> None:
    _append_jsonl(PENDING_PATH, record)
    log(f"queued pending {record['id']} from {record['from_user_id']} "
        f"({record['merged_count']} msg(s), {len(record['text'])} chars)")


def _typing_start(client, record: dict) -> None:
    """Light 'typing...' as soon as a message is queued (best-effort)."""
    try:
        token = record.get("context_token") or ""
        if token:
            client.send_typing(record["from_user_id"], token, 1)
    except Exception:
        pass


def _outbox_row_sig(row: dict) -> str:
    """Stable identity for one outbox row: its idempotency key, or the whole
    row content when no key is present."""
    return str(row.get("key") or json.dumps(row, sort_keys=True, ensure_ascii=False))


def drain_outbox(client: ILinkClient) -> tuple[int, int]:
    """Send everything in data/outbox.jsonl. Returns (sent, failed-kept).

    Takes an exclusive file lock so the hook's drain and the worker's
    drain after writing outbox can never read/send the same rows twice.
    Appends by the worker must go through `append-outbox`, which takes
    the same lock; the re-read below is the second line of defence.
    """
    lock_path = DATA_DIR / "outbox.lock"
    with open(lock_path, "w") as lock_f:
        fcntl.flock(lock_f, fcntl.LOCK_EX)
        try:
            return _drain_outbox_inner(client)
        finally:
            fcntl.flock(lock_f, fcntl.LOCK_UN)


def _drain_outbox_inner(client: ILinkClient) -> tuple[int, int]:
    rows = _read_jsonl(OUTBOX_PATH)
    if not rows:
        return 0, 0
    sent_sigs: set[str] = set()
    dropped_sigs: set[str] = set()
    mutated: dict[str, dict] = {}  # kept rows, with updated retry counts
    sent = 0
    for row in rows:
        sig = _outbox_row_sig(row)
        to_user = row.get("to_user_id") or ""
        text = row.get("text") or ""
        image_path = row.get("image_path") or row.get("media_path") or ""
        ctx = row.get("context_token") or cached_context_token(to_user)
        if not ctx:
            row["retries"] = int(row.get("retries") or 0) + 1
            if row["retries"] <= 3:
                mutated[sig] = row
                log(f"outbox: no context_token for {to_user} — keeping for later "
                    f"(need an inbound message from them first, retry {row['retries']}/3)")
            else:
                dropped_sigs.add(sig)
                _append_jsonl(SENT_PATH, {**row, "sent_at": utcnow_iso(), "status": "dropped"})
                log(f"outbox: dropping row for {to_user} — no context_token after 3 drains")
            continue
        try:
            if image_path:
                # Resolve relative paths against the project dir.
                p = Path(image_path)
                if not p.is_absolute():
                    p = BASE_DIR / p
                client.send_image(to_user, p, ctx, caption=text or None,
                                  client_id=row.get("key") or None)
                log(f"outbox: sent image to {to_user} ({p.name})")
            else:
                client.send_message(to_user, text, ctx,
                                    client_id=row.get("key") or None)
                log(f"outbox: sent to {to_user} ({len(text)} chars)")
            sent += 1
            sent_sigs.add(sig)
            _append_jsonl(SENT_PATH, {**row, "sent_at": utcnow_iso(), "status": "sent"})
        except Exception as e:  # noqa: BLE001 — one bad row must not kill the loop
            log(f"outbox: send to {to_user} failed ({e}); keeping for retry")
            row["retries"] = int(row.get("retries") or 0) + 1
            row["last_error"] = str(e)[:200]
            if row["retries"] <= 3:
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
    poller already holds it."""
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


def _daemon_typing_target() -> tuple[str, str] | None:
    """Who to show typing for: first queued message, else the batch a
    worker is currently handling. Returns (user_id, context_token)."""
    for path in (PENDING_PATH, PROCESSING_PATH):
        for row in _read_jsonl(path):
            user = row.get("from_user_id") or ""
            if not user:
                continue
            token = row.get("context_token") or cached_context_token(user) or ""
            return user, token
    return None


def _daemon_refresh_typing(client: ILinkClient, last: float) -> float:
    """Re-light typing while work is pending or being handled (the
    indicator only lasts a few seconds, so a single flash on enqueue
    leaves a long silence while the worker spins up). Best-effort;
    returns the (possibly updated) last-refresh timestamp."""
    now = time.time()
    if now - last < DAEMON_TYPING_REFRESH_SECONDS:
        return last
    target = _daemon_typing_target()
    if not target:
        return last
    user, token = target
    if not token:
        return last
    try:
        client.send_typing(user, token, 1)
    except Exception:
        pass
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
    def _handler(signum, frame):
        stop_flag["stop"] = True
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handler)
        except (ValueError, OSError):
            pass


# ---------------------------------------------------------------- commands

def cmd_setup(args) -> int:
    client = ILinkClient(base_url=DEFAULT_BASE_URL)
    for attempt in range(1, MAX_QR_REFRESH + 1):
        qr = client.get_bot_qrcode()
        qrcode = qr.get("qrcode")
        img = qr.get("qrcode_img_content")
        if not qrcode:
            log(f"get_bot_qrcode returned no qrcode: {qr}")
            return 1
        print()
        print("=" * 60)
        print("请用手机微信扫码登录 ClawBot（微信 → 我 → 设置 → 插件 → ClawBot，")
        print("或直接扫下面这个二维码链接）：")
        print(f"  {img or qrcode}")
        print(f"  qrcode id: {qrcode}")
        print("=" * 60)
        print("等待扫码确认中（长轮询约 35 秒/次，最多等几分钟）…")
        deadline = time.time() + 180
        while time.time() < deadline:
            try:
                st = client.get_qrcode_status(qrcode)
            except ILinkError as e:
                log(f"get_qrcode_status error: {e}; retrying")
                time.sleep(2)
                continue
            status = str(st.get("status") or st.get("state") or "").lower()
            if status in ("confirmed", "confirm"):
                creds = {
                    "bot_token": st.get("bot_token"),
                    "base_url": (st.get("baseurl") or st.get("base_url") or DEFAULT_BASE_URL).rstrip("/"),
                    "ilink_bot_id": st.get("ilink_bot_id"),
                    "ilink_user_id": st.get("ilink_user_id"),
                    "saved_at": utcnow_iso(),
                }
                if not creds["bot_token"]:
                    log(f"confirmed but no bot_token in response: {st}")
                    return 1
                save_credentials(creds)
                print()
                print(f"登录成功！bot id: {creds['ilink_bot_id']}")
                if apply_login_whitelist(creds.get("ilink_user_id")):
                    print("白名单已自动设为当前扫码登录的账号（旧白名单已删除）。")
                print(f"接入点 base_url: {creds['base_url']}")
                print("接下来运行： python3 ilink.py poll --echo   # 先用回声模式测试收发")
                return 0
            if status in ("expired", "expire"):
                log("二维码已过期，重新获取…")
                break
            if status in ("scaned", "scanned"):
                print("已扫码，等待手机上点确认…")
            # "wait" or anything else: keep long-polling.
            time.sleep(1)
        else:
            log("等待扫码超时（180 秒），退出。请重新运行 setup。")
            return 1
        log(f"第 {attempt}/{MAX_QR_REFRESH} 次二维码过期，重试…")
    log("二维码刷新超过 3 次，放弃。请稍后再试： python3 ilink.py setup")
    return 1


def _process_msgs(msgs: list, merge: MergeBuffer, allow_from: list[str],
                  seen: set[str], echo_client: ILinkClient | None) -> None:
    for msg in msgs:
        if not isinstance(msg, dict):
            continue
        # Bot's own echo appears in getupdates too — filter it or we loop forever.
        if msg.get("message_type") != 1:
            continue
        from_user = msg.get("from_user_id") or ""
        text, _ = extract_text(msg)
        dedup_key = dedup_key_for(from_user, msg.get("context_token") or "", text)
        if dedup_key in seen:
            continue
        seen.add(dedup_key)
        if len(seen) > 1000:  # bounded memory; old keys fall out
            seen.clear()
        if msg.get("context_token"):
            save_context_token(from_user, msg["context_token"])
        if not is_allowed(from_user, allow_from):
            log(f"skip: {from_user} not in allow_from")
            continue
        if not text:
            log(f"skip: empty/non-text message from {from_user} (see notes in raw)")
            continue
        for flushed in merge.add(msg):
            enqueue_pending(flushed)
            if echo_client:
                _echo_reply(echo_client, flushed)


def _echo_reply(client: ILinkClient, record: dict) -> None:
    try:
        client.send_message(record["from_user_id"], f"收到：{record['text']}",
                            record["context_token"])
        log(f"echo: replied to {record['from_user_id']}")
    except Exception as e:  # noqa: BLE001
        log(f"echo: send failed ({e})")


def cmd_poll(args) -> int:
    cfg = load_config()
    allow_from = cfg.get("allow_from") or []
    if not allow_from:
        log("ERROR: allow_from is empty in config.json — NO WeChat user will "
            "be queued (fail-closed). Set allow_from to your own id.")
    merge_window = float(args.merge_window or cfg.get("merge_window_seconds")
                         or DEFAULT_MERGE_WINDOW_SECONDS)
    client = make_client_from_credentials()
    merge = MergeBuffer(merge_window, persist_path=MERGE_BUFFER_PATH)
    # Seed the dedup set from messages already queued (pending/processing):
    # a crash after queueing but before the cursor was saved re-fetches
    # those messages, and the in-memory set alone would not catch them
    # (audit #4). Only queued messages are seeded — already-answered ones
    # (processed.jsonl) are NOT, so a genuine repeat of an old text is
    # still answered instead of being mistaken for a re-fetch.
    seen: set[str] = set()
    for _p in (PENDING_PATH, PROCESSING_PATH):
        for _row in _read_jsonl(_p):
            seen.update(_row.get("dedup_keys") or [])
    buf = load_sync_buf()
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
    log(f"polling started (merge_window={merge_window}s, echo={args.echo}, "
        f"base_url={client.base_url}) — Ctrl+C to stop")
    try:
        while not stop_flag["stop"]:
            try:
                # While work is pending (merge buffer, queued or being
                # handled), poll with a short hold so merges flush and
                # typing refreshes stay fast; idle polls hold the full 12s.
                busy = (bool(merge.buf) or _file_nonempty(PENDING_PATH)
                        or _file_nonempty(PROCESSING_PATH))
                timeout = DAEMON_SHORT_POLL_TIMEOUT if (daemon and busy) else POLL_TIMEOUT
                resp = client.get_updates(buf, timeout=timeout)
            except SessionExpired as e:
                log(f"FATAL: {e}")
                log("bot_token 已失效，请重新运行： python3 ilink.py setup")
                # Keep buffered messages queued: after re-login they can
                # still be answered instead of being lost with the process.
                for record in merge.flush_all():
                    enqueue_pending(record)
                if daemon:
                    _daemon_status("token_expired", str(e))
                return 2
            except Exception as e:  # noqa: BLE001 — poll loop must never die on network
                log(f"getupdates error: {e}; flushing due messages, retrying in 3s")
                for record in merge.due():
                    enqueue_pending(record)
                    _typing_start(client, record)
                    if args.echo:
                        _echo_reply(client, record)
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
            new_buf = resp.get("get_updates_buf")
            _process_msgs(resp.get("msgs") or [], merge, allow_from, seen,
                          client if args.echo else None)
            for record in merge.due():
                enqueue_pending(record)
                _typing_start(client, record)
                if args.echo:
                    _echo_reply(client, record)
            if daemon:
                # Fresh heartbeat BEFORE the drain: a slow drain (or a
                # slow typing refresh) must not starve the heartbeat and
                # make the watchdog think this poller died (audit #7).
                _daemon_heartbeat()
                now = time.time()
                if now - last_trim >= 3600:
                    last_trim = now
                    _trim_jsonl(SENT_PATH)
                    _trim_jsonl(PROCESSED_PATH)
                    _trim_jsonl(CHAT_HISTORY_PATH)
                    _rotate_poller_log()
            sent, kept = drain_outbox(client)
            if sent:
                log(f"outbox: sent {sent}, {kept} remaining")
            # Only advance the cursor AFTER processing, so a crash mid-batch
            # re-fetches the same messages next run (dedupe handles repeats)
            # instead of silently dropping them. Messages still inside the
            # merge window are safe: the buffer is durable on disk now
            # (audit #3), and a re-fetch is caught by `seen`.
            if new_buf and new_buf != buf:
                buf = new_buf
                save_sync_buf(buf)
                # The cursor advanced, so the server will never re-deliver
                # the messages in `seen`. Clear it: otherwise a genuine
                # repeat of an earlier text ("好", "在吗") later in the
                # same poller lifetime would be dropped as a duplicate
                # (audit #4). Re-fetch dedup is re-seeded from disk on
                # the next start if a crash happens.
                seen.clear()
            if daemon:
                _daemon_heartbeat()
                last_typing = _daemon_refresh_typing(client, last_typing)
            if args.once:
                # Flush whatever is still buffered so --once is observable.
                for record in merge.flush_all():
                    enqueue_pending(record)
                    _typing_start(client, record)
                    if args.echo:
                        _echo_reply(client, record)
                log("poll --once done")
                return 0
    except KeyboardInterrupt:
        print()
        log("stopping — flushing merge buffer")
    for record in merge.flush_all():
        enqueue_pending(record)
    if daemon:
        _daemon_status("stopped", "shutdown")
    return 0


def cmd_send(args, proactive: bool) -> int:
    client = make_client_from_credentials()
    ctx = args.context_token or cached_context_token(args.to)
    if proactive and not ctx:
        print(f"无法主动推送给 {args.to}：没有缓存的 context_token。")
        print("原因：iLink 要求回复时带上对方上一次发消息时给的 context_token，")
        print("重启后第一次、或对方从没发过消息时是推不出去的。先等对方发一条消息。")
        return 1
    if not ctx:
        print("缺少 context_token：请加 --context-token，或先等对方发一条消息（会自动缓存）。")
        return 1
    try:
        client.send_message(args.to, args.text, ctx)
    except Exception as e:  # noqa: BLE001
        log(f"send failed: {e}")
        return 1
    log(f"sent to {args.to} ({len(args.text)} chars)")
    return 0


def cmd_send_image(args) -> int:
    client = make_client_from_credentials()
    ctx = args.context_token or cached_context_token(args.to)
    if not ctx:
        print("缺少 context_token：请加 --context-token，或先等对方发一条消息（会自动缓存）。")
        return 1
    try:
        client.send_image(args.to, args.image, ctx, caption=args.caption or None)
    except Exception as e:  # noqa: BLE001
        log(f"send-image failed: {e}")
        import traceback as _tb
        _tb.print_exc()
        return 1
    log(f"sent image to {args.to} ({args.image})")
    return 0


def cmd_typing(args) -> int:
    """Light/clear the WeChat 'typing...' indicator. Best-effort: never fails."""
    try:
        client = make_client_from_credentials()
        ctx = args.context_token or cached_context_token(args.to)
        if not ctx:
            return 0
        status = 1 if args.state == "start" else 2
        client.send_typing(args.to, ctx, status=status)
    except Exception:  # noqa: BLE001 — typing is cosmetic; ignore all failures
        pass
    return 0


def cmd_append_outbox(_args) -> int:
    """Append one row to data/outbox.jsonl UNDER the outbox lock.

    The row (a JSON object) is read from stdin. This is the ONLY way the
    hook worker may append to outbox: a bare shell append races with a
    concurrent drain, whose rewrite would silently drop the new row
    (audit #2). Usage:
        python3 ilink.py append-outbox <<'EOF'
        {"to_user_id": "...", "text": "...", "key": "<pending id>"}
        EOF
    """
    try:
        row = json.loads(sys.stdin.read())
    except Exception as e:  # noqa: BLE001
        print(f"append-outbox: invalid JSON on stdin ({e})", file=sys.stderr)
        return 1
    if not isinstance(row, dict) or not row.get("key") or not row.get("to_user_id"):
        print("append-outbox: row needs 'key' and 'to_user_id'", file=sys.stderr)
        return 1
    lock_path = DATA_DIR / "outbox.lock"
    with open(lock_path, "w") as lock_f:
        fcntl.flock(lock_f, fcntl.LOCK_EX)
        try:
            _append_jsonl(OUTBOX_PATH, row)
        finally:
            fcntl.flock(lock_f, fcntl.LOCK_UN)
    log(f"append-outbox: queued {row['key']} for {row['to_user_id']}")
    return 0


def cmd_drain_outbox(_args) -> int:
    """One-shot outbox drain (run by the hook each round and by the worker
    right after writing outbox)."""
    client = make_client_from_credentials()
    sent, kept = drain_outbox(client)
    if sent or kept:
        log(f"drain-outbox: sent {sent}, kept {kept}")
    return 0


def cmd_status(_args) -> int:
    creds = load_credentials()
    print(f"credentials: {'yes' if creds else 'NO — run setup first'}")
    if creds:
        print(f"  base_url:     {creds.get('base_url')}")
        print(f"  ilink_bot_id: {creds.get('ilink_bot_id')}")
        print(f"  bot_token:    {redact(creds.get('bot_token'))}")
        print(f"  saved_at:     {creds.get('saved_at')}")
    print(f"sync_buf: {len(load_sync_buf())} chars ({'set' if load_sync_buf() else 'empty'})")
    tokens = load_context_tokens()
    print(f"cached context_tokens: {len(tokens)} user(s)")
    for user, entry in tokens.items():
        print(f"  {user}  updated {entry.get('updated_at')}")
    print(f"pending: {len(_read_jsonl(PENDING_PATH))} message(s) in data/pending.jsonl")
    print(f"outbox:  {len(_read_jsonl(OUTBOX_PATH))} message(s) in data/outbox.jsonl")
    print(f"sent log: {len(_read_jsonl(SENT_PATH))} message(s) in data/sent.jsonl")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="ilink.py",
        description="WeChat iLink (ClawBot) bridge prototype — see README.md",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("setup", help="QR-code login, save credentials to data/credentials.json")

    p_poll = sub.add_parser("poll", help="long-poll getupdates; queue inbound, send outbox")
    p_poll.add_argument("--once", action="store_true", help="one getupdates round, then exit")
    p_poll.add_argument("--daemon", action="store_true",
                        help="resident poller: hold the long-poll continuously, "
                        "write pid/heartbeat/status files, refresh typing while "
                        "work is pending (supervised by the hook watchdog)")
    p_poll.add_argument("--echo", action="store_true",
                        help="auto-reply '收到：...' (test only, no Muse needed)")
    p_poll.add_argument("--merge-window", type=float, default=None,
                        help="seconds to merge consecutive messages (default 8)")

    p_send = sub.add_parser("send", help="send one text message")
    p_send.add_argument("--to", required=True, help="e.g. xxx@im.wechat")
    p_send.add_argument("--text", required=True)
    p_send.add_argument("--context-token", default=None)

    p_pro = sub.add_parser("proactive", help="push one message using cached context_token")
    p_pro.add_argument("--to", required=True)
    p_pro.add_argument("--text", required=True)
    p_pro.add_argument("--context-token", default=None)

    p_img = sub.add_parser("send-image", help="send one image (CDN upload + sendmessage)")
    p_img.add_argument("--to", required=True, help="e.g. xxx@im.wechat")
    p_img.add_argument("--image", required=True, help="local image file path")
    p_img.add_argument("--caption", default=None, help="optional text sent first")
    p_img.add_argument("--context-token", default=None)

    p_typ = sub.add_parser("typing", help="show/clear 'typing...' indicator (best-effort)")
    p_typ.add_argument("--to", required=True, help="e.g. xxx@im.wechat")
    p_typ.add_argument("state", choices=["start", "stop"], help="start or stop")
    p_typ.add_argument("--context-token", default=None)

    sub.add_parser("drain-outbox", help="send everything in data/outbox.jsonl once, then exit")

    sub.add_parser("append-outbox", help="append one JSON row from stdin to "
                   "data/outbox.jsonl under the outbox lock (worker use only)")

    sub.add_parser("status", help="show login / queue / cached-token status (token redacted)")

    args = parser.parse_args(argv)
    try:
        if args.cmd == "setup":
            return cmd_setup(args)
        if args.cmd == "poll":
            return cmd_poll(args)
        if args.cmd == "send":
            return cmd_send(args, proactive=False)
        if args.cmd == "proactive":
            return cmd_send(args, proactive=True)
        if args.cmd == "send-image":
            return cmd_send_image(args)
        if args.cmd == "drain-outbox":
            return cmd_drain_outbox(args)
        if args.cmd == "append-outbox":
            return cmd_append_outbox(args)
        if args.cmd == "typing":
            return cmd_typing(args)
        if args.cmd == "status":
            return cmd_status(args)
    except SystemExit as e:
        # make_client_from_credentials raises SystemExit with a message.
        if e.code:
            print(e.code, file=sys.stderr)
        return 1
    except Exception:  # noqa: BLE001 — top-level guard so the poll loop's cause is visible
        traceback.print_exc()
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
