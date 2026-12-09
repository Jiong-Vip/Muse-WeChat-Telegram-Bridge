#!/usr/bin/env python3
"""Telegram Bot API helper (standalone version).

The bot token comes from the TELEGRAM_BOT_TOKEN environment variable.
Never hard-code it here and never commit it to git.

Usage:
  telegram_api.py getMe
  telegram_api.py getUpdates '{"offset": 123, "timeout": 30}'
  telegram_api.py sendMessage '{"chat_id": 123, "text": "hi"}'
  telegram_api.py sendChatAction '{"chat_id": 123, "action": "typing"}'
  telegram_api.py sendPhoto --chat-id 123 --photo /path/to.jpg [--caption "hi"]
  telegram_api.py sendVideo --chat-id 123 --video /path/to.mp4 [--caption "hi"]

Prints the Telegram JSON response. Exits 0 only when result.ok is true.

NOTE: the live deployment this was packaged from reads the token from the
Muse credential store instead of an environment variable. This file is the
standalone equivalent, so the repo works without Muse.
"""
import json
import os
import sys
import urllib.error
import urllib.request
import uuid


def _token() -> str:
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    if not token:
        print("TELEGRAM_BOT_TOKEN is not set", file=sys.stderr)
        raise SystemExit(2)
    return token


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise RuntimeError("redirect refused, verify the endpoint")


def _url(method: str) -> str:
    return f"https://api.telegram.org/bot{_token()}/{method}"


def _read(resp) -> dict:
    return json.loads(resp.read().decode("utf-8"))


def _post_json(method: str, payload: dict, timeout: int = 35) -> dict:
    url = _url(method)
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=body, method="POST")
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.build_opener(NoRedirect()).open(req, timeout=timeout) as resp:
            return _read(resp)
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read().decode("utf-8"))
        except Exception:
            return {"ok": False, "error_code": e.code, "description": str(e)}


def _post_multipart(method: str, fields: dict, file_field: str, file_path: str,
                    timeout: int = 60) -> dict:
    url = _url(method)
    boundary = uuid.uuid4().hex
    parts: list[bytes] = []
    for key, value in fields.items():
        parts.append(
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{key}"\r\n\r\n'
            f"{value}\r\n".encode("utf-8")
        )
    filename = os.path.basename(file_path)
    with open(file_path, "rb") as f:
        data = f.read()
    parts.append(
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="{file_field}"; filename="{filename}"\r\n'
        f"Content-Type: application/octet-stream\r\n\r\n".encode("utf-8")
        + data
        + f"\r\n--{boundary}--\r\n".encode("utf-8")
    )
    body = b"".join(parts)
    req = urllib.request.Request(url, data=body, method="POST")
    req.add_header("Content-Type", f"multipart/form-data; boundary={boundary}")
    try:
        with urllib.request.build_opener(NoRedirect()).open(req, timeout=timeout) as resp:
            return _read(resp)
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read().decode("utf-8"))
        except Exception:
            return {"ok": False, "error_code": e.code, "description": str(e)}


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print(__doc__)
        return 2
    method = argv[1]
    if method in ("sendPhoto", "sendVideo"):
        file_field = "photo" if method == "sendPhoto" else "video"
        file_arg = "--photo" if method == "sendPhoto" else "--video"
        chat_id = None
        media = None
        caption = None
        i = 2
        while i < len(argv):
            if argv[i] == "--chat-id":
                chat_id = argv[i + 1]
                i += 2
            elif argv[i] == file_arg:
                media = argv[i + 1]
                i += 2
            elif argv[i] == "--caption":
                caption = argv[i + 1]
                i += 2
            else:
                print(f"unknown argument: {argv[i]}", file=sys.stderr)
                return 2
        if chat_id is None or media is None:
            print(f"{method} needs --chat-id and {file_arg}", file=sys.stderr)
            return 2
        fields = {"chat_id": chat_id}
        if caption:
            fields["caption"] = caption
        result = _post_multipart(method, fields, file_field, media)
    else:
        payload = {}
        if len(argv) > 2:
            try:
                payload = json.loads(argv[2])
            except json.JSONDecodeError:
                print("second argument must be a JSON object", file=sys.stderr)
                return 2
        timeout = 35
        if method == "getUpdates":
            timeout = int(payload.get("timeout", 30)) + 10
        result = _post_json(method, payload, timeout=timeout)
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
