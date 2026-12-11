"""Transport public post previews through a GitHub Actions dispatch input."""

import argparse
import base64
import binascii
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import zlib

MAX_INPUT_CHARS = 55_000
MAX_UNPACKED_BYTES = 512_000


def pack(payload: bytes) -> str:
    if len(payload) > MAX_UNPACKED_BYTES:
        raise ValueError("Snapshot exceeds the size limit")
    encoded = base64.b64encode(zlib.compress(payload)).decode("ascii")
    if len(encoded) > MAX_INPUT_CHARS:
        raise ValueError("Snapshot exceeds the workflow input limit")
    return encoded


def unpack(encoded: str, users: set[str], now: datetime) -> dict:
    if not encoded or len(encoded) > MAX_INPUT_CHARS:
        raise ValueError("Invalid snapshot size")
    compressed = base64.b64decode(encoded, validate=True)
    stream = zlib.decompressobj()
    raw = stream.decompress(compressed, MAX_UNPACKED_BYTES + 1)
    if len(raw) > MAX_UNPACKED_BYTES or not stream.eof or stream.unused_data:
        raise ValueError("Invalid compressed snapshot")

    data = json.loads(raw)
    if not isinstance(data, dict) or not isinstance(data.get("accounts"), dict):
        raise ValueError("Invalid snapshot format")
    stamp = datetime.fromisoformat(data["created_at"])
    if stamp.tzinfo is None or not timedelta(minutes=-5) <= now - stamp <= timedelta(minutes=45):
        raise ValueError("Snapshot is outside the freshness window")
    accounts = data["accounts"]
    if not accounts or not accounts.keys() <= users:
        raise ValueError("Snapshot contains unknown accounts or no accounts")
    for posts in accounts.values():
        if not isinstance(posts, list) or not 1 <= len(posts) <= 10:
            raise ValueError("Invalid account post count")
        ids = set()
        for post in posts:
            if not isinstance(post, dict):
                raise ValueError("Invalid post")
            post_id = post.get("id")
            text = post.get("text")
            if not isinstance(post_id, str) or not re.fullmatch(r"[0-9]{15,19}", post_id) or post_id in ids:
                raise ValueError("Invalid or duplicate post ID")
            if not isinstance(text, str) or not text.strip() or len(text) > 2_000:
                raise ValueError("Invalid post preview")
            ids.add(post_id)
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("pack", "unpack"))
    parser.add_argument("output", type=Path)
    parser.add_argument("--input", type=Path)
    args = parser.parse_args()
    try:
        if args.mode == "pack":
            if args.input is None:
                parser.error("--input is required in pack mode")
            args.output.write_text(pack(args.input.read_bytes()), encoding="ascii")
            return
        from scraper import USERS_FILE, _parse_users_file

        users = {h for h, _, _ in _parse_users_file(USERS_FILE)}
        event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
        data = unpack(event.get("inputs", {}).get("public_snapshot", ""), users, datetime.now(timezone.utc))
        args.output.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        print(f"Validated fresh collector snapshot for {len(data['accounts'])}/{len(users)} accounts")
    except (KeyError, TypeError, ValueError, binascii.Error, zlib.error) as error:
        # Dispatch input is untrusted and may contain long or unrelated strings.
        # Keep errors independent of the supplied payload.
        raise SystemExit(f"Snapshot rejected ({type(error).__name__})") from None


if __name__ == "__main__":
    main()
