"""Collect public X previews independently of the GitHub Pages build."""

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import time

import httpx

from scraper import PublicXProfiles, USERS_FILE, _parse_users_file


def collect(users, source, client):
    accounts = {}
    for user in users:
        entries = source.fetch(user, client)
        if entries:
            accounts[user] = [{"id": entry.id, "text": entry.text} for entry in entries]
        if source.blocked:
            break
        time.sleep(1)
    return {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "accounts": accounts,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)

    users = [user for user, _, _ in _parse_users_file(USERS_FILE)]
    with httpx.Client() as client:
        snapshot = collect(users, PublicXProfiles(), client)
    accounts = snapshot["accounts"]
    if not accounts:
        raise SystemExit("No public X profiles were read; keeping the previous snapshot.")
    args.output.write_text(
        json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    count = sum(len(posts) for posts in accounts.values())
    print(f"Read {count} public post previews from {len(accounts)}/{len(users)} accounts")


if __name__ == "__main__":
    main()
