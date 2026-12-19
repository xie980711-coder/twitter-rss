#!/usr/bin/env python3
"""
Twitter/X user timeline → RSS from the mirror and public X profiles.

Usage:
    python3 scraper.py                      # run for all users in users.txt
    python3 scraper.py --user elonmusk      # run for single user
    python3 scraper.py --user elonmusk --verbose

Output: feeds/<user>.xml (RSS 2.0 with media: namespace)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import random
import re
import sys
import time
from urllib.parse import urljoin
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime, parsedate_to_datetime
from html import unescape
from pathlib import Path
from typing import Optional
from xml.etree import ElementTree as ET
from xml.sax.saxutils import escape

import httpx
from bs4 import BeautifulSoup

ROOT = Path(__file__).parent
FEEDS_DIR = ROOT / "feeds"
STATE_DIR = ROOT / "state"
USERS_FILE = ROOT / "users.txt"
PUBLIC_BACKFILL = ROOT / "public-backfill.json"
WORKER_URL = "https://twitter-rss-collector.xie980711.workers.dev"

XCANCEL_BASES = [
    "https://nitter.tiekoetter.com",
]
# Two timeline variants per instance give us cache-key diversity:
# /<user>           → main profile (own tweets + retweets)
# /<user>/with_replies → same + replies; cached separately by Nitter.
XCANCEL_PATHS = ["/{user}", "/{user}/with_replies"]

UAS = [
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
]

log = logging.getLogger("twrss")


@dataclass
class Media:
    kind: str  # "image" | "video"
    url: str
    poster: Optional[str] = None


@dataclass
class Entry:
    id: str                        # numeric tweet id (string)
    url: str                       # canonical x.com URL
    author_handle: str             # without @
    author_name: str
    text: str                      # plain text
    html: str                      # rendered HTML for <content:encoded>
    published: datetime            # UTC
    is_retweet: bool = False
    retweeter: Optional[str] = None   # profile user when is_retweet
    author_avatar: Optional[str] = None  # direct pbs.twimg avatar URL
    media: list[Media] = field(default_factory=list)
    quoted: Optional["Entry"] = None
    categories: list[str] = field(default_factory=list)  # hashtags + @mentions
    is_reply: bool = False
    reply_to_handle: Optional[str] = None


@dataclass
class ProfileMeta:
    handle: str
    full_name: str
    bio: str
    avatar: str  # large avatar URL (pbs.twimg orig)
    site_url: str  # x.com profile URL


def _ua() -> str:
    return random.choice(UAS)


_ANUBIS_RE = re.compile(
    r'<script id="anubis_challenge" type="application/json">(.+?)</script>', re.S
)
_ANUBIS_BASEPREFIX_RE = re.compile(
    r'<script id="anubis_base_prefix" type="application/json">(.+?)</script>', re.S
)


def _solve_anubis(challenge: dict) -> tuple[str, int]:
    """Find nonce s.t. SHA-256(randomData + nonce) has the required leading zero bits.

    Spec (Anubis fast algo, v1.25): bytes-level check —
      requiredZeroBytes = difficulty // 2 must all be 0; if difficulty is odd,
      next byte's high nibble must be 0.
    """
    import hashlib
    data: str = challenge["randomData"]
    diff: int = int(challenge.get("difficulty") or challenge.get("rules", {}).get("difficulty") or 4)
    req = diff // 2
    odd = diff % 2 != 0
    base = data.encode()
    nonce = 0
    while True:
        h = hashlib.sha256(base + str(nonce).encode()).digest()
        ok = all(h[i] == 0 for i in range(req)) and (not odd or h[req] >> 4 == 0)
        if ok:
            return h.hex(), nonce
        nonce += 1


def _anubis_pass(client: httpx.Client, base: str, html: str, original_url: str, ua: str) -> bool:
    """Solve Anubis challenge and submit; on success the client cookies are set."""
    m = _ANUBIS_RE.search(html)
    if not m:
        return False
    try:
        wrapper = json.loads(m.group(1))
    except Exception:
        return False
    rules = wrapper.get("rules") or {}
    challenge = wrapper.get("challenge") or {}
    if "difficulty" not in challenge:
        challenge["difficulty"] = rules.get("difficulty", 4)
    bp_m = _ANUBIS_BASEPREFIX_RE.search(html)
    base_prefix = ""
    if bp_m:
        try:
            base_prefix = json.loads(bp_m.group(1)) or ""
        except Exception:
            pass

    t0 = time.time()
    try:
        h, nonce = _solve_anubis(challenge)
    except Exception as e:
        log.warning(f"[anubis] solve failed: {e}")
        return False
    elapsed_ms = int((time.time() - t0) * 1000)
    log.info(f"[anubis] solved diff={challenge['difficulty']} in {elapsed_ms}ms (nonce={nonce})")

    pass_url = f"{base}{base_prefix}/.within.website/x/cmd/anubis/api/pass-challenge"
    params = {
        "id": challenge["id"],
        "response": h,
        "nonce": str(nonce),
        "redir": original_url,
        "elapsedTime": str(elapsed_ms),
    }
    try:
        r = client.get(pass_url, params=params, headers={"User-Agent": ua, "Referer": original_url},
                        timeout=20, follow_redirects=True)
        return r.status_code in (200, 302) and "Verifying your request" not in r.text and "Making sure you" not in r.text
    except Exception as e:
        log.warning(f"[anubis] pass-challenge failed: {e}")
        return False


# Bound incremental refreshes; existing XML/JSON history is merged below.
# Fetching every historical page for all users on each run exhausts mirrors.
MAX_SAFETY_PAGES = 3


def _oldest_page_date(html: str) -> Optional[datetime]:
    """Best-effort: find the oldest tweet-date on this Nitter page."""
    dates = []
    for m in re.finditer(r'tweet-date[^>]*><a[^>]*title="([^"]+)"', html):
        dt = _parse_date(m.group(1))
        if dt:
            dates.append(dt)
    return min(dates) if dates else None


def fetch_timeline_htmls(
    user: str,
    client: httpx.Client,
    *,
    max_days: Optional[int] = None,
) -> list[tuple[str, str]]:
    """Fetch cached timeline pages from the first working instance.

    max_days: stop paginating once the oldest item on the current page is older
              than this many days. None = paginate until cursor exhausts or
              MAX_SAFETY_PAGES hit.
    """
    out: list[tuple[str, str]] = []
    known_ids = set()
    for item in _existing_xml_items(user):
        match = re.search(r"/status/(\d+)", _rss_item_guid(item))
        if match:
            known_ids.add(match.group(1))
    cutoff = None
    if max_days is not None:
        cutoff = datetime.now(timezone.utc) - timedelta(days=max_days)

    for base in XCANCEL_BASES:
        for path_tmpl in XCANCEL_PATHS:
            path = path_tmpl.format(user=user)
            label_base = f"{base.split('//', 1)[1]}{path}"
            ua = _ua()

            def fetch(url: str, tag: str) -> Optional[str]:
                try:
                    r = client.get(url, headers={"User-Agent": ua}, timeout=25, follow_redirects=True)
                    text = r.text
                    if ("anubis_challenge" in text) or ("Verifying your request" in text) or ("Making sure you" in text):
                        log.info(f"[timeline] {tag}: Anubis, solving…")
                        if _anubis_pass(client, base, text, url, ua):
                            r = client.get(url, headers={"User-Agent": ua}, timeout=25, follow_redirects=True)
                            text = r.text
                    if r.status_code == 200 and 'class="timeline-item' in text:
                        log.info(f"[timeline] {tag}: OK ({len(text)}b)")
                        return text
                    log.warning(f"[timeline] {tag}: HTTP {r.status_code} no timeline ({len(text)}b)")
                except Exception as e:
                    log.warning(f"[timeline] {tag}: {e}")
                return None

            # First page
            first_url = f"{base}{path}"
            page_html = fetch(first_url, label_base)
            if not page_html:
                continue
            out.append((label_base, page_html))

            # Follow "Load more" cursor
            seen_cursors: set[str] = set()
            for p in range(1, MAX_SAFETY_PAGES + 1):
                # Once every visible tweet is already archived, older pages
                # cannot add recent posts. Preserve history without refetching it.
                soup = BeautifulSoup(page_html, "html.parser")
                page_ids = set()
                for link in soup.select(".timeline-item a.tweet-link"):
                    match = re.search(r"/status/(\d+)", link.get("href", ""))
                    if match:
                        page_ids.add(match.group(1))
                if page_ids and page_ids <= known_ids:
                    log.info(f"[timeline] {label_base}: page already archived, stop paginating")
                    break
                # Date-based cutoff: stop if the oldest tweet visible is past cutoff
                if cutoff is not None:
                    od = _oldest_page_date(page_html)
                    if od is not None and od < cutoff:
                        log.info(f"[timeline] {label_base}: reached max_days={max_days} (oldest {od.date()}), stop paginating")
                        break
                m = re.search(r'show-more[^>]*><a[^>]+href="([^"]+)"', page_html)
                if not m:
                    break
                next_rel = m.group(1).replace("&amp;", "&")
                # Detect cursor cycles (Nitter sometimes loops the last page at end of timeline)
                if next_rel in seen_cursors:
                    log.info(f"[timeline] {label_base}: cursor repeated at page {p+1}, stop")
                    break
                seen_cursors.add(next_rel)
                next_url = urljoin(f"{base}{path}", next_rel)
                page_html = fetch(next_url, f"{label_base}#p{p+1}")
                if not page_html:
                    break
                out.append((f"{label_base}#p{p+1}", page_html))
        if out:
            return out
    return out


def public_preview(user: str, post_id: str, text: str) -> Optional[Entry]:
    if not re.fullmatch(r"\d{15,19}", post_id) or not text.strip():
        return None
    published = datetime.fromtimestamp(((int(post_id) >> 22) + 1288834974657) / 1000, timezone.utc)
    if published > datetime.now(timezone.utc) + timedelta(minutes=5):
        return None
    safe_preview = escape(text).replace("\n", "<br>")
    return Entry(
        id=post_id, url=f"https://x.com/{user}/status/{post_id}",
        author_handle=user, author_name=user, text=text,
        html=f"<p>{safe_preview}</p>", published=published,
        categories=_extract_categories(text),
    )


def parse_public_x_profile(html: str, user: str) -> list[Entry]:
    """Read the original post previews X renders to logged-out visitors."""
    soup = BeautifulSoup(html, "html.parser")
    entries: dict[str, Entry] = {}
    for article in soup.select("article"):
        # The first direct post permalink belongs to this article. Links from
        # quoted/nested articles must not be attributed to the profile owner.
        post_link = None
        for link in article.select("a[href]"):
            if link.find_parent("article") is not article:
                continue
            post_link = re.fullmatch(r"/([A-Za-z0-9_]{1,15})/status/(\d{15,19})", link["href"])
            if post_link:
                break
        if not post_link or post_link[1].casefold() != user.casefold():
            continue
        body = article.select_one(".whitespace-pre-wrap")
        if body is None or body.find_parent("article") is not article:
            continue
        post_id = post_link[2]
        # This source is a preview. Keep the original permalink and escape
        # the text instead of copying HTML from the upstream page.
        entry = public_preview(user, post_id, body.get_text().strip())
        if entry:
            entries.setdefault(post_id, entry)
    return list(entries.values())


def load_public_backfill(path: Path) -> dict[str, list[dict]]:
    """Load a short-lived snapshot collected on a client that can read X."""
    if not path.is_file():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    age = datetime.now(timezone.utc) - datetime.fromisoformat(data["created_at"])
    if age < timedelta(minutes=-5) or age > timedelta(days=2):
        log.warning("[public-backfill] ignoring a snapshot outside the allowed time window")
        return {}
    return data["accounts"]


def parse_worker_profile(data: dict, user: str) -> tuple[list[Entry], datetime]:
    """Accept only recent previews collected for the requested account."""
    if not isinstance(data, dict) or data.get("user") != user:
        raise ValueError("Unexpected account")
    collected = datetime.fromisoformat(data["collected_at"].replace("Z", "+00:00"))
    age = datetime.now(timezone.utc) - collected
    if not timedelta(minutes=-2) <= age <= timedelta(minutes=15):
        raise ValueError("Invalid collection time")
    posts = data["posts"]
    if not isinstance(posts, list) or not 1 <= len(posts) <= 30:
        raise ValueError("Invalid post count")
    entries = {}
    for post in posts:
        if not isinstance(post, dict) or not isinstance(post.get("text"), str):
            raise ValueError("Invalid post")
        if not isinstance(post.get("id"), str) or len(post["text"]) > 4000:
            raise ValueError("Invalid post fields")
        # HTMLRewriter emits the original HTML entities in text chunks.
        entry = public_preview(user, post["id"], unescape(post["text"]))
        if entry is None:
            raise ValueError("Invalid post preview")
        entries[entry.id] = entry
    return list(entries.values()), collected


class FxEmbed:
    """Read public timelines when X's guest pages contain no useful posts."""

    def __init__(self):
        self.blocked = False

    def _get(self, client: httpx.Client, path: str, params=None) -> dict:
        # An intermittent backend failure must not drop an account for a
        # whole cycle. Retry once, never retry throttling or access errors.
        for attempt in range(2):
            try:
                response = client.get(
                    "https://api.fxtwitter.com/2/" + path, params=params,
                    headers={"User-Agent": "twitter-rss/1.0 (https://github.com/xie980711-coder/twitter-rss)"},
                    timeout=15, follow_redirects=False,
                )
                if attempt or response.status_code not in (500, 502, 503, 504):
                    break
            except httpx.TransportError:
                if attempt:
                    raise
            log.info("[fxembed] transient failure, retrying once")
            time.sleep(random.uniform(2, 4))
        if response.status_code in (403, 429):
            self.blocked = True
        response.raise_for_status()
        data = response.json()
        if not isinstance(data, dict) or data.get("code", 200) != 200:
            raise ValueError("Unexpected API response")
        return data

    def _author_id(self, client: httpx.Client, user: str, post_id: str) -> str:
        # Handle resolution can return 404 for valid accounts. Only use a
        # numeric ID if an archived permalink still identifies this author.
        data = self._get(client, f"status/{post_id}")
        post = data.get("status") or data.get("tweet") or data
        author = post["author"]
        uid = str(author["id"])
        if (str(post["id"]) != post_id or author["screen_name"].casefold() != user.casefold()
                or not re.fullmatch(r"[0-9]{1,20}", uid)):
            raise ValueError("Unverified account ID")
        return uid

    def fetch(self, user: str, client: httpx.Client) -> list[Entry]:
        if self.blocked or not re.fullmatch(r"[A-Za-z0-9_]{1,15}", user):
            return []
        pattern = re.compile(rf"https://x\.com/{re.escape(user)}/status/([0-9]{{15,19}})", re.I)
        latest = max((int(m[1]) for item in _existing_xml_items(user)
                      if (m := pattern.fullmatch(_rss_item_guid(item)))), default=0)
        profile = user
        params = {"count": 20, "with_replies": "true"}
        entries = {}
        try:
            for page in range(5):
                try:
                    data = self._get(client, f"profile/{profile}/statuses", params)
                except httpx.HTTPStatusError as exc:
                    if page or not latest or exc.response.status_code not in (404, 500, 502, 503, 504):
                        raise
                    profile = "id:" + self._author_id(client, user, str(latest))
                    data = self._get(client, f"profile/{profile}/statuses", params)
                rows = data["results"]
                if not isinstance(rows, list):
                    raise ValueError("Unexpected timeline")
                own_ids = []
                for row in rows:
                    # Conversation parents, replies and reposts share this page.
                    if (row.get("type") != "status" or row.get("reposted_by")
                            or (row.get("author") or {}).get("screen_name", "").casefold() != user.casefold()):
                        continue
                    post_id = str(row.get("id"))
                    if not re.fullmatch(r"[0-9]{15,19}", post_id):
                        continue
                    own_ids.append(int(post_id))
                    if row.get("replying_to") or not isinstance(row.get("text"), str):
                        continue
                    text = row["text"].strip()
                    if len(text) > 50000 or re.search(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ufffe\uffff]", text):
                        continue
                    entry = public_preview(user, post_id, text)
                    if entry:
                        entries[entry.id] = entry
                # A busy account can fill the first page entirely with replies.
                if entries and (not latest or any(i <= latest for i in own_ids)):
                    break
                cursor = (data.get("cursor") or {}).get("bottom")
                if not rows or not isinstance(cursor, str) or not cursor or cursor == params.get("cursor"):
                    break
                params["cursor"] = cursor
        except httpx.HTTPStatusError as exc:
            log.warning("[fxembed] %s: HTTP %s", user, exc.response.status_code)
            return []
        except (httpx.HTTPError, AttributeError, KeyError, TypeError, ValueError) as exc:
            log.warning("[fxembed] %s: %s", user, type(exc).__name__)
            return []
        log.info("[fxembed] %s: %s original posts read", user, len(entries))
        return list(entries.values())


class PublicXProfiles:
    """Keep the two sources independent and stop each if rate limited."""

    def __init__(self, *, cloudflare=False):
        self.cloudflare = cloudflare
        self.collected_at = None
        self.blocked = False
        self.fallback = FxEmbed() if cloudflare else None
        self.source = None
        self.worker_errors = 0
        self.worker_skips = 0

    def fetch(self, user: str, client: httpx.Client) -> list[Entry]:
        self.collected_at = None
        self.source = None
        # A failing worker used to add 34 failed requests to every run.
        # Prefer the fallback only for this run, after consecutive service
        # failures. If it cannot serve this account, still try the worker.
        if self.fallback and self.worker_errors >= 3 and not self.fallback.blocked:
            entries = self._secondary(user, client)
            if entries:
                self.worker_skips += 1
                return entries
            return self._read_primary(user, client)
        entries = self._read_primary(user, client)
        if entries or not self.fallback:
            return entries
        return self._secondary(user, client)

    def _secondary(self, user: str, client: httpx.Client) -> list[Entry]:
        entries = self.fallback.fetch(user, client)
        if entries:
            self.source = "fxembed"
            self.collected_at = datetime.now(timezone.utc)
        return entries

    def _read_primary(self, user: str, client: httpx.Client) -> list[Entry]:
        entries = self._primary(user, client)
        if entries:
            self.source = "cloudflare" if self.cloudflare else "direct"
        return entries

    def _primary(self, user: str, client: httpx.Client) -> list[Entry]:
        if self.blocked:
            return []
        url = f"{WORKER_URL}/{user}.json" if self.cloudflare else f"https://x.com/{user}"
        try:
            response = client.get(
                url, headers={} if self.cloudflare else {"User-Agent": "Mozilla/5.0"},
                timeout=15 if self.cloudflare else 8, follow_redirects=False,
            )
        except httpx.HTTPError as exc:
            if self.cloudflare:
                self.worker_errors += 1
            log.warning("[public-x] %s: %s", user, type(exc).__name__)
            return []
        if self.cloudflare:
            self.worker_errors = self.worker_errors + 1 if response.is_server_error else 0
        if response.status_code in (403, 429):
            self.blocked = True
            log.warning("[public-x] HTTP %s; stopping direct requests for this run", response.status_code)
            return []
        if response.status_code != 200:
            log.warning("[public-x] %s: HTTP %s", user, response.status_code)
            return []
        if self.cloudflare:
            try:
                entries, self.collected_at = parse_worker_profile(response.json(), user)
            except (AttributeError, KeyError, TypeError, ValueError) as error:
                log.warning("[cloudflare] %s: invalid response (%s)", user, type(error).__name__)
                return []
            log.info("[cloudflare] %s: %s original posts collected at %s",
                     user, len(entries), self.collected_at.isoformat())
            return entries
        entries = parse_public_x_profile(response.text, user)
        log.info("[public-x] %s: %s guest posts read", user, len(entries))
        return entries


_DATE_RE = re.compile(r"([A-Za-z]{3}) (\d{1,2}), (\d{4}) · (\d{1,2}):(\d{2}) ([AP]M) UTC")
_MONTHS = {"Jan":1,"Feb":2,"Mar":3,"Apr":4,"May":5,"Jun":6,"Jul":7,"Aug":8,"Sep":9,"Oct":10,"Nov":11,"Dec":12}


def _parse_date(title: str) -> Optional[datetime]:
    m = _DATE_RE.match(title.strip())
    if not m:
        return None
    mon, d, y, hh, mm, ampm = m.groups()
    h = int(hh) % 12 + (12 if ampm == "PM" else 0)
    return datetime(int(y), _MONTHS[mon], int(d), h, int(mm), tzinfo=timezone.utc)


def _clean_xcancel_url(u: str) -> str:
    """Strip xcancel proxy prefixes; return direct pbs.twimg / video.twimg URL when possible."""
    if not u:
        return u
    import urllib.parse
    # Strip any Nitter proxy host prefix first so we handle both absolute and path-only forms.
    # e.g. "http://nitter.tiekoetter.com/pic/pbs.twimg.com%2Fprofile_images%2F..." → "/pic/..."
    nitter_host = re.match(r"^https?://[^/]*(?:xcancel|nitter|tiekoetter)[^/]*(/.*)$", u)
    if nitter_host:
        u = nitter_host.group(1)
    # Already a real twimg / pbs URL → keep as-is
    if u.startswith("http") and ("twimg.com" in u or "pbs.twimg" in u):
        return u
    # Nitter proxy formats:
    #   /pic/<encoded>                    → pbs.twimg.com
    #   /pic/orig/<encoded>               → original quality
    #   /video/<sig>/video.twimg.com/...  → video.twimg.com
    for prefix in ("/pic/orig/", "/pic/"):
        if u.startswith(prefix):
            rest = urllib.parse.unquote(u[len(prefix):])
            if rest.startswith("http"):
                return rest
            if rest.startswith(("pbs.twimg.com/", "video.twimg.com/", "abs.twimg.com/")):
                return "https://" + rest
            # path-only like "media/..." / "profile_images/..." / "ext_tw_video_thumb/..."
            return "https://pbs.twimg.com/" + rest
    m = re.search(r"/video/[^/]+/(video\.twimg\.com/.+)$", u)
    if m:
        return "https://" + m.group(1)
    # Other absolute URLs (rare): keep
    if u.startswith("http"):
        return u
    return u


def _absolutize(base: str, u: str) -> str:
    if u.startswith("http"):
        return u
    if u.startswith("/"):
        return base + u
    return u


def _hq_avatar(url: str) -> str:
    """Upgrade profile image to a large variant (Twitter serves _400x400; _bigger = 73px)."""
    if not url:
        return url
    # Normalize to 400x400 quality for RSS header
    return re.sub(r"_(normal|bigger|mini|x96|400x400)\.(jpg|jpeg|png|webp)", r"_400x400.\2", url)


def parse_profile_meta(html: str, profile_user: str) -> ProfileMeta:
    soup = BeautifulSoup(html, "html.parser")
    og = soup.find("meta", attrs={"property": "og:image"})
    avatar = og["content"] if og and og.get("content") else ""
    fullname_el = soup.select_one("a.profile-card-fullname")
    full_name = fullname_el.get_text(strip=True) if fullname_el else profile_user
    bio_el = soup.select_one("div.profile-bio")
    bio = bio_el.get_text(" ", strip=True) if bio_el else ""
    return ProfileMeta(
        handle=profile_user,
        full_name=full_name,
        bio=bio or f"@{profile_user} on X",
        avatar=_hq_avatar(_clean_xcancel_url(avatar)),
        site_url=f"https://x.com/{profile_user}",
    )


def _extract_categories(text: str) -> list[str]:
    tags = re.findall(r"#(\w{1,50})", text)
    mentions = re.findall(r"@(\w{1,15})", text)
    out: list[str] = []
    seen = set()
    for t in tags + mentions:
        k = t.lower()
        if k in seen:
            continue
        seen.add(k)
        out.append(t)
    return out[:10]


def parse_xcancel_html(html: str, profile_user: str) -> list[Entry]:
    soup = BeautifulSoup(html, "html.parser")
    entries: list[Entry] = []
    for item in soup.select("div.timeline-item"):
        # skip "show more" etc
        tl = item.select_one("a.tweet-link")
        if not tl or not tl.get("href"):
            continue
        href = tl["href"]  # /screen_name/status/ID#m
        m = re.match(r"^/([^/]+)/status/(\d+)", href)
        if not m:
            continue
        author_handle, tid = m.group(1), m.group(2)

        is_rt = item.select_one("div.retweet-header") is not None
        # Reply detection: Nitter shows `<div class="replying-to">Replying to @<user></div>`
        # in the body of any reply tweet. Make sure we don't pick up one nested
        # inside a quoted tweet (which we shouldn't classify as a reply).
        is_reply = False
        reply_to_handle: Optional[str] = None
        rep_el = item.select_one("div.replying-to")
        if rep_el and not rep_el.find_parent("div", class_="quote"):
            is_reply = True
            rep_a = rep_el.select_one("a")
            if rep_a and rep_a.get_text(strip=True).startswith("@"):
                reply_to_handle = rep_a.get_text(strip=True).lstrip("@")
        fullname_el = item.select_one("a.fullname")
        author_name = fullname_el.get_text(strip=True) if fullname_el else author_handle
        avatar_img = item.select_one("a.tweet-avatar img")
        author_avatar = (
            _hq_avatar(_clean_xcancel_url(avatar_img["src"]))
            if avatar_img and avatar_img.get("src") else None
        )

        date_el = item.select_one("span.tweet-date a")
        pub = _parse_date(date_el.get("title", "")) if date_el else None
        if not pub:
            pub = datetime.now(timezone.utc)

        content_el = item.select_one("div.tweet-content")
        text = content_el.get_text("\n", strip=True) if content_el else ""

        media: list[Media] = []
        # images
        for img in item.select("div.attachments a.still-image img, div.attachments img"):
            src = img.get("src") or ""
            # prefer orig via parent <a href>
            parent = img.find_parent("a")
            if parent and parent.get("href"):
                src = parent["href"]
            src = _clean_xcancel_url(src)
            if src and "twimg.com" in src:
                # upgrade ?name=small to ?name=orig
                src = re.sub(r"([?&])name=[^&]+", r"\1name=orig", src)
                if "name=" not in src and "?" not in src:
                    src += "?name=orig"
                media.append(Media("image", src))
        # videos
        for vid in item.select("video"):
            poster = _clean_xcancel_url(vid.get("poster") or "")
            src_el = vid.select_one("source")
            if src_el and src_el.get("src"):
                vurl = _clean_xcancel_url(src_el["src"])
                if "twimg.com" in vurl:
                    media.append(Media("video", vurl, poster=poster if "twimg.com" in poster else None))
            elif poster and "twimg.com" in poster:
                # gif fallback
                media.append(Media("image", poster))

        # quoted tweet (best-effort: pull text + link)
        quoted: Optional[Entry] = None
        q = item.select_one("div.quote")
        if q:
            qlink = q.select_one("a.quote-link")
            qtext_el = q.select_one("div.quote-text")
            quser_el = q.select_one("a.username")
            qfull_el = q.select_one("a.fullname")
            qhref = qlink.get("href") if qlink else None
            qm = re.match(r"^/([^/]+)/status/(\d+)", qhref) if qhref else None
            if qm:
                qmedia: list[Media] = []
                for img in q.select("img"):
                    src = img.get("src") or ""
                    src = _clean_xcancel_url(src)
                    if "twimg.com" in src:
                        qmedia.append(Media("image", src))
                for vid in q.select("video"):
                    poster = _clean_xcancel_url(vid.get("poster") or "")
                    src_el = vid.select_one("source")
                    vurl = _clean_xcancel_url(src_el["src"]) if src_el and src_el.get("src") else ""
                    if vurl and "twimg.com" in vurl:
                        qmedia.append(Media("video", vurl, poster=poster if "twimg.com" in poster else None))
                quoted = Entry(
                    id=qm.group(2),
                    url=f"https://x.com/{qm.group(1)}/status/{qm.group(2)}",
                    author_handle=qm.group(1),
                    author_name=qfull_el.get_text(strip=True) if qfull_el else qm.group(1),
                    text=qtext_el.get_text("\n", strip=True) if qtext_el else "",
                    html="",
                    published=datetime.now(timezone.utc),
                    media=qmedia,
                )

        e = Entry(
            id=tid,
            url=f"https://x.com/{author_handle}/status/{tid}",
            author_handle=author_handle,
            author_name=author_name,
            text=text,
            html="",
            published=pub,
            is_retweet=is_rt,
            retweeter=profile_user if is_rt else None,
            author_avatar=author_avatar,
            media=media,
            quoted=quoted,
            categories=_extract_categories(text + " " + (quoted.text if quoted else "")),
            is_reply=is_reply,
            reply_to_handle=reply_to_handle,
        )
        e.html = render_html(e)
        entries.append(e)
    return entries


def render_html(e: Entry) -> str:
    parts: list[str] = []
    if e.is_retweet:
        parts.append(f'<p><em>🔁 @{e.retweeter} retweeted</em></p>')
    # author row with avatar
    avatar_img = ""
    if e.author_avatar:
        avatar_img = (f'<img src="{escape(e.author_avatar)}" alt="" width="32" height="32" '
                      f'style="border-radius:50%;vertical-align:middle;margin-right:6px"/>')
    parts.append(
        f'<p>{avatar_img}<strong>{escape(e.author_name)}</strong> '
        f'(<a href="https://x.com/{e.author_handle}">@{e.author_handle}</a>)</p>'
    )
    if e.text:
        # convert \n to <br>
        safe = escape(e.text).replace("\n", "<br>")
        # autolink bare https URLs
        safe = re.sub(r'(https?://[^\s<]+)', r'<a href="\1">\1</a>', safe)
        parts.append(f'<p>{safe}</p>')
    for m in e.media:
        if m.kind == "image":
            parts.append(f'<p><img src="{escape(m.url)}" style="max-width:100%"/></p>')
        elif m.kind == "video":
            poster_attr = f' poster="{escape(m.poster)}"' if m.poster else ""
            parts.append(
                f'<p><video controls{poster_attr} style="max-width:100%">'
                f'<source src="{escape(m.url)}" type="video/mp4"/>'
                f'Your reader does not support video. <a href="{escape(m.url)}">Download</a>'
                f'</video></p>'
            )
    if e.quoted:
        q = e.quoted
        qparts = [f'<blockquote><p><strong>{escape(q.author_name)}</strong> '
                  f'(<a href="https://x.com/{q.author_handle}">@{q.author_handle}</a>):</p>']
        if q.text:
            qparts.append(f'<p>{escape(q.text).replace(chr(10), "<br>")}</p>')
        for m in q.media:
            if m.kind == "image":
                qparts.append(f'<p><img src="{escape(m.url)}" style="max-width:100%"/></p>')
            elif m.kind == "video":
                qparts.append(f'<p><a href="{escape(m.url)}">[video]</a></p>')
        qparts.append(f'<p><a href="{q.url}">View quoted tweet →</a></p></blockquote>')
        parts.append("".join(qparts))
    parts.append(f'<p><a href="{e.url}">View on X →</a></p>')
    return "\n".join(parts)


def _plain_summary(text: str, limit: int = 240) -> str:
    s = text.strip().replace("\n", " ")
    return s[: limit - 1] + "…" if len(s) > limit else s


PAGES_BASE = "https://xie980711-coder.github.io/twitter-rss"


def build_rss(profile: ProfileMeta, entries: list[Entry]) -> bytes:
    """Folo-flavored RSS 2.0: feed <image>, <content:encoded>, <dc:creator>, <category>, <ttl>
    plus atom:self + syndication module to hint aggressive polling."""
    NS_CONTENT = "http://purl.org/rss/1.0/modules/content/"
    NS_DC = "http://purl.org/dc/elements/1.1/"
    NS_ATOM = "http://www.w3.org/2005/Atom"
    NS_SY = "http://purl.org/rss/1.0/modules/syndication/"
    ET.register_namespace("content", NS_CONTENT)
    ET.register_namespace("dc", NS_DC)
    ET.register_namespace("atom", NS_ATOM)
    ET.register_namespace("sy", NS_SY)

    rss = ET.Element("rss", attrib={"version": "2.0"})
    ch = ET.SubElement(rss, "channel")
    title = f"{profile.full_name} (@{profile.handle}) on X"
    ET.SubElement(ch, "title").text = title
    ET.SubElement(ch, "link").text = profile.site_url
    ET.SubElement(ch, "description").text = profile.bio
    # atom:self — tells aggregators the canonical feed URL (best-practice for RSS 2.0)
    ET.SubElement(ch, f"{{{NS_ATOM}}}link", attrib={
        "href": f"{PAGES_BASE}/{profile.handle}.xml",
        "rel": "self",
        "type": "application/rss+xml",
    })
    ET.SubElement(ch, "language").text = "en"
    ET.SubElement(ch, "ttl").text = "15"
    # syndication module — honored by more aggregators than <ttl>
    ET.SubElement(ch, f"{{{NS_SY}}}updatePeriod").text = "hourly"
    ET.SubElement(ch, f"{{{NS_SY}}}updateFrequency").text = "4"  # 4 per hour = every 15 min
    ET.SubElement(ch, "lastBuildDate").text = format_datetime(datetime.now(timezone.utc))
    ET.SubElement(ch, "pubDate").text = format_datetime(datetime.now(timezone.utc))
    # feed-level avatar (Folo reads <image><url>)
    if profile.avatar:
        img_el = ET.SubElement(ch, "image")
        ET.SubElement(img_el, "url").text = profile.avatar
        ET.SubElement(img_el, "title").text = title
        ET.SubElement(img_el, "link").text = profile.site_url

    for e in entries:
        it = ET.SubElement(ch, "item")
        it_title = _plain_summary(e.text, 120) or f"Tweet {e.id}"
        if e.is_retweet:
            it_title = f"🔁 RT @{e.author_handle}: {it_title}"
        ET.SubElement(it, "title").text = it_title
        ET.SubElement(it, "link").text = e.url
        ET.SubElement(it, "guid", isPermaLink="true").text = e.url
        ET.SubElement(it, "pubDate").text = format_datetime(e.published)
        # Folo reads <dc:creator>
        ET.SubElement(it, f"{{{NS_DC}}}creator").text = f"{e.author_name} (@{e.author_handle})"
        # Plain text summary for <description>, rich HTML for <content:encoded>
        ET.SubElement(it, "description").text = _plain_summary(e.text, 280) or it_title
        ET.SubElement(it, f"{{{NS_CONTENT}}}encoded").text = e.html
        for cat in e.categories:
            ET.SubElement(it, "category").text = cat
        # First media as <enclosure> (Folo RSS parser only reads one enclosure)
        if e.media:
            m0 = e.media[0]
            mime = "video/mp4" if m0.kind == "video" else "image/jpeg"
            ET.SubElement(it, "enclosure", attrib={
                "url": m0.url, "type": mime, "length": "0",
            })
    ET.indent(rss, space="  ")
    return b'<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(rss, encoding="utf-8")


def build_json_feed(profile: ProfileMeta, entries: list[Entry]) -> bytes:
    """JSON Feed 1.1 — Folo reads per-item authors with avatar. Great for retweets."""
    items = []
    for e in entries:
        authors = [{
            "name": f"{e.author_name} (@{e.author_handle})",
            "url": f"https://x.com/{e.author_handle}",
        }]
        if e.author_avatar:
            authors[0]["avatar"] = e.author_avatar
        item = {
            "id": e.url,
            "url": e.url,
            "title": _plain_summary(e.text, 120) or f"Tweet {e.id}",
            "content_html": e.html,
            "summary": _plain_summary(e.text, 280),
            "date_published": e.published.isoformat().replace("+00:00", "Z"),
            "authors": authors,
            "tags": e.categories or None,
        }
        if e.is_retweet:
            item["title"] = f"🔁 RT @{e.author_handle}: {item['title']}"
        # media (Folo JSON Feed reads top-level `image` as photo)
        imgs = [m for m in e.media if m.kind == "image"]
        if imgs:
            item["image"] = imgs[0].url
        attachments = []
        for m in e.media:
            attachments.append({
                "url": m.url,
                "mime_type": "video/mp4" if m.kind == "video" else "image/jpeg",
            })
        if attachments:
            item["attachments"] = attachments
        items.append({k: v for k, v in item.items() if v is not None})
    feed = {
        "version": "https://jsonfeed.org/version/1.1",
        "title": f"{profile.full_name} (@{profile.handle}) on X",
        "home_page_url": profile.site_url,
        "feed_url": f"{PAGES_BASE}/{profile.handle}.json",
        "description": profile.bio,
        "icon": profile.avatar,
        "language": "en",
        "authors": [{
            "name": profile.full_name,
            "url": profile.site_url,
            "avatar": profile.avatar,
        }],
        "items": items,
    }
    return json.dumps(feed, ensure_ascii=False, indent=2).encode("utf-8")


def load_state(user: str) -> dict:
    p = STATE_DIR / f"{user}.json"
    if p.exists():
        return json.loads(p.read_text())
    return {"seen_ids": []}


def save_state(user: str, state: dict) -> None:
    (STATE_DIR / f"{user}.json").write_text(json.dumps(state, indent=2))


# How many historical items to keep per feed. twscraper backfill can yield
# 2000+ for older users (karpathy goes back to 2017). Bump high so incremental
# scraper runs don't truncate the deep history exported from tweets.db.
MAX_ITEMS_PER_FEED = 5000


def _existing_xml_items(user: str) -> list:
    """Parse existing <item> elements from the previous feed file, if any.
    Returns raw ET.Element list so we can splice them back without re-parsing
    all the HTML content."""
    p = FEEDS_DIR / f"{user}.xml"
    if not p.exists():
        return []
    try:
        tree = ET.parse(p)
        ch = tree.getroot().find("channel")
        return list(ch.findall("item")) if ch is not None else []
    except Exception as e:
        log.warning(f"{user}: could not read existing xml ({e}); starting fresh")
        return []


def _existing_json_items(user: str) -> list[dict]:
    p = FEEDS_DIR / f"{user}.json"
    if not p.exists():
        return []
    try:
        return json.loads(p.read_text(encoding="utf-8")).get("items", []) or []
    except Exception as e:
        log.warning(f"{user}: could not read existing json ({e}); starting fresh")
        return []


def _rss_item_guid(it) -> str:
    g = it.findtext("guid") or it.findtext("link") or ""
    return g.strip()


def _rss_item_pubdate(it):
    from email.utils import parsedate_to_datetime
    try:
        return parsedate_to_datetime(it.findtext("pubDate") or "")
    except Exception:
        return datetime.min.replace(tzinfo=timezone.utc)


def _build_merged_rss(profile: ProfileMeta, new_entries: list[Entry],
                     old_items: list, limit: int = MAX_ITEMS_PER_FEED) -> bytes:
    """Build RSS where new_entries union with old_items (by GUID), top `limit` by pubDate."""
    fresh_bytes = build_rss(profile, new_entries)
    tree = ET.fromstring(fresh_bytes)
    channel = tree.find("channel")
    new_items = list(channel.findall("item"))
    new_guids = {_rss_item_guid(it) for it in new_items}

    # Preserve historical items not re-emitted in this run
    preserved = [it for it in old_items if _rss_item_guid(it) and _rss_item_guid(it) not in new_guids]
    merged = new_items + preserved
    merged.sort(key=_rss_item_pubdate, reverse=True)
    merged = merged[:limit]

    for it in channel.findall("item"):
        channel.remove(it)
    for it in merged:
        channel.append(it)
    ET.indent(tree, space="  ")
    return b'<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(tree, encoding="utf-8")


def _build_merged_json(profile: ProfileMeta, new_entries: list[Entry],
                      old_items: list[dict], limit: int = MAX_ITEMS_PER_FEED) -> bytes:
    fresh_bytes = build_json_feed(profile, new_entries)
    feed = json.loads(fresh_bytes)
    new_ids = {it.get("id") for it in feed["items"]}
    preserved = [it for it in old_items if it.get("id") and it.get("id") not in new_ids]
    merged = feed["items"] + preserved
    # sort desc by date_published
    def dkey(it):
        from email.utils import parsedate_to_datetime
        try:
            return datetime.fromisoformat(it["date_published"].replace("Z", "+00:00"))
        except Exception:
            return datetime.min.replace(tzinfo=timezone.utc)
    merged.sort(key=dkey, reverse=True)
    feed["items"] = merged[:limit]
    return json.dumps(feed, ensure_ascii=False, indent=2).encode("utf-8")


_OLD_REPLY_SHORT_LIMIT = 30  # chars
_AVATAR_IMG_HINT = "profile_images"


def _looks_like_old_reply_html(content: str, title: str, description: str) -> bool:
    """Heuristic for items written by earlier scraper versions that lacked is_reply.

    Drop only when ALL of these hold:
      - not a retweet (title doesn't start with the 🔁 RT prefix)
      - no quoted tweet (<blockquote> absent)
      - description ≤ 30 chars (short reaction text)
      - no media beyond the avatar (no non-avatar <img>, no <video>)
    This catches one-word reactions like 'True' / '💯' / 'Yeah' which are
    almost always replies on Elon's timeline. We deliberately keep short items
    that include media — they may be product-photo posts rather than replies.
    """
    if title.startswith("🔁"):
        return False
    if "<blockquote>" in content:
        return False
    if len(description.strip()) > _OLD_REPLY_SHORT_LIMIT:
        return False
    if "<video" in content:
        return False
    imgs = re.findall(r'<img[^>]+src="([^"]+)"', content)
    if any(_AVATAR_IMG_HINT not in u for u in imgs):
        return False
    return True


def _filter_old_xml_replies(items: list) -> list:
    NS_CONTENT = "{http://purl.org/rss/1.0/modules/content/}encoded"
    kept = []
    dropped = 0
    for it in items:
        title = (it.findtext("title") or "")
        desc = (it.findtext("description") or "")
        content = it.findtext(NS_CONTENT) or ""
        if _looks_like_old_reply_html(content, title, desc):
            dropped += 1
            continue
        kept.append(it)
    if dropped:
        log.info(f"  filtered {dropped} historical reply-like items from XML")
    return kept


def _filter_old_json_replies(items: list[dict]) -> list[dict]:
    kept = []
    dropped = 0
    for it in items:
        title = it.get("title") or ""
        desc = it.get("summary") or ""
        content = it.get("content_html") or ""
        if _looks_like_old_reply_html(content, title, desc):
            dropped += 1
            continue
        kept.append(it)
    if dropped:
        log.info(f"  filtered {dropped} historical reply-like items from JSON")
    return kept


def process_user(
    user: str,
    client: httpx.Client,
    *,
    max_days: Optional[int] = None,
    no_replies: bool = False,
    public_source: Optional[PublicXProfiles] = None,
    public_only: bool = False,
    public_backfill: Optional[list[dict]] = None,
    verified_snapshot: bool = False,
    outcome: Optional[dict] = None,
) -> bool:
    htmls = [] if public_only else fetch_timeline_htmls(user, client, max_days=max_days)
    profile: Optional[ProfileMeta] = None
    entries: list[Entry] = []
    if htmls:
        # Use the main profile page (not /with_replies) for profile metadata
        profile_html = next((h for lbl, h in htmls if "/with_replies" not in lbl), htmls[0][1])
        profile = parse_profile_meta(profile_html, user)
        # Merge entries across all fetched pages; dedupe by tweet id,
        # keep the first occurrence (earliest source wins, but content is identical).
        by_id: dict[str, Entry] = {}
        per_source: list[int] = []
        for lbl, h in htmls:
            n_before = len(by_id)
            for e in parse_xcancel_html(h, user):
                if e.id not in by_id:
                    by_id[e.id] = e
            per_source.append(len(by_id) - n_before)
        entries = list(by_id.values())
        log.info(
            f"{user}: scraped {len(entries)} entries from {len(htmls)} sources "
            f"(per-source new: {per_source})"
        )
    public_entries = public_source.fetch(user, client) if public_source else []
    source = public_source.source if public_source else None
    if outcome is not None:
        outcome.update(
            source=source,
            direct_posts=0 if source == "fxembed" else len(public_entries),
            fxembed_posts=len(public_entries) if source == "fxembed" else 0,
            mirror_posts=len(entries),
            provided_posts=len(public_backfill or []) if verified_snapshot else 0,
            added_posts=0,
        )
    if not entries and not public_entries and not public_backfill:
        log.warning(f"{user}: 0 entries parsed")
        return False
    if profile is None:
        profile = ProfileMeta(
            handle=user, full_name=f"@{user}", bio=f"@{user} on X",
            avatar="", site_url=f"https://x.com/{user}",
        )

    if no_replies:
        before = len(entries)
        entries = [e for e in entries if not e.is_reply]
        log.info(f"{user}: filtered {before - len(entries)} replies (no_replies=1), kept {len(entries)}")

    # Merge with prior feed contents so history accumulates across runs.
    old_xml_items = _existing_xml_items(user)
    old_json_items = _existing_json_items(user)
    if no_replies:
        old_xml_items = _filter_old_xml_replies(old_xml_items)
        old_json_items = _filter_old_json_replies(old_json_items)

    archived_xml_ids = {
        match[1] for item in old_xml_items
        if (match := re.search(r"/status/(\d+)", _rss_item_guid(item)))
    }
    archived_json_ids = {
        match[1] for item in old_json_items
        if (match := re.search(r"/status/(\d+)", str(item.get("id", ""))))
    }
    mirrored_ids = {entry.id for entry in entries}
    archived_ids = archived_xml_ids & archived_json_ids
    newest = max(map(int, archived_ids), default=0)
    # Allow late arrivals, but don't import old posts just because a new
    # provider exposes a different slice of the timeline.
    recent = datetime.now(timezone.utc) - timedelta(days=1)
    # Keep rich mirror/history versions of known posts. The public page only
    # supplies a text preview, and only absent posts need that preview.
    public_additions = [
        entry for entry in public_entries
        if entry.id not in mirrored_ids
        and entry.id not in archived_ids
        and (source != "fxembed" or int(entry.id) > newest or entry.published >= recent)
    ]
    picked_ids = mirrored_ids | {entry.id for entry in public_additions}
    backfill_count = 0
    for row in public_backfill or []:
        post_id = row["id"]
        if post_id in picked_ids or post_id in (archived_xml_ids & archived_json_ids):
            continue
        entry = public_preview(user, post_id, row["text"])
        if entry:
            public_additions.append(entry)
            picked_ids.add(post_id)
            backfill_count += 1
    if backfill_count:
        log.info("[public-backfill] %s: %s missing original posts", user, backfill_count)
    entries.extend(public_additions)
    log.info("[public-x] %s: %s preview posts to merge", user, len(public_additions))
    checked = public_entries or (verified_snapshot and public_backfill)
    if not entries and checked and old_xml_items and old_json_items:
        log.info("%s: public profile checked; all visible posts already archived", user)
        return True
    if not entries:
        return False
    entries.sort(key=lambda e: e.published, reverse=True)
    new_batch = entries[:MAX_ITEMS_PER_FEED]

    xml = _build_merged_rss(profile, new_batch, old_xml_items)
    (FEEDS_DIR / f"{user}.xml").write_bytes(xml)
    js = _build_merged_json(profile, new_batch, old_json_items)
    (FEEDS_DIR / f"{user}.json").write_bytes(js)

    # Count for log
    try:
        total_after = len(ET.fromstring(xml).find("channel").findall("item"))
    except Exception:
        total_after = -1
    log.info(
        f"{user}: wrote feed ({total_after} total items, "
        f"{len(new_batch)} from this scrape, {len(old_xml_items)} previously)"
    )

    st = load_state(user)
    ids = [e.id for e in entries]
    new_ids = [i for i in ids if i not in st["seen_ids"]]
    st["seen_ids"] = (new_ids + st["seen_ids"])[:1000]
    save_state(user, st)
    added = len({e.id for e in new_batch} - (archived_xml_ids | archived_json_ids))
    if outcome is not None:
        outcome["added_posts"] = added
    log.info("%s: %s previously unseen post IDs", user, added)
    return True


def feed_revision(user: str) -> Optional[str]:
    """Digest the published JSON bytes, including late arrivals and edits."""
    path = FEEDS_DIR / f"{user}.json"
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None


def _parse_users_file(path: Path) -> list[tuple[str, Optional[int], bool]]:
    """Parse users.txt lines; each returns (handle, max_days_or_None, no_replies).

    Supported lines:
      elonmusk                          # default: no day cap, paginate until safety limit
      elonmusk max_days=730             # stop paginating past this age
      elonmusk no_replies               # drop reply tweets (incl. self-threads)
      elonmusk max_days=730 no_replies  # both
      # any comment
    """
    out: list[tuple[str, Optional[int], bool]] = []
    for raw in path.read_text().splitlines():
        ln = raw.strip()
        if not ln or ln.startswith("#"):
            continue
        parts = ln.split()
        handle = parts[0].lstrip("@")
        max_days: Optional[int] = None
        no_replies = False
        for p in parts[1:]:
            if p.startswith("max_days="):
                try: max_days = int(p.split("=", 1)[1])
                except ValueError: pass
            elif p == "no_replies":
                no_replies = True
        out.append((handle, max_days, no_replies))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--user", help="single handle (overrides users.txt)")
    ap.add_argument("--max-days", type=int, default=None,
                    help="override: only scrape items newer than N days")
    ap.add_argument("--no-replies", action="store_true",
                    help="override: drop reply tweets for this run (incl. self-threads)")
    ap.add_argument("--verbose", "-v", action="store_true")
    source = ap.add_mutually_exclusive_group()
    source.add_argument("--cloudflare", action="store_true",
                        help="use the project's Cloudflare Worker with FxEmbed as fallback")
    source.add_argument("--public-only", action="store_true",
                    help="read logged-out X profiles without contacting the mirror")
    source.add_argument("--snapshot-only", type=Path,
                    help="merge a verified collector snapshot without fetching X or a mirror")
    ap.add_argument("--status-report", type=Path,
                    help="write per-account source coverage and latest stored post")
    args = ap.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    logging.getLogger("httpx").setLevel(logging.WARNING)

    if args.user:
        # Pick up users.txt defaults for this handle (max_days, no_replies),
        # then let CLI flags override.
        defaults = {h: (d, nr) for (h, d, nr) in _parse_users_file(USERS_FILE)} if USERS_FILE.exists() else {}
        d_md, d_nr = defaults.get(args.user, (None, False))
        md = args.max_days if args.max_days is not None else d_md
        nr = True if args.no_replies else d_nr
        configs = [(args.user, md, nr)]
    else:
        if not USERS_FILE.exists():
            log.error(f"{USERS_FILE} missing. Create it (one handle per line).")
            sys.exit(2)
        configs = _parse_users_file(USERS_FILE)
        if args.no_replies:
            configs = [(h, d, True) for (h, d, _) in configs]

    FEEDS_DIR.mkdir(parents=True, exist_ok=True)
    STATE_DIR.mkdir(parents=True, exist_ok=True)

    mode = "mixed"
    if args.cloudflare:
        mode = "cloudflare"
    elif args.snapshot_only:
        mode = "collector"
    elif args.public_only:
        mode = "direct"
    outcomes = {}
    with httpx.Client(http2=True) as client:
        public_source = None if args.snapshot_only else PublicXProfiles(cloudflare=args.cloudflare)
        public_backfill = {} if args.cloudflare else load_public_backfill(args.snapshot_only or PUBLIC_BACKFILL)
        ok = 0
        for handle, max_days, no_replies in configs:
            tags = []
            if max_days:
                tags.append(f"max_days={max_days}")
            else:
                tags.append("deep")
            if no_replies:
                tags.append("no_replies")
            label = f"{handle} ({', '.join(tags)})"
            log.info(f"--- processing {label} ---")
            outcome: dict = {}
            checked = process_user(
                handle, client, max_days=max_days, no_replies=no_replies,
                public_source=public_source, public_only=mode != "mixed",
                public_backfill=public_backfill.get(handle),
                verified_snapshot=bool(args.snapshot_only),
                outcome=outcome,
            )
            ok += checked
            if args.status_report:
                if args.cloudflare and public_source.collected_at:
                    outcome["collected_at"] = public_source.collected_at.isoformat()
                oldest = datetime.min.replace(tzinfo=timezone.utc)
                latest = max(map(_rss_item_pubdate, _existing_xml_items(handle)), default=oldest)
                outcomes[handle] = {
                    **outcome,
                    "checked": checked,
                    "feed_revision": feed_revision(handle),
                    "latest_post_at": latest.isoformat() if latest != oldest else None,
                }
            if public_source and (not public_source.blocked or
                                  (public_source.fallback and not public_source.fallback.blocked)):
                time.sleep(random.uniform(1.0, 3.0))
    if args.status_report and ok:
        args.status_report.parent.mkdir(parents=True, exist_ok=True)
        if args.cloudflare:
            sources = {v["source"] for v in outcomes.values() if v["checked"]}
            mode = "+".join(sorted(sources))
        report = {
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "mode": mode,
            "worker_skips": public_source.worker_skips if public_source else 0,
            "checked": ok,
            "total": len(configs),
            "accounts": outcomes,
        }
        args.status_report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    log.info(f"done: {ok}/{len(configs)} users ok")
    if ok == 0:
        log.error("No subscriptions refreshed; refusing to publish an empty refresh.")
        sys.exit(1)


if __name__ == "__main__":
    main()

