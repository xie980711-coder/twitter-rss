"""Offline regression tests for delivery and source selection. No network access."""
import json
import tempfile
import unittest
from contextlib import nullcontext
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import httpx

import scraper as s


class FeedRefresh(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.feeds = Path(directory.name)
        self.enterContext(patch.object(s, "FEEDS_DIR", self.feeds))
        self.source = s.PublicXProfiles(cloudflare=True)
        self.calls = []
        self.worker_status = 502
        self.fx_status = 200
        self.client = self.enterContext(httpx.Client(transport=httpx.MockTransport(self.respond)))

    def respond(self, request):
        post = {"id": "1800000000000000000", "text": "Test post"}
        if request.url.host == "api.fxtwitter.com":
            self.calls.append("fx")
            user = request.url.path.split("/")[-2]
            row = {**post, "type": "status", "author": {"screen_name": user}}
            return httpx.Response(self.fx_status, json={"results": [row]})
        self.calls.append("worker")
        if self.worker_status == "timeout":
            raise httpx.ReadTimeout("Timeout")
        return httpx.Response(self.worker_status, json={
            "user": request.url.path[1:-5], "collected_at": datetime.now(timezone.utc).isoformat(),
            "posts": [post],
        })

    def collect(self, count):
        for i in range(count):
            self.assertTrue(self.source.fetch(f"user{i}", self.client))
            self.assertIsNotNone(self.source.collected_at)

    def test_outage_full_roster(self):
        self.collect(34)
        self.assertEqual(self.calls.count("worker"), 3)
        self.assertEqual(self.calls.count("fx"), 34)
        self.assertEqual(self.source.worker_skips, 31)
        self.assertEqual(self.source.source, "fxembed")
        self.source = s.PublicXProfiles(cloudflare=True)
        self.worker_status = 200
        self.collect(1)
        self.assertEqual(self.source.source, "cloudflare")

    def test_fallback_failure_tries_primary_for_same_user(self):
        self.worker_status = "timeout"
        self.collect(3)
        self.fx_status = 429
        self.worker_status = 200
        self.collect(2)
        self.assertEqual(self.calls[-3:], ["fx", "worker", "worker"])
        self.assertEqual(self.source.source, "cloudflare")
        self.assertEqual(self.source.worker_errors, 0)

    def test_no_repeat_after_access_error(self):
        self.worker_status = 403
        self.collect(4)
        self.assertEqual(self.calls.count("worker"), 1)
        self.fx_status = 429
        self.assertFalse(self.source.fetch("bad", self.client))
        self.assertIsNone(self.source.source)
        self.assertIsNone(self.source.collected_at)
        self.assertFalse(self.source.fetch("next", self.client))
        self.assertEqual(len(self.calls), 6)

    def test_single_account_problem_does_not_disable_primary(self):
        for status in (502, 502, 404, 502, 502, 200):
            self.worker_status = status
            self.collect(1)
        self.assertEqual(self.calls.count("worker"), 6)
        self.assertEqual(self.source.source, "cloudflare")

    def test_revision_changes_even_when_latest_does_not(self):
        self.assertIsNone(s.feed_revision("user"))
        path = self.feeds / "user.json"
        items = [{"id": "latest"}]
        path.write_text(json.dumps({"items": items}), encoding="utf-8")
        before = s.feed_revision("user")
        self.assertRegex(before, r"^[0-9a-f]{64}$")
        self.assertEqual(before, s.feed_revision("user"))
        items.append({"id": "late arrival"})
        path.write_text(json.dumps({"items": items}), encoding="utf-8")
        self.assertNotEqual(before, s.feed_revision("user"))

    def test_real_report_path_preserves_revision_on_replay(self):
        self.enterContext(patch.object(s, "STATE_DIR", self.feeds / "state"))
        self.enterContext(patch.object(httpx, "Client", return_value=nullcontext(self.client)))
        source = self.feeds / "snapshot.json"
        status = self.feeds / "status.json"
        source.write_text(json.dumps({
            "created_at": datetime.now(timezone.utc).isoformat(),
            "accounts": {"demo": [{"id": "1800000000000000000", "text": "Preview"}]},
        }), encoding="utf-8")
        with patch("sys.argv", ["scraper.py", "--user", "demo", "--snapshot-only",
                               str(source), "--status-report", str(status)]):
            revisions = []
            for expected in [1, 0]:
                s.main()
                row = json.loads(status.read_text())["accounts"]["demo"]
                self.assertTrue(row["checked"])
                self.assertEqual(row["added_posts"], expected)
                self.assertEqual(row["feed_revision"], s.feed_revision("demo"))
                revisions.append(row["feed_revision"])
                self.assertEqual(len(s._existing_json_items("demo")), 1)
            self.assertEqual(revisions[0], revisions[1])
            self.assertFalse(self.calls)


if __name__ == "__main__":
    unittest.main()
