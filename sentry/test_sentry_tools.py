"""Tests for sentry_tools.py with canned Sentry answers (no network).

    PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v

The answer shapes were read from the live Sentry 21.2 on 2026-10-19 (eventsv2, shortids, events-stats, issue tags and
the latest event, all with environment=prd) and 2026-10-21 (issue.id in eventsv2 rows, the issue list by group ids and
one issue with environment=prd, which give the prd first and last seen).
"""
import datetime as dt
import io
import re
import unittest
from contextlib import redirect_stdout
from unittest import mock

import sentry_tools as s

NOW = dt.datetime(2026, 10, 19, 10, 40, tzinfo=dt.timezone.utc)      # 17:40 ICT
H = 3600
# SHOP-MAILER-WORKER-3EW reached stg on 10-10 and prd on 10-18: NEW in the last 24 hours on prd only.
GROUPS = {"2000001": {"short": "SHOP-MAILER-WORKER-3EW", "title": "Invalid email address",
                      "slug": "shop-mailer-worker",
                      "all": ("2026-10-10T02:00:00Z", "2026-10-19T04:57:25Z"),
                      "prd": ("2026-10-18T11:28:04.494927Z", "2026-10-19T04:57:25Z")},
          "2000002": {"short": "CS-ORDER-ADMIN-FYD", "title": "Request timed out: GET /orders", "slug": "cs-order-admin",
                      "all": ("2025-12-16T11:52:24Z", "2026-10-19T04:50:00Z"),
                      "prd": ("2025-12-16T11:52:25Z", "2026-10-19T04:50:00Z")}}


def group(gid, env):
    g = GROUPS[gid]
    first, last = g[env]
    return {"id": gid, "shortId": g["short"], "level": "warning", "status": "unresolved", "title": g["title"], "culprit": "",
            "firstSeen": first, "lastSeen": last, "count": "48210", "userCount": 0, "project": {"slug": g["slug"]},
            "permalink": "https://sentry.dev.example.com/x/"}


class FakeSentry:
    def __init__(self):
        self.calls = []
        self.stats = None       # [(unix time, count)] for events-stats, instead of the 24 hours before NOW

    def __call__(self, path, params=None):
        self.calls.append((path, dict(params or {})))
        if path.endswith("/eventsv2/"):
            return {"data": [{"issue": "SHOP-MAILER-WORKER-3EW", "issue.id": 2000001, "project": "shop-mailer-worker",
                              "count": 48210},
                             {"issue": "CS-ORDER-ADMIN-FYD", "issue.id": 2000002, "project": "cs-order-admin", "count": 7315}]}
        if path == "/api/0/organizations/example/issues/":
            return [group(gid, "prd" if params.get("environment") == "prd" else "all") for gid in params["group"]]
        if "/shortids/" in path:
            short = path.rstrip("/").rsplit("/", 1)[-1]
            if short == "NOPE-1":
                raise RuntimeError("Sentry HTTP 404 on %s: not found" % path)
            return {"group": group(next(gid for gid, g in GROUPS.items() if g["short"] == short), "all")}
        if re.match(r"/api/0/issues/\d+/$", path):
            return group(path.split("/")[-2], "prd" if params.get("environment") == "prd" else "all")
        if path.endswith("/events-stats/"):
            if self.stats is not None:
                return {"data": [[t, [{"count": c}]] for t, c in self.stats]}
            base = int(NOW.timestamp()) // H * H - 23 * H
            return {"data": [[base + i * H, [{"count": 4120 if i == 7 else (100 if i < 17 else 0)}]] for i in range(24)]}
        if path.endswith("/tags/release/"):
            return {"topValues": [{"value": "1.4.2+abc", "count": 48210}]}
        if path.endswith("/events/latest/"):
            return {"dateCreated": "2026-10-19T04:57:25.1Z",
                    "tags": [{"key": "environment", "value": "prd"}, {"key": "release", "value": "1.4.2+abc"},
                             {"key": "logger", "value": "EmailAddressValidator"}],
                    "entries": [{"type": "breadcrumbs", "data": {"values": ["x" * 1000]}},
                                {"type": "exception", "data": {"values": [{"type": "System.Exception", "value": "Invalid email",
                                 "stacktrace": {"frames": [{"function": "Main", "filename": "Program.cs", "lineNo": 1, "inApp": False},
                                                           {"function": "Parse", "filename": "Svc/Email.cs", "lineNo": 42, "inApp": True}]}}]}}]}
        raise AssertionError("unexpected path " + path)


class Case(unittest.TestCase):
    def setUp(self):
        self.fake = FakeSentry()
        for patcher in (mock.patch.object(s, "get", self.fake), mock.patch.dict("os.environ", {"SENTRY_API_TOKEN": "t"})):
            patcher.start()
            self.addCleanup(patcher.stop)
        clock = mock.patch.object(s.dt, "datetime", wraps=dt.datetime)
        fake_dt = clock.start()
        fake_dt.now.return_value = NOW
        self.addCleanup(clock.stop)

    def run_main(self, *args):
        out = io.StringIO()
        with redirect_stdout(out):
            code = s.main(["sentry_tools.py"] + list(args))
        return code, out.getvalue()


class Tools(Case):
    def test_top_issues_by_issue_with_prd_new_flag_and_busiest_hour(self):
        code, out = self.run_main("issues", "none", "none", "none", "none")
        lines = out.splitlines()
        self.assertEqual(lines[0], "sentry prd · issues by events · 2026-10-18 17:40 ICT to 2026-10-19 17:40 ICT")
        self.assertEqual(lines[1], " 1. SHOP-MAILER-WORKER-3EW · shop-mailer-worker · 48,210 events · NEW · on prd"
                                   " first 2026-10-18 18:28 ICT, last 2026-10-19 11:57 ICT")
        self.assertEqual(lines[3], "    busiest hour 2026-10-19 01:00 ICT with 4,120 events, last events in the hour of 10:00 ICT")
        self.assertNotIn("NEW", lines[4])
        q = next(params for path, params in self.fake.calls if path.endswith("/eventsv2/"))
        self.assertEqual((q["field"], q["query"], q["statsPeriod"]), (["issue", "project", "count()"], "environment:prd", "24h"))
        lookups = [params for path, params in self.fake.calls if path == "/api/0/organizations/example/issues/"]
        self.assertEqual(lookups, [{"group": ["2000001", "2000002"], "environment": "prd"}])
        self.assertFalse([path for path, _ in self.fake.calls if "/shortids/" in path])

    def test_one_issue_reads_prd_only_and_skips_breadcrumbs(self):
        code, out = self.run_main("issue", "shop-mailer-worker-3ew", "2026-10-18T17:00:00+07:00", "2026-10-19T17:00:00+07:00")
        self.assertEqual(code, 0)
        self.assertIn("first seen on prd 2026-10-18 18:28 ICT · last seen on prd 2026-10-19 11:57 ICT · 48,210 events, 0 users"
                      " in all environments", out)
        self.assertIn("prd events per hour, 2026-10-18 17:00 ICT to 2026-10-19 17:00 ICT (", out)
        self.assertIn("prd releases: 1.4.2 (48,210)", out)
        self.assertIn("latest prd event 2026-10-19 11:57:25 ICT · release 1.4.2 · logger=EmailAddressValidator", out)
        self.assertIn("exception: System.Exception: Invalid email\n  at Parse (Email.cs:42)", out)
        self.assertNotIn("xxxx", out)
        envs = [params.get("environment") for path, params in self.fake.calls if "/issues/" in path]
        self.assertEqual(envs, ["prd", "prd", "prd"])
        stats = next(params for path, params in self.fake.calls if path.endswith("/events-stats/"))
        self.assertEqual((stats["start"], stats["end"], stats["interval"]), ("2026-10-18T10:00:00", "2026-10-19T10:00:00", "1h"))

    def test_a_month_counts_per_day(self):
        """A window of several weeks counts per day, which answers "did this issue happen before?"."""
        start = int(dt.datetime(2026, 9, 25, tzinfo=dt.timezone.utc).timestamp())
        burst, later = int(dt.datetime(2026, 10, 1, 6, tzinfo=dt.timezone.utc).timestamp()), start + 15 * 24 * H + 3 * H
        self.fake.stats = [(t, 540 if t == burst else 5 if t == later else 0) for t in range(start, start + 24 * 24 * H, H)]
        code, out = self.run_main("issue", "SHOP-MAILER-WORKER-3EW", "2026-09-25T00:00:00Z", "2026-10-19T00:00:00Z")
        self.assertEqual(code, 0)
        self.assertIn("prd events per day (ICT), 2026-09-25 07:00 ICT to 2026-10-19 07:00 ICT (545 in all, on 2 days): "
                      "10-01 540, 10-10 5 · busiest hour 10-01 13:00 ICT with 540", out)
        stats = next(params for path, params in self.fake.calls if path.endswith("/events-stats/"))
        self.assertEqual(stats["interval"], "1h")

    def test_a_start_older_than_sentry_keeps_moves_and_says_so(self):
        code, out = self.run_main("issues", "none", "2026-09-01T00:00:00Z", "none", "none")
        self.assertEqual(code, 0)
        self.assertEqual(out.splitlines()[1],
                         "Sentry keeps events for about 30 days: the window starts at 2026-09-19 17:40 ICT, not 2026-09-01 07:00 ICT")
        q = next(params for path, params in self.fake.calls if path.endswith("/eventsv2/"))
        self.assertEqual((q["start"], q["end"]), ("2026-09-19T10:40:00", "2026-10-19T10:40:00"))
        code, out = self.run_main("issue", "SHOP-MAILER-WORKER-3EW", "2026-09-01T00:00:00Z", "2026-09-10T00:00:00Z")
        self.assertEqual(code, 1)
        self.assertIn("none are left in this window", out)

    def test_unknown_issue_and_bad_input(self):
        self.assertEqual(self.run_main("issue", "NOPE-1")[1].strip(), "no issue NOPE-1 in Sentry (organization example).")
        self.assertEqual(self.run_main("issue", "not an id")[0], 1)
        self.assertEqual(self.run_main("issues", "none", "2026-10-19T10:00:00Z", "2026-10-19T09:00:00Z")[0], 1)


if __name__ == "__main__":
    unittest.main()
