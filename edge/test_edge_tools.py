"""Tests for edge_tools.py with canned status pages (no network).

    PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v

The shapes follow what the live pages return: Statuspage v2 (Cloudflare, Docker, GitHub), the AWS public health feed,
status.io (GitLab) and Slack's v2.0.0 API. The incidents in them are examples.
"""
import datetime as dt
import socket
import unittest
from unittest import mock

import edge_tools as e

NOW = dt.datetime(2026, 10, 23, 16, 40, tzinfo=dt.timezone.utc)          # 23:40 ICT

CF_SUMMARY = {
    "status": {"indicator": "major", "description": "Partial System Outage"},
    "components": [{"name": "Ashburn, VA, United States - (IAD)", "status": "partial_outage"},
                   {"name": "Singapore, Singapore - (SIN)", "status": "operational"},
                   {"name": "Atlanta, GA, United States - (ATL)", "status": "major_outage"}],
    "scheduled_maintenances": [{"name": "IST (İstanbul) on 2026-10-22", "status": "in_progress"},
                               {"name": "SIN (Singapore) on 2026-10-23", "status": "in_progress"}],
}
CF_INCIDENTS = {"incidents": [
    {"name": "Network connectivity issues affecting services in North America", "impact": "major", "status": "monitoring",
     "started_at": "2026-10-23T15:22:00.000Z", "created_at": "2026-10-23T15:47:08.918Z", "resolved_at": None,
     "components": [{"name": "Network"}],
     "incident_updates": [{"status": "monitoring", "created_at": "2026-10-23T16:27:00.000Z",
                           "body": "A fix has been implemented and we are monitoring the results."},
                          {"status": "investigating", "created_at": "2026-10-23T15:47:08.918Z", "body": "We are investigating"}]},
    {"name": "Cloudflare Access Availability Issues", "impact": "minor", "status": "resolved",
     "started_at": "2026-10-23T09:01:51.000Z", "created_at": "2026-10-23T09:01:51.000Z",
     "resolved_at": "2026-10-23T09:22:00.000Z", "components": [], "incident_updates": []},
]}
AWS_EVENTS = [
    {"arn": "arn:aws:health:me-central-1::event/MULTIPLE_SERVICES/X", "date": "1772369485", "status": "3",
     "service_name": "Multiple services", "summary": "Region Availability",
     "event_log": [{"timestamp": "1789468030", "message": "update on me-central-1"}]},
    {"arn": "arn:aws:health:us-east-1::event/EC2/AWS_EC2_OPERATIONAL_ISSUE/Y", "date": "1792769400", "status": "2",
     "service_name": "Amazon Elastic Compute Cloud", "summary": "Increased API Error Rates",
     "event_log": [{"timestamp": "1792770000", "message": "<p>We are investigating increased error rates</p>"}]},
]
GITLAB = {"result": {"status_overall": {"status": "Partial Service Disruption"},
                     "status": [{"name": "Website", "status": "Partial Service Disruption"}, {"name": "API", "status": "Operational"}],
                     "incidents": [{"name": "General slowness on Gitlab.com", "datetime_open": "2026-10-23T16:32:00.000Z",
                                    "messages": [{"datetime": "2026-10-23T16:32:00.000Z", "details": "We identified and resolved an issue"}]}],
                     "maintenance": {"active": [], "upcoming": []}}}
SLACK_CURRENT = {"status": "ok", "active_incidents": []}
SLACK_HISTORY = [{"id": "1582", "title": "Slack Real-Time Connection Disruption", "type": "incident", "status": "resolved",
                  "date_created": "2026-10-22T11:50:50-07:00", "date_updated": "2026-10-22T12:30:00-07:00", "services": ["Messaging"]}]


def pages(url):
    return {
        "https://www.cloudflarestatus.com/api/v2/summary.json": CF_SUMMARY,
        "https://www.cloudflarestatus.com/api/v2/incidents.json": CF_INCIDENTS,
        e.PROVIDERS["aws"][1]: AWS_EVENTS,
        e.PROVIDERS["gitlab"][1]: GITLAB,
        "https://slack-status.com/api/v2.0.0/current": SLACK_CURRENT,
        "https://slack-status.com/api/v2.0.0/history": SLACK_HISTORY,
    }[url]


class Status(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.object(e, "fetch", side_effect=pages)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_cloudflare_outage_and_our_data_centers(self):
        lines = e.cmd_status("cloudflare", "2026-10-23T22:00:00+07:00", now=NOW)
        self.assertTrue(lines[0].startswith("Status pages at 2026-10-23 23:40 ICT, incidents open since 22:00."), lines[0])
        self.assertEqual(lines[1], "cloudflare: Partial System Outage")
        self.assertEqual(lines[2], "  - Network connectivity issues affecting services in North America (major, monitoring)"
                                   " · from 22:22, open, posted 22:47 · Network")
        self.assertEqual(lines[3], "    last update 23:27 (monitoring): A fix has been implemented and we are monitoring the results.")
        self.assertEqual(lines[4], "  maintenance now: SIN (Singapore) on 2026-10-23")     # not Istanbul
        self.assertEqual(lines[5], "  data centers near our origins: Ashburn IAD partial outage · Singapore SIN operational")
        self.assertEqual(len(lines), 6)    # the incident resolved at 16:22 ICT is before the window

    def test_aws_keeps_our_regions(self):
        lines = e.cmd_status("aws", "now-2h", now=NOW)
        self.assertEqual(lines[1], "aws (ap-southeast-1, us-east-1, global): 1 open event")
        self.assertEqual(lines[2], "  - us-east-1 Amazon Elastic Compute Cloud: Increased API Error Rates (degraded) · since 22:30")
        self.assertEqual(lines[3], "    last update 22:40: We are investigating increased error rates")
        self.assertEqual(lines[4], "  1 open event in other regions (me-central-1)")

    def test_gitlab_and_slack(self):
        lines = e.cmd_status("gitlab,slack", "2026-10-22T18:00:00Z", now=NOW)
        self.assertEqual(lines[1:5], ["gitlab: Partial Service Disruption",
                                      "  not operational: Website Partial Service Disruption",
                                      "  - General slowness on Gitlab.com · since 23:32",
                                      "    last update 23:32: We identified and resolved an issue"])
        self.assertEqual(lines[5], "slack: ok")
        self.assertEqual(lines[6], "  - Slack Real-Time Connection Disruption (incident, resolved) · from 01:50 · Messaging")
        later = e.cmd_status("slack", "now-2h", now=NOW)
        self.assertEqual(later[1], "slack: ok · no incident since 21:40")

    def test_a_page_that_fails_and_bad_input(self):
        with mock.patch.object(e, "fetch", side_effect=e.urllib.error.URLError("timed out")):
            self.assertEqual(e.cmd_status("docker", None, now=NOW)[1], "docker: status page not read (timed out)")
        with self.assertRaisesRegex(e.Usage, "unknown provider deepseek"):
            e.cmd_status("cloudflare,deepseek", None, now=NOW)
        with self.assertRaisesRegex(e.Usage, "start must look like"):
            e.cmd_status("all", "yesterday", now=NOW)


class Probe(unittest.TestCase):
    @staticmethod
    def resolver(*addresses):
        return lambda host, port, proto=0: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (a, port)) for a in addresses]

    def test_only_public_http_targets(self):
        public = self.resolver("104.18.10.20")
        self.assertEqual(e.target("store.example.com", public), ("https", "store.example.com", 443, "/"))
        self.assertEqual(e.target("http://api.example.net/health?x=1", public), ("http", "api.example.net", 80, "/health?x=1"))
        for url, why in (("http://169.254.169.254/latest/meta-data/", "internal address"), ("ftp://x.io/", "only http"),
                         ("https://x.io:8443/", "only ports 80 and 443")):
            with self.assertRaisesRegex(e.Usage, why):
                e.target(url, self.resolver("169.254.169.254") if "169" in url else public)
        with self.assertRaisesRegex(e.Usage, "internal address"):
            e.target("search.int.example.com", self.resolver("10.20.1.10"))

    def test_lines(self):
        ok = {"url": "https://api.example.net/", "status": 200, "connect_ms": 65.2, "ttfb_ms": 318.4, "total_ms": 318.9,
              "bytes": 21939, "more": False, "ray": "8d3f2a1b2c3d4e5f-SIN", "cache": "DYNAMIC", "server": "cloudflare"}
        self.assertEqual(e.probe_line(ok), "https://api.example.net/ → 200 · connect+TLS 65 ms · first byte 318 ms · total 319 ms"
                                           " · 21,939 bytes · Cloudflare SIN, cache DYNAMIC")
        cf = dict(ok, url="https://store.example.com/", status=522, ttfb_ms=19012.0, total_ms=19020.0, bytes=6012, cache="")
        self.assertTrue(e.probe_line(cf).startswith("https://store.example.com/ → 522 (Cloudflare could not connect to the origin"
                                                    " in time) · connect+TLS 65 ms · first byte 19,012 ms"))
        hung = {"url": "https://x.io/", "error": "connected, no answer within 25 s", "connect_ms": 80.0, "total_ms": 25080.0}
        self.assertEqual(e.probe_line(hung), "https://x.io/ → connected, no answer within 25 s after 25,080 ms")
        with self.assertRaisesRegex(e.Usage, "at most 6"):
            e.cmd_probe(" ".join("h%d.io" % i for i in range(7)))


if __name__ == "__main__":
    unittest.main()
