"""Tests for rca_tools.py on a checkout laid out like Holmes' skillRepos one (no network, no git).

    PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v
"""
import contextlib
import datetime as dt
import io
import os
import shutil
import tempfile
import unittest
from unittest import mock

import rca_tools as r

KAFKA_CONNECT = """---
id: RCA-2026-01-12-kafka-connect-info-log-volume
title: logs-k8s swells because ops-kafka-connect logs INFO for every JDBC batch
started_at: 2026-01-12T18:00:00+07:00
ended_at: null
cluster: prod-core
alert: "logs-k8s spike"
services: [ops-kafka-connect]
symptoms: [logs-k8s volume, Elasticsearch ingest]
keywords: [kafka-connect, jdbc sink, log level, duplicate connector]   # comment
category: noise
trigger: JDBC sink traffic up from 17:00
root_cause: The INFO logger prints 3 lines per batch
status: verified
slack_thread: https://example.slack.com/archives/C0000000002/p1700000000000000
related: []
---
## Signals
- about half of the logs-k8s lines come from ops-kafka-connect

## How to confirm
1. es_count_including_frozen logs-k8s-* group_by kubernetes.pod_name.keyword: ops-kafka-connect on top
2. es_search_including_frozen a few lines: INFO for every batch, no ERROR
3. third check

## Often confused with
- Duplicate connector: one task per connector
- Failing sink: 0 ERROR lines
"""

WEB = """---
id: RCA-2026-01-05-web-499-cloudflare
title: Web 499 caused by Cloudflare
started_at: 2026-01-05T14:10:00+07:00
ended_at: 2026-01-05T14:50:00+07:00
cluster: prod-web
alert: "Web 499"
services: [web-app]
symptoms: [499, web]
keywords: [cloudflare, edge, 522]
category: edge
trigger: Cloudflare edge incident
root_cause: Cloudflare network
status: verified
slack_thread: null
related: []
---
## How to confirm
- provider_status cloudflare
"""


class Repo(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.gitdir = os.path.join(self.dir, "git", "worktrees", "abc")
        self.root = os.path.join(self.dir, "repo", "current")
        os.makedirs(self.gitdir)
        os.makedirs(os.path.join(self.root, "rca", "2026"))
        with open(os.path.join(self.root, ".git"), "w") as f:
            f.write("gitdir: %s\n" % self.gitdir)
        with open(os.path.join(self.gitdir, "HEAD"), "w") as f:
            f.write("0123456789abcdef0123456789abcdef01234567\n")
        self.write("RCA-2026-01-12-kafka-connect-info-log-volume.md", KAFKA_CONNECT)
        self.write("RCA-2026-01-05-web-499-cloudflare.md", WEB)
        patcher = mock.patch.object(r, "ROOT", self.root)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(shutil.rmtree, self.dir)

    def write(self, name, text):
        with open(os.path.join(self.root, "rca", "2026", name), "w", encoding="utf-8") as f:
            f.write(text)


class Text(unittest.TestCase):
    def test_fold_drops_diacritics(self):
        self.assertEqual(r.fold("Über Naïve Façade · Zoë"), "uber naive facade · zoe")

    def test_identifiers_count_whole_and_by_part(self):
        words = r.tokens("ops-kafka-connect takes 48% of logs-k8s, and 499")
        for w in ("ops-kafka-connect", "kafka", "connect", "logs-k8s", "k8s", "48", "499", "takes"):
            self.assertIn(w, words)
        self.assertNotIn("and", words)             # stop word

    def test_front_matter(self):
        fields, body = r.parse_front_matter(KAFKA_CONNECT)
        self.assertEqual(fields["services"], ["ops-kafka-connect"])
        self.assertEqual(fields["keywords"], ["kafka-connect", "jdbc sink", "log level", "duplicate connector"])
        self.assertEqual(fields["alert"], "logs-k8s spike")
        self.assertIsNone(fields["ended_at"])
        self.assertEqual(fields["related"], [])
        self.assertTrue(body.lstrip().startswith("## Signals"))
        with self.assertRaises(ValueError):
            r.parse_front_matter("no front matter")

    def test_a_bullet_keeps_its_continued_lines(self):
        secs = r.sections("## How to confirm\n1. es_count group_by pod →\n   pod X on top (48%).\n2. second\n"
                          "## Often confused with\nplain paragraph\n")
        self.assertEqual(r.section(secs, "How to confirm"), ["es_count group_by pod → pod X on top (48%).", "second"])
        self.assertEqual(r.section(secs, "Often confused with"), ["plain paragraph"])

    def test_times(self):
        self.assertEqual(r.parse_time("2026-01-15T03:30:00Z"), r.parse_time("2026-01-15T10:30:00+07:00"))
        self.assertEqual(r.parse_time("2026-01-15 10:30"), r.parse_time("2026-01-15T10:30:00+07:00"))
        with self.assertRaises(r.Usage):
            r.parse_time("yesterday")

    def test_thread_key(self):
        root = "https://example.slack.com/archives/C0000000002/p1700000000000000"
        reply = "https://example.slack.com/archives/C0000000002/p1700000200000100?thread_ts=1700000000.000000&cid=C0000000002"
        self.assertEqual(r.thread_key(root), "C0000000002/p1700000000000000")
        self.assertEqual(r.thread_key(reply), r.thread_key(root))
        self.assertIsNone(r.thread_key("RCA-2026-01-15-x"))


class Search(Repo):
    def test_best_match_with_checks_and_link(self):
        out = "\n".join(r.cmd_search("logs-k8s spike, ops-kafka-connect duplicate?", "2026-01-14T09:00:00+07:00"))
        self.assertIn("compared 2 record(s)", out)
        self.assertIn("commit 01234567", out)
        self.assertIn("1. RCA-2026-01-12-kafka-connect-info-log-volume · 2026-01-12 18:00 ICT · prod-core", out)
        self.assertIn("Confirm: es_count_including_frozen", out)
        self.assertIn("Easily confused with: Duplicate connector", out)
        self.assertNotIn("third check", out)                    # two bullets per section
        self.assertIn("rca/2026/RCA-2026-01-12-kafka-connect-info-log-volume.md", out)
        self.assertNotIn("web-499", out)

    def test_records_from_t_minus_30m_are_left_out(self):
        out = "\n".join(r.cmd_search("ops-kafka-connect logs-k8s", "2026-01-12T18:20:00+07:00"))
        self.assertIn("compared 1 record(s) that started before 2026-01-12 17:50 ICT", out)
        self.assertIn("No past RCA matches", out)
        self.assertIn("Precedent: no similar RCA (checked 1 RCAs)", out)

    def test_one_shared_word_is_not_a_precedent(self):
        out = "\n".join(r.cmd_search("499", "2026-01-14T09:00:00+07:00"))
        self.assertIn("No past RCA matches", out)
        out = "\n".join(r.cmd_search("499 web web-app", "2026-01-14T09:00:00+07:00"))
        self.assertIn("RCA-2026-01-05-web-499-cloudflare", out)

    def test_a_shared_identifier_part_is_not_a_match(self):
        out = "\n".join(r.cmd_search("logs-kong lag data-worker", "2026-01-14T09:00:00+07:00"))
        self.assertIn("No past RCA matches", out)               # "logs" of logs-k8s does not count
        out = "\n".join(r.cmd_search("kafka connect log volume", "2026-01-14T09:00:00+07:00"))
        self.assertIn("RCA-2026-01-12-kafka-connect-info-log-volume", out)
        self.assertIn("matched: kafka, connect, log, volume", out)

    def test_unverified_records_are_flagged(self):
        self.write("RCA-2026-01-12-kafka-connect-info-log-volume.md",
                   KAFKA_CONNECT.replace("status: verified", "status: draft"))
        out = "\n".join(r.cmd_search("ops-kafka-connect logs-k8s", "now"))
        self.assertIn("NOT VERIFIED (status draft)", out)

    def test_broken_record_is_reported_not_fatal(self):
        self.write("RCA-broken.md", "no front matter here")
        out = "\n".join(r.cmd_search("ops-kafka-connect logs-k8s", "now"))
        self.assertIn("RCA-2026-01-12-kafka-connect", out)
        self.assertIn("Unreadable records (skipped): rca/2026/RCA-broken.md", out)

    def test_before_is_required(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = r.main(["rca_tools.py", "search", "ops-kafka-connect", "none", "none"])
        self.assertEqual(code, 1)
        self.assertIn("before is required", buf.getvalue())


class Get(Repo):
    def test_by_id_and_by_thread(self):
        out = "\n".join(r.cmd_get("RCA-2026-01-12-kafka-connect-info-log-volume"))
        self.assertIn("## How to confirm", out)
        self.assertIn("link https://gitlab.com/example-org/sre/holmes-sre-skills/-/blob/main/rca/2026/", out)
        reply = "https://example.slack.com/archives/C0000000002/p1700000200000100?thread_ts=1700000000.000000"
        self.assertIn("RCA-2026-01-12-kafka-connect-info-log-volume", "\n".join(r.cmd_get(reply)))

    def test_unknown(self):
        self.assertIn("No RCA with id RCA-x", r.cmd_get("RCA-x")[0])
        other = "https://example.slack.com/archives/C0000000002/p1700000099000000"
        self.assertIn("No RCA records this Slack thread yet (2 record(s)", r.cmd_get(other)[0])


class NotCheckedOut(unittest.TestCase):
    def test_says_so(self):
        with mock.patch.object(r, "ROOT", "/nonexistent"), mock.patch.object(r, "REPOS_DIR", "/nonexistent"):
            self.assertIn("not checked out yet", r.cmd_search("x y", "now")[0])
            self.assertIn("not checked out yet", r.cmd_get("RCA-x")[0])


if __name__ == "__main__":
    unittest.main()
