"""Tests for es_tools.py with canned Elasticsearch answers (no network).

    PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v

Covered: the checks after an empty container-log query and after an empty Kong-log query. The shapes are those of ES 7.10
terms, missing, filter and max aggregations, as an ES 7.10 cluster returns them.
"""
import io
import unittest
from contextlib import redirect_stdout
from unittest import mock

import es_tools as e


class FakeES:
    """Nothing matches the query. The index holds ops, kube-system and shop lines (shop from one pod), and `bare` lines
    without pod metadata."""

    def __init__(self, bare=0, kong_newest=None):
        self.bodies, self.bare, self.kong_newest = [], bare, kong_newest

    def __call__(self, es, index, body, timeout):
        self.bodies.append(body)
        if body.get("sort") and body.get("track_total_hits") is False:    # kong_gap: the newest document of the window and the 6 hours before
            newest = self.kong_newest
            return {"hits": {"hits": [{"_source": {"@timestamp": newest}}] if newest else []}}
        if "err" in body.get("aggs", {}):        # http_errors
            return {"hits": {"total": {"value": 0}, "hits": []}, "aggregations": {"err": {"doc_count": 0}}}
        if "ns" not in body.get("aggs", {}):
            return {"hits": {"total": {"value": 0}, "hits": []},
                    "aggregations": {"over_time": {"buckets": [{"key": 0, "doc_count": 0}] * 30}}}
        aggs = {"ns": {"buckets": [{"key": "ops", "doc_count": 812345}, {"key": "kube-system", "doc_count": 20456},
                                   {"key": "shop", "doc_count": 5300}]},
                "bare": {"doc_count": self.bare}}
        if "in_ns" in body["aggs"]:
            ns = body["aggs"]["in_ns"]["filter"]["term"][e.NS_FIELD]
            aggs["in_ns"] = {"doc_count": 5300 if ns == "shop" else 0,
                             "pods": {"buckets": [{"key": "notifications-7d9f-x2", "doc_count": 5300}] if ns == "shop" else []}}
        if "pod" in body["aggs"]:
            prefix = body["aggs"]["pod"]["filter"]["prefix"][e.POD_FIELD]
            aggs["pod"] = {"doc_count": 5300 if "notifications".startswith(prefix) else 0}
        return {"hits": {"total": {"value": 838101 + self.bare}}, "aggregations": aggs}


class Shipped(unittest.TestCase):
    def use(self, fake):
        self.fake = fake
        patcher = mock.patch.object(e, "search", fake)
        patcher.start()
        self.addCleanup(patcher.stop)

    def run_cmd(self, fn, *args):
        out = io.StringIO()
        with redirect_stdout(out):
            fn(*args)
        return out.getvalue().splitlines()

    def test_lines_without_pod_metadata(self):
        """No line of the queried pods has pod metadata, and 23% of the index has none."""
        self.use(FakeES(bare=250000))
        lines = self.run_cmd(e.cmd_count, "core", "logs-k8s-*", "2026-01-14T19:00:00Z", "2026-01-15T04:00:00Z", "none",
                             "10m", "kubernetes.namespace_name.keyword:jobs AND kubernetes.pod_name.keyword:report-worker*")
        self.assertEqual(lines[0], "matching documents: 0")
        self.assertEqual(lines[1], "logs-k8s-* holds 1,088,101 documents in the last 3 hours of the window (from 01-15 08:00 ICT),"
                                   " from 3 namespaces: ops 812k · kube-system 20.5k · shop 5300")
        self.assertEqual(lines[2], "250,000 of them (23%) have no pod or namespace: the log shipper lost their pod metadata, so a"
                                   " namespace or pod filter never matches them.")
        self.assertTrue(lines[3].startswith("No line labelled with namespace jobs or pods report-worker*. Their lines may be among the"
                                            " ones without metadata: search those for a text only that service writes"))
        self.assertEqual(len(lines), 4)     # no column of empty time buckets
        check = self.fake.bodies[1]
        self.assertEqual(check["query"]["bool"]["filter"][0]["range"]["@timestamp"],
                         {"gte": "2026-01-15T01:00:00Z", "lt": "2026-01-15T04:00:00Z"})

    def test_a_pod_missing_from_a_namespace_that_shipped(self):
        """The namespace has lines from notifications, none from orders-api."""
        self.use(FakeES())
        lines = self.run_cmd(e.cmd_search, "core", "logs-k8s-*", "2026-01-15T09:40:00Z", "2026-01-15T10:10:00Z", "20",
                             'kubernetes.namespace_name.keyword:shop AND kubernetes.pod_name.keyword:"orders-api-6b4d8f97c-tvfpb"',
                             "none", "none")
        self.assertEqual(lines[1], "logs-k8s-* holds 838,101 documents in the window, from 3 namespaces: ops 812k · kube-system 20.5k"
                                   " · shop 5300")
        self.assertEqual(lines[2], "namespace shop: 5,300 documents, from notifications-7d9f-x2 5300")
        self.assertTrue(lines[3].startswith("No line from pods orders-api-6b4d8f97c-tvfpb*: they are not in Elasticsearch for"
                                            " that time"))

    def test_logs_there_but_no_match_and_other_indices(self):
        self.use(FakeES())
        lines = self.run_cmd(e.cmd_count, "core", "logs-k8s-*", "2026-01-15T09:40:00Z", "2026-01-15T10:10:00Z", "none", "none",
                             "kubernetes.pod_name.keyword:notifications* AND message:OOM")
        self.assertEqual(lines[2:], ["pods notifications*: 5,300 documents",
                                     "Those logs are there, so the rest of the query matched nothing."])
        self.fake.bodies.clear()
        self.fake.kong_newest = "2026-01-15T10:09:59.120Z"
        lines = self.run_cmd(e.cmd_count, "core", "logs-kong", "2026-01-15T09:40:00Z", "2026-01-15T10:10:00Z", "none",
                             "none", "response.status:503")
        self.assertEqual(lines, ["matching documents: 0"])     # Kong logs that hold requests: nothing to add
        self.assertEqual(len(self.fake.bodies), 2)

    def test_kong_log_that_stopped(self):
        """core logs-kong holds nothing after 10:11 ICT; the question asks for the 499s of 10:30-11:15 ICT."""
        self.use(FakeES(kong_newest="2026-01-15T03:11:20.275Z"))
        lines = self.run_cmd(e.cmd_errors, "core", "logs-kong", "2026-01-15T10:30:00+07:00", "2026-01-15T11:15:00+07:00",
                             "499", "none", "none", "*")
        self.assertEqual(lines[1], "no request with status 499 among 0 requests in the window.")
        self.assertEqual(lines[2], "logs-kong on core holds no request at all in the window; its newest is from 2026-01-15"
                                   " 10:11 ICT. Kong logs every minute, so the log pipeline stopped or is behind: the requests"
                                   " were not missing. prod-web's Kong logs are also on support logs-kong; count"
                                   " prod-core requests with prom_query on Kong's metrics (kong_http_status on core,"
                                   " kong_http_requests_total on web and support).")
        gap = self.fake.bodies[-1]
        self.assertEqual(gap["query"]["bool"]["filter"][0]["range"]["@timestamp"],
                         {"gte": "2026-01-14T21:30:00Z", "lt": "2026-01-15T04:15:00Z"})
        self.assertEqual(gap["sort"], [{"@timestamp": "desc"}])
        self.fake.bodies.clear()
        self.fake.kong_newest = None
        lines = self.run_cmd(e.cmd_search, "support", "logs-kong-support", "2026-01-15T03:30:00Z", "2026-01-15T04:15:00Z", "20",
                             "response.status:502", "none", "none")
        self.assertEqual(lines[1], "logs-kong-support on support holds no request in the window or the 6 hours before: the log"
                                   " pipeline stopped. Count prod-support requests with prom_query on Kong's metrics"
                                   " (kong_http_status on core, kong_http_requests_total on web and support).")

    def test_nothing_at_all_in_the_window(self):
        """A window older than the index keeps: logs-k8s-* holds no document of that time."""
        empty = {"hits": {"total": {"value": 0}}, "aggregations": {"ns": {"buckets": []}, "bare": {"doc_count": 0},
                                                                    "in_ns": {"doc_count": 0}}}
        self.use(mock.Mock(side_effect=[{"hits": {"total": {"value": 0}, "hits": []}}, empty]))
        lines = self.run_cmd(e.cmd_count, "core", "logs-k8s-*", "2026-01-01T06:40:00Z", "2026-01-01T07:10:00Z",
                             "kubernetes.pod_name.keyword", "none", "kubernetes.namespace_name.keyword:shop")
        self.assertEqual(lines[1:], ["logs-k8s-* holds no documents at all in the window: nothing of that time is in"
                                     " Elasticsearch, so do not search it again for that time."])
        self.assertEqual(e.short(6590000), "6.59M")


if __name__ == "__main__":
    unittest.main()
