"""Tests for prom_tools.py with a fake Prometheus (no network).

    PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v

The fake holds series with samples, answers the label, series, metadata and rules APIs from them, evaluates the
few query shapes the no-data check sends, and returns canned results for everything else. The cases are the kinds
of failed query the benchmark (doc/benchmark) found: a wrong label guess, a metric that does not exist, a filter that
matches nothing, and series that stopped before the asked time.
"""
import io
import re
import unittest
from contextlib import redirect_stdout
from unittest import mock

import prom_tools as p

T = 1768470900                  # 2026-01-15 09:55:00 UTC = 16:55 ICT
NODE = "ip-10-20-60-250.ap-southeast-1.compute.internal"


def matches(sel, labels):
    name = sel.name()
    if name and labels.get("__name__") != name:
        return False
    for m in sel.matchers:
        if m.label == "__name__" and m.op == "=":
            continue
        have = labels.get(m.label, "")
        ok = {"=": have == m.value, "!=": have != m.value,
              "=~": bool(re.fullmatch(m.value, have)), "!~": not re.fullmatch(m.value, have)}[m.op]
        if not ok:
            return False
    return True


class FakePrometheus:
    def __init__(self, version="2.34.0"):
        self.version = version
        self.data = []             # (labels, [(t, v)])
        self.canned = {}           # query -> result rows (instant or range)
        self.meta = {}
        self.groups = []
        self.calls = []
        self.fail = None           # PromError to raise on query and query_range
        self.slack = 0             # the label APIs answer per TSDB block: series this close to the window count too

    def add(self, labels, start, end, step=60, value=1.0):
        samples = [(t, value(t) if callable(value) else value) for t in range(int(start), int(end) + 1, step)]
        self.data.append((labels, samples))

    def select(self, text, start=None, end=None, slack=0):
        sels, _ = p.selectors(text)
        out = []
        for labels, samples in self.data:
            if not matches(sels[0], labels):
                continue
            if start is not None and not any(start - slack <= t <= end + slack for t, _ in samples):
                continue
            out.append((labels, samples))
        return out

    def __call__(self, prom, path, params, timeout=None, post=False):
        self.calls.append((path, dict(params)))
        start = float(params["start"]) if "start" in params else None
        end = float(params["end"]) if "end" in params else None
        if path == "status/buildinfo":
            return {"version": self.version}, []
        if path == "metadata":
            metric = params.get("metric")
            return ({metric: self.meta[metric]} if metric in self.meta else {}) if metric else self.meta, []
        if path == "rules":
            return {"groups": self.groups}, []
        if path in ("query", "query_range") and self.fail:
            raise self.fail
        if path == "series":
            return [labels for labels, _ in self.select(params["match[]"], start, end, self.slack)], []
        if path == "labels":
            return sorted({k for labels, _ in self.select(params["match[]"], start, end, self.slack) for k in labels}), []
        if path.startswith("label/"):
            label = path.split("/")[1]
            match = params.get("match[]") if self.version >= "2.24" else None
            rows = self.select(match, start, end, self.slack) if match else [
                (labels, s) for labels, s in self.data
                if start is None or any(start - self.slack <= t <= end + self.slack for t, _ in s)]
            return sorted({labels[label] for labels, _ in rows if label in labels}), []
        if path == "query":
            return {"resultType": "vector", "result": self.instant(params["query"], float(params["time"]))}, []
        if path == "query_range":
            return {"resultType": "matrix", "result": self.canned.get(params["query"], [])}, []
        raise AssertionError("unexpected path " + path)

    def times(self, text, lo, hi):
        return [t for _, s in self.select(text) for t, _ in s if lo < t <= hi]

    def instant(self, query, at):
        one = lambda v: [{"metric": {}, "value": [at, str(v)]}]
        if query in self.canned:
            return self.canned[query]
        m = re.fullmatch(r"count\(count_over_time\((.*)\[(\d+)s\]\)\)", query)
        if m:
            n = sum(1 for _, s in self.select(m.group(1)) if any(at - int(m.group(2)) < t <= at for t, _ in s))
            return one(n) if n else []
        m = re.fullmatch(r"max_over_time\(timestamp\(count\(count_over_time\((.*)\[1h\]\)\)\)\[(\d+)s:1h\]\)", query)
        if m:
            steps = [s for s in range(int(at - int(m.group(2))) // 3600 * 3600 + 3600, int(at) + 1, 3600)
                     if self.times(m.group(1), s - 3600, s)]
            return one(max(steps)) if steps else []
        m = re.fullmatch(r"(max|min)_over_time\((?:max|min)\(timestamp\((.*)\)\)\[(\w+):(\w+)\]\)", query)
        if m:
            found = self.times(m.group(2), at - p.promql_duration(m.group(3)), at)
            return one((max if m.group(1) == "max" else min)(found)) if found else []
        m = re.fullmatch(r"count\((.*)\)", query)
        if m:
            n = sum(1 for _, s in self.select(m.group(1)) if any(at - 300 < t <= at for t, _ in s))
            return [{"metric": {}, "value": [at, str(n)]}] if n else []
        m = re.fullmatch(r"max\(count_over_time\((.*)\[10m\]\)\)", query)
        if m:
            counts = [sum(1 for t, _ in s if at - 600 < t <= at) for _, s in self.select(m.group(1))]
            return [{"metric": {}, "value": [at, str(max(counts))]}] if counts and max(counts) else []
        return []


def vector(*rows):
    return [{"metric": labels, "value": [T, str(v)]} for labels, v in rows]


def matrix(labels, start, values, step=60):
    return {"metric": labels, "values": [[start + i * step, str(v)] for i, v in enumerate(values) if v is not None]}


class Case(unittest.TestCase):
    def setUp(self):
        self.prom = FakePrometheus()
        patcher = mock.patch.object(p, "call", self.prom)
        patcher.start()
        self.addCleanup(patcher.stop)
        clock = mock.patch.object(p.time, "time", return_value=T + 3 * 86400)
        clock.start()
        self.addCleanup(clock.stop)

    def run_main(self, *args):
        out = io.StringIO()
        with redirect_stdout(out):
            code = p.main(["prom_tools.py"] + list(args))
        return code, out.getvalue()


class TimesAndNumbers(unittest.TestCase):
    def test_times(self):
        now = 1800000000.0
        self.assertEqual(p.parse_when("2026-01-15T09:55:00Z", now), T)
        self.assertEqual(p.parse_when("2026-01-15T09:55Z", now), T)
        self.assertEqual(p.parse_when("2026-01-15 16:55:00+07:00", now), T)
        self.assertEqual(p.parse_when("now-2h", now), now - 7200)
        self.assertEqual(p.parse_when("1768470900", now), T)
        with self.assertRaises(p.Usage):
            p.parse_when("yesterday", now)

    def test_steps(self):
        self.assertEqual(p.parse_step("5m"), 300)
        self.assertEqual(p.parse_step("90"), 90)
        self.assertEqual(p.auto_step(3 * 3600), 60)
        self.assertEqual(p.auto_step(24 * 3600), 600)
        self.assertEqual(p.auto_step(25 * 86400), 21600)
        self.assertEqual(p.promql_duration("1h30m"), 5400)
        self.assertIsNone(p.promql_duration("5m:1m"))

    def test_numbers(self):
        self.assertEqual(p.Unit("B").one(10.4 * 2 ** 30), "10.4 GiB")
        self.assertEqual(p.Unit("B/s").one(1536), "1.5 KiB/s")
        self.assertEqual(p.plain(3412345), "3.41M")
        self.assertEqual(p.plain(0.35713869929), "0.357")
        self.assertEqual(p.plain(4321), "4321")
        self.assertEqual(p.plain(42.0), "42")
        self.assertEqual(p.plain(float("nan")), "NaN")


class Selectors(unittest.TestCase):
    def test_benchmark_queries(self):
        sels, ranges = p.selectors('sum by (pod) (rate(container_cpu_cfs_throttled_periods_total{namespace="shop",'
                                   'pod=~"web-app-5c8f7d9b46-.*"}[5m])) / on (pod) group_left '
                                   'sum by (pod) (kube_pod_info{node="x"})')
        self.assertEqual([s.name() for s in sels], ["container_cpu_cfs_throttled_periods_total", "kube_pod_info"])
        self.assertEqual(ranges, ["5m"])
        self.assertEqual(sels[0].filters()[1].value, "web-app-5c8f7d9b46-.*")
        sels, _ = p.selectors('{__name__=~"node_load1|node_memory_MemAvailable_bytes", instance=~"10\\\\.20.*"}')
        self.assertIsNone(sels[0].name())
        self.assertEqual(sels[0].filters()[0].value, "10\\.20.*")

    def test_at_on_every_selector_becomes_the_time(self):
        query, at = p.handle_at('kube_pod_info{node="x"} @ 1768470960 * on (pod) kube_pod_status_ready @ 1768470960',
                                False, False)
        self.assertEqual(at, 1768470960)
        self.assertNotIn("@", query)
        for args in (("x @ 1 + y @ 2", False, False), ("x @ 1", True, False), ("x @ 1", False, True),
                     ("rate(x[5m] @ end())", False, False)):
            with self.assertRaises(p.Usage):
                p.handle_at(*args)

    def test_units(self):
        unit = lambda q: p.unit_of(q, p.selectors(q)[0]).kind
        self.assertEqual(unit('sum(container_memory_working_set_bytes{pod="a"})'), "B")
        self.assertEqual(unit('kube_pod_container_resource_requests{resource="memory"}'), "B")
        self.assertEqual(unit('rate(node_network_receive_bytes_total[5m])'), "B/s")
        self.assertIsNone(unit('count(container_memory_working_set_bytes)'))
        self.assertIsNone(unit('node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes'))
        self.assertIsNone(unit('kube_pod_container_resource_requests{resource="cpu"}'))
        self.assertEqual(unit('max by (pod) (kube_pod_created{namespace="cs"})'), "time")
        self.assertEqual(unit('timestamp(up{job="ec2"})'), "time")
        self.assertIsNone(unit('time() - kube_pod_created{namespace="cs"}'))
        self.assertEqual(p.Unit("time").one(1768470675), "2026-01-15 16:51:15 ICT")
        self.assertEqual(p.Unit("time").one(5), "5")


class Query(Case):
    def test_instant_prints_shared_labels_once_and_values_with_units(self):
        q = 'sum by (namespace, pod) (container_memory_working_set_bytes{instance="%s", container!=""})' % NODE
        self.prom.canned[q] = vector(({"namespace": "shop", "pod": "shop-api-6d8f-mm7d9"}, 9.7 * 2 ** 30),
                                     ({"namespace": "cs", "pod": "cs-order-admin-84f6c7d95b-x8z2s"}, 6.3 * 2 ** 30),
                                     ({"namespace": "cs", "pod": "cs-order-admin-6f8b9c7d4d-zhdl8"}, 512 * 2 ** 20))
        code, out = self.run_main("query", "core", q, "2026-01-15T09:55:00Z", "none", "none", "none", "none")
        self.assertEqual(code, 0)
        self.assertEqual(out.splitlines(), [
            "core · instant at 2026-01-15 16:55 ICT (09:55Z) · 3 series",
            "namespace=shop, pod=shop-api-6d8f-mm7d9: 9.7 GiB",
            "namespace=cs, pod=cs-order-admin-84f6c7d95b-x8z2s: 6.3 GiB",
            "namespace=cs, pod=cs-order-admin-6f8b9c7d4d-zhdl8: 512 MiB"])

    def test_instant_hides_noise_and_kube_state_metrics_target_labels(self):
        q = 'kube_pod_info{node="%s"}' % NODE
        base = {"__name__": "kube_pod_info", "node": NODE, "instance": "10.1.2.3:8080", "job": "kube-state-metrics",
                "kubernetes_node": "ip-10-20-61-9.ap-southeast-1.compute.internal", "uid": "u", "namespace": "cs"}
        self.prom.canned[q] = vector((dict(base, pod="cs-order-admin-84f6c7d95b-x8z2s", uid="u1", pod_ip="10.0.0.1"), 1),
                                     (dict(base, pod="cs-shop-1", uid="u2", pod_ip="10.0.0.2"), 1))
        code, out = self.run_main("query", "core", q, "2026-01-15T09:55:00Z")
        lines = out.splitlines()
        self.assertEqual(lines[0], "core · instant at 2026-01-15 16:55 ICT (09:55Z) · 2 series · same on all: "
                                   "__name__=kube_pod_info, namespace=cs, node=%s (+3 more)" % NODE)
        self.assertEqual(lines[1:], ["pod=cs-order-admin-84f6c7d95b-x8z2s: 1", "pod=cs-shop-1: 1"])

    def test_a_unit_label_of_byte_prints_bytes(self):
        q = 'kube_node_status_allocatable{node="%s"}' % NODE
        self.prom.canned[q] = vector(({"resource": "memory", "unit": "byte"}, 32.2e9), ({"resource": "cpu", "unit": "core"}, 7.91))
        code, out = self.run_main("query", "core", q, "2026-01-15T09:55:00Z")
        self.assertEqual(out.splitlines()[1:], ["resource=memory, unit=byte: 30 GiB", "resource=cpu, unit=core: 7.91"])

    def test_range_gives_min_max_last_starts_gaps_and_changes_in_ict(self):
        q = 'sum by (pod) (container_memory_working_set_bytes{namespace="cs", container!=""})'
        start = T - 900          # 16:40 ICT
        gib = 2 ** 30
        grow = [None] * 11 + [0.2 * gib, 1.9 * gib, 3.6 * gib, 5.0 * gib, 6.3 * gib] + [None] * 3 + \
               [7.0 * gib, 8.1 * gib, 9.0 * gib, 9.9 * gib, 10.2 * gib, 10.4 * gib, 10.4 * gib]
        self.prom.canned[q] = [matrix({"pod": "cs-order-admin-84f6c7d95b-x8z2s"}, start, grow),
                               matrix({"pod": "cs-order-admin-6f8b9c7d4d-zhdl8"}, start, [5.1 * gib] * 13)]
        code, out = self.run_main("query", "core", q, "none", "2026-01-15T09:40:00Z", "2026-01-15T10:05:00Z", "1m")
        self.assertEqual(code, 0)
        self.assertEqual(out.splitlines(), [
            "core · range 2026-01-15 16:40-17:05 ICT (09:40-10:05Z) · step 1m · 2 series",
            "pod=cs-order-admin-84f6c7d95b-x8z2s · from 16:51 · min 205 MiB at 16:51 · max 10.4 GiB at 17:04 · "
            "last 10.4 GiB at 17:05 · no data 16:56-16:58",
            "  changes (GiB): 16:51 0.2 → 16:52 1.9 → 16:53 3.6 → 16:54 5 → 16:55 6.3 → 16:59 7 → 17:00 8.1 → "
            "17:01 9 → 17:02 9.9 → 17:03 10.2 → 17:04 10.4",
            "pod=cs-order-admin-6f8b9c7d4d-zhdl8 · until 16:52 · constant 5.1 GiB"])

    def test_long_series_are_sampled_with_their_min_and_max(self):
        q = 'node_load1{kubernetes_node="%s"}' % NODE
        values = [10 + (i % 7) for i in range(301)]
        values[123], values[250] = 96, 0.5          # 13:58 and 16:05 ICT
        self.prom.canned[q] = [matrix({"kubernetes_node": NODE}, T - 300 * 60, values)]
        code, out = self.run_main("query", "core", q, "none", "now-3d-5h", "none", "none")
        self.assertEqual(code, 1)          # now-3d-5h is not a time
        code, out = self.run_main("query", "core", q, "none", "2026-01-15T04:55:00Z", "2026-01-15T09:55:00Z", "1m")
        lines = out.splitlines()
        self.assertEqual(lines[1], "value · min 0.5 at 16:05 · max 96 at 13:58 · last 16 at 16:55")
        points = lines[2][len("  points: "):].split(", ")
        self.assertEqual(len(points), 62)           # 60 evenly spaced, plus the min and the max
        self.assertEqual(points[0], "11:55 10")
        self.assertIn("13:58 96", points)
        self.assertIn("16:05 0.5", points)

    def test_many_series_are_cut_to_the_limit(self):
        q = 'up{job="ec2"}'
        self.prom.canned[q] = vector(*[({"instance": "host-%02d" % i}, i) for i in range(40)])
        code, out = self.run_main("query", "core", q, "none", "none", "none", "none", "5")
        lines = out.splitlines()
        self.assertEqual(lines[0], "core · instant at 2026-01-18 16:55 ICT (09:55Z) · 40 series, the 5 largest shown")
        self.assertEqual(lines[1], "instance=host-39: 39")
        self.assertEqual(lines[-1], "… 35 more series, from 0 to 34: add a filter, sum by or topk")

    def test_at_is_turned_into_time_and_said(self):
        q = 'kube_pod_info{node="%s"} @ 1768470900' % NODE
        self.prom.canned['kube_pod_info{node="%s"} ' % NODE] = vector(({"pod": "a"}, 1))
        code, out = self.run_main("query", "core", q)
        self.assertEqual(code, 0)
        self.assertTrue(out.startswith("note: ran at time 2026-01-15 16:55 ICT (09:55Z) instead of the @ in the query"))
        self.assertEqual(self.prom.calls[-1][1]["time"], "%.3f" % T)

    def test_a_window_older_than_retention_is_refused_before_querying(self):
        code, out = self.run_main("query", "support", "up", "2026-01-15T09:55:00Z")
        self.assertEqual(code, 0)
        self.assertEqual(out.strip(), "no data: support keeps 2 days of data, so nothing is left at "
                                      "2026-01-15 16:55 ICT (09:55Z).")
        self.assertEqual(self.prom.calls, [])

    def test_parse_errors_point_at_the_position(self):
        self.prom.fail = p.PromError('invalid parameter "query": 1:15: parse error: unexpected right parenthesis \')\'',
                                     "bad_data")
        code, out = self.run_main("query", "web", "sum(rate(x[5m])))")
        self.assertEqual(code, 1)
        self.assertEqual(out.splitlines()[-2:], ["  sum(rate(x[5m])))", "                ^"])

    def test_many_to_many_gets_the_aggregation_hint(self):
        self.prom.fail = p.PromError("found duplicate series for the match group {namespace=\"cs\", pod=\"a\"} on the "
                                     "right hand-side of the operation: many-to-many matching not allowed", "execution")
        code, out = self.run_main("query", "core", 'x * on (namespace, pod) group_left(node) kube_pod_info')
        self.assertEqual(code, 1)
        self.assertIn("max by (namespace, pod, node) (kube_pod_info{...})", out)


class NoData(Case):
    def test_missing_metric_lists_similar_names(self):
        self.prom.add({"__name__": "kong_http_status", "service": "shop-portal"}, T - 7200, T)
        self.prom.add({"__name__": "kong_latency_bucket", "service": "shop-portal"}, T - 7200, T)
        code, out = self.run_main("query", "core", 'sum by (code) (increase(kong_http_requests_total{service="shop-portal"}[5m]))',
                                  "2026-01-15T09:55:00Z")
        self.assertEqual(code, 0)
        self.assertEqual(out.splitlines()[1], "no metric named kong_http_requests_total on core; similar names: "
                                              "kong_http_status, kong_latency_bucket.")
        self.assertEqual(p.similar_names("kong_http_requests_total", ["a_b", "kong_bandwidth", "kong_http_status"]),
                         "; similar names: kong_http_status, kong_bandwidth")

    def test_node_name_in_instance_is_suggested_for_an_ip(self):
        for node in (NODE, "ip-10-20-61-9.ap-southeast-1.compute.internal"):
            self.prom.add({"__name__": "container_memory_working_set_bytes", "instance": node, "container": "app",
                           "namespace": "cs", "pod": "p-" + node[:15]}, T - 1800, T + 600)
        q = 'topk(6, sum by (pod) (container_memory_working_set_bytes{instance="10.20.60.250:9100", container!=""}))'
        code, out = self.run_main("query", "core", q, "none", "2026-01-15T09:40:00Z", "2026-01-15T10:10:00Z")
        lines = out.splitlines()
        self.assertEqual(lines[0], "no data: core · range 2026-01-15 16:40-17:10 ICT (09:40-10:10Z) · step 1m "
                                   "returned no series.")
        self.assertEqual(lines[2], '- instance="10.20.60.250:9100" matches nothing with the other filters. instance has '
                                   '2 values there, closest first: %s, ip-10-20-61-9.ap-southeast-1.compute.internal '
                                   '(this label holds the node name, not IP:port)' % NODE)

    def test_filter_that_breaks_the_combination_lists_the_values_left(self):
        for res in ("memory",):
            self.prom.add({"__name__": "kube_pod_container_resource_requests", "namespace": "shop", "resource": res,
                           "pod": "web-app-5c8f7d9b46-4xlvh"}, T - 7200, T)
        self.prom.add({"__name__": "kube_pod_container_resource_requests", "namespace": "shop", "resource": "cpu",
                       "pod": "shop-order-7d4c9b5f-lsqkd"}, T - 7200, T)
        q = 'sum(kube_pod_container_resource_requests{namespace="shop",resource="cpu",pod=~"web-app-5c8f7d9b46-.*"})'
        code, out = self.run_main("query", "web", q, "none", "2026-01-15T09:00:00Z", "2026-01-15T09:50:00Z")
        lines = out.splitlines()
        self.assertEqual(lines[1], 'kube_pod_container_resource_requests{namespace="shop",resource="cpu",'
                                   'pod=~"web-app-5c8f7d9b46-.*"} matches no series in the window:')
        self.assertEqual(lines[2:4], [
            '- resource="cpu" matches nothing with the other filters. resource has 1 value there: memory',
            '- pod=~"web-app-5c8f7d9b46-.*" matches nothing with the other filters. pod has 1 value there: '
            'shop-order-7d4c9b5f-lsqkd'])
        self.assertIn("no resource=\"cpu\" series when it requests memory only", lines[4])

    def test_cfs_metrics_note_the_cpu_limit(self):
        self.prom.add({"__name__": "container_cpu_cfs_throttled_periods_total", "namespace": "kube-system",
                       "pod": "coredns-1"}, T - 7200, T)
        q = 'sum(rate(container_cpu_cfs_throttled_periods_total{namespace="shop"}[5m]))'
        code, out = self.run_main("query", "web", q, "none", "2026-01-15T09:00:00Z", "2026-01-15T09:50:00Z")
        self.assertIn('- namespace="shop" matches nothing on its own. namespace has 1 value there: kube-system', out)
        self.assertEqual(out.count("\n"), 4)
        self.assertIn("container_cpu_cfs_* exist only for containers with a CPU limit.", out)

    def test_a_target_that_stopped_reporting_gives_its_last_sample(self):
        self.prom.add({"__name__": "node_memory_MemAvailable_bytes", "kubernetes_node": "ip-10-20-60-109.ap-southeast-1.compute.internal"},
                      T - 20 * 3600, T - 13 * 3600)
        self.prom.add({"__name__": "node_memory_MemAvailable_bytes", "kubernetes_node": NODE}, T - 20 * 3600, T)
        q = 'node_memory_MemAvailable_bytes{kubernetes_node="ip-10-20-60-109.ap-southeast-1.compute.internal"}'
        code, out = self.run_main("query", "core", q, "none", "2026-01-15T00:00:00Z", "2026-01-15T03:00:00Z")
        self.assertIn("has no sample in the window; its last sample was at 2026-01-15 03:55 ICT (20:55Z): the target "
                      "stopped reporting", out)
        self.prom.data.pop()          # the metric itself is gone from the window
        code, out = self.run_main("query", "core", q, "none", "2026-01-15T00:00:00Z", "2026-01-15T03:00:00Z")
        self.assertIn("node_memory_MemAvailable_bytes has no series at all in the window; %s last had a sample at "
                      "2026-01-15 03:55 ICT (20:55Z)." % q, out)

    def test_a_dead_node_is_found_although_the_index_still_lists_it(self):
        self.prom.slack = 2 * 86400           # compacted blocks span days
        dead = "ip-10-20-60-109.ap-southeast-1.compute.internal"
        self.prom.add({"__name__": "node_memory_MemAvailable_bytes", "kubernetes_node": dead}, T - 30 * 3600, T - 26 * 3600)
        self.prom.add({"__name__": "node_memory_MemAvailable_bytes", "kubernetes_node": NODE}, T - 30 * 3600, T)
        q = 'node_memory_MemAvailable_bytes{kubernetes_node="%s"}' % dead
        code, out = self.run_main("query", "core", q, "none", "2026-01-15T00:00:00Z", "2026-01-15T03:00:00Z")
        self.assertIn("its last sample was at 2026-01-14 14:55 ICT (07:55Z)", out)

    def test_a_pod_created_after_the_window(self):
        self.prom.add({"__name__": "kube_pod_info", "namespace": "cs", "pod": "cs-order-admin-84f6c7d95b-x8z2s"}, T - 240, T)
        self.prom.add({"__name__": "kube_pod_info", "namespace": "cs", "pod": "cs-order-admin-6f8b9c7d4d-zhdl8"}, T - 7200, T)
        q = 'kube_pod_info{pod="cs-order-admin-84f6c7d95b-x8z2s"}'
        code, out = self.run_main("query", "core", q, "none", "2026-01-15T09:00:00Z", "2026-01-15T09:50:00Z")
        self.assertIn("its first sample after it was at 2026-01-15 16:51 ICT (09:51Z): the object did not exist yet", out)

    def test_a_workload_name_in_namespace_points_at_its_namespace(self):
        for pod in ("web-app-5c8f7d9b46-4xlvh", "shop-order-7d4c9b5f-lsqkd"):
            self.prom.add({"__name__": "container_cpu_usage_seconds_total", "namespace": "shop", "container": "app",
                           "pod": pod}, T - 7200, T)
        self.prom.add({"__name__": "container_cpu_usage_seconds_total", "namespace": "cattle-system", "container": "app",
                       "pod": "rancher-1"}, T - 7200, T)
        q = 'sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="web-app",container!=""}[5m]))'
        code, out = self.run_main("query", "web", q, "none", "2026-01-15T09:00:00Z", "2026-01-15T09:50:00Z")
        lines = out.splitlines()
        self.assertEqual(lines[2], '- namespace="web-app" matches nothing with the other filters. namespace '
                                   'has 2 values there, closest first: cattle-system, shop')
        self.assertEqual(lines[3], "  pods named web-app-* are in namespace shop.")

    def test_an_instant_query_after_the_pods_were_gone(self):
        self.prom.add({"__name__": "kube_pod_info", "namespace": "shop", "pod": "web-app-5c8f7d9b46-4xlvh"},
                      T - 3000, T - 1200)
        q = 'kube_pod_info{pod=~"web-app-5c8f7d9b46-.*"}'
        code, out = self.run_main("query", "web", q, "2026-01-15T09:55:00Z")
        self.assertIn("has series in the hour before 2026-01-15 16:55 ICT (09:55Z) but none within 5 minutes of it; the "
                      "last sample was at 2026-01-15 16:35 ICT (09:35Z)", out)

    def test_selectors_that_match_point_at_the_comparison_or_join(self):
        self.prom.add({"__name__": "kube_pod_container_status_restarts_total", "namespace": "cs", "pod": "a"}, T - 3600, T)
        code, out = self.run_main("query", "core", 'kube_pod_container_status_restarts_total{namespace="cs"} > 0',
                                  "2026-01-15T09:55:00Z")
        self.assertIn("Every selector matches series, so the empty result comes from the rest of the query: a comparison", out)
        self.prom.add({"__name__": "kube_pod_info", "namespace": "cs", "pod": "a", "node": NODE}, T - 3600, T)
        code, out = self.run_main("query", "core", 'sum by (pod) (kube_pod_container_status_restarts_total) * on '
                                  '(namespace, pod) group_left(node) kube_pod_info{node="%s"}' % NODE, "2026-01-15T09:55:00Z")
        self.assertIn("rest of the query: by (pod) drops namespace, which on (namespace, pod) joins on: add namespace to "
                      "the by list; or a join", out)

    def test_old_prometheus_uses_the_series_api(self):
        self.prom.version = "2.21.0"
        now = T + 3 * 86400
        self.prom.add({"__name__": "kube_pod_info", "namespace": "support", "pod": "api-1"}, now - 3600, now)
        self.prom.add({"__name__": "up", "namespace": "other"}, now - 3600, now)
        code, out = self.run_main("query", "support", 'kube_pod_info{namespace="shop"}', "none", "now-1h")
        self.assertIn('- namespace="shop" matches nothing on its own. namespace has 1 value there: support', out)
        self.assertNotIn("label/namespace/values", [c[0] for c in self.prom.calls])

    def test_short_ranges_over_a_slow_scrape_are_flagged(self):
        self.prom.add({"__name__": "container_cpu_usage_seconds_total", "namespace": "shop", "pod": "a"}, T - 3600, T, step=60)
        code, out = self.run_main("query", "web", 'rate(container_cpu_usage_seconds_total{namespace="shop"}[1m]) > 5',
                                  "2026-01-15T09:55:00Z")
        self.assertIn("A range of [1m] holds about 1 sample here: container_cpu_usage_seconds_total is scraped about "
                      "every 60s, and rate or increase need two. Use [5m] or more.", out)


class Series(Case):
    def test_a_word_lists_metric_names_with_type_and_help(self):
        self.prom.add({"__name__": "kong_http_status", "service": "a"}, T + 3 * 86400 - 600, T + 3 * 86400)
        self.prom.add({"__name__": "kong_bandwidth", "service": "a"}, T + 3 * 86400 - 600, T + 3 * 86400)
        self.prom.meta = {"kong_http_status": [{"type": "counter", "help": "HTTP status codes per service in Kong"}]}
        code, out = self.run_main("series", "core", "kong_")
        self.assertEqual(out.splitlines(), [
            "core · 2 metric names contain kong_ (2026-01-18 15:55-16:55 ICT (08:55-09:55Z))",
            "kong_bandwidth",
            "kong_http_status  counter · HTTP status codes per service in Kong"])

    def test_a_selector_lists_its_labels_and_one_label_lists_all_values(self):
        now = T + 3 * 86400
        for pod in ("cs-order-admin-1", "cs-shop-2"):
            self.prom.add({"__name__": "kube_pod_info", "namespace": "cs", "pod": pod, "node": NODE, "uid": pod + "u",
                           "instance": "10.0.0.9:8080"}, now - 600, now)
        self.prom.meta = {"kube_pod_info": [{"type": "gauge", "help": "Information about pod."}]}
        code, out = self.run_main("series", "core", 'kube_pod_info{namespace="cs"}')
        self.assertEqual(out.splitlines(), [
            'core · kube_pod_info{namespace="cs"} · 2026-01-18 15:55-16:55 ICT (08:55-09:55Z)',
            "kube_pod_info: gauge · Information about pod.",
            "2 series at 2026-01-18 16:55 ICT (09:55Z).",
            "Labels, with how many values each has in the window:",
            "  namespace (1): cs",
            "  pod (2): cs-order-admin-1, cs-shop-2",
            "  node (1): %s" % NODE,
            "  other labels: instance 1, uid 2"])
        code, out = self.run_main("series", "core", 'kube_pod_info{namespace="cs"}', "none", "none", "pod")
        self.assertEqual(out.splitlines()[-1], "pod, 2 values: cs-order-admin-1, cs-shop-2")


    def test_long_value_lists_are_cut_and_node_labels_hidden(self):
        now = T + 3 * 86400
        for i in range(900):
            self.prom.add({"__name__": "kminion_kafka_consumer_group_topic_lag", "group_id": "_confluent-ksql-query-%04d" % i,
                           "highmem": "true"}, now - 600, now)
        code, out = self.run_main("series", "core", "kminion_kafka_consumer_group_topic_lag", "none", "none", "group_id")
        last = out.splitlines()[-1]
        self.assertTrue(last.startswith("group_id, 900 values: _confluent-ksql-query-0000, "))
        self.assertTrue(last.endswith(" more: narrow the match with a regex on group_id"))
        self.assertLess(len(last), p.LIST_CHARS + 200)
        code, out = self.run_main("series", "core", "kminion_kafka_consumer_group_topic_lag")
        self.assertEqual(out.splitlines()[-1], "  other labels: highmem 1")


class Rules(Case):
    def setUp(self):
        Case.setUp(self)
        self.prom.groups = [{"name": "kafka.rules", "rules": [
            {"type": "alerting", "name": "KafkaConsumerLagHigh", "query": "sum by (group_id) (kminion_kafka_consumer_group_topic_lag) > 1e6",
             "duration": 300, "labels": {"severity": "warning"}, "annotations": {"summary": "Lag of {{ $labels.group_id }}"},
             "state": "firing", "alerts": [{"labels": {"alertname": "KafkaConsumerLagHigh", "group_id": "data-worker", "severity": "warning"},
                                            "state": "firing", "activeAt": "2026-01-15T01:02:03.123456789Z", "value": "3.4e+06"}]},
            {"type": "recording", "name": "x:y", "query": "sum(x)"},
            {"type": "alerting", "name": "KafkaBrokerDown", "query": "up{job=\"kafka\"} == 0", "duration": 0, "state": "inactive"}]}]

    def test_by_name(self):
        code, out = self.run_main("rules", "core", "consumerlag")
        self.assertEqual(out.splitlines(), [
            "core · KafkaConsumerLagHigh · group kafka.rules · firing (1 alerts)",
            "  expr: sum by (group_id) (kminion_kafka_consumer_group_topic_lag) > 1e6",
            "  for 5m · labels: severity=warning",
            "  summary: Lag of {{ $labels.group_id }}",
            "  firing since 2026-01-15 08:02:03 ICT (01:02:03Z) · group_id=data-worker · value 3.4M"])

    def test_firing_and_unknown(self):
        code, out = self.run_main("rules", "core", "none")
        self.assertEqual(out.splitlines()[0], "core · 1 alerts firing, 0 pending (2 alerting rules)")
        code, out = self.run_main("rules", "core", "KafkaBrokrDwn")
        self.assertIn("closest: KafkaBrokerDown", out)
        code, out = self.run_main("rules", "core", "job=\"kafka\"")
        self.assertEqual(out.splitlines()[0], "core · KafkaBrokerDown · group kafka.rules · inactive")


class Main(Case):
    def test_bad_instance_and_empty_query(self):
        self.assertEqual(self.run_main("query", "prod", "up")[0], 1)
        code, out = self.run_main("query", "core", "none")
        self.assertEqual((code, out.strip()), (1, "error: query is empty"))


if __name__ == "__main__":
    unittest.main()
