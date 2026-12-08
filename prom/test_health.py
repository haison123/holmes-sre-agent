"""Tests for health.py with canned Prometheus answers (no network).

    PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v

The node checks send fixed PromQL; the fake answers each by a fragment of its text. The fixtures model a node that ran
out of memory and lost its kubelet for a few minutes, a node that left the cluster, and a rollout whose new pod landed
on the node that ran out of memory.
"""
import io
import unittest
from contextlib import redirect_stdout
from unittest import mock

import health
import prom_tools as p
from test_prom_tools import FakePrometheus

T = 1768470900                  # 2026-01-15 09:55:00 UTC = 16:55 ICT
BEGIN, END = T - 1800, T + 900  # 16:25-17:10 ICT
NODE = "ip-10-20-60-250.ap-southeast-1.compute.internal"
GIB = 2 ** 30


def flat(value, start=BEGIN, end=END, step=60):
    return [(t, value(t) if callable(value) else value) for t in range(start, end + 1, step)]


def vector(*rows):
    return [{"metric": m, "value": [T, str(v)]} for m, v in rows]


class Canned:
    """at_ and range_ answered by the first fragment found in the query."""

    def __init__(self):
        self.instant, self.ranges, self.seen = [], [], []

    def at_(self, prom, query, at):
        self.seen.append(query)
        return next((rows(at) if callable(rows) else rows for key, rows in self.instant if key in query), [])

    def range_(self, prom, query, begin, finish, step):
        self.seen.append(query)
        return next((series for key, series in self.ranges if key in query), [])


class Case(unittest.TestCase):
    def setUp(self):
        self.fake = Canned()
        self.prom = FakePrometheus()
        self.prom.add({"__name__": "kube_node_info", "node": NODE}, BEGIN, END)
        self.prom.add({"__name__": "kube_node_info", "node": "ip-10-20-61-9.ap-southeast-1.compute.internal"}, BEGIN, END)
        for target, fake in ((health, "at_"), (health, "range_")):
            patcher = mock.patch.object(target, fake, getattr(self.fake, fake))
            patcher.start()
            self.addCleanup(patcher.stop)
        for patcher in (mock.patch.object(p, "call", self.prom), mock.patch.object(p.time, "time", return_value=T + 86400),
                        mock.patch.object(health.time, "time", return_value=T + 86400)):
            patcher.start()
            self.addCleanup(patcher.stop)

    def run_main(self, *args):
        out = io.StringIO()
        with redirect_stdout(out):
            code = health.main(["health.py", "node"] + list(args))
        return code, out.getvalue()


class Node(Case):
    def incident(self):
        f = self.fake
        f.instant += [
            ("max(timestamp(", lambda at: vector(({}, at - 20))),
            ("kube_node_labels", vector(({"label_beta_kubernetes_io_instance_type": "m5.2xlarge",
                                          "label_eks_amazonaws_com_capacityType": "ON_DEMAND",
                                          "label_eks_amazonaws_com_nodegroup": "default-al2023",
                                          "label_failure_domain_beta_kubernetes_io_zone": "ap-southeast-1a"}, 1))),
            ("kube_node_created", vector(({}, 1758705385))),
            ("kube_node_status_allocatable", vector(({"resource": "memory"}, 30 * GIB), ({"resource": "cpu"}, 7.91),
                                                    ({"resource": "pods"}, 58))),
            ("node_memory_MemTotal_bytes", vector(({}, 31 * GIB))),
            ("count(node_cpu_seconds_total", vector(({}, 8))),
            ("kube_pod_created", vector(({"namespace": "cs", "pod": "cs-order-admin-x8z2s"}, T - 225),
                                        ({"namespace": "shop", "pod": "shop-api-mm7d9"}, T - 86400),
                                        ({"namespace": "kube-system", "pod": "aws-node-abc"}, T + 300))),
            ("restarts_total", vector(({"namespace": "shop", "pod": "shop-api-mm7d9"}, 1),
                                      ({"namespace": "supply", "pod": "vendor-portal-vc75f"}, 1))),
            ("last_terminated_reason", vector(({"namespace": "shop", "pod": "shop-api-mm7d9", "reason": "OOMKilled"}, 1))),
            ("created_by_kind", vector(({"namespace": "kube-system", "pod": "aws-node-abc", "created_by_kind": "DaemonSet"}, 1))),
            ("kube_pod_status_phase", []),
            ("resource_requests", vector(({"namespace": "cs", "pod": "cs-order-admin-x8z2s"}, 4096 * 2 ** 20),
                                         ({"namespace": "shop", "pod": "shop-api-mm7d9"}, 512 * 2 ** 20))),
            ("resource_limits", vector(({"namespace": "cs", "pod": "cs-order-admin-x8z2s"}, 16384 * 2 ** 20))),
        ]
        mem = flat(lambda t: 0.43 * GIB if t == T + 120 else 6 * GIB)
        f.ranges += [
            ("kube_node_info{node=", [({}, flat(1))]),
            ("kube_node_status_condition", [
                ({"condition": "Ready", "status": "unknown"}, flat(1, T + 60, T + 180)),
                ({"condition": "DiskPressure", "status": "true"}, flat(1, T + 360, T + 600)),
                ({"condition": "DiskPressure", "status": "unknown"}, flat(1, T + 60, T + 180))]),
            ("kube_node_spec_unschedulable", [({}, flat(1, T - 120, T + 240))]),
            ("node_memory_MemAvailable_bytes", [({}, mem)]),
            ("node_load1", [({}, flat(lambda t: 96 if t == T + 120 else 3))]),
            ("rate(node_cpu_seconds_total", [({}, flat(lambda t: 0.94 if t == T + 240 else 0.3))]),
            ("node_filesystem_avail_bytes", [({}, flat(13.1 * GIB))]),
            ("container_memory_working_set_bytes", [
                ({"namespace": "shop", "pod": "shop-api-mm7d9"}, flat(lambda t: 9.8 * GIB if t == T + 420 else 7.6 * GIB)),
                ({"namespace": "cs", "pod": "cs-order-admin-x8z2s"}, flat(lambda t: 6.3 * GIB, T - 240, END)),
                ({"namespace": "supply", "pod": "vendor-portal-vc75f"}, flat(0.1 * GIB))]),
        ]

    def test_one_call_gives_the_node_story(self):
        self.incident()
        code, out = self.run_main("prod-core", "ip-10-20-60-250", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        self.assertEqual(code, 0)
        lines = out.splitlines()
        self.assertEqual(lines[0], "node %s · prod-core (core) · m5.2xlarge ON_DEMAND · nodegroup default-al2023 · "
                                   "ap-southeast-1a · joined 2025-09-24 16:16:25 ICT" % NODE)
        self.assertEqual(lines[1], "window 2026-01-15 16:25-17:10 ICT (09:25-10:10Z), step 1m · allocatable 30 GiB memory, "
                                   "7.91 CPU, 58 pods")
        self.assertEqual(lines[2], "conditions: cordoned 16:53-16:59 · Ready unknown 16:56-16:58 · DiskPressure unknown "
                                   "16:56-16:58, true 17:01-17:05")
        self.assertEqual(lines[3], "node-exporter: MemAvailable 6 GiB at 16:25 → min 440 MiB at 16:57 → 6 GiB at 17:10 "
                                   "(of 31 GiB) · load1 max 96 at 16:57 (8 CPUs) · CPU busy max 94% at 16:59 · free disk "
                                   "on / min 13.1 GiB at 16:25")
        self.assertEqual(lines[4], "at 16:57, the lowest MemAvailable: its pods request 4.5 GiB and use 14 GiB (3.1x their "
                                   "requests), of 30 GiB allocatable")
        self.assertTrue(lines[5].startswith("pods by memory at 16:57"))
        self.assertRegex(lines[6], r"^shop/shop-api-mm7d9 +512 MiB +7.6 GiB +9.8 GiB \(17:02\) +none +restarted 1 \(OOMKilled\)$")
        self.assertRegex(lines[7], r"^cs/cs-order-admin-x8z2s +4 GiB +6.3 GiB +6.3 GiB \(16:51\) +16 GiB +new 16:51$")
        self.assertRegex(lines[8], r"^supply/vendor-portal-vc75f +none +102 MiB .* +restarted 1$")
        self.assertEqual(len(lines), 9)      # the new DaemonSet pod is left out

    def test_a_node_that_left_is_cut_at_its_last_sample(self):
        self.incident()
        f = self.fake
        f.ranges[0] = ("kube_node_info{node=", [({}, flat(1, BEGIN, T + 300))])
        f.ranges[2] = ("kube_node_spec_unschedulable", [({}, flat(1, T + 240, T + 300))])
        f.ranges[3] = ("node_memory_MemAvailable_bytes", [({}, flat(6 * GIB, BEGIN, T + 300))])
        code, out = self.run_main("prod-core", "10.20.60.250", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        self.assertIn("the node left the cluster at 16:59 (its last kube-state-metrics sample).", out)
        self.assertIn("conditions: Ready unknown 16:56-16:58 · DiskPressure unknown 16:56-16:58 · cordoned 16:59\n", out)
        self.assertIn("stopped reporting at 16:59 (last sample)", out)
        self.assertIn("other pods: cs/cs-order-admin-x8z2s new 16:51", out)

    def test_the_pods_past_the_top_ten_are_named_by_workload(self):
        self.incident()
        f = self.fake
        pods = [(("ops", "big-%d-7f9c4b6d58-4zrrv" % i), "ReplicaSet", (20 - i) * GIB / 10) for i in range(11)]
        pods += [(("ops", "redis-0"), "StatefulSet", 0.2 * GIB), (("kube-system", "aws-node-xyz12"), "DaemonSet", 0.1 * GIB),
                 (("batch", "nightly-29341234-abcde"), "Job", 0.05 * GIB)]
        f.ranges = [r for r in f.ranges if r[0] != "container_memory_working_set_bytes"] + [
            ("container_memory_working_set_bytes", [({"namespace": k[0], "pod": k[1]}, flat(use)) for k, _, use in pods])]
        f.instant = [r for r in f.instant if r[0] != "created_by_kind"] + [
            ("created_by_kind", vector(*[({"namespace": k[0], "pod": k[1], "created_by_kind": kind}, 1) for k, kind, _ in pods]))]
        code, out = self.run_main("prod-core", "ip-10-20-60-250", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        self.assertIn("… 4 more pods using", out)
        self.assertIn("together: batch/nightly-29341234-abcde, ops/big-10, ops/redis\n", out)

    def test_a_taint_says_why_the_node_was_cordoned(self):
        self.incident()
        self.fake.ranges.insert(0, ("kube_node_spec_taint", [
            ({"key": "memory-threshold-reached", "effect": "NoSchedule"}, flat(1, T - 120, T + 240)),
            ({"key": "dedicated", "effect": "NoSchedule"}, flat(1))]))
        code, out = self.run_main("prod-core", "ip-10-20-60-250", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        self.assertIn("conditions: taint dedicated:NoSchedule start-end · cordoned 16:53-16:59 · taint "
                      "memory-threshold-reached:NoSchedule 16:53-16:59 (memory-threshold-monitor: memory use passed "
                      "the node's threshold) · Ready unknown 16:56-16:58", out)
        query = next(q for q in self.fake.seen if "kube_node_spec_taint" in q)
        self.assertIn('key!~"node[.]kubernetes[.]io/.*|node[.]cloudprovider[.]kubernetes[.]io/.*"', query)

    def test_an_exporter_that_went_silent_is_not_read_past_its_last_sample(self):
        # The series reaches the end of the window through the lookback, but its last real sample is at 17:00.
        self.incident()
        self.fake.instant[0] = ("max(timestamp(", lambda at: vector(({}, T + 300)))
        code, out = self.run_main("prod-core", "ip-10-20-60-250", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        self.assertIn("node-exporter: MemAvailable 6 GiB at 16:25 → min 440 MiB at 16:57 → 6 GiB at 17:01 (of 31 GiB)", out)
        self.assertIn("stopped reporting at 17:00 (last sample)", out)

    def test_a_name_that_matches_nothing_or_several(self):
        code, out = self.run_main("prod-core", "ip-10-0-0-1", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        self.assertEqual(out.strip(), "no node matching ip-10-0-0-1 on prod-core between 2026-01-15 16:25 ICT (09:25Z) and "
                                      "2026-01-15 17:10 ICT (10:10Z) (or in the day before).")
        code, out = self.run_main("prod-core", "ip-10-20-6", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        self.assertTrue(out.startswith("ip-10-20-6 matches several nodes on prod-core: ip-10-20-60-250"))

    def test_bad_arguments(self):
        self.assertEqual(self.run_main("prd", "x")[0], 1)
        self.assertEqual(self.run_main("prod-core", "x", "2026-01-15T10:00:00Z", "2026-01-15T09:00:00Z")[0], 1)


class Workload(Case):
    def run_workload(self, *args):
        out = io.StringIO()
        with redirect_stdout(out):
            code = health.main(["health.py", "workload"] + list(args))
        return code, out.getvalue()

    def rollout(self, extra_pods=0):
        f = self.fake
        new, old = "cs-order-admin-84f6c7d95b-x8z2s", "cs-order-admin-6f8b9c7d4d-zhdl8"
        f.instant += [
            ("kube_deployment_created", vector(({"namespace": "cs"}, 1623758700))),
            ("kube_replicaset_owner", vector(({"replicaset": "cs-order-admin-84f6c7d95b"}, 1),
                                             ({"replicaset": "cs-order-admin-6f8b9c7d4d"}, 1))),
            ("kube_pod_created", vector(({"pod": new}, T - 225), ({"pod": old}, T - 8 * 86400))),
            ("timestamp(kube_pod_info", vector(({"pod": new}, END), ({"pod": old}, T - 180))),
            ("kube_pod_container_info", vector(
                ({"pod": new, "container": "cs-order-admin", "image": "registry.example.com/cs/cs-order-admin:1.4.2"}, 1),
                ({"pod": old, "container": "cs-order-admin", "image": "registry.example.com/cs/cs-order-admin:1.4.1"}, 1))),
            ("restarts_total", []),
            ("resource_requests", vector(({"pod": new, "resource": "memory"}, 4096 * 2 ** 20),
                                         ({"pod": old, "resource": "memory"}, 4096 * 2 ** 20))),
            ("resource_limits", vector(({"pod": new, "resource": "memory"}, 16384 * 2 ** 20))),
            ("max_over_time(sum(container_memory", vector(({}, 12.1 * GIB))),
            ("pod=\"cs-order-admin-6f8b9c7d4d-zhdl8\"", vector(({}, 8.74 * GIB))),
        ]
        pods = [({"pod": new, "node": NODE, "created_by_name": "cs-order-admin-84f6c7d95b"}, flat(1, T - 180, END)),
                ({"pod": old, "node": "ip-10-20-78-37.ap-southeast-1.compute.internal", "created_by_name": "cs-order-admin-6f8b9c7d4d"},
                 flat(1, BEGIN, T + 120))]
        mem = {new: flat(lambda t: 9.49 * GIB, T - 180, END), old: flat(10.2 * GIB, BEGIN, T + 120)}
        for i in range(extra_pods):
            name = "cs-order-admin-6f8b9c7d4d-p%04d" % i
            pods.append(({"pod": name, "node": "ip-10-20-61-9.ap-southeast-1.compute.internal",
                          "created_by_name": "cs-order-admin-6f8b9c7d4d"}, flat(1)))
            mem[name] = flat((5 + i / 10.0) * GIB)
        f.ranges += [
            ("kube_deployment_spec_replicas", [({}, flat(1))]),
            ("kube_deployment_status_replicas_available", [({}, flat(lambda t: 0 if T + 120 <= t < T + 180 else 1))]),
            ("kube_pod_info{", pods),
            ("kube_pod_status_ready", [({"pod": new}, flat(0, T + 120, T + 120))]),
            ("container_memory_working_set_bytes", [({"pod": k}, v) for k, v in mem.items()]),
            ("container_cpu_usage_seconds_total", []),
        ]
        return new, old

    def test_a_rollout_with_versions_pods_and_the_same_age_check(self):
        new, old = self.rollout()
        code, out = self.run_workload("prod-core", "cs-order-admin", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        self.assertEqual(code, 0)
        lines = out.splitlines()
        self.assertEqual(lines[0], "Deployment cs/cs-order-admin · prod-core (core) · window 2026-01-15 16:25-17:10 ICT "
                                   "(09:25-10:10Z), step 1m")
        self.assertEqual(lines[1], "replicas: desired 1 · available 1 → 0 at 16:57 → 1 at 16:58")
        self.assertEqual(lines[2], "versions: 84f6c7d95b cs-order-admin:1.4.2 (1 pod, pods from 16:51) · 6f8b9c7d4d "
                                   "cs-order-admin:1.4.1 (1 pod, pods until 16:52)")
        self.assertEqual(lines[4], "- %s · cs-order-admin:1.4.2 · ip-10-20-60-250 · new 16:51 · not ready 16:57 · memory 9.49 GiB "
                                   "at 17:10, peak 9.49 GiB at 16:52, request 4 GiB, limit 16 GiB" % new)
        self.assertEqual(lines[5], "- %s · cs-order-admin:1.4.1 · ip-10-20-78-37 · gone after 16:52 · memory 10.2 GiB at 16:53, "
                                   "peak 10.2 GiB at 16:25, request 4 GiB, limit none" % old)
        self.assertTrue(lines[6].startswith("same age (19m): cs-order-admin:1.4.2 %s uses 9.49 GiB; cs-order-admin:1.4.1 %s used 8.74 GiB at "
                                            "2026-01-07 17:13:45 ICT, and peaked at 12.1 GiB over its 8 days" % (new, old)))
        self.assertEqual(len(lines), 7)          # no "now" line without data

    def test_many_pods_of_one_version_are_summarized(self):
        self.rollout(extra_pods=6)
        code, out = self.run_workload("prod-core", "cs/cs-order-admin", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        lines = out.splitlines()
        self.assertIn("6f8b9c7d4d cs-order-admin:1.4.1 (7 pods, running)", lines[2])
        summary = [l for l in lines if l.startswith("- cs-order-admin:1.4.1 · 7 pods on 2 nodes")]
        self.assertEqual(len(summary), 1, out)
        self.assertIn("  - cs-order-admin-6f8b9c7d4d-zhdl8 · ip-10-20-78-37 · gone after 16:52", out)
        self.assertNotIn("p0003 ·", out)          # an unremarkable pod of a big version is not listed alone

    def test_unknown_and_ambiguous_names(self):
        self.prom.add({"__name__": "kube_deployment_created", "deployment": "cs-order-admin", "namespace": "cs"}, BEGIN, END)
        code, out = self.run_workload("prod-core", "order-admn", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        self.assertEqual(out.strip(), "no Deployment, StatefulSet or DaemonSet named order-admn on prod-core; similar: "
                                      "Deployment cs-order-admin.")
        self.fake.instant.append(("kube_deployment_created", vector(({"namespace": "cs"}, 1), ({"namespace": "shop"}, 1))))
        code, out = self.run_workload("prod-core", "web", "2026-01-15T09:25:00Z", "2026-01-15T10:10:00Z")
        self.assertEqual(out.strip(), "web is a Deployment in cs and a Deployment in shop on prod-core: give namespace/name.")


if __name__ == "__main__":
    unittest.main()
