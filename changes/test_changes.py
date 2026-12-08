"""Tests for changes.py with a fake Prometheus and a fake GitLab (no network).

    PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v
"""
import os
import re
import time
import unittest

import changes

T = 1768447815                 # 2026-01-15 03:30:15 UTC: a sample cs-order-admin rollout
START, END = T - 3300, T + 307  # 02:35:15 .. 03:35:22 UTC
NODE = "ip-10-20-1-23.ap-southeast-1.compute.internal"
IMG = "registry.gitlab.com/example-org/cs/cs-order-admin:"


def series(metric, value=None, values=None):
    out = {"metric": metric}
    if values is not None:
        out["values"] = values
    else:
        out["value"] = [0, str(value)]
    return out


class FakePrometheus:
    """Answers the queries changes.py sends from canned rows; records them."""

    def __init__(self):
        self.queries = []
        self.rs_created = [series({"namespace": "cs", "replicaset": "cs-order-admin-84f6c7d95b"}, T)]
        self.rs_active_end = [("cs", "cs-order-admin-84f6c7d95b")]
        self.rs_active_start = [("cs", "cs-order-admin-6f8b9c7d4d")]
        self.owners = [series({"namespace": "cs", "replicaset": "cs-order-admin-84f6c7d95b", "owner_name": "cs-order-admin"}, 1),
                       series({"namespace": "cs", "replicaset": "cs-order-admin-6f8b9c7d4d", "owner_name": "cs-order-admin"}, 1)]
        self.pods_before = [series({"pod": "cs-order-admin-6f8b9c7d4d-zhdl8", "container": "cs-order-admin", "image": IMG + "1.4.1"}, 1)]
        self.pods_after = [series({"pod": "cs-order-admin-84f6c7d95b-x8z2s", "container": "cs-order-admin", "image": IMG + "1.4.2"},
                                  values=[[T, "1"]])]
        self.pod_nodes = [series({"pod": "cs-order-admin-84f6c7d95b-x8z2s", "node": NODE}, values=[[T, "1"]])]
        self.sts_revisions = []
        self.nodes_start = ["n1", "n2"]
        self.nodes_end = ["n1", "n2"]
        self.nodes_created = []

    def __call__(self, cluster, path, params):
        q = params["query"]
        self.queries.append((path, q, params))
        at = float(params.get("time", 0))
        if q.startswith("kube_replicaset_created >"):
            return self.rs_created
        if q == "kube_replicaset_spec_replicas > 0":
            rows = self.rs_active_end if at >= END else self.rs_active_start
            return [series({"namespace": ns, "replicaset": rs}, 1) for ns, rs in rows]
        if q.startswith("kube_replicaset_spec_replicas{"):
            return [series({"namespace": ns, "replicaset": rs}, values=[[T - 600, "1"]]) for ns, rs in self.rs_active_end
                    if re.search(rs, q)]
        if q.startswith("kube_replicaset_owner"):
            return self.owners
        if q.startswith("kube_statefulset_status_update_revision"):
            return self.sts_revisions
        if q.startswith("kube_pod_container_info"):
            return self.pods_after if path == "query_range" else self.pods_before
        if q.startswith("kube_pod_info"):
            return self.pod_nodes
        if q.startswith("kube_node_created"):
            return [series({"node": n}, t) for n, t in self.nodes_created]
        if q == "kube_node_info":
            return [series({"node": n}, 1) for n in (self.nodes_end if at >= END else self.nodes_start)]
        if q.startswith("kube_node_info{"):
            return [series({"node": n}, values=[[START, "1"], [START + 900, "1"]]) for n in self.nodes_start
                    if n not in self.nodes_end]
        raise AssertionError("unexpected query " + q)


class FakeGitLab:
    def __init__(self):
        self.calls = []
        self.commits = [{"id": "3f1c0de2a7b94c5e8d61f0a2b7c4e9d1a5f3b2c8", "short_id": "3f1c0de2",
                         "title": "build: automatic update of cs-order-admin", "author_name": "argocd-image-updater",
                         "committed_date": "2026-01-15T10:29:57.000+07:00",
                         "web_url": "https://gitlab.com/example-org/gitops/prod-core/-/commit/3f1c0de2a7b9"}]
        self.projects = {"example-org/cs/cs-order-admin": {"id": 11, "path_with_namespace": "example-org/cs/cs-order-admin"}}
        self.tags = {"1.4.1", "1.4.2"}
        self.diffs = {}
        self.compare = {"commits": [
            {"short_id": "b5e4a7c1", "title": "Fix order total rounding", "author_name": "jane.doe"},
            {"short_id": "a9d3c6e2", "title": "Bump dependencies", "author_name": "Jane Doe"},
            {"short_id": "7e1f4b8d", "title": "Add order status filter", "author_name": "Jane Doe"}]}

    def __call__(self, path, params=None):
        self.calls.append((path, params))
        if path.endswith("/repository/commits"):
            return self.commits
        if "/repository/commits/" in path and path.endswith("/diff"):
            return [{"new_path": p} for p in self.diffs.get(path.split("/")[-2], [])]
        if path.startswith("/projects/") and "/repository/" not in path:
            return self.projects.get(changes.urllib.parse.unquote(path[len("/projects/"):]))
        if "/repository/tags/" in path:
            return {"name": "x"} if changes.urllib.parse.unquote(path.rsplit("/", 1)[1]) in self.tags else None
        if path.endswith("/repository/compare"):
            return self.compare
        raise AssertionError("unexpected GitLab path " + path)


class ChangesTests(unittest.TestCase):
    def setUp(self):
        self.prom, self.gitlab = FakePrometheus(), FakeGitLab()
        self.real = (changes.prom, changes.gl)
        changes.prom, changes.gl = self.prom, self.gitlab
        os.environ["GITLAB_API_TOKEN"] = "test-token"

    def tearDown(self):
        changes.prom, changes.gl = self.real
        os.environ.pop("GITLAB_API_TOKEN", None)

    def run_report(self, node=NODE):
        return changes.report("prod-core", START, END, node, END + 60)

    def test_rollout_on_the_node_with_its_commit_and_app_diff(self):
        out = self.run_report()
        self.assertIn("Changes on prod-core, 2026-01-15 09:35-10:35 ICT (02:35-03:35Z). Node of interest: " + NODE, out)
        self.assertIn("* 10:30:15 ICT (03:30:15Z) Deployment cs/cs-order-admin: cs-order-admin:1.4.1 → cs-order-admin:1.4.2; new pods on "
                      + NODE, out)
        self.assertIn('GitOps commit 3f1c0de2 by argocd-image-updater at 10:29:57 ICT (03:29:57Z) "build: automatic update of '
                      'cs-order-admin" https://gitlab.com/example-org/gitops/prod-core/-/commit/3f1c0de2a7b9', out)
        self.assertIn("App example-org/cs/cs-order-admin 1.4.1...1.4.2, 3 commits: 7e1f4b8d Add order status filter "
                      "(Jane Doe); a9d3c6e2 Bump dependencies", out)
        self.assertIn("https://gitlab.com/example-org/cs/cs-order-admin/-/compare/1.4.1...1.4.2", out)
        self.assertIn("Nodes: none joined or left.", out)
        self.assertNotIn("Other GitOps commits", out)
        # past windows are asked with the time parameter, never "now"
        self.assertTrue(all("time" in p or path == "query_range" for path, q, p in self.prom.queries))

    def test_names_are_escaped_for_promql_regex(self):
        self.assertEqual(changes.rx("ip-10-20-1-23.ap-southeast-1"), "ip-10-20-1-23\\\\.ap-southeast-1")
        self.run_report()
        pod_queries = [q for path, q, p in self.prom.queries if q.startswith("kube_pod_")]
        self.assertTrue(pod_queries)
        self.assertTrue(all("\\-" not in q for q in pod_queries), pod_queries)

    def test_same_image_restart_is_not_blamed_on_gitops(self):
        self.prom.pods_after[0]["metric"]["image"] = IMG + "1.4.1"
        self.gitlab.commits = []
        out = self.run_report()
        self.assertIn("cs-order-admin:1.4.1 → cs-order-admin:1.4.1 (same image: restart or config change)", out)
        self.assertNotIn("GitOps", out)
        self.assertNotIn("App ", out)

    def test_image_changed_outside_gitops(self):
        self.gitlab.commits = []
        out = self.run_report()
        self.assertIn("GitOps: no commit in example-org/gitops/prod-core in the 30 minutes before, so the image was changed "
                      "outside GitOps", out)

    def test_commit_found_by_the_files_it_touches(self):
        self.gitlab.commits[0]["title"] = "bump memory"
        self.gitlab.diffs["3f1c0de2a7b94c5e8d61f0a2b7c4e9d1a5f3b2c8"] = ["apps/cs/cs-order-admin/deployment.yaml"]
        out = self.run_report()
        self.assertIn('GitOps commit 3f1c0de2 by argocd-image-updater at 10:29:57 ICT (03:29:57Z) "bump memory"', out)

    def test_rollback_to_an_older_replicaset(self):
        self.prom.rs_created = []
        self.prom.rs_active_end = [("cs", "cs-order-admin-6f8b9c7d4d")]
        self.prom.rs_active_start = [("cs", "cs-order-admin-84f6c7d95b")]
        self.prom.pods_after = [series({"pod": "cs-order-admin-6f8b9c7d4d-abcde", "container": "cs-order-admin",
                                        "image": IMG + "1.4.1"}, values=[[T, "1"]])]
        self.prom.pods_before = [series({"pod": "cs-order-admin-84f6c7d95b-x8z2s", "container": "cs-order-admin",
                                         "image": IMG + "1.4.2"}, 1)]
        out = self.run_report(node="")
        self.assertIn("Deployment cs/cs-order-admin: cs-order-admin:1.4.2 → cs-order-admin:1.4.1; new pods on " + NODE
                      + " [older ReplicaSet scaled up again (rollback, or scaled up from zero)]", out)

    def test_statefulset_revision(self):
        self.prom.rs_created, self.prom.rs_active_end, self.prom.rs_active_start = [], [], []
        self.prom.sts_revisions = [
            series({"namespace": "data", "statefulset": "event-consumer", "revision": "event-consumer-old"},
                   values=[[START - 120, "1"], [T, "1"]]),
            series({"namespace": "data", "statefulset": "event-consumer", "revision": "event-consumer-7f9c"},
                   values=[[T, "1"], [END, "1"]])]
        image = "registry.gitlab.com/example-org/data/event-consumer:"
        self.prom.pods_before = [series({"pod": "event-consumer-0", "container": "w", "image": image + "1c9e5a3f"}, 1)]
        self.prom.pods_after = [
            series({"pod": "event-consumer-1", "container": "w", "image": image + "1c9e5a3f"}, values=[[T, "1"]]),
            series({"pod": "event-consumer-0", "container": "w", "image": image + "9a8b7c6d"}, values=[[T, "1"]])]
        self.gitlab.projects["example-org/data/event-consumer"] = {"id": 12, "path_with_namespace": "example-org/data/event-consumer"}
        self.gitlab.commits = []
        out = self.run_report(node="")
        self.assertIn("StatefulSet data/event-consumer: event-consumer:1c9e5a3f → event-consumer:9a8b7c6d", out)
        self.assertIn("App example-org/data/event-consumer 1c9e5a3f...9a8b7c6d", out)

    def test_sibling_deployments_share_one_compare_and_zero_replicas_are_short(self):
        self.prom.rs_created = [series({"namespace": "shop", "replicaset": "web-aaaaaaaaa"}, T),
                                series({"namespace": "shop", "replicaset": "web-preview-bbbbbbbbb"}, T - 5),
                                series({"namespace": "shop", "replicaset": "web-canary-ccccccccc"}, T - 10)]
        self.prom.rs_active_end = self.prom.rs_active_start = []
        self.prom.owners = [series({"namespace": "shop", "replicaset": rs, "owner_name": rs.rsplit("-", 1)[0]}, 1)
                            for rs in ("web-aaaaaaaaa", "web-preview-bbbbbbbbb", "web-canary-ccccccccc")]
        image = "registry.gitlab.com/example-org/shop/web-app:"
        real = self.prom.__call__

        def fake(cluster, path, params):
            q = params["query"]
            preview = "web-preview" in q
            if q.startswith("kube_pod_container_info"):
                if preview:
                    return []
                return ([series({"pod": "x", "container": "web", "image": image + "5a7c2e9b"}, values=[[T, "1"]])]
                        if path == "query_range" else [series({"pod": "y", "container": "web", "image": image + "8b3d1f6c"}, 1)])
            if q.startswith("kube_pod_info"):
                return [] if preview else [series({"pod": "x", "node": "ip-10-30-1-23.ec2.internal"}, values=[[T, "1"]])]
            return real(cluster, path, params)
        changes.prom = fake
        self.gitlab.projects["example-org/shop/web-app"] = {"id": 14, "path_with_namespace": "example-org/shop/web-app"}
        self.gitlab.commits = []
        out = changes.report("prod-web", START, END, "", END + 60)
        self.assertEqual(out.count("/-/compare/8b3d1f6c...5a7c2e9b"), 1, out)
        self.assertIn("App same image change as shop/web above", out)
        self.assertIn("Deployment shop/web-preview: pod template changed, no pods (scaled to zero)", out)
        self.assertEqual(len([c for c in self.gitlab.calls if c[0].endswith("/compare")]), 1)

    def test_no_rollout_and_node_changes(self):
        self.prom.rs_created, self.prom.rs_active_end, self.prom.rs_active_start = [], [], []
        self.prom.nodes_created = [("n3", T - 120)]
        self.prom.nodes_end = ["n1", "n3"]
        self.gitlab.commits = []
        out = self.run_report()
        self.assertIn("No rollout in the window", out)
        self.assertIn("Nodes: joined n3 at 10:28 ICT (03:28Z); left n2 (last seen 09:50 ICT (02:50Z)).", out)

    def test_without_a_gitlab_token_the_cluster_part_still_prints(self):
        os.environ.pop("GITLAB_API_TOKEN")
        out = self.run_report()
        self.assertIn("* 10:30:15 ICT (03:30:15Z) Deployment cs/cs-order-admin: cs-order-admin:1.4.1 → cs-order-admin:1.4.2", out)
        self.assertIn("GitLab lookups skipped: GITLAB_API_TOKEN is not set.", out)
        self.assertEqual(self.gitlab.calls, [])

    def test_gitlab_budget_stops_lookups_cleanly(self):
        real_gl = self.gitlab

        def tight(path, params=None):
            with changes._lock:
                if changes._gitlab["calls"] >= 1:
                    raise changes.Budget()
                changes._gitlab["calls"] += 1
            return real_gl(path, params)
        changes.gl = tight
        out = self.run_report()
        self.assertIn("GitLab lookups stopped at the call budget", out)
        self.assertIn("cs/cs-order-admin: cs-order-admin:1.4.1 → cs-order-admin:1.4.2", out)

    def test_git_refs_for_image_tags(self):
        self.assertEqual(changes.git_ref(11, "1c9e5a3f"), "1c9e5a3f")
        self.gitlab.tags = {"1.4.2", "v1.4.2"}
        self.assertEqual(changes.git_ref(11, "1.4.2"), "1.4.2")     # X.Y.Z first
        self.gitlab.tags = {"v1.4.2"}
        self.assertEqual(changes.git_ref(11, "1.4.2"), "v1.4.2")
        self.gitlab.tags = {"1.4.2-beta.1"}
        self.assertEqual(changes.git_ref(11, "1.4.2-beta.1"), "1.4.2-beta.1")
        self.gitlab.tags = set()
        self.assertIsNone(changes.git_ref(11, "1.4.2"))
        self.assertIsNone(changes.git_ref(11, "v1.4.2-beta.1"))     # not a version: only the tag itself is tried
        self.assertIsNone(changes.git_ref(11, "latest"))

    def test_app_compare_edges(self):
        self.assertIsNone(changes.app_compare("nginx:1.25", "nginx:1.26"))
        self.gitlab.projects = {"example-org/web/landing": {"id": 13, "path_with_namespace": "example-org/web/landing"}}
        text, link = changes.app_compare("registry.gitlab.com/example-org/web/landing/www:aaaa1111",
                                         "registry.gitlab.com/example-org/web/landing/www:bbbb2222")
        self.assertEqual(link, "https://gitlab.com/example-org/web/landing/-/compare/aaaa1111...bbbb2222")
        text, link = changes.app_compare("registry.gitlab.com/example-org/gone/repo:1.0.0", "registry.gitlab.com/example-org/gone/repo:1.0.1")
        self.assertEqual((text, link), ("repo example-org/gone/repo not found in GitLab", None))

    def test_gitops_repo_per_cluster(self):
        self.assertEqual(changes.GITOPS["prod-support"], "example-org/gitops/prod-support")

    def test_time_parsing_and_formats(self):
        now = 1768448122
        self.assertEqual(changes.parse_when("2026-01-15T03:30:15Z", now), T)
        self.assertEqual(changes.parse_when("2026-01-15T03:30", now), T - 15)
        self.assertEqual(changes.parse_when("now-1h", now), now - 3600)
        self.assertEqual(changes.parse_when("now", now), now)
        self.assertEqual(changes.clock(T), "10:30:15 ICT (03:30:15Z)")
        self.assertEqual(changes.span(T, T + 86400), "2026-01-15 10:30 to 2026-01-16 10:30 ICT (01-15 03:30 to 01-16 03:30 UTC)")
        self.assertEqual(changes.short_image(IMG + "1.4.2@sha256:abc"), "cs-order-admin:1.4.2")
        self.assertEqual(changes.short_image("docker.io/library/nginx"), "nginx:latest")

    def test_main_rejects_bad_arguments(self):
        for argv in (["changes.py"], ["changes.py", "prod-data", "now-1h", "now"], ["changes.py", "prod-core", "now", "now-1h"],
                     ["changes.py", "prod-core", "now-2d", "now"], ["changes.py", "prod-core", "yesterday", "now"]):
            with self.assertRaises(SystemExit):
                changes.main(argv)


if __name__ == "__main__":
    unittest.main()
