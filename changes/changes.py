#!/usr/bin/env python3
"""What changed on a prd cluster in a time window, for the Holmes toolset platform-changes.

    changes.py CLUSTER START END [NODE]

CLUSTER is prod-core, prod-web or prod-support. START and END are UTC (2026-01-15T03:30:00Z, now, now-2h).
NODE (optional) marks the rollouts whose new pods ran on it.

Prints, newest first, the rollouts of the window: a new ReplicaSet (Deployment), an older ReplicaSet scaled up
again (a rollback, such as an ArgoCD sync back to an older tag, which reuses the old ReplicaSet), and a new
StatefulSet revision. Each with its time, old and new image tag and the nodes of its new pods. For the rollouts
nearest the end of the window, and all those on NODE, it adds the GitOps commit that deployed it and the app
repo's compare link with the newest commits in that range. Then the other GitOps commits of the window and the
nodes that joined or left. A few dozen lines at most: the model reads this instead of raw ReplicaSet, image and
commit lists, and gets times in ICT instead of unix seconds.

Prometheus is asked with the time parameter of the HTTP API, so a past window works while the series are kept.
DaemonSet rollouts are not covered. Standard library only (runs in the holmes container). Env: GITLAB_API_TOKEN.
Assumes one GitOps repo per cluster (GITOPS) and app images in the GitLab registry of their project, tagged with a
commit SHA or with the version of a git tag (image 1.4.2 = git tag 1.4.2 or v1.4.2).
"""
import datetime as dt
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

PROMETHEUS = {"prod-core": "http://monitoring.int.example.com:9090",
              "prod-web": "http://monitoring.int.example.net:9090",
              "prod-support": "http://prometheus-k8s.int.example.org"}
GITOPS = {"prod-core": "example-org/gitops/prod-core", "prod-web": "example-org/gitops/prod-web",
          "prod-support": "example-org/gitops/prod-support"}
TAG_REFS = ("{tag}", "v{tag}")   # git tags tried, in order, for a version image tag X.Y.Z
GITLAB_API = "https://gitlab.com/api/v4"
GITLAB_WEB = "https://gitlab.com/"
REGISTRY = "registry.gitlab.com/"   # image REGISTRY/PROJECT_PATH[/NAME]:TAG = GitLab project PROJECT_PATH
ICT = dt.timezone(dt.timedelta(hours=7))
MAX_WINDOW = 24 * 3600
MAX_ROLLOUTS = 12        # listed; the rest are counted
DETAILED = 6             # rollouts with commit and compare lookups, nearest the end of the window (plus all on NODE)
COMMIT_LEAD = 1800       # a GitOps commit up to 30 minutes before a rollout can be the one behind it
SETTLE = 1800            # a rollout's new pods are looked for up to 30 minutes after it starts
GITLAB_CALLS = 40
GITLAB_SECONDS = 45
WHEN = re.compile(r"(\d{4}-\d{2}-\d{2})T(\d{2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?(Z|[+-]\d{2}:\d{2})?$|now(?:-(\d+)([mhd]))?$")
UNITS = {"m": 60, "h": 3600, "d": 86400}


class Budget(Exception):
    pass


_lock = threading.Lock()
_gitlab = {"calls": 0, "deadline": 0.0}


# --------------------------------------------------------------------------- sources

def prom(cluster, path, params):
    """GET a Prometheus HTTP API path; returns data.result."""
    url = PROMETHEUS[cluster] + "/api/v1/" + path + "?" + urllib.parse.urlencode(params)
    try:
        with urllib.request.urlopen(url, timeout=30) as resp:
            body = json.load(resp)
    except urllib.error.HTTPError as err:
        raise RuntimeError("Prometheus %s: HTTP %s %s" % (cluster, err.code, err.read()[:200].decode("utf-8", "replace")))
    if body.get("status") != "success":
        raise RuntimeError("Prometheus %s: %s" % (cluster, body.get("error")))
    return body["data"]["result"]


def instant(cluster, query, at):
    return prom(cluster, "query", {"query": query, "time": "%d" % at})


def between(cluster, query, start, end, step=60):
    return prom(cluster, "query_range", {"query": query, "start": "%d" % start, "end": "%d" % end, "step": "%d" % step})


def gl(path, params=None):
    """GET from the GitLab API within the call and time budget; returns the JSON body, or None on 404."""
    with _lock:
        if _gitlab["calls"] >= GITLAB_CALLS or time.monotonic() > _gitlab["deadline"]:
            raise Budget()
        _gitlab["calls"] += 1
    url = GITLAB_API + path + ("?" + urllib.parse.urlencode(params) if params else "")
    req = urllib.request.Request(url, headers={"PRIVATE-TOKEN": os.environ["GITLAB_API_TOKEN"]})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as err:
            if err.code == 404:
                return None
            if err.code in (429, 500, 502, 503, 504) and attempt < 2:
                time.sleep(2 ** attempt)
                continue
            raise
        except (urllib.error.URLError, OSError):
            if attempt < 2:
                time.sleep(2 ** attempt)
                continue
            raise
    return None


# --------------------------------------------------------------------------- helpers

def parse_when(text, now):
    m = WHEN.match(text.strip())
    if not m:
        sys.exit("time must be like 2026-01-15T03:30:00Z, 2026-01-15T10:30:00+07:00, now or now-2h, not %r" % text)
    if m.group(1):
        zone = m.group(5) if m.group(5) and m.group(5) != "Z" else "+00:00"
        stamp = dt.datetime.fromisoformat("%s %s:%s:%s%s" % (m.group(1), m.group(2), m.group(3), m.group(4) or "00", zone))
        return int(stamp.timestamp())
    return int(now - (int(m.group(6)) * UNITS[m.group(7)] if m.group(6) else 0))


def clock(ts, seconds=True):
    """10:30:15 ICT (03:30:15Z)"""
    fmt = "%H:%M:%S" if seconds else "%H:%M"
    utc = dt.datetime.fromtimestamp(ts, dt.timezone.utc)
    return "%s ICT (%sZ)" % (utc.astimezone(ICT).strftime(fmt), utc.strftime(fmt))


def span(start, end):
    """2026-01-15 09:30-10:30 ICT (02:30-03:30Z), or with both dates when the window crosses midnight ICT."""
    s, e = (dt.datetime.fromtimestamp(t, dt.timezone.utc) for t in (start, end))
    si, ei = s.astimezone(ICT), e.astimezone(ICT)
    if si.date() == ei.date():
        return "%s %s-%s ICT (%s-%sZ)" % (si.strftime("%Y-%m-%d"), si.strftime("%H:%M"), ei.strftime("%H:%M"),
                                          s.strftime("%H:%M"), e.strftime("%H:%M"))
    return "%s to %s ICT (%s to %s UTC)" % (si.strftime("%Y-%m-%d %H:%M"), ei.strftime("%Y-%m-%d %H:%M"),
                                            s.strftime("%m-%d %H:%M"), e.strftime("%m-%d %H:%M"))


def git_time(text):
    """GitLab dates: 2026-01-15T10:29:57.000+07:00 or ...Z."""
    text = re.sub(r"(\.\d{6})\d+", r"\1", (text or "").replace("Z", "+00:00"))
    return dt.datetime.fromisoformat(text).timestamp()


def split_image(image):
    """registry.example.com/cs/cs-order-admin:1.4.2@sha256:... -> (path, tag)"""
    name = (image or "").split("@")[0]
    head, _, last = name.rpartition("/")
    if ":" in last:
        last, tag = last.rsplit(":", 1)
    else:
        tag = "latest"
    return (head + "/" + last if head else last), tag


def short_image(image):
    """The last path segment with its tag: cs-order-admin:1.4.2, nginx:1.25, worker:1c9e5a3f."""
    path, tag = split_image(image)
    return "%s:%s" % (path.rsplit("/", 1)[-1], tag) if image else "-"


def rx(name):
    """A Kubernetes name inside a PromQL regex string: re.escape would write an invalid \\- escape."""
    return re.sub(r"([.+])", r"\\\\\1", name)


def clip(text, limit=80):
    text = " ".join((text or "").split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


class Rollout:
    def __init__(self, kind, namespace, workload, revision, at, how="new ReplicaSet"):
        self.kind, self.namespace, self.workload, self.revision, self.at, self.how = kind, namespace, workload, revision, at, how
        self.old, self.new, self.nodes = {}, {}, set()   # container -> image
        self.commit, self.app = None, None

    def changed(self):
        """(container, old image, new image) of the containers whose image changed, else of the first container."""
        pairs = [(c, self.old.get(c), img) for c, img in sorted(self.new.items()) if self.old.get(c) != img]
        if pairs:
            return pairs
        first = sorted(self.new.items())[:1] or sorted(self.old.items())[:1]
        return [(c, self.old.get(c), self.new.get(c)) for c, _ in first]


# --------------------------------------------------------------------------- rollouts

def deployment_rollouts(cluster, start, end):
    created = [(r["metric"].get("namespace", ""), r["metric"].get("replicaset", ""), float(r["value"][1]))
               for r in instant(cluster, "kube_replicaset_created > %d" % start, end)]
    created = [c for c in created if c[2] <= end]
    active_end = {(r["metric"].get("namespace"), r["metric"].get("replicaset"))
                  for r in instant(cluster, "kube_replicaset_spec_replicas > 0", end)}
    active_start = {(r["metric"].get("namespace"), r["metric"].get("replicaset"))
                    for r in instant(cluster, "kube_replicaset_spec_replicas > 0", start)}
    new = {(ns, rs) for ns, rs, _ in created}
    revived = sorted(active_end - active_start - new)
    if not created and not revived:
        return []
    owners = instant(cluster, 'kube_replicaset_owner{owner_kind="Deployment"}', end)
    owner = {(o["metric"].get("namespace"), o["metric"].get("replicaset")): o["metric"].get("owner_name") for o in owners}
    name = lambda ns, rs: owner.get((ns, rs)) or re.sub(r"-[a-z0-9]{6,10}$", "", rs)
    out = [Rollout("Deployment", ns, name(ns, rs), rs, at) for ns, rs, at in created]
    if revived:   # an older ReplicaSet scaled up: a rollback, or a Deployment scaled up from zero
        pattern = "|".join(rx(rs) for _, rs in revived)
        for s in between(cluster, 'kube_replicaset_spec_replicas{replicaset=~"%s"} > 0' % pattern, start, end):
            ns, rs = s["metric"].get("namespace", ""), s["metric"].get("replicaset", "")
            if (ns, rs) in revived and (ns, rs) in owner:
                out.append(Rollout("Deployment", ns, name(ns, rs), rs, float(s["values"][0][0]),
                                   how="older ReplicaSet scaled up again (rollback, or scaled up from zero)"))
    return out


def statefulset_rollouts(cluster, start, end):
    out = []
    for s in between(cluster, "kube_statefulset_status_update_revision", start - 120, end):
        first = float(s["values"][0][0])
        if first > start:    # a revision that did not exist when the window opened
            m = s["metric"]
            out.append(Rollout("StatefulSet", m.get("namespace", ""), m.get("statefulset", ""), m.get("revision", ""),
                               first, how="new revision"))
    return out


def fill_pods(cluster, r, now):
    """Images before and after the rollout, and the nodes of the new pods."""
    if r.kind == "Deployment":
        new_rx = rx(r.revision) + "-[a-z0-9]{5}"
        old_rx = rx(r.workload) + "-[a-z0-9]{6,10}-[a-z0-9]{5}"
    else:
        new_rx = old_rx = rx(r.workload) + "-[0-9]+"
    upto = max(min(now, r.at + SETTLE), r.at + 60)
    for row in instant(cluster, 'kube_pod_container_info{namespace="%s",pod=~"%s"}' % (r.namespace, old_rx), r.at - 60):
        if r.kind == "StatefulSet" or not row["metric"].get("pod", "").startswith(r.revision + "-"):
            r.old.setdefault(row["metric"].get("container", ""), row["metric"].get("image", ""))
    for row in between(cluster, 'kube_pod_container_info{namespace="%s",pod=~"%s"}' % (r.namespace, new_rx), r.at, upto):
        image, container = row["metric"].get("image", ""), row["metric"].get("container", "")
        # A StatefulSet keeps its pod names: during the update the old image still shows, so keep the one that differs.
        if r.kind == "Deployment" or container not in r.new or image != r.old.get(container):
            r.new[container] = image
    for row in between(cluster, 'kube_pod_info{namespace="%s",pod=~"%s"}' % (r.namespace, new_rx), r.at, upto):
        if row["metric"].get("node"):
            r.nodes.add(row["metric"]["node"])


# --------------------------------------------------------------------------- GitLab

def project_of(path):
    """(id, path) of a GitLab project; a missing path is retried without its last segment."""
    for candidate in (path, path.rsplit("/", 1)[0]):
        body = gl("/projects/" + urllib.parse.quote(candidate, safe=""))
        if body:
            return body["id"], body.get("path_with_namespace", candidate)
    return None, None


def tag_exists(pid, tag):
    return gl("/projects/%s/repository/tags/%s" % (pid, urllib.parse.quote(tag, safe=""))) is not None


def git_ref(pid, tag):
    """Image tag to git ref: a commit SHA as is; for a version X.Y.Z the first git tag of TAG_REFS that exists
    (X.Y.Z, then vX.Y.Z); another tag as the git tag of the same name."""
    if re.fullmatch(r"[0-9a-f]{7,40}", tag):
        return tag
    if tag in ("", "latest"):
        return None
    refs = list(dict.fromkeys(t.replace("{tag}", tag) for t in TAG_REFS)) if re.fullmatch(r"\d+\.\d+\.\d+", tag) else [tag]
    return next((ref for ref in refs if tag_exists(pid, ref)), None)


def app_compare(old_image, new_image):
    """(text, link) for the app repo between the two images; None for images not built in GitLab."""
    if not (old_image or "").startswith(REGISTRY) or not (new_image or "").startswith(REGISTRY):
        return None
    path, new_tag = split_image(new_image[len(REGISTRY):])
    old_tag = split_image(old_image)[1]
    pid, project = project_of(path)     # an image under a sub-path of its project (PROJECT/web:TAG) is found too
    if not pid:
        return ("repo %s not found in GitLab" % path, None)
    old_ref, new_ref = git_ref(pid, old_tag), git_ref(pid, new_tag)
    if not old_ref or not new_ref:
        return ("%s: no git ref for %s or %s" % (project, old_tag, new_tag), None)
    link = "%s%s/-/compare/%s...%s" % (GITLAB_WEB, project, old_ref, new_ref)
    body = gl("/projects/%s/repository/compare" % pid, {"from": old_ref, "to": new_ref}) or {}
    commits = body.get("commits") or []
    real = [c for c in commits if not (c.get("title") or "").startswith("Merge ")] or commits
    newest = list(reversed(real))[:4]
    listed = "; ".join("%s %s (%s)" % (c.get("short_id"), clip(c.get("title"), 60), c.get("author_name")) for c in newest)
    return ("%s %s...%s, %d commit%s%s%s" % (project, old_ref, new_ref, len(commits), "" if len(commits) == 1 else "s",
                                            ": " + listed if listed else "", " …" if len(real) > len(newest) else ""),
            link)


def gitops_commits(cluster, start, end):
    project = urllib.parse.quote(GITOPS[cluster], safe="")
    stamp = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = gl("/projects/%s/repository/commits" % project,
              {"since": stamp(start - COMMIT_LEAD), "until": stamp(end), "per_page": 100}) or []
    return [{"id": c["id"], "short": c.get("short_id") or c["id"][:8], "title": c.get("title", ""),
             "author": c.get("author_name", ""), "at": git_time(c.get("committed_date") or c.get("created_at")),
             "url": c.get("web_url", "")} for c in rows]


def commit_paths(cluster, commit):
    if "paths" not in commit:   # one diff call per commit, however many rollouts look at it
        project = urllib.parse.quote(GITOPS[cluster], safe="")
        commit["paths"] = [d.get("new_path", "")
                           for d in gl("/projects/%s/repository/commits/%s/diff" % (project, commit["id"])) or []]
    return commit["paths"]


def match_commit(cluster, r, commits, read_diffs):
    """The latest GitOps commit before the rollout that names the workload in its title or, when read_diffs,
    touches its files."""
    near = sorted((c for c in commits if r.at - COMMIT_LEAD <= c["at"] <= r.at + 120), key=lambda c: c["at"], reverse=True)
    name = r.workload.lower()
    for c in near:
        if name and name in c["title"].lower():
            return c
    for c in near[:4] if read_diffs else []:
        if any(("/%s/" % r.workload) in "/" + p for p in commit_paths(cluster, c)):
            return c
    return None


# --------------------------------------------------------------------------- nodes

def node_changes(cluster, start, end):
    joined = sorted(((r["metric"].get("node", ""), float(r["value"][1]))
                     for r in instant(cluster, "kube_node_created > %d" % start, end) if float(r["value"][1]) <= end),
                    key=lambda x: x[1])
    before = {r["metric"].get("node") for r in instant(cluster, "kube_node_info", start)}
    after = {r["metric"].get("node") for r in instant(cluster, "kube_node_info", end)}
    gone = sorted(n for n in before - after if n)
    left = []
    if gone:
        pattern = "|".join(rx(n) for n in gone)
        last = {s["metric"].get("node"): float(s["values"][-1][0])
                for s in between(cluster, 'kube_node_info{node=~"%s"}' % pattern, start, end)}
        left = [(n, last.get(n)) for n in gone]
    return joined, left


# --------------------------------------------------------------------------- report

def describe(r, node):
    if not r.new and not r.old and not r.nodes:
        return "  %s %s %s/%s: pod template changed, no pods (scaled to zero)" % (clock(r.at), r.kind, r.namespace, r.workload)
    pairs = r.changed()
    images = ", ".join("%s → %s%s" % (short_image(o), short_image(n), "" if len(pairs) == 1 else " (%s)" % c)
                       for c, o, n in pairs) or "image unknown"
    if pairs and pairs[0][1] and pairs[0][1] == pairs[0][2]:
        images += " (same image: restart or config change)"
    mark = "*" if node and node in r.nodes else " "
    how = "" if r.how in ("new ReplicaSet", "new revision") else " [%s]" % r.how
    return "%s %s %s %s/%s: %s; new pods on %s%s" % (mark, clock(r.at), r.kind, r.namespace, r.workload, images,
                                                     ", ".join(sorted(r.nodes)) or "no pod seen", how)


def report(cluster, start, end, node, now):
    lines = ["Changes on %s, %s.%s" % (cluster, span(start, end), " Node of interest: %s." % node if node else "")]
    rollouts = deployment_rollouts(cluster, start, end) + statefulset_rollouts(cluster, start, end)
    rollouts.sort(key=lambda r: r.at, reverse=True)
    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(lambda r: fill_pods(cluster, r, now), rollouts))
    on_node = [r for r in rollouts if node and node in r.nodes]
    shown = rollouts[:MAX_ROLLOUTS] + [r for r in on_node if r not in rollouts[:MAX_ROLLOUTS]]
    detailed = list(dict.fromkeys(on_node + rollouts[:DETAILED]))

    commits, note = [], ""
    if not os.environ.get("GITLAB_API_TOKEN"):
        note = "GitLab lookups skipped: GITLAB_API_TOKEN is not set."
    else:
        _gitlab["calls"], _gitlab["deadline"] = 0, time.monotonic() + GITLAB_SECONDS
        try:
            commits = gitops_commits(cluster, start, end)
            for r in shown:   # titles cost nothing; diffs only for the detailed ones
                r.commit = match_commit(cluster, r, commits, read_diffs=False)
            seen = {}   # one compare per image change: sibling Deployments often share it
            for r in detailed:
                r.commit = r.commit or match_commit(cluster, r, commits, read_diffs=True)
                pairs = r.changed()
                if pairs and pairs[0][1] and pairs[0][2] and pairs[0][1] != pairs[0][2]:
                    key = (pairs[0][1], pairs[0][2])
                    if key in seen:
                        r.app = ("same image change as %s above" % seen[key], None)
                    else:
                        r.app, seen[key] = app_compare(*key), "%s/%s" % (r.namespace, r.workload)
        except Budget:
            note = "GitLab lookups stopped at the call budget; the later rollouts lack commits."
        except (urllib.error.URLError, OSError, ValueError) as err:
            note = "GitLab lookups failed: %s" % clip(str(err), 120)

    if not rollouts:
        lines.append("No rollout in the window (no new or revived ReplicaSet, no new StatefulSet revision).")
    else:
        lines.append("Rollouts, newest first%s:" % (" (* = new pods on %s)" % node if node else ""))
    for r in shown:
        lines.append(describe(r, node))
        pairs = r.changed()
        image_changed = bool(pairs and pairs[0][1] and pairs[0][2] and pairs[0][1] != pairs[0][2])
        if r.commit:
            c = r.commit
            lines.append("    GitOps commit %s by %s at %s \"%s\" %s" % (c["short"], c["author"], clock(c["at"]),
                                                                        clip(c["title"], 70), c["url"]))
        elif r in detailed and image_changed and not note:
            lines.append("    GitOps: no commit in %s in the 30 minutes before, so the image was changed outside "
                         "GitOps (CI patch, kubectl)." % GITOPS[cluster])
        if r.app:
            lines.append("    App %s%s" % (r.app[0], " " + r.app[1] if r.app[1] else ""))
    if len(rollouts) > MAX_ROLLOUTS:
        lines.append("  … %d more rollouts in the window; narrow it to list them." % (len(rollouts) - MAX_ROLLOUTS))
    if node and rollouts and not on_node:
        lines.append("No rollout put new pods on %s in the window." % node)

    used = {r.commit["id"] for r in rollouts if r.commit}
    others = sorted((c for c in commits if c["id"] not in used and start <= c["at"] <= end), key=lambda c: c["at"], reverse=True)
    if others:
        lines.append("Other GitOps commits in %s in the window: %d" % (GITOPS[cluster], len(others)))
        for c in others[:6]:
            lines.append("    %s %s by %s \"%s\" %s" % (clock(c["at"], False), c["short"], c["author"], clip(c["title"], 70),
                                                       c["url"]))
        if len(others) > 6:
            lines.append("    … %d more" % (len(others) - 6))
    if note:
        lines.append(note)

    joined, left = node_changes(cluster, start, end)
    parts = ["joined " + ", ".join("%s at %s" % (n, clock(t, False)) for n, t in joined)] if joined else []
    parts += ["left " + ", ".join("%s (last seen %s)" % (n, clock(t, False) if t else "?") for n, t in left)] if left else []
    lines.append("Nodes: " + ("; ".join(parts) if parts else "none joined or left") + ".")
    return "\n".join(lines)


def main(argv):
    if len(argv) < 4 or argv[1] not in PROMETHEUS:
        sys.exit("usage: changes.py prod-core|prod-web|prod-support START END [NODE]")
    now = time.time()
    start, end = parse_when(argv[2], now), min(parse_when(argv[3], now), int(now))
    if end <= start:
        sys.exit("end must be after start")
    if end - start > MAX_WINDOW:
        sys.exit("the window is limited to 24 hours; narrow it")
    node = argv[4].strip() if len(argv) > 4 and argv[4].strip().lower() not in ("", "none", "null") else ""
    try:
        print(report(argv[1], start, end, node, now))
    except RuntimeError as err:
        sys.exit(str(err))
    except (urllib.error.URLError, OSError) as err:
        sys.exit("Prometheus %s unreachable: %s" % (argv[1], err))


if __name__ == "__main__":
    main(sys.argv)
