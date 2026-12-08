#!/usr/bin/env python3
"""Node and workload health on the prd clusters, for the Holmes toolset platform-prometheus.

    health.py node     CLUSTER NODE START END
    health.py workload CLUSTER WORKLOAD START END

CLUSTER is prod-core, prod-web or prod-support. NODE is a node name: ip-10-0-1-23, the full name, or its IP.
WORKLOAD is a Deployment, StatefulSet or DaemonSet name, with its namespace in front when the name is not unique
(shop/shop-api). START and END are UTC or carry an offset (2026-01-15T03:30:00Z, 2026-01-15T10:30:00+07:00, now,
now-2h); END defaults to now and START to an hour before END.

node: one call gives what the incident skill used to ask in about ten queries:
- what the node is (instance type, on-demand or spot, nodegroup, zone, when it joined) and whether it came or went;
- its conditions and cordon over the window, as time ranges;
- MemAvailable, load, CPU and free disk from node-exporter, with the times of their extremes and the gaps in its data;
- at the node's worst moment (lowest MemAvailable), the memory its pods request against what they use;
- its pods by memory at that moment, with request, use, peak and limit, and the pods that were new, restarted (with
  the reason) or failed in the window.
workload: replicas over the window; its versions (ReplicaSets and image tags); each pod with its node, when it
started or went, when it was not ready, restarts and their reason, memory and CPU against request and limit; a new
version's pod against an old version's pod at the same age; and the state now.
Times are ICT. Standard library only; the Prometheus calls and the formatting come from prom_tools.py.
"""
import json
import math
import re
import sys
import time

import prom_tools as p

CLUSTERS = {"prod-core": "core", "prod-web": "web", "prod-support": "support"}
MAX_WINDOW = 12 * 3600
TOP_PODS = 10
TOP_WORKLOAD_PODS = 12
KINDS = (("Deployment", "deployment"), ("StatefulSet", "statefulset"), ("DaemonSet", "daemonset"))
REPLICAS = {"Deployment": ("kube_deployment_spec_replicas", "kube_deployment_status_replicas_available"),
            "StatefulSet": ("kube_statefulset_replicas", "kube_statefulset_status_replicas_ready"),
            "DaemonSet": ("kube_daemonset_status_desired_number_scheduled", "kube_daemonset_status_number_ready")}
POD_NAME = {"Deployment": "-[a-z0-9]{6,10}-[a-z0-9]{5}", "StatefulSet": "-[0-9]+", "DaemonSet": "-[a-z0-9]{5}"}
# Taints that in-cluster controllers set, with what they mean. A cordon alone reads like someone draining the node;
# the taint that came with it says why. Example: memory-threshold-monitor, a DaemonSet that taints and cordons a node
# whose memory use passes a configured threshold. Add the taints of your own controllers here.
TAINT_MEANING = {"memory-threshold-reached": "memory-threshold-monitor: memory use passed the node's threshold"}


def at_(prom, query, at):
    data, _ = p.call(prom, "query", {"query": query, "time": "%.3f" % at}, timeout=p.QUERY_TIMEOUT, post=True)
    return data.get("result") or []


def range_(prom, query, begin, finish, step):
    params = {"query": query, "start": "%.3f" % begin, "end": "%.3f" % finish, "step": "%g" % step}
    data, _ = p.call(prom, "query_range", params, timeout=p.QUERY_TIMEOUT, post=True)
    return [(r.get("metric") or {}, [(float(t), p.number(v)) for t, v in r.get("values") or []])
            for r in data.get("result") or []]


def resolve(prom, text, begin, finish):
    """(full node name or None, candidates) for ip-10-0-1-23, 10.0.1.23 or a full name."""
    text = text.strip()
    m = re.search(r"(\d+)[.-](\d+)[.-](\d+)[.-](\d+)", text)
    key = "ip-%s-%s-%s-%s" % m.groups() if m else text
    lk = p.Lookups(prom)
    names = lk.values("node", "kube_node_info{node=~%s}" % p.regex_literal(key, ".*"), begin - 86400, finish)
    exact = [n for n in names if n == text or n == key or n.startswith(key + ".")]
    if len(exact) == 1:
        return exact[0], names
    return (names[0] if len(names) == 1 else None), names


def runs(points, step):
    """[(first, last)] of the stretches of consecutive points (one step apart)."""
    out = []
    for t, _ in points:
        if out and t - out[-1][1] <= step * 1.5:
            out[-1][1] = t
        else:
            out.append([t, t])
    return out


def ranges_text(stretches, begin, finish, step, clock):
    """16:56-16:58, from the start-16:40, 17:08-end"""
    parts = []
    for a, b in stretches:
        start = "start" if a <= begin + step / 2 else clock.one(a)
        end = "end" if b >= finish - step * 1.5 else clock.one(b)
        parts.append(start if start == end else "%s-%s" % (start, end))
    return ", ".join(parts)


def workload_of(pod, created_by_kind):
    """The workload behind a pod name: the Deployment of a ReplicaSet pod, the StatefulSet, the DaemonSet; a Job's pod
    and anything else keep their name."""
    kind = {"ReplicaSet": "Deployment"}.get(created_by_kind, created_by_kind)
    if kind in POD_NAME:
        return re.sub(POD_NAME[kind] + "$", "", pod) or pod
    return pod


def last_seen(prom, selector, at):
    """The time of the selector's last sample at or before at. A range query keeps a series 5 minutes past its last
    sample (the lookback), so its last point can be that much late."""
    rows = at_(prom, "max(timestamp(%s))" % selector, at)
    return p.number(rows[0]["value"][1]) if rows else at


def extreme(points, pick):
    finite = [x for x in points if math.isfinite(x[1])]
    return pick(finite, key=lambda x: x[1]) if finite else None


def value_at(points, t):
    """The last point at or before t, else the first one."""
    before = [x for x in points if x[0] <= t + 1]
    return (before[-1] if before else points[0]) if points else None


class Window:
    def __init__(self, cluster, start, end):
        if cluster not in CLUSTERS:
            raise p.Usage("cluster must be one of %s, not %r" % (", ".join(CLUSTERS), cluster))
        self.prom = CLUSTERS[cluster]
        self.now = now = time.time()
        self.finish = min(p.parse_when(end, now), now) if end else now
        self.begin = p.parse_when(start, now) if start else self.finish - 3600
        if self.finish <= self.begin:
            raise p.Usage("end must be after start")
        self.notes = []
        if self.finish - self.begin > MAX_WINDOW:
            self.begin = self.finish - MAX_WINDOW
            self.notes.append("note: looked at the last 12 hours of the window only.")
        self.step = 60 if self.finish - self.begin <= 3 * 3600 else p.auto_step(self.finish - self.begin)
        self.begin = math.floor(self.begin / self.step) * self.step
        self.clock = p.Clock(self.begin, self.finish, self.step)
        self.seconds = int(self.finish - self.begin) + self.step     # a PromQL range that covers the window
        self.expired = self.finish < now - p.RETENTION[self.prom]


def node_cmd(cluster, node, start=None, end=None):
    if not node or not node.strip():
        raise p.Usage("node is empty: give ip-10-0-1-23, the full node name or its IP")
    w = Window(cluster, start, end)
    if w.expired:
        return ["no data: %s keeps %d days of data." % (w.prom, p.RETENTION[w.prom] // 86400)]
    prom, begin, finish, step, clock, notes = w.prom, w.begin, w.finish, w.step, w.clock, w.notes
    name, candidates = resolve(prom, node, begin, finish)
    if not name:
        if candidates:
            return ["%s matches several nodes on %s: %s. Give the full name." % (node, cluster, ", ".join(candidates[:10]))]
        return ["no node matching %s on %s between %s and %s (or in the day before)." % (
            node, cluster, p.moment(begin), p.moment(finish))]
    n = p.json.dumps(name)
    span = p.span(begin, finish)
    lines = notes[:]

    # what the node is, and whether it came or went
    seen = range_(prom, "kube_node_info{node=%s}" % n, begin, finish, step)
    present = seen[0][1] if seen else []
    last = present[-1][0] if present else None
    at = min(finish, last) if last else finish
    labels = (at_(prom, "kube_node_labels{node=%s}" % n, at) or [{}])[0].get("metric") or {}
    kind = labels.get("label_node_kubernetes_io_instance_type") or labels.get("label_beta_kubernetes_io_instance_type") or "?"
    capacity = labels.get("label_eks_amazonaws_com_capacityType") or ("SPOT" if labels.get("label_spot") == "true" else "")
    group = labels.get("label_eks_amazonaws_com_nodegroup") or ""
    zone = labels.get("label_topology_kubernetes_io_zone") or labels.get("label_failure_domain_beta_kubernetes_io_zone") or ""
    created = at_(prom, "kube_node_created{node=%s}" % n, at)
    joined = p.number(created[0]["value"][1]) if created else None
    head = ["node %s" % name, "%s (%s)" % (cluster, prom), " ".join(x for x in (kind, capacity) if x)]
    head += ["nodegroup " + group] if group else []
    head += [zone] if zone else []
    head += ["joined " + p.stamp(joined)] if joined else []
    lines.append(" · ".join(head))
    alloc = {r["metric"].get("resource"): p.number(r["value"][1])
             for r in at_(prom, 'kube_node_status_allocatable{node=%s,resource=~"memory|cpu|pods"}' % n, at)}
    lines.append("window %s, step %s · allocatable %s memory, %s CPU, %s pods" % (
        span, p.fmt_step(step), p.Unit("B").one(alloc["memory"]) if "memory" in alloc else "?",
        p.plain(alloc.get("cpu", float("nan"))), p.plain(alloc.get("pods", float("nan")))))
    if not present:
        when = p.last_sample(p.Lookups(prom), p.Selector("kube_node_info", [p.Matcher("node", "=", n, name)]), begin, 7 * 86400)
        lines.append("the node is not in kube-state-metrics during the window%s." % (
            "; it was last seen at " + p.moment(when) if when else ""))
        return lines
    if present[0][0] > begin + step / 2:
        lines.append("the node appeared at %s." % clock.one(present[0][0]))
    gone = last_seen(prom, "kube_node_info{node=%s}" % n, last) if last < finish - step * 1.5 else None
    if gone:
        lines.append("the node left the cluster at %s (its last kube-state-metrics sample)." % clock.one(gone))

    def clip(stretches):
        """After the node left, its series run on for the 5-minute lookback: end every stretch at its last sample."""
        if not gone:
            return stretches
        return [(min(a, gone), min(b, gone)) for a, b in stretches if a <= gone + step]

    # conditions and cordon
    # the unhealthy states only: Ready false or unknown, a pressure true or unknown (unknown = the kubelet went silent)
    cond = range_(prom, '(kube_node_status_condition{node=%s,condition="Ready",status=~"false|unknown"} == 1) or '
                        '(kube_node_status_condition{node=%s,condition!="Ready",status=~"true|unknown"} == 1)' % (n, n),
                  begin, finish, step)
    bad = {}       # condition -> [(first, last, status)]
    for metric, points in cond:
        bad.setdefault(metric.get("condition", "?"), []).extend(
            (a, b, metric.get("status", "?")) for a, b in clip(runs(points, step)))
    items = []    # (first time, order, text), in time order with Ready first among equals
    for name_, spans in bad.items():
        by_status = {}
        for a, b, status in sorted(spans):
            by_status.setdefault(status, []).append((a, b))
        items.append((min(s[0] for s in spans), name_ != "Ready", "%s %s" % (name_, ", ".join(
            "%s %s" % (status, ranges_text(spans_, begin, finish, step, clock)) for status, spans_ in by_status.items()))))
    cordon = range_(prom, "kube_node_spec_unschedulable{node=%s} == 1" % n, begin, finish, step)
    if cordon:
        spans = clip(runs(cordon[0][1], step))
        items.append((spans[0][0], 2, "cordoned " + ranges_text(spans, begin, finish, step, clock)))
    # taints other than the ones Kubernetes sets for the conditions and the cordon above
    taints = range_(prom, 'max by (key, effect) (kube_node_spec_taint{node=%s,'
                          'key!~"node[.]kubernetes[.]io/.*|node[.]cloudprovider[.]kubernetes[.]io/.*"})' % n,
                    begin, finish, step)
    for metric, points in taints:
        spans = clip(runs(points, step))
        if not spans:
            continue
        key = metric.get("key", "?")
        meaning = TAINT_MEANING.get(key)
        items.append((spans[0][0], 3, "taint %s:%s %s%s" % (key, metric.get("effect", "?"),
                                                            ranges_text(spans, begin, finish, step, clock),
                                                            " (%s)" % meaning if meaning else "")))
    parts = [text for _, _, text in sorted(items)] or ["Ready the whole window, no pressure"]
    lines.append("conditions: " + " · ".join(parts))

    # node-exporter
    sel = "kubernetes_node=%s" % n
    mem = range_(prom, "node_memory_MemAvailable_bytes{%s}" % sel, begin, finish, step)
    if not mem:
        ip = re.search(r"ip-(\d+)-(\d+)-(\d+)-(\d+)", name)
        if ip:
            sel = 'instance=~"%s:.*"' % "\\\\.".join(ip.groups())
            mem = range_(prom, "node_memory_MemAvailable_bytes{%s}" % sel, begin, finish, step)
    worst = None
    if mem:
        points = mem[0][1]
        # The exporter went silent when its series ends before the window does, or when its last real sample is well
        # before the series' last point: a range query repeats a series for 5 minutes past its last sample (the
        # lookback), so a node that hung near the end of the window still reaches the end, still showing the free memory
        # of its last sample five minutes later, which can make an answer rule out memory. Drop that tail.
        seen = last_seen(prom, "node_memory_MemAvailable_bytes{%s}" % sel, points[-1][0])
        stop = seen if (points[-1][0] < finish - step * 1.5 or seen < points[-1][0] - max(step * 1.5, 120)) else None
        if stop:
            points = [x for x in points if x[0] <= stop + step] or points[:1]
        cut = (lambda pts: [x for x in pts if x[0] <= stop + step] or pts[:1]) if stop else (lambda pts: pts)
        lo = extreme(points, min)
        worst = lo[0] if lo else None
        total = at_(prom, "node_memory_MemTotal_bytes{%s}" % sel, points[-1][0])
        b = p.Unit("B")
        parts = ["MemAvailable %s at %s → min %s at %s → %s at %s%s" % (
            b.one(points[0][1]), clock.one(points[0][0]), b.one(lo[1]), clock.one(lo[0]), b.one(points[-1][1]),
            clock.one(points[-1][0]), " (of %s)" % b.one(p.number(total[0]["value"][1])) if total else "")]
        load = range_(prom, "node_load1{%s}" % sel, begin, finish, step)
        cpus = at_(prom, 'count(node_cpu_seconds_total{%s,mode="idle"})' % sel, points[-1][0])
        if load:
            hi = extreme(cut(load[0][1]), max)
            parts.append("load1 max %s at %s%s" % (p.plain(hi[1]), clock.one(hi[0]),
                                                  " (%s CPUs)" % p.plain(p.number(cpus[0]["value"][1])) if cpus else ""))
        busy = range_(prom, '1 - avg(rate(node_cpu_seconds_total{%s,mode="idle"}[5m]))' % sel, begin, finish, step)
        if busy:
            hi = extreme(cut(busy[0][1]), max)
            parts.append("CPU busy max %d%% at %s" % (round(hi[1] * 100), clock.one(hi[0])))
        disk = range_(prom, 'node_filesystem_avail_bytes{%s,mountpoint="/"}' % sel, begin, finish, step)
        if disk:
            lo_disk = extreme(cut(disk[0][1]), min)
            parts.append("free disk on / min %s at %s" % (b.one(lo_disk[1]), clock.one(lo_disk[0])))
        gaps = p.gaps_of(points, step)
        if gaps:
            parts.append("no data " + ", ".join(clock.one(a) if a == b2 else "%s-%s" % (clock.one(a), clock.one(b2))
                                                 for a, b2 in gaps[:3]))
        if stop:
            parts.append("stopped reporting at %s (last sample)" % clock.one(stop))
        lines.append("node-exporter: " + " · ".join(parts))
    else:
        when = p.last_sample(p.Lookups(prom), p.selectors('node_memory_MemAvailable_bytes{kubernetes_node=%s}' % n)[0][0], begin)
        lines.append("node-exporter: no data in the window%s." % ("; its last sample was at " + p.moment(when) if when else ""))

    # pods: requests against use at the worst moment
    on_node = "max by (namespace, pod) (max_over_time(kube_pod_info{node=%s}[%ds]))" % (n, int(finish - begin) + step)
    ready_bad = sorted(s[0] for s in bad.get("Ready", []))
    t_star = worst or (ready_bad[0] if ready_bad else at)
    usage = range_(prom, 'sum by (namespace, pod) (container_memory_working_set_bytes{instance=%s,container!="",'
                         'container!="POD"})' % n, begin, finish, step)
    req = {(r["metric"].get("namespace"), r["metric"].get("pod")): p.number(r["value"][1]) for r in at_(
        prom, 'sum by (namespace, pod) (kube_pod_container_resource_requests{resource="memory"} * on (namespace, pod) '
              'group_left max by (namespace, pod) (kube_pod_info{node=%s}))' % n, t_star)}
    lim = {(r["metric"].get("namespace"), r["metric"].get("pod")): p.number(r["value"][1]) for r in at_(
        prom, 'sum by (namespace, pod) (kube_pod_container_resource_limits{resource="memory"} * on (namespace, pod) '
              'group_left max by (namespace, pod) (kube_pod_info{node=%s}))' % n, t_star)}
    window = int(finish - begin) + step
    created = {(r["metric"].get("namespace"), r["metric"].get("pod")): p.number(r["value"][1]) for r in at_(
        prom, "max by (namespace, pod) (max_over_time(kube_pod_created[%ds])) * on (namespace, pod) group_left %s" % (
            window, on_node), finish)}
    restarts = {(r["metric"].get("namespace"), r["metric"].get("pod")): p.number(r["value"][1]) for r in at_(
        prom, "sum by (namespace, pod) (max_over_time(kube_pod_container_status_restarts_total[%ds]) - "
              "min_over_time(kube_pod_container_status_restarts_total[%ds])) * on (namespace, pod) group_left %s > 0" % (
                  window, window, on_node), finish)}
    reasons = {}
    if restarts:
        for r in at_(prom, "max by (namespace, pod, reason) (max_over_time(kube_pod_container_status_last_terminated_reason"
                           "[%ds])) * on (namespace, pod) group_left %s > 0" % (window, on_node), finish):
            key = (r["metric"].get("namespace"), r["metric"].get("pod"))
            if key in restarts:
                reasons.setdefault(key, set()).add(r["metric"].get("reason"))
    kinds = {(r["metric"].get("namespace"), r["metric"].get("pod")): r["metric"].get("created_by_kind", "") for r in at_(
        prom, "max by (namespace, pod, created_by_kind) (max_over_time(kube_pod_info{node=%s}[%ds]))" % (n, window), finish)}
    failed = [(r["metric"].get("namespace"), r["metric"].get("pod")) for r in at_(
        prom, 'max by (namespace, pod) (max_over_time(kube_pod_status_phase{phase="Failed"}[%ds])) * on (namespace, pod) '
              'group_left %s > 0' % (window, on_node), finish)]
    pods = {}
    for metric, points in usage:
        key = (metric.get("namespace"), metric.get("pod"))
        now_v = value_at(points, t_star)
        peak = extreme(points, max)
        pods[key] = (now_v[1] if now_v and abs(now_v[0] - t_star) <= step * 2 else None, peak)
    b = p.Unit("B")
    at_star = [k for k, (v, _) in pods.items() if v is not None]
    used = sum(pods[k][0] for k in at_star)
    requested = sum(req.get(k, 0) for k in at_star) or sum(req.values())
    if at_star:
        ratio = " (%.1fx their requests)" % (used / requested) if requested else ""
        lines.append("at %s%s: its pods request %s and use %s%s, of %s allocatable" % (
            clock.one(t_star), ", the lowest MemAvailable" if worst else "", b.one(requested), b.one(used), ratio,
            b.one(alloc["memory"]) if "memory" in alloc else "?"))
    ranked = sorted(at_star, key=lambda k: -pods[k][0])
    if ranked:
        width = min(60, max(len("%s/%s" % k) for k in ranked[:TOP_PODS]))
        lines.append("%-*s  %9s  %9s  %-17s  %9s  %s" % (width, "pods by memory at " + clock.one(t_star), "request", "use",
                                                         "peak (at)", "limit", "notes"))
        for k in ranked[:TOP_PODS]:
            use, peak = pods[k]
            notes = []
            if k in created and created[k] >= begin:
                notes.append("new " + clock.one(created[k]))
            if k in restarts:
                notes.append("restarted %s%s" % (p.plain(restarts[k]), " (%s)" % ", ".join(sorted(reasons[k])) if k in reasons else ""))
            if k in failed:
                notes.append("failed")
            lines.append("%-*s  %9s  %9s  %-17s  %9s  %s" % (
                width, ("%s/%s" % k)[:width], b.one(req[k]) if k in req else "none", b.one(use),
                "%s (%s)" % (b.one(peak[1]), clock.one(peak[0])) if peak else "-", b.one(lim[k]) if k in lim else "none",
                ", ".join(notes)))
        rest = ranked[TOP_PODS:]
        if rest:
            # Name them too, by workload: a service that failed elsewhere may have lost something that ran here (a cache,
            # a database, an internal API), and its errors name that thing, not this node. DaemonSet pods run on every
            # node and are left out.
            names = sorted({"%s/%s" % (k[0], workload_of(k[1], kinds.get(k, ""))) for k in rest
                            if kinds.get(k) != "DaemonSet"})
            lines.append("… %d more pods using %s together%s" % (
                len(rest), b.one(sum(pods[k][0] for k in rest)), ": " + ", ".join(names) if names else ""))
    events = []
    for k in sorted(set(restarts) | set(failed) | {k for k, t in created.items() if t >= begin}):
        if k in ranked[:TOP_PODS] or (kinds.get(k) == "DaemonSet" and k not in restarts and k not in failed):
            continue          # a new DaemonSet pod only follows the node
        what = []
        if k in created and created[k] >= begin:
            what.append("new " + clock.one(created[k]))
        if k in restarts:
            what.append("restarted %s%s" % (p.plain(restarts[k]), " (%s)" % ", ".join(sorted(reasons[k])) if k in reasons else ""))
        if k in failed:
            what.append("failed")
        events.append("%s/%s %s" % (k[0], k[1], ", ".join(what)))
    if events:
        lines.append("other pods: " + " · ".join(events[:15]) + (" … %d more" % (len(events) - 15) if len(events) > 15 else ""))
    return lines


def alternation(names):
    """A PromQL string with a regex that matches exactly these names."""
    return json.dumps("|".join(re.sub(r"([.+*?()\[\]{}|^$\\])", r"\\\1", n) for n in names))


def lifetime(seconds):
    """8 days, 5 h, 40 min"""
    if seconds >= 2 * 86400:
        return "%d days" % round(seconds / 86400.0)
    return "%d h" % round(seconds / 3600.0) if seconds >= 3 * 3600 else "%d min" % round(seconds / 60.0)


def short_node(name):
    return re.sub(r"\.(ap-southeast-1\.compute|ec2|compute)\.internal$", "", name or "?")


def tag_of(image):
    """registry.example.com/shop/shop-api:1.4.2@sha256:... -> shop-api:1.4.2"""
    return (image or "?").split("@")[0].rsplit("/", 1)[-1]


def changes_text(points, clock, fmt=p.plain):
    """1 → 0 at 16:57 → 1 at 16:58, or the single value."""
    runs_ = [x for i, x in enumerate(points) if i == 0 or x[1] != points[i - 1][1]]
    if len(runs_) == 1:
        return fmt(runs_[0][1])
    text = fmt(runs_[0][1]) + "".join(" → %s at %s" % (fmt(v), clock.one(t)) for t, v in runs_[1:12])
    return text + (" …" if len(runs_) > 12 else "")


def find_workload(prom, name, ns, w):
    """[(kind, label, namespace)] of the workloads with this name that existed in the window or the day before."""
    reach = w.seconds + 86400
    found = []
    for kind, label in KINDS:
        sel = "kube_%s_created{%s=%s%s}" % (label, label, json.dumps(name), ",namespace=%s" % json.dumps(ns) if ns else "")
        for r in at_(prom, "max by (namespace) (max_over_time(%s[%ds]))" % (sel, reach), w.finish):
            found.append((kind, label, r["metric"].get("namespace")))
    return found


def workload_cmd(cluster, workload, start=None, end=None):
    if not workload or not workload.strip():
        raise p.Usage("workload is empty: give a Deployment, StatefulSet or DaemonSet name, or namespace/name")
    w = Window(cluster, start, end)
    if w.expired:
        return ["no data: %s keeps %d days of data." % (w.prom, p.RETENTION[w.prom] // 86400)]
    prom, begin, finish, step, clock = w.prom, w.begin, w.finish, w.step, w.clock
    ns, _, name = workload.strip().rpartition("/")
    found = find_workload(prom, name, ns, w)
    if not found:
        lk = p.Lookups(prom)
        names = {}
        for kind, label in KINDS:
            for v in lk.values(label, "kube_%s_created" % label, begin - 86400, finish):
                names.setdefault(v, kind)
        close = [n for n in sorted(names) if name in n][:6]
        close += [n for n in p.difflib.get_close_matches(name, list(names), n=6, cutoff=0.6) if n not in close]
        return ["no Deployment, StatefulSet or DaemonSet named %s on %s%s." % (
            workload, cluster, "; similar: " + ", ".join("%s %s" % (names[n], n) for n in close[:8]) if close else "")]
    if len(found) > 1:
        return ["%s is %s on %s: give namespace/name." % (name, " and ".join("a %s in %s" % (k, n) for k, _, n in found),
                                                          cluster)]
    kind, label, ns = found[0]
    nsq = json.dumps(ns)
    lines = w.notes + ["%s %s/%s · %s (%s) · window %s, step %s" % (kind, ns, name, cluster, prom, p.span(begin, finish),
                                                                  p.fmt_step(step))]

    # replicas
    want, ready = REPLICAS[kind]
    sel = "%s=%s,namespace=%s" % (label, json.dumps(name), nsq)
    desired = range_(prom, "max(%s{%s})" % (want, sel), begin, finish, step)
    available = range_(prom, "max(%s{%s})" % (ready, sel), begin, finish, step)
    if desired or available:
        lines.append("replicas: desired %s · %s %s" % (
            changes_text(desired[0][1], clock) if desired else "?", "available" if kind == "Deployment" else "ready",
            changes_text(available[0][1], clock) if available else "?"))

    # its pods
    if kind == "Deployment":
        owners = sorted(r["metric"].get("replicaset") for r in at_(
            prom, 'max by (replicaset) (max_over_time(kube_replicaset_owner{namespace=%s,owner_kind="Deployment",'
                  'owner_name=%s}[%ds]))' % (nsq, json.dumps(name), w.seconds + 86400), finish))
        if not owners:
            return lines + ["no ReplicaSet of this Deployment in the window or the day before."]
        pod_sel = 'namespace=%s,created_by_kind="ReplicaSet",created_by_name=~%s' % (nsq, alternation(owners))
    else:
        pod_sel = "namespace=%s,created_by_kind=%s,created_by_name=%s" % (nsq, json.dumps(kind), json.dumps(name))
    pods = {}
    for metric, points in range_(prom, "kube_pod_info{%s}" % pod_sel, begin, finish, step):
        pod = pods.setdefault(metric.get("pod"), {"node": "", "rs": metric.get("created_by_name"), "points": []})
        pod["node"] = metric.get("node") or pod["node"]
        pod["points"] = sorted(pod["points"] + points)
    if not pods:
        return lines + ["no pod of it ran in the window."]
    rx = alternation(sorted(pods))
    psel = "namespace=%s,pod=~%s" % (nsq, rx)
    W = w.seconds
    created = {r["metric"].get("pod"): p.number(r["value"][1]) for r in at_(
        prom, "max by (pod) (max_over_time(kube_pod_created{%s}[%ds]))" % (psel, W), finish)}
    last = {r["metric"].get("pod"): p.number(r["value"][1]) for r in at_(
        prom, "max by (pod) (max_over_time(timestamp(kube_pod_info{%s})[%ds:%ds]))" % (psel, W, step), finish)}
    images = {}
    for r in at_(prom, "max by (pod, container, image) (max_over_time(kube_pod_container_info{%s}[%ds]))" % (psel, W), finish):
        m = r["metric"]
        if m.get("container") == name or m.get("pod") not in images:
            images[m.get("pod")] = tag_of(m.get("image"))
    restarts = {r["metric"].get("pod"): p.number(r["value"][1]) for r in at_(
        prom, "sum by (pod) (max_over_time(kube_pod_container_status_restarts_total{%s}[%ds]) - "
              "min_over_time(kube_pod_container_status_restarts_total{%s}[%ds])) > 0" % (psel, W, psel, W), finish)}
    reasons = {}
    if restarts:
        for r in at_(prom, "max by (pod, reason) (max_over_time(kube_pod_container_status_last_terminated_reason{%s}[%ds])) > 0"
                           % (psel, W), finish):
            if r["metric"].get("pod") in restarts:
                reasons.setdefault(r["metric"].get("pod"), set()).add(r["metric"].get("reason"))
    unready = {m.get("pod"): pts for m, pts in range_(
        prom, 'kube_pod_status_ready{%s,condition="true"} == 0' % psel, begin, finish, step)}
    res = {}
    for kind_, metric in (("request", "kube_pod_container_resource_requests"), ("limit", "kube_pod_container_resource_limits")):
        for r in at_(prom, 'sum by (pod, resource) (max_over_time(%s{%s,resource=~"memory|cpu"}[%ds]))' % (metric, psel, W),
                     finish):
            res[(r["metric"].get("pod"), kind_, r["metric"].get("resource"))] = p.number(r["value"][1])
    mem = {m.get("pod"): pts for m, pts in range_(
        prom, 'sum by (pod) (container_memory_working_set_bytes{%s,container!="",container!="POD"})' % psel,
        begin, finish, step)}
    cpu = {m.get("pod"): pts for m, pts in range_(
        prom, 'sum by (pod) (rate(container_cpu_usage_seconds_total{%s,container!="",container!="POD"}[5m]))' % psel,
        begin, finish, step)}

    for pod, gone in last.items():     # a deleted pod's series run on for the 5-minute lookback
        if gone < finish - step * 2:
            for series in (mem, cpu):
                if series.get(pod):
                    series[pod] = [x for x in series[pod] if x[0] <= gone + step] or series[pod][:1]
            if unready.get(pod):
                unready[pod] = [x for x in unready[pod] if x[0] <= gone + step]
                if not unready[pod]:
                    del unready[pod]

    # versions
    b = p.Unit("B")
    by_rs = {}
    for pod, info in pods.items():
        by_rs.setdefault(info["rs"], []).append(pod)
    versions = {}      # (ReplicaSet or owner, image tag) -> pods; the pods of one ReplicaSet share its image
    for rs, members in by_rs.items():
        tags = [images[x] for x in members if x in images]
        versions[(rs, max(set(tags), key=tags.count) if tags else "?")] = members
    if kind == "Deployment":
        parts = []
        for (rs, tag), members in sorted(versions.items(), key=lambda kv: -min(created.get(x, 0) for x in kv[1])):
            first = min(created.get(x, 0) for x in members)
            ends = [last.get(x, finish) for x in members]
            when = ("pods from %s" % clock.one(first)) if first >= begin else (
                "pods until %s" % clock.one(max(ends)) if max(ends) < finish - step * 2 else "running")
            parts.append("%s %s (%d pod%s, %s)" % (rs[len(name) + 1:] if rs.startswith(name + "-") else rs, tag,
                                                   len(members), "" if len(members) == 1 else "s", when))
        lines.append("versions: " + " · ".join(parts))

    # each pod: every pod of a small version; for a version of more than 4 pods, one summary line and the pods that
    # stand out (new, gone, restarted, not ready)
    def pod_text(pod, version=True):
        info, bits = pods[pod], []
        if version:
            bits.append(images.get(pod, "?"))
        bits.append(short_node(info["node"]))
        if created.get(pod, 0) >= begin:
            bits.append("new " + clock.one(created[pod]))
        gone = last.get(pod)
        if gone and gone < finish - step * 2:
            bits.append("gone after " + clock.one(gone))
        if pod in unready:
            bits.append("not ready " + ranges_text(runs(unready[pod], step), begin, finish, step, clock))
        if pod in restarts:
            bits.append("restarted %s%s" % (p.plain(restarts[pod]), " (%s)" % ", ".join(sorted(reasons[pod])) if pod in reasons else ""))
        points = mem.get(pod) or []
        if points:
            hi = extreme(points, max)
            text = "memory %s at %s, peak %s at %s" % (b.one(points[-1][1]), clock.one(points[-1][0]), b.one(hi[1]), clock.one(hi[0]))
            for kind_ in ("request", "limit"):
                v = res.get((pod, kind_, "memory"))
                text += ", %s %s" % (kind_, b.one(v) if v is not None else "none")
            bits.append(text)
        points = cpu.get(pod) or []
        if points:
            hi = extreme(points, max)
            req, lim = res.get((pod, "request", "cpu")), res.get((pod, "limit", "cpu"))
            bits.append("CPU peak %s at %s, request %s, limit %s" % (p.plain(hi[1]), clock.one(hi[0]),
                                                                    p.plain(req) if req is not None else "none",
                                                                    p.plain(lim) if lim is not None else "none"))
        return "- %s · %s" % (pod, " · ".join(bits))

    def notable(pod):
        gone = last.get(pod)
        return (created.get(pod, 0) >= begin or (gone and gone < finish - step * 2) or pod in restarts or pod in unready)

    lines.append("pods:")
    shown = 0
    for (rs, tag), members in sorted(versions.items(), key=lambda kv: -max(created.get(x, 0) for x in kv[1])):
        members = sorted(members, key=lambda x: (-(created.get(x) or 0), x))
        if len(members) <= 4:
            for pod in members:
                if shown < TOP_WORKLOAD_PODS:
                    lines.append(pod_text(pod))
                    shown += 1
            continue
        used = [(x, mem[x][-1][1], extreme(mem[x], max)) for x in members if mem.get(x)]
        burn = [(x, extreme(cpu[x], max)) for x in members if cpu.get(x)]
        nodes = {pods[x]["node"] for x in members}
        text = "- %s · %d pods on %d node%s" % (tag, len(members), len(nodes), "" if len(nodes) == 1 else "s")
        if used:
            top = max(used, key=lambda u: u[2][1])
            text += " · memory %s-%s at the end, highest peak %s (%s at %s)" % (
                b.one(min(u[1] for u in used)), b.one(max(u[1] for u in used)), b.one(top[2][1]), top[0], clock.one(top[2][0]))
            reqs = {res.get((x, "request", "memory")) for x in members}
            lims = {res.get((x, "limit", "memory")) for x in members}
            text += ", request %s, limit %s" % ("/".join(b.one(v) if v is not None else "none" for v in sorted(reqs, key=lambda v: v or 0)),
                                                "/".join(b.one(v) if v is not None else "none" for v in sorted(lims, key=lambda v: v or 0)))
        if burn:
            top = max(burn, key=lambda u: u[1][1])
            reqs = {res.get((x, "request", "cpu")) for x in members}
            text += " · CPU peaks %s-%s (highest %s at %s), request %s" % (
                p.plain(min(u[1][1] for u in burn)), p.plain(top[1][1]), top[0], clock.one(top[1][0]),
                "/".join(p.plain(v) if v is not None else "none" for v in sorted(reqs, key=lambda v: v or 0)))
        lines.append(text)
        for pod in [x for x in members if notable(x)]:
            if shown < TOP_WORKLOAD_PODS:
                lines.append("  " + pod_text(pod, version=False))
                shown += 1
    listable = {x for v in versions.values() for x in v if len(v) <= 4 or notable(x)}
    hidden = len(listable) - shown
    if hidden > 0:
        lines.append("… %d more pods not listed" % hidden)

    # a new version's pod against an old version's pod at the same age
    if kind == "Deployment" and len(versions) > 1:
        newest = max(pods, key=lambda x: created.get(x, 0))
        if created.get(newest, 0) >= begin and mem.get(newest):
            t_new, v_new = mem[newest][-1]
            age = t_new - created[newest]
            old = [x for x in pods if pods[x]["rs"] != pods[newest]["rs"] and created.get(x)]
            if old and age >= 300:
                prev = max(old, key=lambda x: created[x])
                at = created[prev] + age
                rows = at_(prom, 'sum(container_memory_working_set_bytes{namespace=%s,pod=%s,container!="",container!="POD"})'
                           % (nsq, json.dumps(prev)), at) if at > w.now - p.RETENTION[prom] else []
                if rows:
                    life_end = min(last.get(prev, finish), finish)
                    life = int(min(life_end - created[prev], p.RETENTION[prom] - (w.now - life_end) - 3600))
                    peak = at_(prom, 'max_over_time(sum(container_memory_working_set_bytes{namespace=%s,pod=%s,container!="",'
                                     'container!="POD"})[%ds:5m])' % (nsq, json.dumps(prev), life), life_end) if life > 600 else []
                    lines.append("same age (%s): %s %s uses %s; %s %s used %s at %s%s" % (
                        p.fmt_step(round(age / 60) * 60), images.get(newest, "?"), newest, b.one(v_new),
                        images.get(prev, "?"), prev, b.one(p.number(rows[0]["value"][1])), p.stamp(at),
                        ", and peaked at %s over its %s" % (b.one(p.number(peak[0]["value"][1])), lifetime(life))
                        if peak else ""))

    # now
    if w.now - finish > 600:
        now_sel = 'namespace=%s,pod=~%s' % (nsq, json.dumps(re.sub(r"([.+])", r"\\\1", name) + POD_NAME[kind]))
        avail = at_(prom, "max(%s{%s})" % (ready, sel), w.now)
        desire = at_(prom, "max(%s{%s})" % (want, sel), w.now)
        use = {r["metric"].get("pod"): p.number(r["value"][1]) for r in at_(
            prom, 'sum by (pod) (container_memory_working_set_bytes{%s,container!="",container!="POD"})' % now_sel, w.now)}
        req = {r["metric"].get("pod"): p.number(r["value"][1]) for r in at_(
            prom, 'sum by (pod) (kube_pod_container_resource_requests{%s,resource="memory"})' % now_sel, w.now)}
        text = None if not (avail or desire or use) else "now (%s): %s of %s %s" % (
            p.stamp(w.now), p.plain(p.number(avail[0]["value"][1])) if avail else "?",
            p.plain(p.number(desire[0]["value"][1])) if desire else "?", "available" if kind == "Deployment" else "ready")
        if text is None:
            pass
        elif 0 < len(use) <= 3:
            text += " · " + " · ".join("%s uses %s (request %s)" % (x, b.one(use[x]), b.one(req[x]) if x in req else "none")
                                       for x in sorted(use, key=lambda x: -use[x]))
        elif use:
            reqs = sorted({req[x] for x in use if x in req})
            text += " · %d pods use %s-%s (request %s)" % (len(use), b.one(min(use.values())), b.one(max(use.values())),
                                                           "/".join(b.one(v) for v in reqs) or "none")
        if text:
            lines.append(text)
    return lines


def main(argv):
    if len(argv) < 4 or argv[1] not in ("node", "workload"):
        print(__doc__.split("\n\n")[1])
        return 2
    args = [None if a.strip().lower() in ("", "none", "null") else a for a in argv[2:]]
    try:
        lines = (node_cmd if argv[1] == "node" else workload_cmd)(*(args + [None] * 4)[:4])
    except p.Usage as err:
        print("error: %s" % err)
        return 1
    except p.PromError as err:
        print("error from Prometheus: %s" % err)
        return 1
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
