#!/usr/bin/env python3
"""Kafka topology scan for Holmes: who consumes which topic on the prd Kafka clusters, and what uReplicator copies.

Runs as CronJob holmes-topology-scan at 00:00 and 12:00 ICT. Read only towards Kafka, Prometheus and the uReplicator
managers. Writes one gzipped JSON document to ConfigMap holmes-topology (binaryData topology.json.gz), which the holmes
pod mounts at /etc/holmes/topology; topology_lookup.py and find_producers.py read it.

Sources, per Kafka cluster in sources.json:
- Kafka ListGroups + DescribeGroups of the consumer-protocol groups: group, member host (a pod IP with the VPC CNI),
  assigned and subscribed topics. Kafka Connect and Schema Registry groups are listed but not described.
  Producers are not visible here: Kafka does not record them (find_producers.py looks for them in GitLab).
- Prometheus of every cluster: kube_pod_info (pod IP -> workload), kube_pod_container_info (workload -> images),
  kube_node_info (node IPs), kminion (topics with messages per day, and groups with committed offsets but no member).
- uReplicator routes (source -> destination cluster) of each topic, from the route label of
  ureplicator_controller_OffsetMonitorLag on the Prometheus next to each uReplicator, or from GET /topics of its
  manager when sources.json gives a manager instead. uReplicator workers assign partitions by hand and checkpoint in
  ZooKeeper, so they never show up as Kafka consumer groups.

Each run merges with the previous document: a consumer edge or workload not seen for retention_days is dropped,
and a cluster or uReplicator that cannot be read keeps its previous data, marked with the error.

    python3 topology_scan.py --sources sources.json --configmap holmesgpt/holmes-topology   # in the cluster
    python3 topology_scan.py --sources sources.json --out topology.json [--previous old.json] # local test

Needs kafka-python (2.2.15). Everything else is the standard library.
"""
import argparse
import base64
import gzip
import ipaddress
import json
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from kafka import KafkaAdminClient

NOW = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
MAX_DESCRIBE_FAILURES = 60
PAUSE_SECONDS = 0.5                # between DescribeGroups requests (batches of 20 groups)
# Per Kafka cluster; the CronJob's activeDeadlineSeconds is the backstop.
CLUSTER_SECONDS = int(os.environ.get("TOPOLOGY_CLUSTER_SECONDS", "900"))
SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"


def log(msg):
    print(time.strftime("%H:%M:%S ") + msg, file=sys.stderr, flush=True)


def http_json(url, timeout=60, data=None, headers=None, method=None, context=None):
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    with urllib.request.urlopen(req, timeout=timeout, context=context) as resp:
        return json.load(resp)


def prom(base, query):
    url = base.rstrip("/") + "/api/v1/query?" + urllib.parse.urlencode({"query": query})
    body = http_json(url, timeout=90)
    if body.get("status") != "success":
        raise RuntimeError(f"{base}: {query}: {body.get('error')}")
    return body["data"]["result"]


# ---------------------------------------------------------------- pod inventory (all clusters, from Prometheus)

def strip_hash(name):
    """Deployment name from a ReplicaSet name when kube_replicaset_owner has no series (pod-template-hash suffix)."""
    return re.sub(r"-[a-z0-9]{5,10}$", "", name)


def inventory(cluster, base):
    """Return ({pod_ip: workload}, {node_ip: node}, {workload: [images]}) for one Kubernetes cluster.

    A workload is "<cluster>:<namespace>/<Kind>/<name>", for example "prod-core:data/StatefulSet/data-worker-kong".
    """
    rs_owner = {(m["namespace"], m["replicaset"]): (m["owner_kind"], m["owner_name"])
                for m in (r["metric"] for r in prom(base, 'kube_replicaset_owner{owner_kind!="<none>"}'))}
    job_owner = {(m["namespace"], m["job_name"]): (m["owner_kind"], m["owner_name"])
                 for m in (r["metric"] for r in prom(base, 'kube_job_owner{owner_kind!="<none>"}'))}

    def workload(m):
        kind, name, ns = m.get("created_by_kind") or "", m.get("created_by_name") or "", m["namespace"]
        if kind == "ReplicaSet":
            kind, name = rs_owner.get((ns, name), ("Deployment", strip_hash(name)))
        elif kind == "Job":
            kind, name = job_owner.get((ns, name), ("Job", name))
        if not name or kind in ("<none>", "Node"):
            kind, name = "Pod", m["pod"]
        return f"{cluster}:{ns}/{kind}/{name}"

    pod_ips, pod_wl = {}, {}
    host_network = set()
    # Running pods only: a finished CronJob pod keeps its kube_pod_info series, and its IP is often reused.
    running = ' * on (namespace, pod) group_left () (kube_pod_status_phase{phase="Running"} == 1)'
    for r in prom(base, 'kube_pod_info{pod_ip!=""}' + running):
        m = r["metric"]
        wl = workload(m)
        pod_wl[(m["namespace"], m["pod"])] = wl
        if m.get("host_ip") and m.get("pod_ip") == m.get("host_ip"):
            host_network.add(m["pod_ip"])        # hostNetwork pods share the node IP
        pod_ips.setdefault(m["pod_ip"], set()).add(wl)
    nodes = {r["metric"]["internal_ip"]: f'{cluster}:node/{r["metric"]["node"]}'
             for r in prom(base, 'kube_node_info{internal_ip!=""}')}
    images = {}
    for r in prom(base, 'kube_pod_container_info{image!=""}' + running):
        m = r["metric"]
        wl = pod_wl.get((m["namespace"], m["pod"]))
        if wl:
            images.setdefault(wl, set()).add(m["image"])
    ip_map = {}
    for ip, wls in pod_ips.items():
        if ip in host_network or len(wls) > 1:
            ip_map[ip] = sorted(wls)               # ambiguous: several hostNetwork pods on one node
        else:
            ip_map[ip] = next(iter(wls))
    return ip_map, nodes, {wl: sorted(v) for wl, v in images.items()}


def name_host(ip, ip_map, nodes, cidrs):
    """Workload id(s) behind a client IP, or a readable placeholder."""
    if ip in ip_map:
        return ip_map[ip] if isinstance(ip_map[ip], str) else "one of: " + ", ".join(ip_map[ip])
    if ip in nodes:
        return f"{nodes[ip]} (process on the node or hostNetwork pod) {ip}"
    try:
        addr = ipaddress.ip_address(ip)
        for cidr, label in cidrs.items():
            if addr in ipaddress.ip_network(cidr):
                return f"unmapped {ip} ({label})"
    except ValueError:
        pass
    return f"unmapped {ip}"


# ---------------------------------------------------------------- Kafka consumer groups

def scan_kafka(name, conf, ip_map, nodes, cidrs):
    """Return (edges {(topic, group): {"workloads": set, "live": bool}}, status)."""
    # Generous timeouts: a Kafka in another region than the hub can miss the 2 s version probe.
    admin = KafkaAdminClient(bootstrap_servers=conf["bootstrap"].split(","), client_id="holmes-topology-scan",
                             request_timeout_ms=20000, api_version_auto_timeout_ms=15000)
    try:
        # Only consumer-protocol groups ("" = offsets committed without group membership) read topics. Kafka Connect
        # workers ("connect") and Schema Registry ("sr") use the group protocol for leader election, and kafka-python
        # cannot decode their member metadata: describing them always failed.
        listed = admin.list_consumer_groups()
        groups = sorted(g for g, protocol in listed if protocol in ("consumer", ""))
        other = sorted(f"{g} ({protocol})" for g, protocol in listed if protocol not in ("consumer", ""))
        if other:
            log(f"kafka {name}: skipped {len(other)} groups of other protocols: {', '.join(other)}")
        described = []
        deadline = time.monotonic() + CLUSTER_SECONDS
        pending = groups
        # Pass 1 in batches of 20 (one request per coordinator), then up to two passes group by group for what
        # failed, so a coordinator that is briefly unreachable does not stall the groups of the others.
        for attempt, size in enumerate((20, 1, 1)):
            failed_now = []
            for i in range(0, len(pending), size):
                if time.monotonic() > deadline:
                    raise RuntimeError(f"gave up after {CLUSTER_SECONDS} s, pass {attempt + 1}, "
                                       f"{len(pending) - i} groups left")
                batch = pending[i:i + size]
                time.sleep(PAUSE_SECONDS)       # keep the load on the brokers negligible
                try:
                    described += admin.describe_consumer_groups(batch)
                except Exception as e:
                    failed_now += batch
                    if size > 1:
                        log(f"kafka {name}: batch failed ({type(e).__name__}: {str(e)[:120]})")
            log(f"kafka {name}: pass {attempt + 1}: {len(pending) - len(failed_now)}/{len(pending)} groups described")
            pending = failed_now
            if not pending:
                break
            time.sleep(5)
        failed = [f"{g}: not described" for g in pending]
        if len(failed) > max(MAX_DESCRIBE_FAILURES, len(groups) // 10):
            raise RuntimeError(f"{len(failed)} of {len(groups)} groups could not be described")
    finally:
        admin.close()

    edges = {}
    members = mapped = 0
    for d in described:
        for m in d.members:
            members += 1
            topics = set()
            if m.member_assignment is not None:
                topics |= {t for t, _ in getattr(m.member_assignment, "assignment", None) or []}
            if m.member_metadata is not None:
                topics |= set(getattr(m.member_metadata, "subscription", None) or [])
            who = name_host(m.client_host.lstrip("/"), ip_map, nodes, cidrs)
            mapped += not who.startswith("unmapped")
            for t in topics:
                e = edges.setdefault((t, d.group), {"workloads": set(), "live": True})
                e["workloads"].add(who)
    # Groups with committed offsets but no live member (stopped consumers, cron consumers between runs).
    for r in prom(conf["prometheus"], "count by (group_id, topic_name) (kminion_kafka_consumer_group_topic_lag)"):
        k = (r["metric"]["topic_name"], r["metric"]["group_id"])
        edges.setdefault(k, {"workloads": set(), "live": False})
    status = {"groups": len(groups), "described": len(described), "describe_failed": failed[:50],
              "members": members, "members_mapped": mapped, "other_protocol_groups": other}
    return edges, status


def topic_activity(base):
    """{topic: messages produced over the last day} from kminion (0 = idle topic)."""
    out = {}
    # Two instant lookups instead of delta(...[1d]), which would read a day of samples of every topic.
    q = "kminion_kafka_topic_high_water_mark_sum"
    for r in prom(base, f"sum by (topic_name) ({q}) - sum by (topic_name) ({q} offset 1d)"):
        out[r["metric"]["topic_name"]] = max(0, int(float(r["value"][1])))
    for r in prom(base, "count by (topic_name) (kminion_kafka_topic_high_water_mark_sum)"):
        out.setdefault(r["metric"]["topic_name"], 0)
    return out


# ---------------------------------------------------------------- uReplicator

def scan_urep(conf):
    """[{topic, src, dst}] of one federated uReplicator, from Prometheus (preferred) or from its manager."""
    if conf.get("prometheus"):
        # Route label "apse1-use1-0" = source-destination-index, added by the metrics exporter mapping on the cluster
        # that runs it; the codes are the keys of "clusters" in sources.json. The controller writes dots in topic
        # names as underscores.
        out = set()
        for r in prom(conf["prometheus"], 'count by (route, topic) (ureplicator_controller_OffsetMonitorLag{route!=""})'):
            parts = r["metric"]["route"].rsplit("-", 2)
            src, dst = (conf["clusters"].get(parts[0]), conf["clusters"].get(parts[1])) if len(parts) == 3 else (None, None)
            if not (src and dst):
                raise RuntimeError(f"route {r['metric']['route']}: cluster not in sources.json")
            out.add((r["metric"]["topic"], src, dst))
        if not out:
            raise RuntimeError("no ureplicator_controller_OffsetMonitorLag series with a route label")
        return [{"topic": t, "src": s_, "dst": d} for t, s_, d in sorted(out)]
    # Manager: route strings look like @src@dst@index.
    body = http_json(conf["manager"].rstrip("/") + "/topics", timeout=120)
    msg = body.get("message")
    if not isinstance(msg, dict):
        return []                              # "No topic is added in uReplicator!"
    out = set()
    for topic, pipelines in msg.items():
        if topic == "topics" or not isinstance(pipelines, dict):
            continue
        for info in pipelines.values():
            parts = (info.get("route") or "").split("@")
            if len(parts) < 3:
                continue
            src, dst = conf["clusters"].get(parts[1]), conf["clusters"].get(parts[2])
            if not (src and dst):
                raise RuntimeError(f"route {info.get('route')} of {topic}: cluster not in sources.json")
            out.add((topic, src, dst))
    return [{"topic": t, "src": s, "dst": d} for t, s, d in sorted(out)]


# ---------------------------------------------------------------- merge and store

def merge(prev, cur, retention_days):
    """Merge this run into the previous document (see the module docstring)."""
    cutoff = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - retention_days * 86400))
    old = {(c["kafka"], c["topic"], c["group"]): c for c in prev.get("consumers", [])}
    consumers = []
    for kafka, status in cur["clusters"].items():
        if not status.get("ok"):
            # Keep the previous data of a cluster we could not read.
            consumers += [c for c in prev.get("consumers", []) if c["kafka"] == kafka]
            continue
        seen = set()
        for (topic, group), e in cur["edges"][kafka].items():
            key = (kafka, topic, group)
            seen.add(key)
            wls = {w: ts for w, ts in (old.get(key, {}).get("workloads") or {}).items() if ts >= cutoff}
            wls.update({w: NOW for w in e["workloads"]})
            consumers.append({"kafka": kafka, "topic": topic, "group": group, "live": e["live"],
                              "last_seen": NOW, "workloads": dict(sorted(wls.items()))})
        for key, c in old.items():
            if key[0] == kafka and key not in seen and c.get("last_seen", "") >= cutoff:
                consumers.append(dict(c, live=False))
    consumers.sort(key=lambda c: (c["kafka"], c["topic"], c["group"]))

    mirrors = []
    for name, status in cur["ureplicator"].items():
        src = cur["mirrors"].get(name) if status.get("ok") else [m for m in prev.get("mirrors", []) if m["urep"] == name]
        for m in src or []:
            mirrors.append(dict(m, urep=name, k8s=status["k8s"]))
    mirrors.sort(key=lambda m: (m["topic"], m["src"], m["dst"], m["urep"]))

    def keep(section, key):
        """This run's entries for the sources it could read; the previous entries of the sources it could not."""
        merged = {k: v for k, v in prev.get(section, {}).items() if not cur["source_ok"].get(key(k), False)}
        merged.update({k: v for k, v in cur[section].items() if cur["source_ok"].get(key(k))})
        return dict(sorted(merged.items()))

    return {
        "version": 1,
        "generated_at": NOW,
        "retention_days": retention_days,
        "clusters": {k: dict(prev.get("clusters", {}).get(k, {}), **v) if not v.get("ok") else v
                     for k, v in cur["clusters"].items()},
        "ureplicator": cur["ureplicator"],
        "consumers": consumers,
        "mirrors": mirrors,
        "topics": keep("topics", lambda k: "kafka:" + k),
        "images": keep("images", lambda k: "k8s:" + k.split(":", 1)[0]),
    }


class ConfigMapStore:
    """Read and write one ConfigMap through the in-cluster API with the pod's ServiceAccount."""

    def __init__(self, ref):
        self.ns, self.name = ref.split("/", 1)
        host, port = os.environ["KUBERNETES_SERVICE_HOST"], os.environ["KUBERNETES_SERVICE_PORT"]
        self.base = f"https://{host}:{port}/api/v1/namespaces/{self.ns}/configmaps"
        self.token = open(f"{SA_DIR}/token").read().strip()
        self.ctx = ssl.create_default_context(cafile=f"{SA_DIR}/ca.crt")

    def _call(self, url, method="GET", body=None):
        headers = {"Authorization": "Bearer " + self.token, "Content-Type": "application/json"}
        data = json.dumps(body).encode() if body is not None else None
        return http_json(url, data=data, headers=headers, method=method, context=self.ctx)

    def load(self):
        try:
            cm = self._call(f"{self.base}/{self.name}")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return {}, None
            raise
        blob = (cm.get("binaryData") or {}).get("topology.json.gz")
        return (json.loads(gzip.decompress(base64.b64decode(blob))) if blob else {}), cm

    def save(self, doc, summary, existing):
        blob = base64.b64encode(gzip.compress(json.dumps(doc, separators=(",", ":")).encode())).decode()
        body = {"apiVersion": "v1", "kind": "ConfigMap",
                "metadata": {"name": self.name, "namespace": self.ns,
                             "labels": {"app.kubernetes.io/name": "holmes-topology",
                                        "app.kubernetes.io/managed-by": "holmes-topology-scan"}},
                "data": {"summary.txt": summary}, "binaryData": {"topology.json.gz": blob}}
        if existing is None:
            self._call(self.base, "POST", body)
        else:
            body["metadata"]["resourceVersion"] = existing["metadata"]["resourceVersion"]
            self._call(f"{self.base}/{self.name}", "PUT", body)
        return len(blob) * 3 // 4


def summarize(doc):
    lines = [f"Kafka topology scan {doc['generated_at']} (retention {doc['retention_days']} days)"]
    for k, s in doc["clusters"].items():
        n = sum(1 for c in doc["consumers"] if c["kafka"] == k)
        state = "ok" if s.get("ok") else f"FAILED ({s.get('error')}), previous data kept"
        lines.append(f"- kafka {k}: {state}; groups {s.get('groups')}, edges {n}, members {s.get('members')} "
                     f"(mapped {s.get('members_mapped')}), describe failed {len(s.get('describe_failed') or [])}"
                     + (f", skipped {len(s['other_protocol_groups'])} non-consumer groups"
                        if s.get("other_protocol_groups") else ""))
    for name, s in doc["ureplicator"].items():
        n = sum(1 for m in doc["mirrors"] if m["urep"] == name)
        state = "ok" if s.get("ok") else f"FAILED ({s.get('error')}), previous data kept"
        lines.append(f"- ureplicator {name} ({s['k8s']}): {state}; {n} topic routes")
    return "\n".join(lines) + "\n"


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--sources", required=True)
    p.add_argument("--configmap", help="namespace/name to read the previous run from and write to")
    p.add_argument("--out", help="write the JSON here instead (local test)")
    p.add_argument("--previous", help="previous JSON for --out")
    args = p.parse_args()
    src = json.load(open(args.sources))
    cidrs = src.get("cidrs", {})

    store = ConfigMapStore(args.configmap) if args.configmap else None
    if store:
        prev, existing = store.load()
    else:
        prev, existing = (json.load(open(args.previous)) if args.previous else {}), None

    cur = {"clusters": {}, "edges": {}, "ureplicator": {}, "mirrors": {}, "topics": {}, "images": {}, "source_ok": {}}
    ip_map, nodes = {}, {}
    k8s_of = {v["k8s"]: v["prometheus"] for v in src["kafka"].values()}
    for k8s, base in k8s_of.items():
        try:
            ips, nds, imgs = inventory(k8s, base)
            ip_map.update(ips)
            nodes.update(nds)
            cur["images"].update(imgs)
            cur["source_ok"]["k8s:" + k8s] = True
            log(f"inventory {k8s}: {len(ips)} pod IPs, {len(imgs)} workloads")
        except Exception as e:
            cur["source_ok"]["k8s:" + k8s] = False
            log(f"inventory {k8s} FAILED: {e}")

    failures = 0
    for name, conf in src["kafka"].items():
        started = time.monotonic()
        try:
            edges, status = scan_kafka(name, conf, ip_map, nodes, cidrs)
            cur["topics"][name] = topic_activity(conf["prometheus"])
            cur["edges"][name] = edges
            cur["clusters"][name] = dict(status, ok=True, k8s=conf["k8s"], scanned_at=NOW,
                                         seconds=round(time.monotonic() - started))
            cur["source_ok"]["kafka:" + name] = True
            log(f"kafka {name}: {status}")
        except Exception as e:
            failures += 1
            cur["clusters"][name] = {"ok": False, "k8s": conf["k8s"], "error": f"{type(e).__name__}: {e}"[:300],
                                     "failed_at": NOW}
            cur["source_ok"]["kafka:" + name] = False
            log(f"kafka {name} FAILED: {e}")

    for conf in src["ureplicator"]:
        name = conf["name"]
        try:
            cur["mirrors"][name] = scan_urep(conf)
            cur["ureplicator"][name] = {"ok": True, "k8s": conf["k8s"], "scanned_at": NOW}
            log(f"ureplicator {name}: {len(cur['mirrors'][name])} topic routes")
        except Exception as e:
            failures += 1
            cur["ureplicator"][name] = {"ok": False, "k8s": conf["k8s"], "error": f"{type(e).__name__}: {e}"[:300]}
            log(f"ureplicator {name} FAILED: {e}")

    doc = merge(prev, cur, src.get("retention_days", 14))
    summary = summarize(doc)
    if store:
        size = store.save(doc, summary, existing)
        log(f"wrote ConfigMap {args.configmap}: {size // 1024} KiB gzipped")
    else:
        with open(args.out, "w") as f:
            json.dump(doc, f, separators=(",", ":"))
        log(f"wrote {args.out}")
    print(summary, end="")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
