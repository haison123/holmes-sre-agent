#!/usr/bin/env python3
"""Holmes tool topology_lookup: Kafka consumers and uReplicator copies of the prd Kafka clusters.

Reads the document written by topology_scan.py (ConfigMap holmes-topology, mounted at /etc/holmes/topology) and
prints a few lines about each name, which can be a topic, a consumer group or a workload (name, namespace/name, or
cluster:namespace/Kind/name). Several names can be given separated by commas. Exact matches only; when nothing
matches, it lists close names. For a copied topic it compares the messages per day on both sides, to say whether the
traffic on the destination comes from the copies, from producers there, or both.

    python3 topology_lookup.py NAME[,NAME...] [core|web|support|all]

Standard library only (runs in the holmes container).
"""
import calendar
import gzip
import json
import os
import sys
import time

PATH = os.environ.get("TOPOLOGY_FILE", "/etc/holmes/topology/topology.json.gz")
SOURCES = os.environ.get("TOPOLOGY_SOURCES", os.path.join(os.path.dirname(os.path.abspath(__file__)), "sources.json"))
MAX_LINES = 60          # one name; each further name adds MAX_LINES_MORE, up to MAX_NAMES names
MAX_LINES_MORE = 25
MAX_NAMES = 6
NO_SCAN = """No Kafka topology scan yet: CronJob holmes-topology-scan writes it at 00:00 and 12:00 ICT (an operator can run
it now: kubectl -n holmesgpt create job --from=cronjob/holmes-topology-scan topology-manual). Until then, Prometheus:
- consumer groups of topic T, on each Kafka ({kafkas}):
  count by (group_id) (kminion_kafka_consumer_group_topic_lag{{topic_name="T"}})
- uReplicator copies of T, label route = <source>-<destination>-<index>{codes}:
  count by (route) (ureplicator_controller_OffsetMonitorLag{{topic="T"}})
- messages per day of T: sum(kminion_kafka_topic_high_water_mark_sum{{topic_name="T"}})
  - sum(kminion_kafka_topic_high_water_mark_sum{{topic_name="T"}} offset 1d)"""


def no_scan_help():
    """NO_SCAN with the Kafka names and uReplicator cluster codes of sources.json."""
    try:
        with open(SOURCES) as f:
            src = json.load(f)
    except (OSError, ValueError):
        src = {}
    codes = "; ".join(f"{u['name']} (Prometheus of {u.get('k8s', '?')}): "
                      + ", ".join(f"{c} = {k}" for c, k in u.get("clusters", {}).items())
                      for u in src.get("ureplicator", []) if u.get("prometheus") and u.get("clusters"))
    return NO_SCAN.format(kafkas=", ".join(src.get("kafka", {})) or "see sources.json",
                          codes=f"; cluster codes: {codes}" if codes else "")


def load(path):
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt") as f:
        return json.load(f)


def age_hours(ts):
    return (time.time() - calendar.timegm(time.strptime(ts, "%Y-%m-%dT%H:%M:%SZ"))) / 3600


def short_wl(w):
    """prod-core:data/StatefulSet/data-worker-kong -> prod-core data/StatefulSet/data-worker-kong"""
    return w.replace(":", " ", 1) if ":" in w and not w.startswith(("unmapped", "one of")) else w


def wl_matches(w, q):
    if ":" not in w or w.startswith(("unmapped", "one of")) or "/node/" in w or ":node/" in w:
        return False
    cluster, rest = w.split(":", 1)
    parts = rest.split("/")
    if len(parts) != 3:
        return False
    ns, _, name = parts
    return q in (name, f"{ns}/{name}", w, f"{cluster}:{ns}/{name}", rest)


def origins(doc, topic, kafka, seen=None):
    """Clusters where the topic is produced natively, following uReplicator routes upstream from `kafka`."""
    seen = (seen or set()) | {kafka}
    incoming = [m for m in doc["mirrors"] if m["topic"] == topic and m["dst"] == kafka and m["src"] not in seen]
    if not incoming:
        return {kafka}
    out = set()
    for m in incoming:
        out |= origins(doc, topic, m["src"], seen)
    return out


def copy_share(doc, topic, kafka):
    """How the messages of a copied topic on `kafka` split between the uReplicator copies and local producers.

    Compares the messages of the last day on `kafka` with those on the source clusters of its incoming copies.
    Returns (kind, line): kind is "copies", "local", "both", "short", "idle" or "unknown".
    """
    incoming = [m for m in doc["mirrors"] if m["topic"] == topic and m["dst"] == kafka]
    srcs = sorted({m["src"] for m in incoming})
    dst = doc["topics"].get(kafka, {}).get(topic)
    counts = [doc["topics"].get(s, {}).get(topic) for s in srcs]
    names = ", ".join(srcs)
    if dst is None or None in counts:
        upstream = ", ".join(sorted(origins(doc, topic, kafka) - {kafka})) or names
        return "unknown", (f"  producers: usually on Kafka {upstream}, but a copy destination can have its own; "
                           f"messages per day are missing, so the split is unknown")
    copied = sum(counts)
    tol = max(10, copied // 50)          # the two Prometheus read their day window a few seconds apart
    if copied == 0 and dst == 0:
        return "idle", f"  no messages on {kafka} or on {names} in the last day"
    if copied == 0:
        return "local", (f"  the copies carried nothing in the last day (0 messages on {names}): all {dst:,} messages "
                         f"on {kafka} come from producers that write to Kafka {kafka} directly")
    if dst > copied + tol:
        return "both", (f"  about {dst - copied:,} of the {dst:,} messages a day on {kafka} come from producers that "
                        f"write to Kafka {kafka} directly; the other {copied:,} are copies from {names}")
    if dst < copied - tol:
        return "short", (f"  {kafka} got {dst:,} messages in the last day while {names} had {copied:,}: uReplicator "
                         f"is behind or does not copy every partition")
    upstream = ", ".join(sorted(origins(doc, topic, kafka) - {kafka})) or names
    return "copies", f"  all of it comes through the copies: its producers write to Kafka {upstream}"


def consumer_line(c):
    wls = c["workloads"]
    if c["live"]:
        live = [w for w, ts in wls.items() if ts == c["last_seen"]]
        older = [w for w in wls if w not in live]
        text = ", ".join(short_wl(w) for w in live) or "live member not mapped"
        if older:
            text += "; earlier also " + ", ".join(f"{short_wl(w)} (last {wls[w][:10]})" for w in older)
    else:
        text = "no live member at the last scan (group has committed offsets)"
        if wls:
            text += "; last seen members: " + ", ".join(f"{short_wl(w)} ({ts[:10]})" for w, ts in wls.items())
    return text


def describe_topic(doc, topic, kafkas, out):
    for k in kafkas:
        cons = [c for c in doc["consumers"] if c["kafka"] == k and c["topic"] == topic]
        mir_in = [m for m in doc["mirrors"] if m["topic"] == topic and m["dst"] == k]
        mir_out = [m for m in doc["mirrors"] if m["topic"] == topic and m["src"] == k]
        msgs = doc["topics"].get(k, {}).get(topic)
        if msgs is None and not (cons or mir_in or mir_out):
            continue
        k8s = doc["clusters"].get(k, {}).get("k8s", "?")
        rate = ("not in kminion" if doc["clusters"].get(k, {}).get("scanned_at") else "not scanned yet") \
            if msgs is None else f"{msgs:,} messages in the last day"
        out.append(f"topic {topic} on Kafka {k} (clients mostly on {k8s}): {rate}")
        for m in mir_in:
            out.append(f"  copied INTO {k} from Kafka {m['src']} by uReplicator {m['urep']} (runs on {m['k8s']}): "
                       f"uReplicator is a producer here")
        if mir_in:
            out.append(copy_share(doc, topic, k)[1] + "; the copies keep the topic name, so always say which Kafka "
                       "you mean")
        for m in mir_out:
            out.append(f"  copied FROM {k} to Kafka {m['dst']} by uReplicator {m['urep']} (runs on {m['k8s']}); "
                       f"uReplicator reads without a consumer group, so it is not listed below")
        ksql = [c for c in cons if c["group"].startswith("_confluent-ksql")]
        for c in cons:
            if c not in ksql:
                out.append(f"  group {c['group']}: {consumer_line(c)}")
        if ksql:
            names = sorted({c["group"].split("query_", 1)[-1] for c in ksql})
            out.append(f"  {len(ksql)} ksqlDB queries ({', '.join(names[:4])}{' ...' if len(names) > 4 else ''}): "
                       f"{consumer_line(ksql[0])}")
        status = doc["clusters"].get(k, {})
        if not cons:
            out.append("  consumers unknown: this Kafka has not been scanned successfully yet"
                       if not status.get("ok") and not status.get("scanned_at") else "  no consumer group reads it")


def describe_group(doc, group, kafkas, out):
    for k in kafkas:
        cons = [c for c in doc["consumers"] if c["kafka"] == k and c["group"] == group]
        if not cons:
            continue
        wls = sorted({w for c in cons for w in c["workloads"]})
        out.append(f"group {group} on Kafka {k}: {len(cons)} topics; members: "
                   f"{', '.join(short_wl(w) for w in wls) or 'none mapped'}")
        live = sorted(c["topic"] for c in cons if c["live"])
        idle = sorted(c["topic"] for c in cons if not c["live"])
        if live:
            out.append(f"  live: {', '.join(live[:40])}{' ...' if len(live) > 40 else ''}")
        if idle:
            out.append(f"  no live member (committed offsets only): {', '.join(idle[:20])}"
                       f"{' ...' if len(idle) > 20 else ''}")


def describe_workload(doc, q, kafkas, out):
    found = False
    for k in kafkas:
        rows = [c for c in doc["consumers"] if c["kafka"] == k and any(wl_matches(w, q) for w in c["workloads"])]
        if not rows:
            continue
        found = True
        wls = sorted({w for c in rows for w in c["workloads"] if wl_matches(w, q)})
        by_group = {}
        for c in rows:
            by_group.setdefault(c["group"], []).append(c["topic"])
        out.append(f"workload {', '.join(short_wl(w) for w in wls)} reads from Kafka {k}:")
        for g, topics in sorted(by_group.items()):
            out.append(f"  group {g}: {len(topics)} topics: {', '.join(sorted(topics)[:40])}"
                       f"{' ...' if len(topics) > 40 else ''}")
    imgs = sorted({i for w, v in doc.get("images", {}).items() if wl_matches(w, q) for i in v})
    if imgs:
        out.append(f"  images: {', '.join(imgs[:6])}")
    if not found and imgs:
        out.append(f"workload {q} exists but is in no consumer group (it may still produce): "
                   f"service_kafka_topics {q} lists the topics it writes")
    return found or bool(imgs)


def describe_name(doc, q, kafkas, out):
    n = len(out)
    describe_topic(doc, q, kafkas, out)
    describe_group(doc, q, kafkas, out)
    describe_workload(doc, q, kafkas, out)
    if len(out) == n:
        ql = q.lower()
        names = sorted({c["topic"] for c in doc["consumers"]} | {c["group"] for c in doc["consumers"]}
                       | {t for v in doc["topics"].values() for t in v}
                       | {w.split("/")[-1] for w in doc.get("images", {})})
        close = [x for x in names if ql in x.lower()
                 and (ql.startswith("_") or not x.startswith("_confluent-ksql"))][:20] if len(ql) >= 3 else []
        out.append(f"no topic, consumer group or workload is named exactly {q}."
                   + (f" Close names: {', '.join(close)}" if close else ""))


def main():
    if len(sys.argv) < 2 or not sys.argv[1].strip():
        sys.exit("usage: topology_lookup.py NAME[,NAME...] [core|web|support|all]")
    names = list(dict.fromkeys(x.strip() for x in sys.argv[1].split(",") if x.strip()))
    want = (sys.argv[2] if len(sys.argv) > 2 else "all").strip() or "all"
    try:
        doc = load(PATH)
    except FileNotFoundError:
        print(no_scan_help())       # not a tool error: the model can go on with these queries
        return
    kafkas = [k for k in doc["clusters"] if want in ("all", k)]
    if not kafkas:
        sys.exit(f"unknown Kafka {want}; use one of {', '.join(doc['clusters'])} or all")

    out = []
    age = age_hours(doc["generated_at"])
    out.append(f"Kafka topology scan {doc['generated_at']} ({age:.0f} h ago; runs at 00:00 and 12:00 ICT). "
               f"Producers are not in this scan: use find_topic_producers (one topic) or service_kafka_topics "
               f"(one service).")
    if age > 13:
        out.append(f"WARNING: the last scan is {age:.0f} h old; a scheduled run failed, so the data can be stale.")
    for k in kafkas:
        s = doc["clusters"][k]
        if not s.get("ok"):
            out.append(f"WARNING: Kafka {k} could not be read at the last scan ({s.get('error')}); "
                       f"its data is from {s.get('scanned_at', 'an earlier run')}.")
    if len(names) > MAX_NAMES:
        out.append(f"only the first {MAX_NAMES} of {len(names)} names are looked up; ask again for the rest")
        names = names[:MAX_NAMES]

    for q in names:
        if len(names) > 1:
            out.append(f"== {q}")
        describe_name(doc, q, kafkas, out)
    limit = MAX_LINES + MAX_LINES_MORE * (len(names) - 1)
    if len(out) > limit:
        out = out[:limit] + [f"... {len(out) - limit} more lines cut; ask about one Kafka or fewer names"]
    print("\n".join(out))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # Holmes shows the output to the model: a short reason, never a traceback
        print(f"topology_lookup failed: {type(e).__name__}: {str(e)[:300]}")
        sys.exit(1)
