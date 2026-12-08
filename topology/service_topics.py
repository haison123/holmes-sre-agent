#!/usr/bin/env python3
"""Holmes tool service_kafka_topics: the Kafka topics one service reads and writes, for flow questions.

For a workload of the topology scan (name, namespace/name or cluster:namespace/name) it prints:
- reads: its consumer groups and their topics at the last scan (what it really consumes);
- writes: the topic settings of its prd configuration, i.e. the prod files of the app repo's deploy dir
  (app_deploy_dir in sources.json, e.g. k8s/prod-<cluster>/) at the git ref of the image that runs and the GitOps
  repo's apps/<namespace>/<app>/ files, each classified by how the service's code uses the setting (produce or consume
  call; the same lookup as find_topic_producers), plus Logstash topic_id and topics settings;
- for every topic: messages per day on the service's Kafka, the uReplicator copies, and the consumer groups that read
  it on each Kafka, so the next hop of a flow needs no further call.
Only key names and topic names are printed, never other values: these files hold credentials. Topics built in code
(constants, string templates) or set outside these files are not seen; find_topic_producers covers one topic.

    python3 service_topics.py WORKLOAD [core|web|support|all]

Standard library only; reuses find_producers.py (GitLab access, caches, key classification) and topology_lookup.py.
"""
import os
import re
import sys
import urllib.error
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import find_producers as fp  # noqa: E402
from topology_lookup import PATH, age_hours, copy_share, load, short_wl, wl_matches  # noqa: E402

CLUSTER_TOKENS = {}                 # cluster -> the path tokens that name it (k8s/prod-core/ -> prod-core)
for _token, _cluster in fp.CLUSTER_TOKENS.items():
    CLUSTER_TOKENS.setdefault(_cluster, set()).add(_token)
GITOPS_OF = {cluster: repo for repo, cluster in fp.GITOPS.items()}
CONFIG_EXT = {"yml", "yaml", "env", "conf", "properties", "json"}
MAX_FILES = 8                       # config files read per source
MAX_LINES = 70
TOPIC = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-]{1,200}$")
KV = re.compile(r"""^\s*["']?([A-Za-z_][\w.\-]*)["']?\s*[:=]\s*(.+?)\s*,?\s*$""")
ENV_NAME = re.compile(r"""^\s*-\s*name:\s*["']?([A-Za-z_][\w.\-]*)["']?\s*$""")
ENV_VALUE = re.compile(r"""^\s*value:\s*(.+?)\s*$""")
LOGSTASH = re.compile(r"""\b(topic_id|topics|topics_pattern)\s*=>\s*(\[[^\]]*\]|"[^"]*"|'[^']*')""")
IMMUTABLE_REF = re.compile(r"[0-9a-f]{7,40}|v?\d+\.\d+\.\d+([-+.][\w.\-]+)?")   # commit SHA or release tag
FIRST_ARG = re.compile(r"\bProduce(?:Async)?\s*\(\s*([^,)]*)")
MAX_KEY_LOOKUPS = 20                # settings classified one by one when the repo-wide search did not settle them
MAX_REF_CHECKS = 12                 # produce files checked again at the deployed ref
_texts = {}                         # code files read in this run (memory only)


def cache_ttl(ref):
    return 7 * 86400 if IMMUTABLE_REF.fullmatch(ref or "") else 6 * 3600


def default_branch(pid):
    key = f"defbranch1:{pid}"
    v = fp.cache_get(key, 7 * 86400)
    if v is None:
        v = fp.gl(f"/projects/{pid}")[0].get("default_branch") or "master"
        fp.cache_set(key, v)
    return v


def tree(pid, path, ref, recursive=True, kind="blob"):
    """Paths under `path` at `ref` (files, or directories with kind="tree"); None when the ref or path is missing."""
    key = f"tree1:{pid}:{path}:{ref}:{recursive}:{kind}"
    v = fp.cache_get(key, cache_ttl(ref))
    if v is not None:
        return v.get("items")
    items = []
    try:
        for page in range(1, 4):
            body, headers = fp.gl(f"/projects/{pid}/repository/tree", {"path": path, "ref": ref, "per_page": 100,
                                                                     "recursive": str(recursive).lower(), "page": page})
            items += [i["path"] for i in body if i.get("type") == kind]
            if page >= int(headers.get("X-Total-Pages") or 1):
                break
    except urllib.error.HTTPError as e:
        if e.code not in (404, 400):
            raise
        items = None
    fp.cache_set(key, {"items": items})
    return items


def settings(pid, path, ref, known):
    """Topic settings of one config file: [{key, topics, role, line}]. Only these are cached, never the file."""
    key = f"settings2:{pid}:{path}:{ref}"
    v = fp.cache_get(key, cache_ttl(ref))
    if v is not None:
        return v
    try:
        text, _ = fp.gl(f"/projects/{pid}/repository/files/{urllib.parse.quote(path, safe='')}/raw", {"ref": ref},
                        raw=True)
    except urllib.error.HTTPError as e:
        if e.code not in (404, 400):
            raise
        text = ""
    out, env_name = [], None
    for i, line in enumerate(text.splitlines(), 1):
        if fp.COMMENT.match(line):
            continue
        for m in LOGSTASH.finditer(line):
            names = [n for n in re.findall(r"""["']([^"']+)["']""", m.group(2)) if TOPIC.match(n)]
            if names:
                out.append({"key": f"logstash {m.group(1)}", "topics": names, "line": i,
                            "role": "producer" if m.group(1) == "topic_id" else "consumer"})
        if "=>" in line:
            continue
        m = ENV_NAME.match(line)
        if m:
            env_name = m.group(1)
            continue
        mv = ENV_VALUE.match(line)
        if mv and env_name:
            k, val = env_name, mv.group(1)
        else:
            mk = KV.match(line)
            if not mk:
                env_name = None
                continue
            k, val = mk.group(1), mk.group(2)
        env_name = None
        val = val.split(" #", 1)[0].strip().strip("\"'")
        if not val or "${" in val or "{{" in val or "://" in val:
            continue
        topics = [t for t in (x.strip().strip("\"'") for x in re.split(r"[,;\s]+", val))
                  if TOPIC.match(t) and t.lower() not in ("true", "false", "yes", "no", "none", "null")
                  and not re.fullmatch(r"[\d.]+", t)]
        if not topics:
            continue
        kl = k.lower()
        last = re.split(r"__|[.:]", kl)[-1]
        if re.search(r"group|consumer_?id|client_?id", kl):
            continue
        if "topic" in kl or last.endswith("mq") or last.endswith("queue"):
            out.append({"key": k, "topics": topics, "line": i, "role": None})
        elif all(t in known for t in topics) and not fp.NON_TOPIC.search(last) and len(topics) <= 3:
            out.append({"key": k, "topics": topics, "line": i, "role": None})
    fp.cache_set(key, out)
    return out


def pick_files(paths, cluster):
    """Config files of this cluster's prod deploy dir: k8s/prod-web/..., k8s/prod/... when there is one."""
    def tokens(p):
        return {t for t in re.split(r"[/._\-]", p.lower()) if t}
    cfg = [p for p in paths if fp.ext(p) in CONFIG_EXT and tokens(p) & fp.PROD_TOKENS]
    mine = [p for p in cfg if tokens(p) & CLUSTER_TOKENS.get(cluster, set())]
    others = set().union(*[v for c, v in CLUSTER_TOKENS.items() if c != cluster])
    chosen = mine or [p for p in cfg if not tokens(p) & others]
    chosen.sort(key=lambda p: (0 if "configmap" in p.lower() or "config" in p.lower() else 1, p))
    return chosen[:MAX_FILES]


def app_dir(pid, ref, base, name, depth=0):
    """The GitOps dir of workload `name` under `base`: apps/<ns>/<name>, or the app it is a part of
    (orders-worker-consumer -> orders-worker; tools-reports-api -> tools/tools-reports/api).

    A dir whose subdirs are named <dir>-<something> groups several apps (apps/<ns>/tools): never pick it itself.
    """
    dirs = tree(pid, base, ref, recursive=False, kind="tree") or []
    leaf = {d.rsplit("/", 1)[-1]: d for d in dirs}
    if name in leaf:
        return leaf[name]
    for d in sorted((d for n, d in leaf.items() if name.startswith(n + "-")), key=len, reverse=True):
        n = d.rsplit("/", 1)[-1]
        subs = {s.rsplit("/", 1)[-1]: s for s in (tree(pid, d, ref, recursive=False, kind="tree") or [])}
        if name[len(n) + 1:] in subs:                     # app dir with one subdir per component (api, cron)
            return subs[name[len(n) + 1:]]
        if any(s.startswith(n + "-") for s in subs):      # a group of apps: look inside it
            inner = app_dir(pid, ref, d, name, depth + 1) if depth < 2 else None
            if inner:
                return inner
            continue
        return d
    return None


def gitops_files(cluster, ns, name):
    """Config files of the workload's app in the cluster's GitOps repo (apps/<ns>/<app>/), with the repo id and ref."""
    repo = GITOPS_OF.get(cluster)
    pid = fp.project_id(repo) if repo else None
    if not pid:
        return None, None, None, []
    ref = default_branch(pid)
    d = app_dir(pid, ref, f"apps/{ns}", name)
    if not d:
        return repo, pid, ref, []
    files = [p for p in (tree(pid, d, ref) or []) if fp.ext(p) in CONFIG_EXT]
    files.sort(key=lambda p: (0 if "config" in p.lower() else 1, p))
    return repo, pid, ref, files[:MAX_FILES]


def readers(doc, topic, kafka, skip_wl):
    """'group (ns/name), ...' of the live consumer groups of a topic on one Kafka, other than the workload itself."""
    rows = [c for c in doc["consumers"] if c["kafka"] == kafka and c["topic"] == topic and c["live"]]
    ksql = sorted({c["group"].split("query_", 1)[-1] for c in rows if c["group"].startswith("_confluent-ksql")})
    parts = []
    for c in sorted((c for c in rows if not c["group"].startswith("_confluent-ksql")), key=lambda c: c["group"]):
        wls = [w for w in c["workloads"] if w != skip_wl]
        if not wls and c["workloads"]:
            parts.append(f"{c['group']} (this service)")
            continue
        names = sorted({w.split(":", 1)[-1].split("/")[0] + "/" + w.rsplit("/", 1)[-1] if ":" in w else w
                        for w in wls})
        parts.append(f"{c['group']} ({', '.join(names[:2])}{' ...' if len(names) > 2 else ''})")
    if ksql:
        parts.append(f"ksqlDB {', '.join(ksql[:2])}{' ...' if len(ksql) > 2 else ''}")
    if len(parts) > 6:
        parts = parts[:6] + [f"+{len(parts) - 6} more"]
    return ", ".join(parts) or "no consumer group"


def topic_lines(doc, topic, kafka, wl, prefix):
    msgs = doc["topics"].get(kafka, {}).get(topic)
    head = f"{prefix}{topic} (Kafka {kafka}, {msgs:,}/day)" if msgs is not None else None
    if head is None:
        elsewhere = [k for k, v in doc["topics"].items() if topic in v]
        return [f"{prefix}{topic}: not on Kafka {kafka}" + (f" (exists on {', '.join(elsewhere)})" if elsewhere else
                                                             " nor on any scanned Kafka")], False
    lines = [head]
    hops = [f"read on {kafka} by {readers(doc, topic, kafka, wl)}"]
    for m in [m for m in doc["mirrors"] if m["topic"] == topic and m["src"] == kafka]:
        hops.append(f"copied to {m['dst']}, read there by {readers(doc, topic, m['dst'], wl)}")
    lines.append("      " + "; ".join(hops))
    if any(m["topic"] == topic and m["dst"] == kafka for m in doc["mirrors"]):
        kind, line = copy_share(doc, topic, kafka)
        if kind in ("both", "short", "copies", "unknown"):   # "local"/"idle": the copies add nothing here
            lines.append("      also written by uReplicator: " + line.strip())
    return lines, True


def prop_of(key):
    """Kafka__OrderCreatedTopic -> OrderCreatedTopic (as find_producers.key_role reads it)."""
    parts = re.split(r"__|[.:]", key)
    return parts[-2] if parts[-1].lower() in fp.GENERIC_PROPS and len(parts) > 1 else parts[-1]


def produced_props(app_pid):
    """{property name, lower case: file} of what the repo's code passes to ProduceAsync / Produce (default branch).

    One repo-wide search instead of one per setting: .NET services that produce through Confluent.Kafka (directly
    or through a shared wrapper) call ProduceAsync(_config.SomeTopic, ...), so the first argument names the setting.
    """
    key = f"producedprops1:{app_pid}"
    v = fp.cache_get(key, 24 * 3600)
    if v is not None and (v or fp.cache_get(key, fp.EMPTY_TTL) is not None):
        return v
    lines = {}
    for h in fp.search(f"/projects/{app_pid}/search", "ProduceAsync", pages=3, code_only=True):
        if fp.ext(h["path"]) in fp.CODE_EXT and not re.search(r"(Tests?|Spec)(/|\.)", h["path"]):
            lines.setdefault(h["path"], {})[h["lineno"]] = h["line"]
    out = {}
    for path, by_no in lines.items():
        for no, line in by_no.items():
            m = FIRST_ARG.search(line)
            if not m or fp.COMMENT.match(line):
                continue
            arg = m.group(1) if m.group(1).strip() else by_no.get(no + 1, "")   # arguments on the next line
            for ident in re.findall(r"[A-Za-z_]\w*", arg.split(",")[0]):
                out.setdefault(ident.lower(), path)
    fp.cache_set(key, out)
    return out


def code_has(pid, path, ref, word):
    """Whether a code file at `ref` still uses `word` (True/False, None if unknown). Files are read once per run."""
    key = f"codehas1:{pid}:{path}:{ref}:{word.lower()}"
    v = fp.cache_get(key, cache_ttl(ref))
    if v is not None:
        return v["has"]
    if (pid, path, ref) not in _texts:
        if len(_texts) >= MAX_REF_CHECKS:
            return None
        try:
            _texts[(pid, path, ref)], _ = fp.gl(
                f"/projects/{pid}/repository/files/{urllib.parse.quote(path, safe='')}/raw", {"ref": ref}, raw=True)
        except urllib.error.HTTPError as e:
            if e.code not in (404, 400):
                raise
            _texts[(pid, path, ref)] = None
    text = _texts[(pid, path, ref)]
    has = None if text is None else bool(re.search(r"\b" + re.escape(word) + r"\b", text, re.I))
    fp.cache_set(key, {"has": has})
    return has


def role_of(st, app_pid, ref, consumed, produced, allow_lookup):
    """('producer'|'consumer'|'both'|None, evidence) of a setting for this service.

    First the repo-wide produce search, then, if allowed, find_producers' per-setting lookup (also shared libraries).
    The code is searched on the default branch; the produce file is checked again at `ref`, the deployed git ref.
    """
    if st["role"]:
        return st["role"], ""
    roles, ev, path, prop = set(), "", None, prop_of(st["key"])
    if prop.lower() in produced:
        roles.add("producer")
        path = produced[prop.lower()]
    elif app_pid and allow_lookup:
        kr = fp.key_role(app_pid, st["key"])
        if "producer" in kr["roles"] or "producer:derived" in kr["roles"]:
            roles.add("producer")
            e0 = next((e for e in kr["evidence"] if e["role"].startswith("producer")), None)
            path = e0["path"] if e0 and e0["project_id"] == app_pid else None
            ev = "" if path else f"produce call in {e0['path']}" if e0 else ""
            if "producer:derived" in kr["roles"] and "producer" not in kr["roles"]:
                ev += " (with a suffix: writes a topic derived from this one)"
        elif kr.get("library_producers"):
            roles.add("producer?")
            ev = f"through {', '.join(kr['library_producers'][:2])}"
        if "consumer" in kr["roles"]:
            roles.add("consumer")
    elif app_pid:
        return "unchecked", ""
    if path:
        ev = f"produce call in {path}" + ev
        if ref:
            has = code_has(app_pid, path, ref, prop)
            ev += " (also at the deployed ref)" if has else (" (NOT at the deployed ref: changed since)"
                                                              if has is False else "")
    if any(t in consumed for t in st["topics"]):
        roles.add("consumer")
    if "producer" in roles or "producer?" in roles:
        return ("both" if "consumer" in roles else "producer") + ("?" if "producer?" in roles else ""), ev
    return ("consumer", ev) if "consumer" in roles else (None, ev)


def describe(doc, wl, out):
    cluster, rest = wl.split(":", 1)
    ns, _, name = rest.split("/")
    kafka = fp.K8S_KAFKA.get(cluster)
    imgs = doc.get("images", {}).get(wl, [])
    known = {t for v in doc["topics"].values() for t in v}

    # App repo and the ref of the image that runs.
    app_path = app_pid = image = None
    for img in imgs:
        repo = fp.image_repo(img)
        for cand in fp.repo_candidates(repo) if repo else []:
            pid = fp.project_id(cand)
            if pid:
                app_path, app_pid, image = cand, pid, img
                break
        if app_pid:
            break
    sources, files, ref = [], [], None   # files: (pid, ref, path)
    if app_pid:
        note = ""
        for r in fp.refs_for(image):
            if tree(app_pid, fp.APP_DEPLOY_DIR, r) is not None or tree(app_pid, "", r, recursive=False) is not None:
                ref = r                      # the second check: the ref exists but the repo has no deploy dir
                break
        if not ref:
            ref, note = default_branch(app_pid), " (deployed ref not found: default branch)"
        picked = pick_files(tree(app_pid, fp.APP_DEPLOY_DIR, ref) or [], cluster)
        if picked:
            sources.append(f"{app_path} {os.path.dirname(picked[0])} at {ref}{note}")
            files += [(app_pid, ref, p) for p in picked]
    repo, gpid, gref, gfiles = gitops_files(cluster, ns, name)
    if gfiles:
        sources.append(f"{repo} {os.path.dirname(gfiles[0])}")
        files += [(gpid, gref, p) for p in gfiles]

    # Settings from every file, merged by (key, topics).
    found = {}
    fp.prefetch(lambda pid, fref, p: settings(pid, p, fref, known), files)
    try:
        for pid, fref, p in files:
            for st in settings(pid, p, fref, known):
                found.setdefault((st["key"], tuple(st["topics"])), st)
    except fp.Budget:
        fp.partial.append("not every config file was read")
    consumed = {c["topic"] for c in doc["consumers"] if c["kafka"] == kafka and wl in c["workloads"]}
    produced = {}
    if app_pid:
        try:
            produced = produced_props(app_pid)
        except fp.Budget:
            pass
    # Settings the repo-wide search did not settle: classified one by one, up to MAX_KEY_LOOKUPS.
    pending = [st["key"] for st in found.values() if not st["role"] and prop_of(st["key"]).lower() not in produced]
    lookup = set(pending[:MAX_KEY_LOOKUPS])
    if app_pid and lookup:
        fp.prefetch(fp.key_role, [(app_pid, k) for k in lookup])

    out.append(f"workload {short_wl(wl)} (Kafka {kafka}; image {imgs[0].rsplit('/', 1)[-1] if imgs else '?'})")
    out.append(f"  config read: {'; '.join(sources) or 'no prd config found in the app repo or the GitOps repo'}")

    # Reads, from the scan.
    groups = {}
    for c in doc["consumers"]:
        if c["kafka"] == kafka and wl in c["workloads"]:
            groups.setdefault(c["group"], []).append(c)
    if groups:
        out.append("  reads (consumer groups at the last scan):")
        for g, rows in sorted(groups.items()):
            parts = []
            for c in sorted(rows, key=lambda c: c["topic"]):
                msgs = doc["topics"].get(kafka, {}).get(c["topic"])
                src = sorted({m["src"] for m in doc["mirrors"] if m["topic"] == c["topic"] and m["dst"] == kafka})
                parts.append(c["topic"] + (f" {msgs:,}/day" if msgs is not None else "")
                             + (f" copied from {', '.join(src)}" if src else "")
                             + ("" if c["live"] else " (no live member)"))
            out.append(f"    group {g}: " + "; ".join(parts[:15]) + (" ..." if len(parts) > 15 else ""))
    else:
        out.append("  reads: no consumer group at the last scan")

    # Writes, from the config and the code.
    writes, unknown, elsewhere, unchecked = [], [], [], []
    budget_hit = False
    for st in sorted(found.values(), key=lambda s: s["key"]):
        try:
            role, ev = role_of(st, app_pid, ref, consumed, produced, st["key"] in lookup and not budget_hit)
        except fp.Budget:
            budget_hit, role, ev = True, "unchecked", ""
        if role == "unchecked":
            unchecked.append(f"{st['key']} = {', '.join(st['topics'])}")
            continue
        if role is None:
            unknown.append(f"{st['key']} = {', '.join(st['topics'])}")
            continue
        if not role.startswith(("producer", "both")):
            continue
        for t in st["topics"]:
            tag = (f"[{st['key']}{'; ' + ev if ev else ''}" + ("; it also reads it" if role.startswith("both") else "")
                   + ("; unsure" if "?" in role else "") + "]")
            writes.append((t, tag))
    full, compact = [], []
    for t, tag in writes:
        lines, on_kafka = topic_lines(doc, t, kafka, wl, "    ")
        if not on_kafka:
            elsewhere.append(lines[0].strip())
            continue
        full += [lines[0] + "  " + tag] + lines[1:]
        msgs = doc["topics"].get(kafka, {}).get(t)
        groups_here = len({c["group"] for c in doc["consumers"] if c["kafka"] == kafka and c["topic"] == t
                           and c["live"]})
        copies = sorted({m["dst"] for m in doc["mirrors"] if m["topic"] == t and m["src"] == kafka})
        compact.append(f"    {t} ({msgs:,}/day; read by {groups_here} group{'' if groups_here == 1 else 's'}"
                       + (f"; copied to {', '.join(copies)}" if copies else "") + f")  {tag}")
    if full:
        # Many topics: one line each, so the list fits; topology_lookup gives the readers of the ones that matter.
        many = len(compact) > 12
        out.append(f"  writes (config setting used by a produce call in its code{'; ' + str(len(compact)) + ' topics, readers counted only: topology_lookup with several names for them' if many else ''}):")
        out += compact if many else full
    else:
        out.append("  writes: no topic setting of its prd config is used by a produce call in its code"
                   + (" (it may take HTTP or other input only)" if not groups else ""))
    if elsewhere:
        out.append("  configured to write, but not on its Kafka: " + "; ".join(elsewhere[:5]))
    if unknown:
        out.append(f"  topic settings with no produce or consume use found in the code ({len(unknown)}): "
                   + "; ".join(unknown[:6]) + (" ..." if len(unknown) > 6 else ""))
    if unchecked:
        out.append(f"  topic settings not classified ({len(unchecked)}; lookup limit or GitLab call budget reached; "
                   f"find_topic_producers checks one topic): " + "; ".join(unchecked[:8])
                   + (" ..." if len(unchecked) > 8 else ""))


def main():
    if len(sys.argv) < 2 or not sys.argv[1].strip():
        sys.exit("usage: service_topics.py WORKLOAD [core|web|support|all]")
    q = sys.argv[1].strip()
    want = (sys.argv[2] if len(sys.argv) > 2 else "all").strip() or "all"
    if not os.environ.get("GITLAB_API_TOKEN"):
        sys.exit("GITLAB_API_TOKEN is not set")
    try:
        doc = load(PATH)
    except FileNotFoundError:
        print("No Kafka topology scan yet (CronJob holmes-topology-scan, 00:00 and 12:00 ICT): this tool needs it. "
              "Use find_topic_producers for one topic, and the service's prd configmap in GitLab for its topics.")
        return
    wls = sorted(w for w in doc.get("images", {})
                 if wl_matches(w, q) and want in ("all", fp.K8S_KAFKA.get(w.split(":", 1)[0])))
    out = [f"Kafka topics of {q}: topology scan {doc['generated_at']} ({age_hours(doc['generated_at']):.0f} h ago). "
           f"Reads come from the scan; writes from the prd config and the code at the deployed version."]
    if not wls:
        ql = q.lower().rsplit("/", 1)[-1]
        close = sorted({w.rsplit("/", 1)[-1] for w in doc.get("images", {}) if ql in w.rsplit("/", 1)[-1].lower()})
        out.append(f"no workload named {q}" + (f" on the cluster of Kafka {want}" if want != "all" else "")
                   + (f". Close names: {', '.join(close[:15])}" if close else ""))
        print("\n".join(out))
        return
    if len(wls) > 3:
        out.append(f"{len(wls)} workloads match; showing 3: ask with namespace/name for one")
    try:
        for wl in wls[:3]:
            describe(doc, wl, out)
    except fp.Budget:
        fp.partial.append(f"stopped after {fp.calls} GitLab calls or the time limit")
    except (urllib.error.URLError, OSError) as e:
        fp.partial.append(f"GitLab request failed ({type(e).__name__}: {str(e)[:120]})")
    if len(out) > MAX_LINES:
        out = out[:MAX_LINES] + [f"... {len(out) - MAX_LINES} more lines cut"]
    out.append(f"{fp.calls} GitLab calls. Producers of a topic it reads: find_topic_producers. "
               f"Next hop: service_kafka_topics on a reading service, or topology_lookup with several topics.")
    if fp.partial:
        out.append("PARTIAL: " + "; ".join(fp.partial))
    print("\n".join(out))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # Holmes shows the output to the model: a short reason, never a traceback
        print(f"service_kafka_topics failed: {type(e).__name__}: {str(e)[:300]}")
        sys.exit(1)
