#!/usr/bin/env python3
"""Holmes tool find_topic_producers: which services write a Kafka topic, found in GitLab and the topology scan.

Kafka does not record producers, so this looks for them where they are configured, in a fixed order:
1. Topology scan (topology_scan.py): the Kafka clusters that have the topic, and the uReplicator routes into each of
   them. A copied topic keeps its name, so the uReplicator is a producer on the destination and the services that
   produce it natively usually run against the source cluster (a destination can have native producers too).
2. GitLab group search for the exact topic name (default branches of app and GitOps repos). Dev, stg, test, doc and
   comment lines are skipped. Each occurrence is classified by the key or the call it belongs to:
   - code: produce or send call -> producer, subscribe or consume call -> consumer; a constant holding the name ->
     its usages are searched and classified the same way;
   - config key with "topic" in its name (Kafka__OrdersTopic, KAFKA_TOPIC_X): the property is looked up
     in the code of the repo that runs with it (then in shared libraries it uses), because the same key produces in
     one service and consumes in another. .NET binds config case-insensitively, so the lookup is too;
   - Logstash topic_id => (producer) / topics => (consumer), fluent-bit and filebeat Kafka outputs (producer),
     Kafka Connect source / sink. Other keys that merely hold the same string (index, id, group_id) are ignored.
3. Repos are mapped to running workloads through the scan's image inventory, and evidence in an app repo is checked
   again at the git ref of the image that runs (the search only covers default branches).

Only the matching line of a file is printed: config files in these repos hold credentials.

    python3 find_producers.py TOPIC [core|web|support|all]

Without a topology scan (first install), workloads cannot be checked: the GitOps repo or a prod deploy path of the
app repo (k8s/prod-core/ and the like) tells the cluster, and rows are marked UNVERIFIED. Results are cached per
scan, never without one.

The GitLab layout comes from the "gitlab" section of sources.json (next to this script, or TOPOLOGY_SOURCES):
group, registry (images are <registry>/<project path>[/<suffix>]:<tag>), gitops_repos (repo -> cluster; ArgoCD
applies their default branch, path apps/<namespace>/<app>/), infra_repos (repo -> label; no image of their own),
skip_repos (repo path prefixes never read: non-prod GitOps repos, this agent's own repo, template copies),
library_pattern (regex of shared-library repo paths), app_deploy_dir (the app repos' manifest dir) and
image_tag_refs (git tags to try for an X.Y.Z image tag, "{tag}" is replaced). The Kafka clusters and their
Kubernetes clusters come from its "kafka" section.

Standard library only (runs in the holmes container). Env: GITLAB_API_TOKEN (read_api), GITLAB_GROUP_ID (optional,
default the group path), TOPOLOGY_FILE, TOPOLOGY_SOURCES, PRODUCER_CACHE_DIR (default
/root/.holmes/producer-cache: results 24 h per scan, repo facts 7 days).
"""
import gzip
import hashlib
import json
import os
import re
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from topology_lookup import copy_share  # noqa: E402  (same directory, standard library only)

API = "https://gitlab.com/api/v4"
TOPOLOGY = os.environ.get("TOPOLOGY_FILE", "/etc/holmes/topology/topology.json.gz")
SOURCES = os.environ.get("TOPOLOGY_SOURCES", os.path.join(os.path.dirname(os.path.abspath(__file__)), "sources.json"))
CACHE_DIR = os.environ.get("PRODUCER_CACHE_DIR", "/root/.holmes/producer-cache")
MAX_CALLS = int(os.environ.get("PRODUCER_MAX_CALLS", "150"))
EMPTY_TTL = 3600                    # an empty search or lookup result is trusted for 1 h, a non-empty one longer
DEADLINE = time.monotonic() + int(os.environ.get("PRODUCER_MAX_SECONDS", "150"))


def _load_sources():
    try:
        with open(SOURCES) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


_SRC = _load_sources()
_GL = _SRC.get("gitlab", {})
GROUP = _GL.get("group", "example-org").strip("/")
# The API takes a group id or its URL-encoded path.
GROUP_ID = os.environ.get("GITLAB_GROUP_ID") or urllib.parse.quote(GROUP, safe="")
REGISTRY = _GL.get("registry", "registry.gitlab.com").rstrip("/")
# GitOps repos: their default branch is what ArgoCD applies, path apps/<namespace>/<app>/.
GITOPS = dict(_GL.get("gitops_repos", {}))
# Infrastructure repos: no image of their own; hosts or charts configured from them.
INFRA = dict(_GL.get("infra_repos", {}))
# Never read: non-prod GitOps repos, this agent's own repo (topic names in tests and docs), template copies.
SKIP_PROJECTS = tuple(p.rstrip("/") for p in _GL.get("skip_repos", []))
APP_DEPLOY_DIR = _GL.get("app_deploy_dir", "k8s").strip("/")
TAG_REFS = _GL.get("image_tag_refs", ["{tag}", "v{tag}"])
PROD_TOKENS = {"prd", "prod", "production"}       # a deploy path of the prod environment has one of these
SKIP_TOKENS = {"dev", "develop", "development", "stg", "staging", "stage", "test", "tests", "testing", "qa", "uat",
               "local", "localhost", "sandbox", "example", "examples", "sample", "samples", "mock", "mocks", "spec",
               "specs", "fixture", "fixtures", "doc", "docs", "readme", "md", "txt", "launchsettings", "perf",
               "benchmark", "benchmarks", "archived", "archive", "obsolete", "deprecated", "unused", "backup", "old"}
CODE_EXT = {"cs", "py", "ts", "tsx", "js", "mjs", "cjs", "go", "java", "kt", "scala", "rb", "php"}
# Kubernetes cluster -> its Kafka, and the path token that names each cluster (k8s/prod-core/ -> prod-core).
K8S_KAFKA = {v["k8s"]: k for k, v in _SRC.get("kafka", {}).items()}
CLUSTER_TOKENS = {k: v["k8s"] for k, v in _SRC.get("kafka", {}).items()}
LIBRARY = re.compile(_GL.get("library_pattern", r"common|shared|-lib$|/lib-"))
IMAGE_REPO = re.compile(re.escape(REGISTRY) + "/(" + re.escape(GROUP) + r"/[^:@]+)")
SHIPPERS = ("fluent-bit", "fluentbit", "filebeat", "logstash", "vector")

PRODUCE = re.compile(r"\bProduce(Async)?\s*\(|(?<!new )(?<!public )(?<!private )(?<!protected )(?<!internal )\b\w+Producer\s*\((?!\s*\))|\.produce\s*\(|"
                     r"\.send(_and_wait)?\s*\(|\bProducerRecord\b|"
                     r"\bpublish\w*\s*\(|\bPublish\w*Async\s*\(|send_messages|\bTopicProducer\b|"
                     # helpers named after Kafka: .PushToKafka(producer, topic, ...), SendToKafkaAsync(...)
                     r"\b\w*(?:Push|Send|Write|Publish|Produce)\w*Kafka\w*\s*\(|\bKafka\w*(?:Push|Send|Write|Publish)\w*\s*\(")
CONSUME = re.compile(r"\bSubscribe\s*\(|\.subscribe\s*\(|\bKafkaConsumer\s*\(|\bAIOKafkaConsumer\b|"
                     r"\bConsume(Async)?\s*\(|\.consume\s*\(|\bTopicConsumer\b")
CONST_CS = re.compile(r"\b(?:const|static\s+readonly|readonly)\s+string\s+(\w+)\s*=")
CONST_OTHER = re.compile(r"^\s*(?:export\s+)?(?:const\s+|let\s+|var\s+|final\s+)?([A-Za-z_]\w*)\s*(?::\s*\w+\s*)?=\s*['\"]")
# The key an occurrence belongs to: last "key: ", "key = ", "key => " (optionally quoted or escaped) before it.
KEY_BEFORE = re.compile(r"""([A-Za-z_][\w.\-]*)\\?["']?\s*(=>|:|=)\s*\\?["']?\s*\[?\s*(?:\\?["'][^"'\\]*\\?["']\s*,\s*)*\\?["']?$""")
SPACE_KEY = re.compile(r"^\s*([A-Za-z_][\w.\-]*)\s+$")   # fluent-bit classic config: "Topics  logs-kong"
COMMENT = re.compile(r"^\s*(//|#|/\*|\*|--|<!--|;)")
LOGSTASH_OTHER = {"id", "client_id", "index", "group_id", "codec", "type", "tags", "document_type", "path",
                  "pipeline.id", "pipeline", "name", "target", "add_tag", "remove_tag"}
# Keys that hold a name equal to a topic without being a topic setting (ES index, consumer group, URL...).
NON_TOPIC = re.compile(r"index|group|url|uri|host|path|bucket|table|database|^db|collection|file|^id$|client_?id|"
                       r"pipeline|^name$|codec|type|tags?$|prefix|suffix|secret|password|token|^app$|label|image")
GENERIC_PROPS = {"topic", "topics", "name", "value", "values", "kafka_topic", "topic_name"}

calls = 0
file_reads = 0
MAX_FILE_READS = 6
partial = []
LOCK = threading.Lock()


# ---------------------------------------------------------------- small cache (atomic writes, shared by parallel runs)

def _cache_path(key):
    return os.path.join(CACHE_DIR, hashlib.sha1(key.encode()).hexdigest() + ".json")


def cache_get(key, ttl):
    try:
        if time.time() - os.path.getmtime(_cache_path(key)) < ttl:
            with open(_cache_path(key)) as f:
                return json.load(f)
    except (OSError, ValueError):
        pass
    return None


def cache_set(key, value):
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=CACHE_DIR)
        with os.fdopen(fd, "w") as f:
            json.dump(value, f)
        os.replace(tmp, _cache_path(key))
    except OSError:
        pass


# ---------------------------------------------------------------- GitLab

class Budget(Exception):
    pass


def gl(path, params=None, raw=False):
    """GET from the GitLab API; returns (body, headers). Retries 429 and 5xx; counts calls against the budget."""
    global calls
    with LOCK:
        if calls >= MAX_CALLS or time.monotonic() > DEADLINE:
            raise Budget()
    url = API + path + ("?" + urllib.parse.urlencode(params) if params else "")
    req = urllib.request.Request(url, headers={"PRIVATE-TOKEN": os.environ["GITLAB_API_TOKEN"]})
    for attempt in range(4):
        with LOCK:
            calls += 1
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                data = resp.read()
                return (data.decode("utf-8", "replace") if raw else json.loads(data)), resp.headers
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < 3:
                time.sleep(min(int(e.headers.get("Retry-After") or 2 ** attempt), 20))
                continue
            raise
        except (urllib.error.URLError, OSError):  # includes socket timeouts and resets
            if attempt < 3:
                time.sleep(2 ** attempt)
                continue
            raise
    raise RuntimeError("unreachable")


CODE_ONLY = " ".join("-extension:" + e for e in ("yml", "yaml", "json", "md", "txt", "xml", "properties", "conf",
                                                   "env", "tf", "hcl", "sql", "csv", "html", "lock", "sum"))


def search(scope_path, term, pages=3, code_only=False):
    """Blob search hits [{project_id, path, lineno, line, context}], one entry per line of each result snippet.

    The term is searched as an exact phrase; code_only adds GitLab advanced-search filters that drop config files.
    """
    key = f"search3:{scope_path}:{term}:{pages}:{code_only}"
    hit = cache_get(key, 24 * 3600)
    # GitLab search sometimes answers an empty list under load: an empty answer is kept for 1 h only.
    if hit is not None and (hit or cache_get(key, EMPTY_TTL) is not None):
        return hit
    out, total_pages = [], 1
    for page in range(1, pages + 1):
        query = f'"{term}"' + (" " + CODE_ONLY if code_only else "")
        body, headers = gl(scope_path, {"scope": "blobs", "search": query, "per_page": 100, "page": page})
        total_pages = int(headers.get("X-Total-Pages") or 1)
        for h in body:
            data = h.get("data") or ""
            lines = data.splitlines()
            for i, line in enumerate(lines):
                out.append({"project_id": h["project_id"], "path": h["path"], "ref": h.get("ref"),
                            "lineno": (h.get("startline") or 1) + i,
                            "line": line.strip()[:400], "prev": " ".join(x.strip() for x in lines[max(0, i - 2):i])[:400],
                            "context": data[:1500]})
        if page >= total_pages:
            break
    if total_pages > pages:
        partial.append(f"search for {term} has {total_pages} pages of results, read {pages}")
    cache_set(key, out)
    return out


def project_path(pid):
    key = f"project:{pid}"
    p = cache_get(key, 7 * 86400)
    if p is None:
        p = gl(f"/projects/{pid}")[0]["path_with_namespace"]
        cache_set(key, p)
    return p


def project_id(path):
    key = f"projectid:{path}"
    pid = cache_get(key, 7 * 86400)
    if pid is None:
        try:
            pid = gl(f"/projects/{urllib.parse.quote(path, safe='')}")[0]["id"]
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
            pid = 0
        cache_set(key, pid)
    return pid or None


def file_has(pid, path, ref, pattern):
    """True/False whether the file at ref matches pattern, None if the ref or the file does not exist."""
    key = f"file:{pid}:{path}:{ref}:{pattern.pattern}"
    v = cache_get(key, 7 * 86400)
    if v is not None:
        return v["has"]
    try:
        text, _ = gl(f"/projects/{pid}/repository/files/{urllib.parse.quote(path, safe='')}/raw", {"ref": ref}, raw=True)
        has = bool(pattern.search(text))
    except urllib.error.HTTPError as e:
        if e.code not in (404, 400):
            raise
        has = None
    cache_set(key, {"has": has})
    return has


def prefetch(fn, args_list, workers=3):
    """Run fn over args in parallel only to fill the cache; the main pass then reads the cached answers."""
    def run(args):
        try:
            fn(*args)
        except (Budget, urllib.error.URLError, OSError, KeyError, StopIteration, ValueError):
            pass
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(run, list(dict.fromkeys(args_list))))


# ---------------------------------------------------------------- classification

def token_re(name):
    return re.compile(r"(?<![\w.\-/])" + re.escape(name) + r"(?![\w.\-])")


def ext(path):
    base = path.rsplit("/", 1)[-1]
    return base.rsplit(".", 1)[-1].lower() if "." in base else ""


def skip_repo(project):
    return any(project == p or project.startswith(p + "/") for p in SKIP_PROJECTS)


def skipped(project, path):
    if skip_repo(project) or (project in GITOPS and not path.startswith("apps/")):
        return True
    if path.rsplit("/", 1)[-1].startswith(".env"):     # .env.example is the only trace of some Python services
        return False
    tokens = {t.lower() for t in re.split(r"[/._\-]", path) if t}
    return bool(tokens & SKIP_TOKENS) or bool(re.search(r"(Tests?|Spec)(/|\.)", path))


def classify(line, path, context, tre, prev=""):
    """('producer'|'consumer'|'const:NAME'|'key:KEY'|'group'|'ksql'|'other'|'mention', why) of one line.

    prev holds the two lines before it, for calls whose arguments continue on the next line.
    """
    base = path.rsplit("/", 1)[-1]
    if COMMENT.match(line):
        return "other", "comment"
    if ext(path) in CODE_EXT:
        if PRODUCE.search(line):
            return "producer", "produce call"
        if CONSUME.search(line):
            return "consumer", "consume call"
        # Arguments of a call opened on a previous line: ProduceAsync(\n    _config.XTopic, message);
        if re.search(r"[(,]\s*$", prev):
            if PRODUCE.search(prev[-200:]):
                return "producer", "produce call (opened on the line before)"
            if CONSUME.search(prev[-200:]):
                return "consumer", "consume call (opened on the line before)"
        m = CONST_CS.search(line) or CONST_OTHER.search(line)
        if m and m.group(1).lower() not in GENERIC_PROPS:
            return "const:" + m.group(1), "constant"
        # The class name's suffix decides: OrderCreatedConsumer and StockEventsConsumer consume.
        stem = base.rsplit(".", 1)[0]
        if re.search(r"(Consumer|Subscriber|Listener)s?$", stem):
            return "consumer", f"in {base}"
        if re.search(r"(Producer|Publisher)s?$", stem) or re.search(r"Producer|Publish", base):
            return "producer", f"in {base}"
        if re.search(r"Consum|Subscri|Listener", base):
            return "consumer", f"in {base}"
        idents = [i for i in re.findall(r"\b([A-Za-z_]\w*[Tt][Oo][Pp][Ii][Cc]\w*)\b", line)
                  if i.lower() not in GENERIC_PROPS]
        if idents:
            return "ident:" + idents[0], f"setting {idents[0]}"
        return "mention", "mentioned in code"
    if ext(path) in ("sql", "ksql") or re.search(r"KAFKA_TOPIC\s*=", line, re.I):
        stmt = ksql_statement(context or line, tre)
        sink = re.search(r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:STREAM|TABLE)\s+[\"'`]?(\S+?)[\"'`]?\s", stmt, re.I)
        named = sink and tre.search(sink.group(1))
        from_ = re.search(r"\bFROM\s+[\"'`]?([\w\-]+)", stmt, re.I)
        if re.search(r"\bAS\s+SELECT\b", stmt, re.I) and (named or re.search(r"KAFKA_TOPIC\s*=\s*'[^']*'", stmt, re.I)):
            return "ksql-producer", "ksqlDB persistent query" + (f" from {from_.group(1)}" if from_ else "")
        return "ksql", "ksqlDB stream defined on the topic"
    if re.search(r"(^|/)(kafka-)?connect(ors?)?(/|-)|connector", path, re.I):
        before = line[:(tre.search(line) or re.search("$", line)).start()]
        km = re.findall(r"""["']?(topics\.regex|topics|topic\.prefix|kafka\.topic|topic)["']?\s*[:=]""", before, re.I)
        k = km[-1].lower() if km else ""
        if k in ("topics", "topics.regex"):
            return "consumer", "Kafka Connect sink topics"
        if k in ("topic", "kafka.topic", "topic.prefix", "topics") and re.search(r"source", path + context, re.I):
            return "producer", "Kafka Connect source"
    connector = re.search(r"connector\.class[\"'\s:=]+[\"']?([\w.]+)", context)
    if connector and ext(path) in ("json", "hcl", "tf", "properties", "yaml", "yml"):
        cls = connector.group(1)
        if "Sink" in cls:
            return "consumer", f"Kafka Connect sink {cls.rsplit('.', 1)[-1]}"
        if "Source" in cls:
            return "producer", f"Kafka Connect source {cls.rsplit('.', 1)[-1]}"
    shipper = next((s for s in SHIPPERS if s in path.lower() or s in context.lower()), None)
    for m in tre.finditer(line):
        prefix = line[max(0, m.start() - 160):m.start()]
        km = KEY_BEFORE.search(prefix)
        sm = SPACE_KEY.match(prefix) if not km else None
        key = (km or sm).group(1) if (km or sm) else None
        op = km.group(2) if km else ("space" if sm else None)
        if not key:
            continue
        k = key.lower()
        if op == "=>":                      # Logstash
            if k == "topic_id":
                return "producer", "Logstash kafka output (topic_id)"
            if k in ("topics", "topics_pattern"):
                return "consumer", "Logstash kafka input (topics)"
            if k == "group_id":
                return "group", "Logstash consumer group id"
            return "other", f"Logstash {key} (not a topic setting)"
        if re.search(r"group[._]?id$|consumergroup|^group$", k):
            return "group", f"consumer group id {key}"
        last = re.split(r"__|[.:]", k)[-1]
        if "topic" not in k and NON_TOPIC.search(last):
            return "other", f"{key} holds the same string (not a topic setting)"
        if shipper and (op == "space" or re.search(r"output|^topics?$", k)):
            return "producer", f"{shipper} Kafka output ({key})"
        if re.search(r"output|producer|publish", k):
            return "producer", f"config key {key}"
        return "key:" + key, f"config key {key}"
    return "other", "the name appears without a topic key (topic list, index name or similar)"


def derived(word, line):
    """True when the line uses the word only to build another topic name (dead-letter, retry, suffix)."""
    w = re.escape(word)
    return bool(re.search(w + r"""\s*\+\s*\$?["'`]""", line, re.I)
                or re.search(r"\{[^{}]*" + w + r"[^{}]*\}[\w\-]", line, re.I)
                or re.search(r"""["'`][\w\-]+["'`]\s*\+\s*[\w.]*""" + w, line, re.I))


def ksql_statement(text, tre):
    """The SQL statement (CREATE ... ;) that contains the topic name, from a search snippet."""
    m = tre.search(text)
    if not m:
        return text
    start = max(text.rfind("CREATE", 0, m.start()), text.rfind("create", 0, m.start()), 0)
    end = text.find(";", m.end())
    return text[start:end if end >= 0 else len(text)]


def specific(name):
    """A constant name worth a group-wide search: KAFKA_TOPIC_X, OrderCreatedTopic; not Pages or Orders."""
    return "topic" in name.lower() or bool(re.fullmatch(r"[A-Z0-9]+(_[A-Z0-9]+){2,}", name)) or len(name) >= 16


def file_role(pid, path, ref):
    """'producer' if a code file sends to Kafka and does not consume, 'consumer' for the reverse, else None.

    Used when the line naming the topic is not itself a call (enum member, template string). Read only, at most a
    few files per run; nothing of the file is printed.
    """
    global file_reads
    key = f"filerole3:{pid}:{path}:{ref}"
    v = cache_get(key, 7 * 86400)
    if v is not None:
        return v.get("role")
    with LOCK:
        if file_reads >= MAX_FILE_READS:
            return None
        file_reads += 1
    try:
        text, _ = gl(f"/projects/{pid}/repository/files/{urllib.parse.quote(path, safe='')}/raw", {"ref": ref}, raw=True)
    except urllib.error.HTTPError:
        text = ""
    code = "\n".join(line for line in text.splitlines() if not COMMENT.match(line))
    prod, cons = bool(PRODUCE.search(code)), bool(CONSUME.search(code))
    role = "producer" if prod and not cons else "consumer" if cons and not prod else None
    cache_set(key, {"role": role})
    return role


def usage_role(scope_path, word, skip_project=None):
    """Classify code usages of a word (config property, env var, constant) in a project or the whole group."""
    roles, evidence, classes = set(), [], {}
    wre = re.compile(r"\b" + re.escape(word) + r"\b", re.I)
    for h in search(scope_path, word, pages=2, code_only=True):
        if ext(h["path"]) not in CODE_EXT or not wre.search(h["line"]) or COMMENT.match(h["line"]):
            continue
        if skip_project and h["project_id"] == skip_project:
            continue
        tokens = {t.lower() for t in re.split(r"[/._\-]", h["path"]) if t}
        if tokens & SKIP_TOKENS or re.search(r"(Tests?|Spec)(/|\.)", h["path"]):
            continue
        role, why = classify(h["line"], h["path"], "", wre, h.get("prev", ""))
        if role not in ("producer", "consumer"):
            continue
        if derived(word, h["line"]):
            # Topic + "-dead", $"{Topic}-{n}": another topic built from this one. Only counts for shard topics.
            roles.add(role + ":derived")
            evidence.append({"role": role + ":derived", "project_id": h["project_id"], "path": h["path"],
                             "lineno": h["lineno"], "line": h["line"], "why": why + " with a suffix"})
            continue
        roles.add(role)
        evidence.append({"role": role, "project_id": h["project_id"], "path": h["path"], "lineno": h["lineno"],
                         "line": h["line"], "why": why})
        cls = h["path"].rsplit("/", 1)[-1].rsplit(".", 1)[0]
        if re.search(r"Produc|Publish|Consum|Subscri", cls):
            classes[cls] = (role, h["project_id"])
    return roles, evidence, classes


def library_classes(prop, app_pid):
    """Producer and consumer classes of shared libraries that read a config property (cached for the group)."""
    ck = f"libclasses5:{prop.lower()}"
    cached = cache_get(ck, 7 * 86400)
    if cached is None:
        _, evidence, classes = usage_role(f"/groups/{GROUP_ID}/search", prop)
        cached = [{"cls": c, "role": r, "project": project_path(pid), "pid": pid,
                   "path": next((e["path"] for e in evidence if e["path"].rsplit("/", 1)[-1].startswith(c)), "?")}
                  for c, (r, pid) in sorted(classes.items())]
        cache_set(ck, cached)
    # Classes of the app repo itself were already searched; keep the ones from other repos, libraries first.
    return [c for c in cached if c["pid"] != app_pid and LIBRARY.search(c["project"])]


def key_role(app_pid, key):
    """Role of a config key in the repo that runs with it: its property in the repo's code, else in shared libs.

    Returns {"prop", "roles", "via", "evidence", "library_producers"}: library_producers lists library classes that
    produce with this property when the repo does not reference one directly (it may still use them through
    dependency injection, which a text search cannot follow).
    """
    ck = f"keyrole13:{app_pid}:{key.lower()}"
    cached = cache_get(ck, 7 * 86400)
    if cached is not None and (cached["roles"] or cached["library_producers"] or cache_get(ck, EMPTY_TTL) is not None):
        return cached
    parts = re.split(r"__|[.:]", key)
    prop = parts[-1]
    if prop.lower() in GENERIC_PROPS and len(parts) > 1:
        prop = parts[-2]
    roles, evidence, _ = usage_role(f"/projects/{app_pid}/search", prop)
    via, lib_producers = "repo", []
    if not roles:
        via = "shared library"
        libs = library_classes(prop, app_pid)
        for c in libs[:3]:
            cre = re.compile(r"\bI?" + re.escape(c["cls"]) + r"\b")
            for term in ("I" + c["cls"], c["cls"]):
                hits = [h for h in search(f"/projects/{app_pid}/search", term, pages=1, code_only=True)
                        if ext(h["path"]) in CODE_EXT and cre.search(h["line"]) and not COMMENT.match(h["line"])]
                if hits:
                    roles.add(c["role"])
                    evidence.append({"role": c["role"], "project_id": c["pid"], "path": hits[0]["path"],
                                     "lineno": hits[0]["lineno"], "line": hits[0]["line"],
                                     "why": f"uses {c['cls']} from {c['project']}"})
                    break
        if not roles:
            lib_producers = [f"{c['cls']} ({c['project']})" for c in libs if c["role"] == "producer"][:3]
    firsts = {}
    for e in evidence:
        firsts.setdefault(e["role"], e)
    evidence = list(firsts.values()) + [e for e in evidence if e not in firsts.values()]
    result = {"prop": prop, "roles": sorted(roles), "via": via, "evidence": evidence[:6],
              "library_producers": lib_producers}
    cache_set(ck, result)
    return result


# ---------------------------------------------------------------- workloads

def load_topology():
    try:
        with (gzip.open if TOPOLOGY.endswith(".gz") else open)(TOPOLOGY, "rt") as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def image_repo(img):
    """GitLab path of an image of the group's registry (<group>/.../<name>, no tag), else None."""
    m = IMAGE_REPO.match(img)
    return m.group(1) if m else None


def repo_candidates(repo):
    """Project paths an image path can belong to, longest first: group/team/app/prod -> group/team/app/prod,
    group/team/app, group/team (an image may add a path under its project)."""
    parts = repo.split("/")
    return ["/".join(parts[:n]) for n in range(len(parts), 1, -1)]


def project_workloads(doc):
    """{gitlab project path or prefix: [(workload, image)]} from the scan's image inventory."""
    out = {}
    for wl, images in (doc or {}).get("images", {}).items():
        for img in images:
            repo = image_repo(img)
            for p in repo_candidates(repo) if repo else []:
                out.setdefault(p, []).append((wl, img))
    return out


def workloads_for(doc, by_project, proj, path):
    """(workloads, label) for a hit: GitOps path, infra repo heuristics, or the repo's images.

    Without a scan (doc None) the workloads are the deployments named by the GitOps path or by a prod deploy path of
    the app repo (k8s/prod-<cluster>/), as cluster:namespace/name; they are not checked against what runs.
    """
    images = (doc or {}).get("images", {})
    if proj in GITOPS:
        cluster = GITOPS[proj]
        m = re.match(r"apps/([^/]+)/([^/]+)/", path)
        if not m:
            return [], cluster
        ns, app = m.groups()
        if cluster not in K8S_KAFKA:
            return [f"{cluster}:{ns}/{app}"], f"{cluster} (cluster not scanned)"
        if doc is None:
            return [f"{cluster}:{ns}/{app}"], "GitOps"
        in_ns = [w for w in images if w.startswith(f"{cluster}:{ns}/") and "/Pod/" not in w]
        wls = sorted(w for w in in_ns if w.rsplit("/", 1)[-1] == app) or \
            sorted(w for w in in_ns if w.rsplit("/", 1)[-1].startswith(app + "-"))
        return wls, "GitOps"
    if proj in INFRA:
        tokens = {t.lower() for t in re.split(r"[/._\-]", path) if t}
        clusters = {CLUSTER_TOKENS[t] for t in tokens if t in CLUSTER_TOKENS}
        tool = next((s for s in SHIPPERS if s in path.lower()), None)
        wls = sorted(w for w in images if tool and tool in w.rsplit("/", 1)[-1]
                     and (not clusters or w.split(":", 1)[0] in clusters)) if tool else []
        return wls, INFRA[proj]
    if doc is None:
        tokens = {t.lower() for t in re.split(r"[/._\-]", path) if t}
        clusters = sorted({CLUSTER_TOKENS[t] for t in tokens if t in CLUSTER_TOKENS}) if tokens & PROD_TOKENS else []
        group, name = (proj.split("/")[-2], proj.split("/")[-1]) if proj.count("/") >= 2 else ("?", proj)
        return [f"{c}:{group}/{name}" for c in clusters], "app repo deploy path"
    return sorted({w for w, _ in by_project.get(proj, [])}), "image"


def app_pid_for(by_project, wls, proj=None, path=None, guess=False):
    """GitLab project id of the app repo behind running workloads (longest image path that is a project).

    guess=True (no scan, so no images): for a GitOps app apps/<ns>/<app>/, try the repo <group>/<ns>/<app>, for
    groups whose subgroups are named like the namespaces.
    """
    paths = sorted({p for w in wls for p, imgs in by_project.items() if any(x[0] == w for x in imgs)},
                   key=len, reverse=True)
    for p in paths:
        pid = project_id(p)
        if pid:
            return pid
    m = re.match(r"apps/([^/]+)/([^/]+)/", path or "") if guess and proj in GITOPS else None
    if m:
        ns, app = m.groups()
        for cand in dict.fromkeys((f"{GROUP}/{ns}/{app}", f"{GROUP}/{ns}/{app.rsplit('-', 1)[0]}")):
            pid = project_id(cand)
            if pid:
                return pid
    return None


def refs_for(image):
    """Git refs to try for an image tag: a commit SHA or another tag as it is; for X.Y.Z, the git tags of
    image_tag_refs in sources.json, in order (default X.Y.Z, then vX.Y.Z)."""
    name, _, tag = image.rpartition(":")
    if not tag or "/" in tag or tag == "latest":
        return []
    if re.fullmatch(r"[0-9a-f]{7,40}", tag):
        return [tag]
    if re.fullmatch(r"\d+\.\d+\.\d+", tag):
        return list(dict.fromkeys(t.replace("{tag}", tag) for t in TAG_REFS)) or [tag]
    return [tag]


# ---------------------------------------------------------------- main

def topology_section(doc, topic, want, out):
    """Print where the topic lives and what uReplicator copies; return the clusters to expect native producers on."""
    have = {k: v[topic] for k, v in doc["topics"].items() if topic in v}
    if want != "all" and want in have:
        have = {want: have[want]}
    if not have:
        out.append(f"not on any scanned Kafka (scan {doc['generated_at']}); GitLab results only")
        return set()
    out.append("exists on Kafka " + ", ".join(f"{k} ({n:,} messages in the last day)" for k, n in have.items()))
    routes = [m for m in doc["mirrors"] if m["topic"] == topic]
    native, sources = set(), set()
    for k in have:
        incoming = [m for m in routes if m["dst"] == k]
        if not incoming:
            native.add(k)
            continue
        for m in incoming:
            out.append(f"- on {k}: uReplicator {m['urep']} (runs on {m['k8s']}) writes copies from Kafka {m['src']}")
        # Messages per day on both sides tell whether producers also write the destination directly.
        kind, line = copy_share(doc, topic, k)
        out.append(f"- on {k}: {line.strip()}")
        if kind in ("local", "both"):
            native.add(k)
        if kind != "local":
            sources |= {m["src"] for m in incoming}
    for m in [m for m in routes if m["src"] in have and m["dst"] not in have]:
        out.append(f"- copied from {m['src']} to Kafka {m['dst']} by uReplicator {m['urep']}")
    native |= {s for s in sources if not any(m["dst"] == s for m in routes)}
    if routes:
        out.append(f"the topic has the same name on every cluster: its producers write to Kafka "
                   f"{', '.join(sorted(native)) or '?'}")
    ksql = sorted({c["group"] for c in doc["consumers"] if c["group"].startswith("_confluent-ksql")
                   and re.search(r"_C[ST]AS_" + re.escape(topic) + r"_\d+$", c["group"], re.I)})
    for g in ksql:
        out.append(f"- ksqlDB query {g.split('query_', 1)[-1]} writes a stream with this name")
    return native


def main():
    if len(sys.argv) < 2 or not sys.argv[1].strip():
        sys.exit("usage: find_producers.py TOPIC [core|web|support|all]")
    topic = sys.argv[1].strip()
    want = (sys.argv[2] if len(sys.argv) > 2 else "all").strip() or "all"
    if not os.environ.get("GITLAB_API_TOKEN"):
        sys.exit("GITLAB_API_TOKEN is not set")
    doc = load_topology()
    # The result depends on the scan (workloads, copies, messages per day): one cache entry per scan, none without.
    rk = f"result13:{topic}:{want}:{doc['generated_at']}" if doc else None
    cached = cache_get(rk, 24 * 3600) if rk else None
    if cached and not os.environ.get("PRODUCER_NO_RESULT_CACHE"):
        print(cached + "\n(cached result of this scan, less than 24 h old)")
        return
    out = [f"Producers of Kafka topic {topic}"]
    native = topology_section(doc, topic, want, out) if doc else set()
    if not doc:
        out.append(f"(no topology scan yet: running workloads, deployed versions and uReplicator copies were not "
                   f"checked; clusters come from the GitOps repos and the app repos' prod deploy paths)")
    by_project = project_workloads(doc)

    def collect(name, shard=False):
        """Producer findings for one exact name; shard=True also accepts produce calls that add a suffix."""
        tre = token_re(name)
        findings, ksql_defs, unknown = {}, [], []
        ignored = {"dev/stg/test/docs": 0, "consumers": 0, "group ids": 0, "other uses of the string": 0}
        try:
            hits = [h for h in search(f"/groups/{GROUP_ID}/search", name) if tre.search(h["line"])]
            prefetch(project_path, [(h["project_id"],) for h in hits])
            tasks_key, tasks_usage = [], []
            for h in hits:
                proj = project_path(h["project_id"])
                if skipped(proj, h["path"]):
                    continue
                role, _ = classify(h["line"], h["path"], h["context"], tre, h.get("prev", ""))
                if role.startswith("key:"):
                    wls, _ = workloads_for(doc, by_project, proj, h["path"])
                    pid = app_pid_for(by_project, wls, proj, h["path"], guess=doc is None) if proj in GITOPS \
                        else h["project_id"]
                    if pid:
                        tasks_key.append((pid, role.split(":", 1)[1]))
                elif role.startswith("ident:"):
                    tasks_usage.append((f"/projects/{h['project_id']}/search", role.split(":", 1)[1]))
                elif role.startswith("const:") and specific(role.split(":", 1)[1]):
                    tasks_usage.append((f"/groups/{GROUP_ID}/search", role.split(":", 1)[1]))
            prefetch(usage_role, tasks_usage)
            # Shared-library lookups are common to many keys: warm them once before the per-repo lookups.
            props = {re.split(r"__|[.:]", k)[-1] for _, k in tasks_key}
            prefetch(lambda p: library_classes(p, None), [(p,) for p in props])
            prefetch(key_role, tasks_key)
            for h in hits:
                proj = project_path(h["project_id"])
                if skipped(proj, h["path"]):
                    ignored["dev/stg/test/docs"] += 1
                    continue
                role, why = classify(h["line"], h["path"], h["context"], tre, h.get("prev", ""))
                wls, origin = workloads_for(doc, by_project, proj, h["path"])
                ev = {"project": proj, "pid": h["project_id"], "path": h["path"], "lineno": h["lineno"],
                      "line": h["line"], "why": why, "workloads": wls, "origin": origin}
                if role.startswith("const:") and not specific(role.split(":", 1)[1]):
                    role = "file"
                if role.startswith("const:"):
                    name = role.split(":", 1)[1]
                    _, evidence, _ = usage_role(f"/groups/{GROUP_ID}/search", name)
                    if not evidence:
                        role = "file"
                    producers = [e for e in evidence if e["role"] == "producer"]
                    for e in producers:
                        p2 = project_path(e["project_id"])
                        if skipped(p2, e["path"]):
                            continue
                        w2, o2 = workloads_for(doc, by_project, p2, e["path"])
                        findings.setdefault(tuple(w2) if w2 else (p2, e["path"]), dict(
                            e, project=p2, pid=e["project_id"], workloads=w2, origin=o2,
                            why=f"produce call with constant {name} (defined in {proj} {h['path']})"))
                    if evidence and not producers:
                        ignored["consumers"] += 1
                    if evidence:
                        continue
                if role.startswith("ident:"):
                    name = role.split(":", 1)[1]
                    roles, evidence, _ = usage_role(f"/projects/{h['project_id']}/search", name)
                    want_role = "producer:derived" if shard else "producer"
                    if want_role in roles:
                        e0 = next(e for e in evidence if e["role"] == want_role)
                        ev["why"] = f"setting {name}, produced to in {e0['path']}:{e0['lineno']}"
                        role = "producer"
                    elif "consumer" in roles:
                        role = "consumer"
                    else:
                        role = "file"
                if role == "mention" and ext(h["path"]) in CODE_EXT:
                    role = "file"
                if role == "file":
                    fr = file_role(h["project_id"], h["path"], h.get("ref") or "HEAD")
                    if fr == "producer":
                        role, ev["why"] = "producer", "the code file that names the topic also sends to Kafka"
                    elif fr == "consumer":
                        role = "consumer"
                    else:
                        unknown.append(f"{proj} {h['path']}:{h['lineno']}: {h['line'][:100]}")
                        continue
                if role.startswith("key:"):
                    key = role.split(":", 1)[1]
                    app_pid = app_pid_for(by_project, wls, proj, h["path"], guess=doc is None) if proj in GITOPS \
                        else h["project_id"]
                    if not app_pid:
                        why_none = "no app repo found for the workload" if wls or doc is None else \
                            f"the app is not running on {GITOPS.get(proj, '?')} at the last scan"
                        unknown.append(f"{proj} {h['path']}:{h['lineno']}: {key} ({why_none})")
                        continue
                    kr = key_role(app_pid, key)
                    want_role = "producer:derived" if shard else "producer"
                    if want_role in kr["roles"]:
                        role = "producer"
                        e0 = next((e for e in kr["evidence"] if e["role"] == want_role), {"path": "?", "why": ""})
                        ev["why"] = f"config key {key}; {kr['prop']} is produced to in {e0['path']}" + (
                            f" ({e0['why']})" if kr["via"] != "repo" else "") + (
                            "; the service also consumes it" if "consumer" in kr["roles"] else "")
                    elif "consumer" in kr["roles"]:
                        role = "consumer"
                    elif kr.get("library_producers"):
                        role = "producer"
                        ev["possible"] = True
                        ev["why"] = (f"config key {key}; the repo's code does not use {kr['prop']} directly, but "
                                     f"{', '.join(kr['library_producers'])} produce with it, probably wired in through "
                                     f"dependency injection")
                    else:
                        unknown.append(f"{proj} {h['path']}:{h['lineno']}: config key {key}; no produce or consume use "
                                       f"of {kr['prop']} found in the code")
                        continue
                if role == "producer":
                    key = tuple(wls) if wls else (proj, h["path"])
                    if key not in findings or (findings[key]["project"] in GITOPS and proj not in GITOPS):
                        if key in findings:
                            ev["also"] = findings[key]["project"]
                        findings[key] = ev
                    elif findings[key]["project"] != proj:
                        findings[key]["also"] = proj
                elif role == "consumer":
                    ignored["consumers"] += 1
                elif role == "group":
                    ignored["group ids"] += 1
                elif role == "ksql-producer":
                    imgs = (doc or {}).get("images", {})
                    kw = sorted(w for w in imgs if re.search(r"ksql(db)?-server", w.rsplit("/", 1)[-1])) or \
                        sorted(w for w in imgs if "ksql" in w.rsplit("/", 1)[-1])
                    running = sorted({c["group"].split("query_", 1)[-1] for c in (doc or {}).get("consumers", [])
                                      if re.search(r"_C[ST]AS_" + re.escape(name) + r"_\d+$", c["group"], re.I)})
                    findings.setdefault(("ksql", h["path"]), dict(ev, workloads=kw, origin="ksqlDB", ksql=running))
                elif role == "ksql":
                    ksql_defs.append(f"{proj} {h['path']}:{h['lineno']}")
                elif role == "other":
                    ignored["other uses of the string"] += 1
                else:
                    unknown.append(f"{proj} {h['path']}:{h['lineno']}: {h['line'][:120]}")
        except Budget:
            partial.append(f"stopped after {calls} GitLab calls or the time limit; results are incomplete")
        except (urllib.error.URLError, OSError) as e:
            partial.append(f"GitLab request failed ({type(e).__name__}: {str(e)[:120]}); results are incomplete")
        return findings, ksql_defs, unknown, ignored

    findings, ksql_defs, unknown, ignored = collect(topic)
    tre = token_re(topic)              # what the deployed-ref check looks for
    # Names built at run time from a base name: shards (events-0 .. events-9), replies, dead letters, retries.
    shard = re.match(r"^(.+?)[-_](\d+|reply|replies|dead|dead-queue|dlq|retry|error)$", topic)
    if not findings and shard and time.monotonic() < DEADLINE:
        f2, k2, u2, _ = collect(shard.group(1), shard=True)
        for ev in f2.values():
            ev["why"] += (f" (found by the base name {shard.group(1)}: the service adds the suffix "
                          f"-{shard.group(2)} at run time)")
        findings, ksql_defs, unknown = f2, ksql_defs + k2, unknown + u2
        tre = token_re(shard.group(1))
    if not findings and re.search(r"-avro(-\d+)?$", topic):
        out.append(f"hint: *-avro topics are usually written by a ksqlDB query or a connector from the JSON topic "
                   f"{re.sub(r'-avro(-[0-9]+)?$', '', topic)}; topology_lookup lists the ksqlDB query groups")

    app_rows = [e for e in findings.values() if e["project"] not in GITOPS]
    for k, e in list(findings.items()):
        if e["project"] in GITOPS and e["workloads"]:
            owner = next((a for a in app_rows if set(e["workloads"]) <= set(a["workloads"])), None)
            if owner:
                owner["also"] = e["project"]
                del findings[k]
    # Without a scan nothing is known to run, so no repo can be called idle.
    idle = [] if doc is None else sorted({
        e["project"] for e in findings.values() if not e["workloads"] and e["project"] not in INFRA
        and e.get("origin") not in ("ksqlDB",) and not LIBRARY.search(e["project"])
        and "not scanned" not in e.get("origin", "")})
    findings = {k: e for k, e in findings.items() if e["project"] not in idle or e["workloads"]}
    rows = []
    scanned = ", ".join(sorted(K8S_KAFKA)) or "the scanned clusters"
    for ev in sorted(findings.values(), key=lambda e: (e["project"], e["path"])):
        proj, wls, origin = ev["project"], ev["workloads"], ev["origin"]
        if origin == "ksqlDB":
            status, detail = ("CONFIRMED", f"query running (consumer group {ev['ksql'][0]})") if ev.get("ksql") else (
                "KSQL", "query defined in GitLab; the scan saw no consumer group for it")
        elif proj in INFRA:
            status, detail = "INFRA", origin + (": matching workloads found by name" if wls else "")
        elif doc is None:
            status = "UNVERIFIED"
            detail = ("deployment taken from " + ("the GitOps repo" if proj in GITOPS else
                                                  "the app repo's prod deploy path")
                      if wls else "deployment unknown") + "; no topology scan yet, so not checked against what runs"
            if ev.get("possible"):
                detail = "produce code is in a shared library; " + detail
        elif "not scanned" in origin:
            status, detail = "OTHER CLUSTER", origin
        elif not wls:
            library = LIBRARY.search(proj)
            status = "LIBRARY" if library else "NOT FOUND"
            detail = ("shared code: services built with it may produce" if library else
                      f"no workload on {scanned} runs this repo")
        elif ev.get("possible"):
            status, detail = "POSSIBLE", ("config applied by ArgoCD" if proj in GITOPS else "default branch")
        elif proj in GITOPS:
            status, detail = "CONFIRMED", "config applied by ArgoCD; code role read on the app repo default branch"
        else:
            status, detail = "LIKELY", "default branch only"
            imgs = [img for w, img in by_project.get(proj, []) if w in wls]
            try:
                for ref in refs_for(imgs[0]) if imgs else []:
                    has = file_has(ev["pid"], ev["path"], ref, tre)
                    if has is None:
                        continue
                    status, detail = ("CONFIRMED", f"present at deployed ref {ref}") if has else (
                        "CHANGED", f"not in this file at deployed ref {ref}")
                    break
            except (Budget, urllib.error.URLError, OSError):
                pass
        place = (", ".join(w.replace(":", " ", 1) for w in wls[:4]) + (" ..." if len(wls) > 4 else "")) or "-"
        local = {K8S_KAFKA.get(w.split(":", 1)[0]) for w in wls} - {None}
        note = ""
        if native and local and not local & native:
            note = (f" [runs next to Kafka {', '.join(sorted(local))}; native producers are expected on "
                    f"{', '.join(sorted(native))}: check which Kafka it writes to]")
        rows.append(f"  {status:<13} {place}\n"
                    f"                {proj} {ev['path']}:{ev['lineno']}: {ev['line'][:140]}\n"
                    f"                {ev['why']}; {detail}{note}"
                    + (f"; same setting in {ev['also']}" if ev.get("also") else ""))
    possible = {}
    for r in [r for r in rows if r.lstrip().startswith("POSSIBLE")]:
        head, src, why = r.split("\n")
        reason = re.sub(r"; (config applied by ArgoCD|default branch).*$", "", why.strip())
        possible.setdefault(reason, []).append(head.strip()[len("POSSIBLE"):].strip())
    rows = [r for r in rows if not r.lstrip().startswith("POSSIBLE")]
    for reason, places in possible.items():
        flat = sorted({p for x in places for p in x.split(", ")})
        rows.append(f"  POSSIBLE      {', '.join(flat[:12])}{' ...' if len(flat) > 12 else ''}\n"
                    f"                {reason}")
    out.append("producers found in GitLab (CONFIRMED: in the config or code that runs; LIKELY: default branch only; "
               "POSSIBLE: has the topic config, produce code is in a shared library; KSQL: ksqlDB query not seen "
               "running; INFRA: host or chart config; LIBRARY: shared code"
               + ("; UNVERIFIED: found without a topology scan" if doc is None else "") + "):")
    out += rows or ["  none found"]
    if idle:
        out.append(f"also configured to produce it, but no workload on {scanned} runs them: {', '.join(idle[:8])}")
    if ksql_defs:
        out.append(f"ksqlDB stream definitions on the topic (source or sink, not resolved): {'; '.join(ksql_defs[:3])}")
    if unknown:
        out.append(f"could not tell producer from consumer ({len(unknown)}):")
        out += ["  " + u for u in unknown[:8]] + ([f"  ... {len(unknown) - 8} more"] if len(unknown) > 8 else [])
    skipped_txt = ", ".join(f"{k} {v}" for k, v in ignored.items() if v)
    out.append((f"ignored: {skipped_txt}; " if skipped_txt else "") + f"{calls} GitLab calls. "
               "Consumers: use topology_lookup.")
    if partial:
        out.append("PARTIAL: " + "; ".join(partial))
    text = "\n".join(out)
    if rk and not partial and rows:     # "none found" may come from a flaky search: recompute it next time
        cache_set(rk, text)
    print(text)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # Holmes shows the output to the model: a short reason, never a traceback
        print(f"find_topic_producers failed: {type(e).__name__}: {str(e)[:300]}")
        sys.exit(1)
