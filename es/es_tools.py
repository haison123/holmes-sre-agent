"""prd Elasticsearch 7.10 tools of the Holmes toolset platform-es-frozen (core and support).

    es_tools.py count  ES INDEX START END GROUP_BY INTERVAL QUERY
    es_tools.py search ES INDEX START END SIZE QUERY FIELDS ORDER
    es_tools.py stats  ES INDEX START END FIELD GROUP_BY QUERY
    es_tools.py fields ES INDEX CONTAINS
    es_tools.py errors ES INDEX START END STATUS HOST SERVICE QUERY

Each prints a few lines of text, never raw hits, with times in ICT (START and END stay UTC). Searches cover
hot and frozen indices (ignore_throttled=false). The time range is a range filter, so ES skips every shard outside it
(pre_filter_shard_size=1): a recent window reads only the hot index. Holmes passes an unused
optional argument as none, null or an empty string.
"""

import datetime as dt
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

BASES = {"core": "http://elasticsearch.int.example.com:9200", "support": "http://es.int.example.org"}
# Engineers read times in ICT (Slack shows GMT+7): the output converts every time so the model never has to.
ICT = dt.timezone(dt.timedelta(hours=7))
ISO = re.compile(r"(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})(\.\d+)?")
WHEN = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)(Z|[+-]\d{2}:\d{2})?|now(?:-(\d+)([mhd]))?")
UNITS = {"m": 60, "h": 3600, "d": 86400}
# index.query.default_field is * on the log indices, so a bare word in query_string expands to every
# field (thousands on a Kong index) and ES refuses it (limit 1024). Bare words search these.
TEXT_FIELDS = {
    "kong": ["request.uri", "request.headers.host", "request.headers.user-agent", "route.name", "service.name",
             "client_ip", "upstream_uri"],
    # kong-web-log: prod-web Kong requests flattened by the data pipeline (no OPTIONS, parsed user agent).
    "kong_web": ["request_url", "request_url_path", "domain", "service", "ua", "ua_app", "country"],
    "k8s": ["message", "log", "MESSAGE"],
}
# _source of the default search line; a raw Kong document is about 1,700 tokens.
LINE_FIELDS = {
    "kong": ["@timestamp", "request.method", "request.headers.host", "request.uri", "response.status",
             "latencies.request", "latencies.proxy", "route.name", "service.name", "request.headers.user-agent"],
    "kong_web": ["@timestamp", "request_method", "domain", "request_url_path", "response_status", "latency_request",
               "latency_proxy", "service", "ua_app", "country"],
    "k8s": ["@timestamp", "kubernetes.namespace_name", "kubernetes.pod_name", "kubernetes.host", "message", "log",
            "MESSAGE"],
}
# /.../ is a regular expression in Lucene: request.uri:/api/orders silently means the regex /api/ AND the
# word orders (138 wrong hits in a test). Refuse a slash pattern followed by more text; quoted values and
# real regexes pass.
REGEX_PATH = re.compile(r'(?:^|[\s(:])/(?:[^/\s\\]|\\.)*/[^\s)]')
QUOTED = re.compile(r'"(?:[^"\\]|\\.)*"')
NICE = ["1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "3h", "6h", "12h", "1d", "2d", "7d"]
MAX_BUCKETS = 60
NUMERIC = {"long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float"}
HINTS = (
    ("matches too many fields", "A bare word searched every field. Name the field, e.g. "
                                "request.headers.user-agent:*bot*; es_fields lists them."),
    ("Text fields are not optimised", "group_by and field need a keyword or numeric field: add .keyword."),
    ("Fielddata is disabled", "group_by and field need a keyword or numeric field: add .keyword."),
    ("Failed to parse query", 'Lucene syntax: quote values with / : ( ) or spaces, e.g. request.uri.keyword:"/api/orders".'),
    ("no such index", "index: logs-k8s-* or logs-kong on either es, kong-web-log on core, logs-kong-support on "
                      "support."),
)


# Who sent a request, in a few words: the bot or tool token if there is one, else platform and browser. Without it, a
# sample of rows once read as real users for a burst that was almost entirely one crawler.
BOT_UA = re.compile(r"(?i)[\w.+-]*(?:bot|crawl|spider|externalhit|uptimerobot|curl|wget|python|go-http|okhttp|java|axios)[\w./+-]*")
BROWSERS = ("Edg/", "OPR/", "CriOS/", "Chrome/", "FxiOS/", "Firefox/", "Instagram", "FBAN/", "FBAV/", "Line/", "Safari/")


def short_ua(ua):
    ua = " ".join(str(ua or "-").split())
    bot = BOT_UA.search(ua)
    if bot:
        return bot.group(0)[:40]
    platform = re.search(r"\(([^;)]+)", ua)
    platform = "Android" if "Android" in ua else platform.group(1) if platform else ""
    browser = next((ua[i:].split(" ")[0].split(";")[0] for i in (ua.find(t) for t in BROWSERS) if i >= 0),
                   "" if ua.startswith("Mozilla/") else ua.split(" ")[0])   # an app's own client, e.g. Dalvik/2.1.0
    return (" ".join(x for x in (platform, browser) if x) or ua)[:40]


def opt(value, default=""):
    value = value.strip()
    return default if value.lower() in ("", "none", "null") else value


def family(index):
    return "kong_web" if "kong-web" in index else "kong" if "kong" in index else "k8s" if "k8s" in index else None


def check(es, index, start, end):
    if es not in BASES:
        sys.exit("es must be core or support")
    if not re.fullmatch(r"[A-Za-z0-9_.*,-]+", index):
        sys.exit("index must be an index name or pattern, e.g. logs-kong or logs-k8s-*")
    t0, t1 = parse_when(start), parse_when(end)
    if t1 <= t0:
        sys.exit("end must be after start")
    return t0, t1


def parse_when(text):
    m = WHEN.fullmatch(text)
    if not m:
        sys.exit("start and end must look like 2026-01-15T03:30:00Z, 2026-01-15T10:30:00+07:00 or now-2h")
    if m.group(1):
        stamp = m.group(1) + (":00" if len(m.group(1)) == 16 else "")
        zone = m.group(2) if m.group(2) and m.group(2) != "Z" else "+00:00"
        return dt.datetime.fromisoformat(stamp + zone).astimezone(dt.timezone.utc)
    now = dt.datetime.now(dt.timezone.utc)
    return now - dt.timedelta(seconds=int(m.group(3)) * UNITS[m.group(4)]) if m.group(3) else now


def seconds(interval):
    return int(interval[:-1]) * UNITS[interval[-1]]


def query_of(index, start, end, query):
    filters = [{"range": {"@timestamp": {"gte": start, "lt": end}}}]
    if query not in ("", "*"):
        if REGEX_PATH.search(QUOTED.sub('""', query)):
            sys.exit('A / starts a regular expression in Lucene: request.uri:/api/orders means the regex /api/ and '
                     'the word orders. Quote a path: request.uri.keyword:"/api/orders" (exact) or '
                     'request.uri.keyword:\\/api\\/orders* (prefix).')
        qs = {"query": query, "default_operator": "AND"}
        if family(index):
            qs["fields"] = TEXT_FIELDS[family(index)]
        filters.append({"query_string": qs})
    return {"bool": {"filter": filters}}


def explain(code, raw):
    """The reason in one line and, for the usual mistakes, how to fix the call."""
    try:
        err = json.loads(raw).get("error") or {}
        reason = ((err.get("root_cause") or [{}])[0].get("reason") or err.get("reason") or raw) if isinstance(err, dict) else str(err)
    except ValueError:
        reason = raw
    hint = next((h for key, h in HINTS if key in raw), "")
    return "Elasticsearch error %s: %s%s" % (code, reason[:300], "\n" + hint if hint else "")


def request(es, path, body=None, timeout=60):
    req = urllib.request.Request(BASES[es] + path, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    try:
        return json.load(urllib.request.urlopen(req, timeout=timeout))
    except urllib.error.HTTPError as e:
        sys.exit(explain(e.code, e.read().decode("utf-8", "replace")))
    except (urllib.error.URLError, TimeoutError) as e:
        sys.exit("Elasticsearch did not answer (%s): use a shorter time window or no group_by" % e)


def search(es, index, body, timeout):
    path = ("/" + urllib.parse.quote(index, safe="*,-_.")
            + "/_search?ignore_throttled=false&pre_filter_shard_size=1&timeout=%ds" % timeout)
    r = request(es, path, body, timeout + 10)
    shards = r.get("_shards") or {}
    if r.get("timed_out"):
        print("(partial: Elasticsearch stopped at the timeout, so the numbers are too low; narrow the window)")
    if shards.get("failed"):
        print("(partial: %d of %d shards failed, so the numbers may be low)" % (shards["failed"], shards.get("total", 0)))
    return r


def ms(t):
    return int(t.timestamp() * 1000)


def ict(value, fmt="%Y-%m-%d %H:%M:%S"):
    """An ES time, epoch milliseconds or an ISO string in UTC (@timestamp), in ICT. Unparsable values pass through."""
    if isinstance(value, (int, float)):
        return dt.datetime.fromtimestamp(value / 1000, ICT).strftime(fmt)
    m = ISO.match(str(value or ""))
    if not m:
        return str(value or "")
    stamp = dt.datetime.strptime(m.group(1) + " " + m.group(2), "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)
    return stamp.astimezone(ICT).strftime(fmt) + ((m.group(3) or "")[:4] if fmt.endswith("%S") else "")


def num(v):
    if v is None:
        return "-"
    return "{:,}".format(round(v)) if abs(v) >= 100 or float(v).is_integer() else "%.1f" % v


def clean(v):
    return "-" if v is None else re.sub(r"\x1b\[[0-9;]*m", "", str(v)).replace("\n", " ")


def get_path(doc, path):
    """Value at a dotted path; keys may themselves contain dots."""
    if not isinstance(doc, dict):
        return None
    if path in doc:
        return doc[path]
    parts = path.split(".")
    for i in range(1, len(parts)):
        found = get_path(doc.get(".".join(parts[:i])), ".".join(parts[i:]))
        if found is not None:
            return found
    return None


# A container-log query can match nothing because the pod's logs are not in Elasticsearch (older than the index keeps),
# or because its lines lost their pod metadata (a log shipper that stops enriching lines with kubernetes.* fields).
# In benchmark runs, counts and searches for pods that matched nothing were retried again and again with other terms.
NAMED = re.compile(r'kubernetes\.(namespace_name|pod_name)(?:\.keyword)?:\s*"?([A-Za-z0-9][A-Za-z0-9._-]*)')
NS_FIELD, POD_FIELD = "kubernetes.namespace_name.keyword", "kubernetes.pod_name.keyword"


def shipped(es, index, t0, t1, query):
    """After a container-log query that matched nothing: what the index holds in the window (its last 3 hours at most)
    by namespace, how many lines have no pod metadata, and whether the namespace and pods the query names have lines."""
    if family(index) != "k8s" or query in ("", "*"):
        return
    named = {}
    for kind, value in NAMED.findall(query):
        named.setdefault(kind, value)
    s0 = max(t0, t1 - dt.timedelta(hours=3))
    aggs = {"ns": {"terms": {"field": NS_FIELD, "size": 40}}, "bare": {"missing": {"field": NS_FIELD}}}
    if "namespace_name" in named:
        aggs["in_ns"] = {"filter": {"term": {NS_FIELD: named["namespace_name"]}},
                         "aggs": {"pods": {"terms": {"field": POD_FIELD, "size": 6}}}}
    if "pod_name" in named:
        aggs["pod"] = {"filter": {"prefix": {POD_FIELD: named["pod_name"]}}}
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    body = {"size": 0, "track_total_hits": True, "query": query_of(index, s0.strftime(fmt), t1.strftime(fmt), "*"),
            "aggs": aggs}
    try:
        r = search(es, index, body, 40)
    except SystemExit:
        return
    a = r.get("aggregations") or {}
    total, buckets = r["hits"]["total"]["value"], a.get("ns", {}).get("buckets", [])
    when = "in the window" if s0 == t0 else "in the last 3 hours of the window (from %s ICT)" % ict(ms(s0), "%m-%d %H:%M")
    if not total:
        print("%s holds no documents at all %s: nothing of that time is in Elasticsearch, so do not search it again "
              "for that time." % (index, when))
        return
    print("%s holds %s documents %s, from %d namespaces: %s" % (index, num(total), when, len(buckets),
                                                                " · ".join("%s %s" % (b["key"], short(b["doc_count"])) for b in buckets)))
    bare = a.get("bare", {}).get("doc_count", 0)
    if bare:
        print("%s of them (%d%%) have no pod or namespace: the log shipper lost their pod metadata, so a namespace or pod "
              "filter never matches them." % (num(bare), round(100.0 * bare / total)))
    missing = []
    if "in_ns" in a:
        if a["in_ns"]["doc_count"]:
            print("namespace %s: %s documents, from %s" % (named["namespace_name"], num(a["in_ns"]["doc_count"]), " · ".join(
                "%s %s" % (b["key"], short(b["doc_count"])) for b in a["in_ns"].get("pods", {}).get("buckets", []))))
        else:
            missing.append("namespace " + named["namespace_name"])
    if "pod" in a:
        if a["pod"]["doc_count"]:
            print("pods %s*: %s documents" % (named["pod_name"], num(a["pod"]["doc_count"])))
        else:
            missing.append("pods %s*" % named["pod_name"])
    if missing and bare:
        print("No line labelled with %s. Their lines may be among the ones without metadata: search those for a text only "
              "that service writes (a job, class or endpoint name) with NOT _exists_:kubernetes.namespace_name, read pods "
              "that still run with the kubernetes MCP (pods_log), or say their logs were not found." % " or ".join(missing))
    elif missing:
        print("No line from %s: they are not in Elasticsearch for that time, so do not search again with other terms. "
              "Read pods that still run with the kubernetes MCP (pods_log), or say their logs are missing." % " or ".join(missing))
    elif named:
        print("Those logs are there, so the rest of the query matched nothing.")


# Kong serves requests every minute, so a Kong log without any document in a window means its pipeline stopped or is
# behind. When the copy on core stopped while the one on support kept filling, a run read "no request with status 499
# among 0 requests" without being told why.
GAP_LOOKBACK = dt.timedelta(hours=6)
KONG_METRICS = "prom_query on Kong's metrics (kong_http_status on core, kong_http_requests_total on web and support)"


def other_source(es, index):
    if family(index) == "kong_web":
        return "The same requests are in logs-kong on core and on support."
    if index.startswith("logs-kong-support"):
        return "Count prod-support requests with %s." % KONG_METRICS
    if es == "core":
        return "prod-web's Kong logs are also on support logs-kong; count prod-core requests with %s." % KONG_METRICS
    return "prod-web's Kong logs are also on core logs-kong; count its requests with %s." % KONG_METRICS


def kong_gap(es, index, t0, t1):
    """After a Kong-log query that matched nothing: if the index holds no request at all in the window, say since when
    (its newest document of the 6 hours before) and where else the requests are."""
    if family(index) not in ("kong", "kong_web"):
        return
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    # The newest document by sort, not a max aggregation: 0.2 s against 10 s on an index of about 160 shards.
    body = {"size": 1, "track_total_hits": False, "_source": ["@timestamp"], "sort": [{"@timestamp": "desc"}],
            "query": query_of(index, (t0 - GAP_LOOKBACK).strftime(fmt), t1.strftime(fmt), "*")}
    try:
        hits = search(es, index, body, 30)["hits"]["hits"]
    except SystemExit:
        return
    newest = (hits[0].get("_source") or {}).get("@timestamp") if hits else None
    if newest and ict(newest, "%Y-%m-%dT%H:%M:%S") >= t0.astimezone(ICT).strftime("%Y-%m-%dT%H:%M:%S"):
        return      # the window holds requests: only the query matched nothing
    if newest:
        print("%s on %s holds no request at all in the window; its newest is from %s ICT. Kong logs every minute, so the "
              "log pipeline stopped or is behind: the requests were not missing. %s"
              % (index, es, ict(newest, "%Y-%m-%d %H:%M"), other_source(es, index)))
    else:
        print("%s on %s holds no request in the window or the 6 hours before: the log pipeline stopped. %s"
              % (index, es, other_source(es, index)))


def cmd_count(es, index, start, end, group_by, interval, query):
    t0, t1 = check(es, index, start, end)
    group_by, interval, query = opt(group_by), opt(interval), opt(query, "*")
    notes, aggs = [], {}
    if group_by:
        aggs["top"] = {"terms": {"field": group_by, "size": 15}}
    if interval:
        if not re.fullmatch(r"\d+[mhd]", interval):
            sys.exit("interval must look like 15m, 1h or 1d, or be none")
        span = (t1 - t0).total_seconds()
        if span / seconds(interval) > MAX_BUCKETS:
            wider = next((n for n in NICE if span / seconds(n) <= MAX_BUCKETS), NICE[-1])
            notes.append("interval raised from %s to %s to fit %d lines" % (interval, wider, MAX_BUCKETS))
            interval = wider
        # min_doc_count 0 within the bounds: a bucket without documents prints as 0, so gaps show.
        hist = {"date_histogram": {"field": "@timestamp", "fixed_interval": interval, "min_doc_count": 0,
                                   "extended_bounds": {"min": ms(t0), "max": ms(t1) - 1}}}
        if group_by:
            hist["aggs"] = {"top": {"terms": {"field": group_by, "size": 3}}}
        aggs["over_time"] = hist
    body = {"size": 0, "track_total_hits": True, "query": query_of(index, start, end, query), "aggs": aggs}
    r = search(es, index, body, 170)
    print("matching documents:", r["hits"]["total"]["value"])
    if not r["hits"]["total"]["value"]:
        shipped(es, index, t0, t1, query)
        kong_gap(es, index, t0, t1)
        return
    for note in notes:
        print("(%s)" % note)
    a = r.get("aggregations", {})
    if "top" in a:
        print("top %s:" % group_by)
        for b in a["top"]["buckets"]:
            print("  %10d  %s" % (b["doc_count"], b["key"]))
        print("  %10d  (other values)" % a["top"].get("sum_other_doc_count", 0))
    if "over_time" in a:
        buckets = a["over_time"]["buckets"]
        print("per %s (ICT):" % interval)
        day = None
        for b in buckets[-(MAX_BUCKETS + 2):]:
            extra = ", ".join("%s=%d" % (t["key"], t["doc_count"]) for t in b.get("top", {}).get("buckets", []))
            when = ict(b["key"], "%Y-%m-%d %H:%M")
            label = when if when[:10] != day else "      " + when[11:]    # the date only where it changes
            day = when[:10]
            print("  %s  %10d  %s" % (label.rjust(16), b["doc_count"], extra))


def cmd_search(es, index, start, end, size, query, fields, order):
    t0, t1 = check(es, index, start, end)
    size = max(1, min(50, int(size))) if size.strip().isdigit() else 20
    query, fields, order = opt(query, "*"), opt(fields), opt(order, "newest").lower()
    oldest = order in ("oldest", "asc")
    wanted = [f.strip() for f in fields.split(",") if f.strip()][:8]
    fam = family(index)
    body = {"size": size, "track_total_hits": True, "sort": [{"@timestamp": "asc" if oldest else "desc"}],
            "query": query_of(index, start, end, query)}
    source = ["@timestamp"] + wanted if wanted else LINE_FIELDS.get(fam)
    if source:
        body["_source"] = source
    r = search(es, index, body, 110)
    hits = r["hits"]["hits"]
    print("matching documents:", r["hits"]["total"]["value"], "| showing", len(hits),
          "oldest first" if oldest else "newest first", "| times ICT")
    if not hits:
        shipped(es, index, t0, t1, query)
        kong_gap(es, index, t0, t1)
    for h in hits:
        s = h.get("_source") or {}
        if wanted:
            line = "  ".join("%s=%s" % (f, clean(get_path(s, f))[:150]) for f in wanted)
        elif fam == "kong_web":
            line = "%s %s %s %s latency=%s upstream=%s service=%s ua=%s country=%s" % (
                s.get("request_method"), s.get("domain"), s.get("request_url_path"), s.get("response_status"),
                s.get("latency_request"), s.get("latency_proxy"), s.get("service"), s.get("ua_app"), s.get("country"))
        elif "request" in s:
            req, resp, lat = s.get("request") or {}, s.get("response") or {}, s.get("latencies") or {}
            uri = str(req.get("uri") or "")
            uri = uri if len(uri) <= 150 else uri[:149] + "…"   # long query strings pushed ua= past the 400-character cut
            line = "%s %s %s %s latency=%s upstream=%s route=%s service=%s ua=%s" % (
                req.get("method"), (req.get("headers") or {}).get("host"), uri, resp.get("status"),
                lat.get("request"), lat.get("proxy"), (s.get("route") or {}).get("name"),
                (s.get("service") or {}).get("name"), short_ua((req.get("headers") or {}).get("user-agent")))
        else:
            k = s.get("kubernetes") or {}
            host = str(k.get("host") or "")
            cluster = "prod-web " if "10-30-" in host else "prod-support " if "10-40-" in host else ""
            text = s.get("message") or s.get("log") or s.get("MESSAGE") or ""
            line = "%s%s/%s | %s" % (cluster, k.get("namespace_name"), k.get("pod_name"), clean(text))
        print(ict(s.get("@timestamp")), line[:400])


def cmd_stats(es, index, start, end, field, group_by, query):
    check(es, index, start, end)
    field, group_by, query = opt(field), opt(group_by), opt(query, "*")
    if not field:
        sys.exit("field is required, e.g. latencies.request or client_ip.keyword")
    names = ",".join(f for f in (field, group_by) if f)
    caps = request(es, "/" + urllib.parse.quote(index, safe="*,-_.") + "/_field_caps?ignore_unavailable=true&fields="
                   + urllib.parse.quote(names, safe=",.-_"),
                   {"index_filter": {"range": {"@timestamp": {"gte": start, "lt": end}}}}).get("fields") or {}
    types = set(caps.get(field) or {})
    if not types:
        sys.exit("no field %s in %s for that time range; es_fields lists the fields" % (field, index))
    if types & NUMERIC:
        metrics = {"p": {"percentiles": {"field": field, "percents": [50, 95, 99]}},
                   "max": {"max": {"field": field}}, "avg": {"avg": {"field": field}}}
    elif types & {"keyword", "ip", "boolean"}:
        metrics = {"distinct": {"cardinality": {"field": field}}}
    elif "text" in types:
        sys.exit("%s is a text field: use %s.keyword for distinct values, or a numeric field for percentiles" % (field, field))
    else:
        sys.exit("no stats for %s (%s): use a numeric or keyword field" % (field, ", ".join(sorted(types))))
    if group_by and set(caps.get(group_by) or {}) <= {"text", "object"}:
        sys.exit("group_by needs a keyword or numeric field, e.g. %s.keyword" % group_by)
    aggs = dict(metrics)
    if group_by:
        aggs["g"] = {"terms": {"field": group_by, "size": 10}, "aggs": metrics}
    body = {"size": 0, "track_total_hits": True, "query": query_of(index, start, end, query), "aggs": aggs}
    r = search(es, index, body, 170)
    a = r.get("aggregations", {})
    numeric = "p" in metrics
    print("%s (%s) on %s %s, %s to %s: %s documents" % (field, "/".join(sorted(types)), es, index, start, end,
                                                          "{:,}".format(r["hits"]["total"]["value"])))
    if numeric:
        print("  %10s %9s %9s %9s %9s %9s  %s" % ("count", "p50", "p95", "p99", "max", "avg", group_by or ""))
    else:
        print("  %10s %9s  %s   (distinct counts are approximate above 3,000)" % ("count", "distinct", group_by or ""))

    def row(b, key, count):
        if numeric:
            p = b["p"]["values"]
            print("  %10s %9s %9s %9s %9s %9s  %s" % ("{:,}".format(count), num(p.get("50.0")), num(p.get("95.0")),
                                                     num(p.get("99.0")), num(b["max"]["value"]), num(b["avg"]["value"]), key))
        else:
            print("  %10s %9s  %s" % ("{:,}".format(count), "{:,}".format(b["distinct"]["value"]), key))

    row(a, "(all)", r["hits"]["total"]["value"])
    if group_by:
        for b in a["g"]["buckets"]:
            row(b, b["key"], b["doc_count"])
        if a["g"].get("sum_other_doc_count"):
            print("  %10s  (other values of %s)" % ("{:,}".format(a["g"]["sum_other_doc_count"]), group_by))


def cmd_fields(es, index, contains):
    if es not in BASES:
        sys.exit("es must be core or support")
    if not re.fullmatch(r"[A-Za-z0-9_.*-]+", index):
        sys.exit("index must be one index name or pattern, e.g. logs-kong or logs-k8s-*")
    # GET <name>/_mapping returns one copy per backing index: tens of MB for a Kong log with daily indices.
    # Read the newest index only.
    rows = request(es, "/_cat/indices/" + urllib.parse.quote(index, safe="*-_.")
                   + "?format=json&h=index,creation.date&s=creation.date:desc&expand_wildcards=open")
    if not rows:
        sys.exit("no index matches %s on %s" % (index, es))
    newest = rows[0]["index"]
    created = ict(int(rows[0]["creation.date"]), "%Y-%m-%d %H:%M")
    mappings = next(iter(request(es, "/" + urllib.parse.quote(newest, safe="-_.") + "/_mapping").values()))["mappings"]
    fields = []

    def walk(props, prefix):
        for name, spec in sorted(props.items()):
            path = prefix + name
            if "properties" in spec:
                if spec.get("type") == "nested":
                    fields.append((path, "nested"))
                walk(spec["properties"], path + ".")
            else:
                fields.append((path, spec.get("type", "object")))
            for sub, subspec in sorted((spec.get("fields") or {}).items()):
                fields.append((path + "." + sub, subspec.get("type", "?")))

    walk(mappings.get("properties") or {}, "")
    parts = [p.strip().lower() for p in opt(contains).split(",") if p.strip()]
    shown = [f for f in fields if not parts or any(p in f[0].lower() for p in parts)]
    print("%s on %s: newest of %d indices is %s (created %s ICT); older ones can differ"
          % (index, es, len(rows), newest, created))
    print("%d fields%s:" % (len(shown), " containing " + ", ".join(parts) if parts else ""))
    for path, kind in shown[:120]:
        print("  %s  %s" % (path, kind))
    if len(shown) > 120:
        print("  ... %d more: pass contains with part of a field name" % (len(shown) - 120))
    print("keyword and numeric fields can be grouped (group_by) and matched exactly; text fields match words.")


# Who sent a request, from its user agent: the first match wins; a browser is any other Mozilla/ agent, which includes
# the in-app browsers of Facebook and Instagram (real people).
CLIENTS = (("monitor", re.compile(r"(?i)uptimerobot|pingdom|statuscake|datadog|kube-probe|blackbox|site24x7|newrelic|"
                                  r"elb-healthchecker|better.?uptime")),
           ("crawler", re.compile(r"(?i)bot\b|bot/|crawl|spider|externalhit|facebookcatalog|meta-external|bytespider|"
                                  r"slurp|embedly|headless")),
           ("script", re.compile(r"(?i)^(curl|wget|python|go-http|okhttp|java|axios|node-fetch|undici|apache-httpclient|"
                                 r"postman|insomnia|libwww|ruby|php)")),
           ("app", re.compile(r"(?i)^(dalvik|cfnetwork|dart|flutter|reactnative)")))
MAX_ERROR_WINDOW = 6 * 3600


def client_of(ua):
    ua = ua or ""
    for kind, rx in CLIENTS:
        if rx.search(ua):
            return kind
    return "browser" if ua.startswith("Mozilla/") else "none" if ua in ("", "-") else "other"


def status_filter(status):
    s = opt(status, "5xx").lower().replace(" ", "")
    if s in ("all", "any", "*"):
        return None, "any status"
    if re.fullmatch(r"[1-5]xx", s):
        return {"range": {"response.status": {"gte": int(s[0]) * 100, "lt": int(s[0]) * 100 + 100}}}, "status " + s
    codes = re.findall(r"\d{3}", s)
    if codes and re.fullmatch(r"\d{3}(,\d{3})*", s):
        return {"terms": {"response.status": [int(c) for c in codes]}}, "status " + ",".join(codes)
    sys.exit("status must be 5xx, 4xx, a code such as 503, codes such as 502,503,504, or all")


def cmd_errors(es, index, start, end, status, host, service, query):
    """The failing requests of a window in one search: per minute against all requests, by status, service, host
    and route, who sent them (from the user agent) and how the upstream answered (latency)."""
    index = opt(index, "logs-kong")
    t0, t1 = check(es, index, start, end)
    if (t1 - t0).total_seconds() > MAX_ERROR_WINDOW:
        sys.exit("the window is limited to 6 hours (grouping every Kong row is slow beyond that); find the burst with "
                 "es_count_including_frozen and an interval first")
    flt, label = status_filter(status)
    host, service = opt(host), opt(service)
    base = query_of(index, start, end, opt(query, "*"))
    if host:
        base["bool"]["filter"].append({"term": {"request.headers.host.keyword": host}})
    if service:
        key = "wildcard" if "*" in service else "term"
        base["bool"]["filter"].append({key: {"service.name.keyword": service}})
    span = (t1 - t0).total_seconds()
    interval = next((n for n in NICE if span / seconds(n) <= MAX_BUCKETS), NICE[-1])
    hist = {"date_histogram": {"field": "@timestamp", "fixed_interval": interval, "min_doc_count": 0,
                               "extended_bounds": {"min": ms(t0), "max": ms(t1) - 1}}}
    first_last = {"first": {"min": {"field": "@timestamp"}}, "last": {"max": {"field": "@timestamp"}}}
    inner = dict(first_last, **{
        "minutes": hist,
        "status": {"terms": {"field": "response.status", "size": 10}},
        "service": {"terms": {"field": "service.name.keyword", "size": 10},
                    "aggs": dict(first_last, status={"terms": {"field": "response.status", "size": 3}})},
        "host": {"terms": {"field": "request.headers.host.keyword", "size": 8}},
        "route": {"terms": {"field": "route.name.keyword", "size": 8}},
        "ua": {"terms": {"field": "request.headers.user-agent.keyword", "size": 200}},
        "ips": {"cardinality": {"field": "client_ip.keyword"}},
        "lat": {"percentiles": {"field": "latencies.request", "percents": [50, 95]}},
        "kong": {"filter": {"term": {"latencies.proxy": -1}}},
        "fast": {"filter": {"range": {"latencies.proxy": {"gte": 0, "lt": 100}}}},
        "slow": {"filter": {"range": {"latencies.proxy": {"gte": 10000}}},
                 "aggs": {"at": {"terms": {"field": "latencies.proxy", "size": 3}}}}})
    body = {"size": 0, "track_total_hits": True, "query": base,
            "aggs": {"all": hist, "err": {"filter": flt or {"match_all": {}}, "aggs": inner}}}
    r = search(es, index, body, 170)
    total = r["hits"]["total"]["value"]
    a = r.get("aggregations") or {}
    e = a.get("err") or {}
    count = e.get("doc_count", 0)
    scope = " · ".join(x for x in ("host " + host if host else "", "service " + service if service else "") if x)
    print("http errors · %s %s · %s to %s ICT · %s%s" % (es, index, ict(ms(t0), "%Y-%m-%d %H:%M"), ict(ms(t1), "%H:%M"),
                                                         label, " · " + scope if scope else ""))
    if not count:
        print("no request with %s among %s requests in the window%s." % (label, num(total), " for " + scope if scope else ""))
        if not total:
            kong_gap(es, index, t0, t1)
        return
    when = lambda key: ict(int(e[key]["value"]), "%H:%M:%S") if e.get(key, {}).get("value") else "?"
    print("%s of %s requests (%s), first %s, last %s, from %s client IPs" % (
        num(count), num(total), "%.2g%%" % (100.0 * count / total) if total else "-", when("first"), when("last"),
        num(e.get("ips", {}).get("value"))))
    # per bucket: errors / all requests, with runs of buckets without errors folded
    errs = {b["key"]: b["doc_count"] for b in e.get("minutes", {}).get("buckets", [])}
    parts, quiet = [], []
    for b in a.get("all", {}).get("buckets", []):
        n = errs.get(b["key"], 0)
        if n == 0:
            quiet.append(b["key"])
            continue
        if quiet:
            parts.append("%s none" % (ict(quiet[0], "%H:%M") if len(quiet) == 1 else "%s-%s" % (
                ict(quiet[0], "%H:%M"), ict(quiet[-1], "%H:%M"))))
            quiet = []
        parts.append("%s %s/%s" % (ict(b["key"], "%H:%M"), num(n), short(b["doc_count"])))
    if quiet:
        parts.append("%s none" % (ict(quiet[0], "%H:%M") if len(quiet) == 1 else "%s-%s" % (
            ict(quiet[0], "%H:%M"), ict(quiet[-1], "%H:%M"))))
    print("per %s, errors/all: %s" % (interval, " · ".join(parts)))
    print("status: " + " · ".join("%s %s" % (b["key"], num(b["doc_count"])) for b in e["status"]["buckets"]))
    services = []
    for b in e["service"]["buckets"]:
        codes = ", ".join("%s %s" % (s["key"], num(s["doc_count"])) for s in b["status"]["buckets"])
        services.append("%s %s (%s; %s-%s)" % (b["key"], num(b["doc_count"]), codes,
                                               ict(int(b["first"]["value"]), "%H:%M"), ict(int(b["last"]["value"]), "%H:%M")))
    other = e["service"].get("sum_other_doc_count", 0)
    print("services: " + " · ".join(services) + (" · other services %s" % num(other) if other else ""))
    print("hosts: " + " · ".join("%s %s" % (b["key"], num(b["doc_count"])) for b in e["host"]["buckets"]))
    if e["route"]["buckets"]:
        print("routes: " + " · ".join("%s %s" % (b["key"], num(b["doc_count"])) for b in e["route"]["buckets"][:5]))
    kinds, top = {}, []
    for b in e["ua"]["buckets"]:
        kind = client_of(b["key"])
        kinds[kind] = kinds.get(kind, 0) + b["doc_count"]
        top.append((b["doc_count"], kind, short_ua(b["key"])))
    rest = e["ua"].get("sum_other_doc_count", 0)
    if rest:
        kinds["not classified (rare agents)"] = rest
    order = sorted(kinds.items(), key=lambda kv: -kv[1])
    print("who sent them (user agent): " + " · ".join("%s %s (%d%%)" % (k, num(v), round(100.0 * v / count)) for k, v in order)
          + " · top agents: " + ", ".join("%s %s %s" % (ua, kind, num(n)) for n, kind, ua in sorted(top, reverse=True)[:5]))
    lat = (e.get("lat") or {}).get("values") or {}
    slow = e.get("slow") or {}
    tops = (slow.get("at") or {}).get("buckets", [])
    at = ", ".join("%s ms × %s" % (num(b["key"]), num(b["doc_count"])) for b in tops)
    # a timeout stops at a round value (15,000 or 60,000 ms, give or take a few ms); slow answers spread out
    round_ = sum(b["doc_count"] for b in tops if min(b["key"] % 5000, 5000 - b["key"] % 5000) <= 5)
    print("how the upstream answered: p50 %s ms, p95 %s ms · Kong answered itself (proxy -1) %s · upstream within 100 ms %s "
          "(a refusal, or no ready endpoint) · upstream 10 s or more %s%s" % (
              num(lat.get("50.0")), num(lat.get("95.0")), num(e.get("kong", {}).get("doc_count", 0)),
              num(e.get("fast", {}).get("doc_count", 0)), num(slow.get("doc_count", 0)),
              " (%s%s)" % (at, ": timeouts at a round value" if round_ * 2 >= slow.get("doc_count", 0) > 0 else "")
              if at else ""))


def short(n):
    """41.2k, 6.59M"""
    return "%.3gM" % (n / 1e6) if n >= 1e6 else "%.3gk" % (n / 1000.0) if n >= 10000 else str(n)


COMMANDS = {"count": (cmd_count, 7), "search": (cmd_search, 8), "stats": (cmd_stats, 7), "fields": (cmd_fields, 3),
            "errors": (cmd_errors, 8)}

if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in COMMANDS or len(sys.argv) - 2 != COMMANDS[sys.argv[1]][1]:
        sys.exit(__doc__)
    COMMANDS[sys.argv[1]][0](*sys.argv[2:])
