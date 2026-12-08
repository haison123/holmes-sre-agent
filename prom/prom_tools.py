#!/usr/bin/env python3
"""PromQL on the prd Prometheus servers, for the Holmes toolset platform-prometheus.

    prom_tools.py query  PROM QUERY TIME START END STEP LIMIT
    prom_tools.py series PROM MATCH START END LABEL
    prom_tools.py rules  PROM NAME

PROM is core, web or support. An argument that is not set is "none". Times are UTC (2026-01-15T03:30:00Z,
now, now-2h) or unix seconds; the output gives them in ICT.

query   An instant query at TIME (default now), or a range query when START is set (END default now, STEP default
        about 180 points and at least 1m). The labels every series shares are printed once, then one line per series
        with its own labels: its value, or for a range its min, max and last with their times, when it starts or
        stops, its gaps, and up to 60 points (only the changes, for a series that rarely changes). Values carry
        units. At most LIMIT series (default 30), largest first. An empty result is explained: the metric does not
        exist (with similar names), a filter matches nothing (with the values that exist), or the series stopped
        before the time (with its last sample).
series  The metric names that contain a word or match a regex, with type and help; or the labels of a metric or a
        selector, with their values in the window (default the last hour). LABEL lists every value of one label.
rules   The alerting rules whose name contains NAME: expression, duration, labels, annotations and alerts. Without
        NAME, the alerts firing or pending now.

Replaces Holmes' built-in prometheus/metrics toolset, whose raw JSON with unix seconds filled most of the tool output,
whose instant query had no time parameter, and whose empty result said only "no result" (see doc/benchmark). Standard
library only (runs in the holmes container).
"""
import datetime as dt
import difflib
import json
import math
import re
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import namedtuple
from concurrent.futures import ThreadPoolExecutor

PROMETHEUS = {"core": "http://monitoring.int.example.com:9090",
              "web": "http://monitoring.int.example.net:9090",
              "support": "http://prometheus-k8s.int.example.org"}
RETENTION = {"core": 30 * 86400, "web": 15 * 86400, "support": 2 * 86400}
ICT = dt.timezone(dt.timedelta(hours=7))
UNITS = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800, "y": 31536000}
QUERY_TIMEOUT = 50           # seconds for the query itself
LOOKUP_TIMEOUT = 15          # seconds for each lookup of the no-data check
LOOKUP_BUDGET = (25, 24)     # the no-data check stops after 25 seconds or 24 lookups
MAX_BYTES = 16 << 20         # a larger answer is refused: aggregate instead
DEFAULT_LIMIT, MAX_LIMIT = 30, 100
POINTS_BUDGET = 480          # points printed per call, shared by the series shown
MIN_POINTS, MAX_POINTS = 8, 60
TARGET_POINTS, MAX_STEPS = 180, 1500
NICE_STEPS = (60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400)
LOOKBACK = 300               # Prometheus' lookback delta, 5m on all three
SERIES_WINDOW = 3 * 86400    # prom_series looks at most this far back
LIST_CHARS = 4000            # prom_series prints this much of one label's values
ABSOLUTE = re.compile(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?\s*(Z|[+-]\d{2}:?\d{2})?$", re.I)
RELATIVE = re.compile(r"now(?:\s*-\s*(\d+)\s*([smhdw]))?$", re.I)
EPOCH = re.compile(r"\d{9,10}(?:\.\d+)?$")
IDENT = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")
LABEL = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
AT = re.compile(r"@\s*(\d+(?:\.\d+)?|start\s*\(\s*\)|end\s*\(\s*\))")
AGGREGATIONS = {"sum", "min", "max", "avg", "group", "stddev", "stdvar", "count", "count_values", "bottomk", "topk",
                "quantile", "limitk", "limit_ratio"}
KEYWORDS = {"by", "without", "on", "ignoring", "group_left", "group_right", "bool", "offset", "and", "or", "unless",
            "atan2", "inf", "nan"}
LABEL_LISTS = {"by", "without", "on", "ignoring", "group_left", "group_right"}
NOISE = {"id", "uid", "image_id", "container_id", "pod_ip", "host_ip", "pod_uid", "controller_revision_hash",
         "pod_template_hash", "pod_template_generation", "helm_sh_chart", "boot_id", "machine_id", "system_uuid",
         "spot", "environment", "chart", "heritage", "release"}
NOISE_PREFIXES = ("app_kubernetes_io_", "beta_kubernetes_io_", "failure_domain_", "topology_", "eks_amazonaws_com_",
                  "node_kubernetes_io_", "k8s_io_", "helm_sh_", "kubernetes_io_arch", "kubernetes_io_os")
BOOL_LABELS = {"host_network", "unschedulable", "ready", "created_by_kind"}
# On kube_* series these are the labels of the kube-state-metrics target, not of the object it describes.
KSM_TARGET = {"instance", "job", "kubernetes_node", "kubernetes_namespace", "kubernetes_name", "kubernetes_pod_name"}
ORDER = ("__name__", "namespace", "pod", "container", "node", "kubernetes_node", "kubernetes_io_hostname", "instance",
         "job", "service", "route", "host", "code", "status", "method", "topic_name", "topic", "group_id",
         "partition_id", "partition", "reason", "condition", "resource", "unit", "phase", "mountpoint", "device", "mode",
         "cpu", "le", "quantile")
# Shown when a selector on these metrics matches nothing.
NOTES = (("container_cpu_cfs_", "container_cpu_cfs_* exist only for containers with a CPU limit."),
         ("kube_pod_container_resource_", "kube_pod_container_resource_requests and _limits have one series per resource "
          "the container sets: no resource=\"cpu\" series when it requests memory only."),
         ("kube_pod_container_status_last_terminated_reason", "kube_pod_container_status_last_terminated_reason exists "
          "only for containers that terminated since their pod started, and goes away with the pod."),
         ("kube_pod_deletion_timestamp", "kube_pod_deletion_timestamp exists only while a pod is being deleted."))

Matcher = namedtuple("Matcher", "label op raw value")


class Usage(Exception):
    """A parameter the model can fix."""


class PromError(Exception):
    def __init__(self, message, kind="error"):
        Exception.__init__(self, message)
        self.kind = kind


class Budget(Exception):
    pass


# --------------------------------------------------------------------------- Prometheus

def call(prom, path, params, timeout=LOOKUP_TIMEOUT, post=False):
    """GET or POST a Prometheus HTTP API path; returns (data, warnings)."""
    url = PROMETHEUS[prom] + "/api/v1/" + path
    body = urllib.parse.urlencode(params, doseq=True)
    if post:
        req = urllib.request.Request(url, data=body.encode(), headers={"Content-Type": "application/x-www-form-urlencoded"})
    else:
        req = urllib.request.Request(url + ("?" + body if body else ""))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read(MAX_BYTES + 1)
    except urllib.error.HTTPError as err:
        text = err.read(4000).decode("utf-8", "replace")
        try:
            answer = json.loads(text)
        except ValueError:
            raise PromError("HTTP %s: %s" % (err.code, text[:300]), str(err.code))
        raise PromError(answer.get("error") or text[:300], answer.get("errorType") or str(err.code))
    except socket.timeout:
        raise PromError("no answer within %d seconds" % timeout, "timeout")
    except (urllib.error.URLError, OSError) as err:
        reason = getattr(err, "reason", err)
        if isinstance(reason, socket.timeout) or "timed out" in str(reason):
            raise PromError("no answer within %d seconds" % timeout, "timeout")
        raise PromError("cannot reach %s: %s" % (prom, reason), "unreachable")
    if len(raw) > MAX_BYTES:
        raise PromError("the answer is over %d MB" % (MAX_BYTES >> 20), "too_large")
    answer = json.loads(raw)
    if answer.get("status") != "success":
        raise PromError(answer.get("error") or "status %s" % answer.get("status"), answer.get("errorType") or "error")
    return answer.get("data"), answer.get("warnings") or []


class Lookups:
    """Index lookups (metric names, label values, series) within a time and call budget."""

    def __init__(self, prom, budget=LOOKUP_BUDGET):
        self.prom = prom
        self.deadline = time.monotonic() + budget[0]
        self.left = budget[1]
        self._version = None
        self._names = {}

    def get(self, path, params, post=False):
        if self.left <= 0 or time.monotonic() > self.deadline:
            raise Budget()
        self.left -= 1
        return call(self.prom, path, params, timeout=LOOKUP_TIMEOUT, post=post)[0]

    def version(self):
        if self._version is None:
            try:
                text = self.get("status/buildinfo", {}).get("version", "")
                self._version = tuple(int(x) for x in re.findall(r"\d+", text)[:2]) or (0, 0)
            except PromError:
                self._version = (0, 0)
        return self._version

    def match_ok(self):
        """The label APIs honour match[] from Prometheus 2.24; an older server ignores it, so it gets the series
        API."""
        return self.version() >= (2, 24)

    def names(self, start=None, end=None):
        key = (start, end)
        if key not in self._names:
            params = {} if start is None else {"start": "%.3f" % start, "end": "%.3f" % end}
            self._names[key] = set(self.get("label/__name__/values", params) or [])
        return self._names[key]

    def series(self, selector, start, end):
        return self.get("series", {"match[]": selector, "start": "%.3f" % start, "end": "%.3f" % end}, post=True) or []

    def exists(self, selector, start, end):
        if self.match_ok():
            return bool(self.get("label/__name__/values", {"match[]": selector, "start": "%.3f" % start, "end": "%.3f" % end}))
        return bool(self.series(selector, start, end))

    def values(self, label, selector, start, end):
        if self.match_ok():
            return sorted(self.get("label/%s/values" % label, {"match[]": selector, "start": "%.3f" % start, "end": "%.3f" % end}) or [])
        return sorted({s[label] for s in self.series(selector, start, end) if label in s})

    def instant(self, query, at):
        return self.get("query", {"query": query, "time": "%.3f" % at}, post=True).get("result") or []


# --------------------------------------------------------------------------- times and numbers

def parse_when(text, now):
    text = text.strip()
    if EPOCH.match(text):
        return float(text)
    m = RELATIVE.match(text)
    if m:
        return now - (int(m.group(1)) * UNITS[m.group(2).lower()] if m.group(1) else 0)
    m = ABSOLUTE.match(text)
    if not m:
        raise Usage("a time must be UTC like 2026-01-15T03:30:00Z, now or now-2h, not %r" % text)
    stamp = dt.datetime.strptime("%s %s:%s:%s" % (m.group(1), m.group(2), m.group(3), m.group(4) or "00"),
                                 "%Y-%m-%d %H:%M:%S")
    zone = (m.group(5) or "Z").upper()
    if zone == "Z":
        tz = dt.timezone.utc
    else:
        digits = zone[1:].replace(":", "")
        offset = dt.timedelta(hours=int(digits[:2]), minutes=int(digits[2:]))
        tz = dt.timezone(offset if zone[0] == "+" else -offset)
    return stamp.replace(tzinfo=tz).timestamp()


def parse_step(text):
    """60, 60s, 5m, 1h -> seconds, or None."""
    m = re.match(r"\s*(\d+(?:\.\d+)?)\s*(s|m|h|d|w)?\s*$", text or "", re.I)
    return float(m.group(1)) * UNITS[(m.group(2) or "s").lower()] if m else None


def promql_duration(text):
    """A PromQL duration such as 5m, 1h30m or 90s -> seconds, or None."""
    parts = re.findall(r"(\d+)(ms|[smhdwy])", text or "")
    if not parts or "".join(a + b for a, b in parts) != text.strip():
        return None
    return sum(int(a) * UNITS[b] for a, b in parts)


def fmt_step(seconds):
    for name, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds >= size and seconds % size == 0:
            return "%d%s" % (seconds // size, name)
    return "%gs" % seconds


def auto_step(window):
    want = window / TARGET_POINTS
    return next((s for s in NICE_STEPS if s >= want), NICE_STEPS[-1] * math.ceil(want / NICE_STEPS[-1]))


def ict(ts):
    return dt.datetime.fromtimestamp(ts, ICT)


def utc(ts):
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc)


def moment(ts):
    """2026-01-15 10:30 ICT (03:30Z), with seconds when the time has them."""
    fmt = "%H:%M:%S" if int(ts) % 60 else "%H:%M"
    return "%s %s ICT (%sZ)" % (ict(ts).strftime("%Y-%m-%d"), ict(ts).strftime(fmt), utc(ts).strftime(fmt))


def span(start, end, seconds=False):
    """2026-01-15 10:15-10:40 ICT (03:15-03:40Z), with both dates when it crosses midnight ICT."""
    fmt = "%H:%M:%S" if seconds else "%H:%M"
    if ict(start).date() == ict(end).date():
        return "%s %s-%s ICT (%s-%sZ)" % (ict(start).strftime("%Y-%m-%d"), ict(start).strftime(fmt), ict(end).strftime(fmt),
                                          utc(start).strftime(fmt), utc(end).strftime(fmt))
    return "%s to %s ICT (%s to %s UTC)" % (ict(start).strftime("%Y-%m-%d " + fmt), ict(end).strftime("%Y-%m-%d " + fmt),
                                            utc(start).strftime("%m-%d " + fmt), utc(end).strftime("%m-%d " + fmt))


class Clock:
    """Times of points in ICT: HH:MM, with the date when the window spans more than one day."""

    def __init__(self, start, end, step):
        self.multi = ict(start).date() != ict(end).date()
        self.fmt = "%H:%M:%S" if step < 60 else "%H:%M"

    def one(self, ts):
        return ict(ts).strftime(("%m-%d " if self.multi else "") + self.fmt)

    def run(self, stamps):
        """Labels for a sequence of points: the date only where the day changes."""
        out, day = [], None
        for ts in stamps:
            t = ict(ts)
            text = t.strftime(self.fmt)
            if self.multi and t.date() != day:
                text, day = t.strftime("%m-%d ") + text, t.date()
            out.append(text)
        return out


def number(text):
    try:
        return float(text)
    except (TypeError, ValueError):
        return float("nan")


def sig(x, digits=3):
    """x with a few significant digits and no exponent: 0.000123, 1.5, 12.3, 512, 1024."""
    if math.isnan(x):
        return "NaN"
    if math.isinf(x):
        return "+Inf" if x > 0 else "-Inf"
    if x == 0:
        return "0"
    if abs(x) >= 10 ** (digits - 1):
        return "%d" % round(x)
    decimals = min(12, digits - 1 - int(math.floor(math.log10(abs(x)))))
    text = "%.*f" % (decimals, x)
    return text.rstrip("0").rstrip(".") if "." in text else text


BYTE_UNITS = (("TiB", 1 << 40), ("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10), ("B", 1))
SI = (("T", 1e12), ("G", 1e9), ("M", 1e6), ("k", 1e3))


class Unit:
    """How values print: bytes (binary units) for byte metrics, ICT times for unix-time metrics (kube_pod_created),
    otherwise plain numbers with k/M/G above 10,000."""

    def __init__(self, kind=None):
        self.kind = kind            # None, "B", "B/s" or "time"

    def one(self, v):
        if self.kind == "time":
            return stamp(v)
        if self.kind and math.isfinite(v):
            name, size = self.scale(abs(v))
            return "%s %s%s" % (sig(v / size), name, "/s" if self.kind == "B/s" else "")
        return plain(v)

    def scale(self, biggest):
        return next(((n, s) for n, s in BYTE_UNITS if biggest >= s), ("B", 1))

    def points(self, values):
        """(unit name, formatter) for a line of points: bytes share one unit per line."""
        if self.kind == "time":
            return "ICT", stamp
        finite = [abs(v) for v in values if math.isfinite(v)]
        if not self.kind or not finite:
            return "", plain
        name, size = self.scale(max(finite))
        return name + ("/s" if self.kind == "B/s" else ""), lambda v: sig(v / size) if math.isfinite(v) else plain(v)


def stamp(v):
    """A unix time as 2026-01-15 10:30:12 ICT; anything else as a plain number."""
    if not (math.isfinite(v) and 1e9 <= v <= 4.1e9):
        return plain(v)
    return ict(v).strftime("%Y-%m-%d %H:%M:%S ICT" if int(v) % 60 else "%Y-%m-%d %H:%M ICT")


def unit_for(metric, unit):
    """A series' own unit label wins: kube-state-metrics marks memory and storage with unit="byte"."""
    return Unit("B") if (metric or {}).get("unit") == "byte" and not unit.kind else unit


def plain(v):
    """Integers below 10,000 exact, anything else with 3 significant digits and k/M/G/T above 10,000."""
    if not math.isfinite(v):
        return sig(v)
    if abs(v) >= 1e4:
        name, size = next((n, s) for n, s in SI if abs(v) >= s)
        return sig(v / size) + name
    return "%d" % v if v == int(v) else sig(v)


TIME_METRIC = re.compile(r"(_created|_timestamp|_timestamp_seconds|_time_seconds|_start_time|_completion_time|"
                         r"_last_schedule_time|_boot_time_seconds)$")


def unit_of(query, sels):
    """Times for unix-time metrics (or timestamp()) left unchanged by arithmetic; bytes when every metric in the query is
    a byte metric and nothing divides, counts or takes timestamps."""
    bare = strip_strings(query)
    flat = re.sub(r"\{[^}]*\}|\[[^\]]*\]|\b(by|without|on|ignoring|group_left|group_right)\s*\([^)]*\)", "", bare)
    plain_math = not re.search(r"[-+*/%^]|\b(and|or|unless)\b", flat)
    names = [s.name() or "" for s in sels]
    if plain_math and ((names and all(TIME_METRIC.search(n) for n in names)) or re.match(r"\s*timestamp\s*\(", bare)):
        return Unit("time")
    if not sels or "/" in re.sub(r"\{[^}]*\}", "", bare):
        return Unit()
    if re.search(r"\b(count|count_over_time|count_values|changes|resets|absent|absent_over_time|timestamp|group|"
                 r"present_over_time)\s*\(", bare):
        return Unit()
    for sel in sels:
        name = sel.name() or ""
        memory = any(m.label == "resource" and m.op == "=" and m.value == "memory" for m in sel.matchers)
        if not (name.endswith("_bytes") or name.endswith("_bytes_total") or
                (memory and name.startswith(("kube_pod_container_resource_", "kube_node_status_")))):
            return Unit()
    return Unit("B/s" if re.search(r"\b(rate|irate|deriv)\s*\(", bare) else "B")


# --------------------------------------------------------------------------- PromQL selectors

def skip_string(text, i):
    """Index after the string literal that starts at i."""
    quote, j, n = text[i], i + 1, len(text)
    while j < n:
        if text[j] == "\\" and quote != "`":
            j += 2
            continue
        if text[j] == quote:
            return j + 1
        j += 1
    return n


def strip_strings(text):
    """The text with the inside of every string literal blanked, so operators and @ can be found by position."""
    out, i, n = [], 0, len(text)
    while i < n:
        if text[i] in "\"'`":
            j = skip_string(text, i)
            out.append(text[i] + "_" * max(0, j - i - 2) + (text[j - 1] if j - i >= 2 else ""))
            i = j
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


def decode(raw):
    if raw[:1] == "`":
        return raw[1:-1]
    try:
        return json.loads('"' + raw[1:-1].replace('"', '\\"').replace("\\'", "'") + '"') if raw[:1] == "'" else json.loads(raw)
    except ValueError:
        return raw[1:-1]


def skip_ws(text, i):
    while i < len(text) and text[i] in " \t\r\n":
        i += 1
    return i


class Selector:
    def __init__(self, metric, matchers):
        self.metric, self.matchers = metric, matchers

    def name(self):
        return self.metric or next((m.value for m in self.matchers if m.label == "__name__" and m.op == "="), None)

    def render(self, matchers=None):
        ms = self.matchers if matchers is None else matchers
        inner = ",".join(m.label + m.op + m.raw for m in ms)
        if self.metric:
            return self.metric + ("{%s}" % inner if inner else "")
        return "{%s}" % inner

    def filters(self):
        return [m for m in self.matchers if m.label != "__name__"]


def parse_matchers(text, i):
    """Matchers of the {...} that starts at i; returns (matchers, index after the closing brace)."""
    out, j, n = [], i + 1, len(text)
    while j < n:
        j = skip_ws(text, j)
        if j < n and text[j] == "}":
            return out, j + 1
        if j < n and text[j] == ",":
            j += 1
            continue
        m = LABEL.match(text, j)
        if not m:
            break
        j = skip_ws(text, m.end())
        op = next((o for o in ("=~", "!~", "!=", "=") if text.startswith(o, j)), None)
        if not op:
            break
        j = skip_ws(text, j + len(op))
        if j >= n or text[j] not in "\"'`":
            break
        end = skip_string(text, j)
        out.append(Matcher(m.group(0), op, text[j:end], decode(text[j:end])))
        j = end
    close = text.find("}", j)
    return out, (close + 1 if close >= 0 else n)


def selectors(query):
    """The vector selectors of a PromQL query, and the durations of its range selectors and subqueries."""
    sels, ranges, i, n = [], [], 0, len(query)
    while i < n:
        c = query[i]
        if c in "\"'`":
            i = skip_string(query, i)
        elif c == "#":
            line_end = query.find("\n", i)
            i = n if line_end < 0 else line_end
        elif c == "[":
            close = query.find("]", i)
            ranges.append(query[i + 1:close if close >= 0 else n])
            i = n if close < 0 else close + 1
        elif c == "{":
            matchers, i = parse_matchers(query, i)
            sels.append(Selector(None, matchers))
        elif c.isalpha() or c in "_:":
            word = IDENT.match(query, i).group(0)
            after = skip_ws(query, i + len(word))
            low = word.lower()
            nxt = query[after] if after < n else ""
            if low in LABEL_LISTS and nxt == "(":
                close = query.find(")", after)
                i = n if close < 0 else close + 1
            elif low in KEYWORDS or low in AGGREGATIONS or nxt == "(":
                i += len(word)
            elif nxt == "{":
                matchers, i = parse_matchers(query, after)
                sels.append(Selector(word, matchers))
            else:
                sels.append(Selector(word, []))
                i += len(word)
        elif c.isdigit() or (c == "." and query[i + 1:i + 2].isdigit()):
            while i < n and (query[i].isalnum() or query[i] in "._"):
                i += 1
        else:
            i += 1
    unique, seen = [], set()
    for sel in sels:
        if sel.render() not in seen and (sel.metric or sel.matchers):
            seen.add(sel.render())
            unique.append(sel)
    return unique, ranges


def positive(matchers):
    """True if some matcher cannot match the empty string: Prometheus refuses a selector without one."""
    for m in matchers:
        if m.op == "=" and m.value != "":
            return True
        if m.op == "=~":
            try:
                if not re.fullmatch(m.value, ""):
                    return True
            except re.error:
                return True
    return False


def handle_at(query, is_range, has_time):
    """Instant queries whose selectors all carry the same @ T run at T without it; any other @ is refused."""
    bare = strip_strings(query)
    if "@" not in bare:
        return query, None
    found = AT.findall(bare)
    if is_range or has_time or not found or len(set(found)) != 1 or not found[0][0].isdigit() or \
            len(found) != bare.count("@"):
        raise Usage("do not use @ in the query: set time for one moment, or start and end for a timeline "
                    "(older Prometheus versions cannot parse @ at all)")
    out, last = [], 0
    for m in AT.finditer(bare):
        out.append(query[last:m.start()])
        last = m.end()
    out.append(query[last:])
    return "".join(out), float(found[0])


# --------------------------------------------------------------------------- labels

def is_noise(key, value, extra):
    """Labels that never answer a question: ids, Helm and topology labels, node labels copied onto cAdvisor series
    (highmem="true"), and cAdvisor's container name."""
    value = str(value)
    if key in NOISE or key in extra or key.startswith(NOISE_PREFIXES):
        return True
    if value in ("true", "false") and key not in ORDER and key not in BOOL_LABELS and not key.startswith("es_"):
        return True
    return key == "name" and (value.startswith("k8s_") or bool(re.fullmatch(r"[0-9a-f]{32,}", value)))


def ordered(keys):
    return sorted(keys, key=lambda k: (ORDER.index(k) if k in ORDER else len(ORDER), k))


def label_text(pairs, limit=80):
    out = []
    for k, v in pairs:
        v = v if len(v) <= limit else v[:limit - 1] + "…"
        out.append("%s=%s" % (k, json.dumps(v) if (not v or re.search(r"[\s,=]", v)) else v))
    return ", ".join(out)


def extra_noise(sels):
    """kube_* series: the target labels of kube-state-metrics say nothing about the object."""
    names = [s.name() or "" for s in sels]
    return KSM_TARGET if names and all(n.startswith("kube_") for n in names) else set()


def split_labels(metrics, extra):
    """(labels every series shares, labels that tell the series apart)."""
    keys = set().union(*metrics) if metrics else set()
    common = {}
    for k in keys:
        values = {m.get(k) for m in metrics}
        if len(values) == 1 and None not in values:
            common[k] = values.pop()
    varying = [k for k in keys if k not in common]
    shown = [k for k in varying if not any(is_noise(k, m.get(k, ""), extra) for m in metrics)]
    if len({tuple(m.get(k) for k in shown) for m in metrics}) < len(metrics):
        shown = varying             # the noise labels are what tells these series apart
    return common, ordered(shown)


def common_text(common, extra):
    shown = [(k, common[k]) for k in ordered(common) if not is_noise(k, common[k], extra)]
    text = label_text(shown[:10])
    hidden = len(common) - min(len(shown), 10)
    return text + (" (+%d more)" % hidden if hidden and text else "")


# --------------------------------------------------------------------------- results

def sort_key(v):
    return (math.isfinite(v), v if math.isfinite(v) else 0)


def render_vector(prom, rows, at, limit, unit, extra):
    items = sorted(((r.get("metric") or {}, number(r["value"][1])) for r in rows), key=lambda it: sort_key(it[1]), reverse=True)
    shown, rest = items[:limit], items[limit:]
    common, own = split_labels([m for m, _ in items], extra)
    head = "%s · instant at %s · %d series" % (prom, moment(at), len(items))
    if rest:
        head += ", the %d largest shown" % len(shown)
    same = common_text(common, extra)
    lines = [head + (" · same on all: " + same if same else "")]
    for metric, v in shown:
        name = label_text([(k, metric[k]) for k in own if k in metric])
        lines.append("%s: %s" % (name or "value", unit_for(metric, unit).one(v)))
    if rest:
        values = [v for _, v in rest]
        lines.append("… %d more series, from %s to %s: add a filter, sum by or topk" % (
            len(rest), unit.one(min(values, key=sort_key)), unit.one(max(values, key=sort_key))))
    return lines


def gaps_of(points, step):
    return [(a + step, b - step) for (a, _), (b, _) in zip(points, points[1:]) if b - a > step * 1.5]


def same(a, b):
    return a == b or (math.isnan(a) and math.isnan(b))


def series_lines(name, points, first_eval, last_eval, step, per, unit, clock):
    parts = [name or "value"]
    if points[0][0] > first_eval + step / 2:
        parts.append("from " + clock.one(points[0][0]))
    if points[-1][0] < last_eval - step / 2:
        parts.append("until " + clock.one(points[-1][0]))
    finite = [p for p in points if math.isfinite(p[1])]
    lo = min(finite, key=lambda p: p[1]) if finite else None
    hi = max(finite, key=lambda p: p[1]) if finite else None
    if not finite:
        parts.append("no finite values")
    elif lo[1] == hi[1] and len(finite) == len(points):
        parts.append("constant " + unit.one(lo[1]))
    else:
        parts += ["min %s at %s" % (unit.one(lo[1]), clock.one(lo[0])), "max %s at %s" % (unit.one(hi[1]), clock.one(hi[0])),
                  "last %s at %s" % (unit.one(points[-1][1]), clock.one(points[-1][0]))]
    gaps = gaps_of(points, step)
    if gaps:
        text = ", ".join(clock.one(a) if a == b else "%s-%s" % (clock.one(a), clock.one(b)) for a, b in gaps[:3])
        parts.append("no data " + text + (" and %d more gaps" % (len(gaps) - 3) if len(gaps) > 3 else ""))
    lines = [" · ".join(parts)]
    if finite and not (lo[1] == hi[1] and len(finite) == len(points)):
        name, fmt = unit.points([v for _, v in points])
        suffix = " (%s)" % name if name else ""
        runs = [p for i, p in enumerate(points) if i == 0 or not same(p[1], points[i - 1][1])]
        if len(runs) <= per:
            stamps = clock.run([t for t, _ in runs])
            lines.append("  changes%s: " % suffix + " → ".join("%s %s" % (s, fmt(v)) for s, (_, v) in zip(stamps, runs)))
        else:
            index = {round(k * (len(points) - 1) / (per - 1)) for k in range(per)} | {points.index(lo), points.index(hi)}
            picked = [points[k] for k in sorted(index)]
            stamps = clock.run([t for t, _ in picked])
            lines.append("  points%s: " % suffix + ", ".join("%s %s" % (s, fmt(v)) for s, (_, v) in zip(stamps, picked)))
    return lines


def render_matrix(prom, rows, start, end, step, limit, unit, extra):
    series = []
    for r in rows:
        points = [(float(t), number(v)) for t, v in r.get("values") or []]
        if points:
            series.append((r.get("metric") or {}, points))
    peak = lambda s: max((v for _, v in s[1] if math.isfinite(v)), default=float("nan"))
    series.sort(key=lambda s: sort_key(peak(s)), reverse=True)
    shown, rest = series[:limit], series[limit:]
    common, own = split_labels([m for m, _ in series], extra)
    head = "%s · range %s · step %s · %d series" % (prom, span(start, end, step < 60), fmt_step(step), len(series))
    if rest:
        head += ", the %d with the highest max shown" % len(shown)
    same_text = common_text(common, extra)
    lines = [head + (" · same on all: " + same_text if same_text else "")]
    per = max(MIN_POINTS, min(MAX_POINTS, POINTS_BUDGET // max(1, len(shown))))
    clock = Clock(start, end, step)
    last_eval = start + math.floor((end - start) / step) * step
    for metric, points in shown:
        name = label_text([(k, metric[k]) for k in own if k in metric])
        lines += series_lines(name, points, start, last_eval, step, per, unit_for(metric, unit), clock)
    if rest:
        peaks = [peak(s) for s in rest]
        lines.append("… %d more series, max from %s to %s: add a filter, sum by or topk" % (
            len(rest), unit.one(min(peaks, key=sort_key)), unit.one(max(peaks, key=sort_key))))
    return lines


# --------------------------------------------------------------------------- empty results

def similarity(wanted, value):
    norm = lambda s: re.sub(r"[._:/\- ]+", "-", s.lower()).strip("-")
    a, b = norm(wanted), norm(value)
    if not a or not b:
        return 0.0
    match = difflib.SequenceMatcher(None, a, b, autojunk=False)
    longest = match.find_longest_match(0, len(a), 0, len(b)).size
    score = max(match.ratio(), longest / float(len(a)))
    if b in a.split("-") or a in b or (b in a and len(b) > 3):
        score = max(score, 0.8 + 0.2 * min(len(a), len(b)) / max(len(a), len(b)))
    return score


def wanted_text(m):
    """What a matcher was after: its value, without the regex syntax."""
    return re.sub(r"[\\^$.*+?()\[\]{}|]+", " ", m.value).strip() if "~" in m.op else m.value


def culprit(m, values, scope):
    line = "- %s%s%s matches nothing%s." % (m.label, m.op, m.raw, scope)
    if not values:
        return line + " No series has a %s label there." % m.label
    want = wanted_text(m)
    ranked = sorted(values, key=lambda v: (-similarity(want, v), v)) if want else sorted(values)
    sample = ", ".join(json.dumps(v) if not v or re.search(r"[\s,]", v) else v for v in ranked[:8])
    line += " %s has %d value%s there%s: %s%s" % (m.label, len(values), "" if len(values) == 1 else "s",
                                                   ", closest first" if want and len(values) > 1 else "", sample,
                                                   ", …" if len(values) > 8 else "")
    ip = re.search(r"\d+\.\d+\.\d+\.\d+", m.value)
    if ip and any(ip.group(0).replace(".", "-") in v for v in ranked[:3]):
        line += " (this label holds the node name, not IP:port)"
    return line


def present(lk, sel, w0, w1):
    """Whether the selector has a sample in the window. Exact, unlike the label APIs, which answer per TSDB block
    (2 hours to a few days), so they can list a dead node's series for a window after it died."""
    return bool(lk.instant("count(count_over_time(%s[%ds]))" % (sel.render(), max(60, int(w1 - w0))), w1))


def last_sample(lk, sel, at, lookback=86400):
    """Time of the selector's last sample in the lookback before at, or None. Up to a day: one subquery whose 5m
    steps see every sample through the 5m lookback. Up to 7 days: the last hour with samples, then that hour
    at 1m."""
    text = sel.render()
    if lookback <= 86400:
        resolution = 60 if lookback <= 3 * 3600 else LOOKBACK
        rows = lk.instant("max_over_time(max(timestamp(%s))[%ds:%ds])" % (text, lookback, resolution), at)
        return number(rows[0]["value"][1]) if rows else None
    rows = lk.instant("max_over_time(timestamp(count(count_over_time(%s[1h])))[%ds:1h])" % (text, lookback), at)
    if not rows:
        return None
    hour = number(rows[0]["value"][1])
    rows = lk.instant("max_over_time(max(timestamp(%s))[1h:1m])" % text, hour)
    return number(rows[0]["value"][1]) if rows else hour


def first_sample(lk, sel, after, now):
    """Time of the selector's first sample in the day after a moment, or None."""
    until = min(after + 86400, now)
    if until - after < 60:
        return None
    rows = lk.instant("min_over_time(min(timestamp(%s))[%ds:%ds])" % (sel.render(), until - after, LOOKBACK), until)
    return number(rows[0]["value"][1]) if rows else None


def regex_literal(text, tail=""):
    """A PromQL string holding a regex that matches text literally, then tail."""
    return json.dumps(re.sub(r"([.+*?()\[\]{}|^$\\])", r"\\\1", text) + tail)


def cross_hint(lk, sel, m, w0, w1):
    """namespace="web-app" usually means the workload, and pod="name" the pods of a workload."""
    if m.op != "=" or not m.value or m.label not in ("namespace", "pod"):
        return None
    rest = [x for x in sel.matchers if x is not m and x.label not in ("namespace", "pod")]
    pods = Matcher("pod", "=~", regex_literal(m.value, "-.*"), re.escape(m.value) + "-.*")
    probe = sel.render(rest + [pods])
    if not (sel.name() or positive(rest + [pods])) or not lk.exists(probe, w0, w1):
        return None
    if m.label == "namespace":
        spaces = lk.values("namespace", probe, w0, w1)
        return "  pods named %s-* are in namespace %s." % (m.value, ", ".join(spaces[:3])) if spaces else None
    return "  pod names carry a suffix: pod=~%s matches." % pods.raw


def find_culprits(lk, sel, w0, w1):
    filters = sel.filters()
    named = bool(sel.name())
    out = []
    if len(filters) >= 2:
        for i, m in enumerate(filters):
            others = [x for x in sel.matchers if x is not m]
            if not (named or positive(others)):
                continue
            if lk.exists(sel.render(others), w0, w1):
                out.append(culprit(m, lk.values(m.label, sel.render(others), w0, w1), " with the other filters"))
                hint = cross_hint(lk, sel, m, w0, w1)
                out += [hint] if hint else []
        if out:
            return out
    for m in filters:
        alone = [x for x in sel.matchers if x is m or x.label == "__name__"]
        if not (named or positive(alone)) or lk.exists(sel.render(alone), w0, w1):
            continue
        base = [x for x in sel.matchers if x.label == "__name__"]
        values = lk.values(m.label, sel.render(base), w0, w1) if (named and (sel.metric or base)) else []
        out.append(culprit(m, values, " on its own"))
        hint = cross_hint(lk, sel, m, w0, w1)
        out += [hint] if hint else []
    return out or ["- each filter matches series on its own, but no series has all of them together."]


def similar_names(name, pool, count=6):
    """; similar names: ... from spelling, then the names that share the first two words, then the first word."""
    close = difflib.get_close_matches(name, pool, n=count, cutoff=0.6)
    words = name.split("_")
    for stem in ("_".join(words[:2]) + "_", words[0] + "_"):
        close += [n for n in sorted(pool) if n.startswith(stem) and n not in close][:count - len(close)]
    return "; similar names: " + ", ".join(close) if close else ""


def diagnose(prom, query, sels, ranges, w0, w1, at=None):
    """Why a query returned nothing: one line or a few per selector. at is the moment of an instant query."""
    lk = Lookups(prom)
    lines, fine = [], []
    try:
        for sel in sels[:3]:
            name = sel.name()
            text = sel.render()
            if name and name not in lk.names(w0, w1):
                if name in lk.names():
                    when = last_sample(lk, sel, w0) or last_sample(lk, sel, w0, 7 * 86400)
                    later = None if when else first_sample(lk, sel, w1, time.time())
                    lines.append("%s has no series at all in the window%s." % (
                        name, "; %s last had a sample at %s" % (text, moment(when)) if when else
                        "; %s first had a sample at %s" % (text, moment(later)) if later else
                        "; it has series at other times"))
                else:
                    lines.append("no metric named %s on %s%s." % (name, prom, similar_names(name, lk.names())))
                continue
            if not positive(sel.filters()) and name and w1 - w0 > 3 * 3600:
                fine.append(sel)          # a bare metric over a long window: too costly to check sample by sample
                continue
            if present(lk, sel, w0, w1):
                if at is not None and not lk.instant("count(%s)" % text, at):
                    when = last_sample(lk, sel, at, int(w1 - w0))
                    lines.append("%s has series in the %s before %s but none within 5 minutes of it%s: the pods or "
                                 "targets were gone by then. Set time inside the data, or use start and end." % (
                                     text, "hour" if w1 - w0 == 3600 else fmt_step(w1 - w0), moment(at),
                                     "; the last sample was at " + moment(when) if when else ""))
                else:
                    fine.append(sel)
                continue
            when = last_sample(lk, sel, w0) or last_sample(lk, sel, w0, 7 * 86400)
            if when:
                lines.append("%s has no sample in the window; its last sample was at %s: the target stopped reporting, "
                             "or the object was gone before the window." % (text, moment(when)))
                continue
            when = first_sample(lk, sel, w1, time.time())
            if when:
                lines.append("%s has no sample in the window; its first sample after it was at %s: the object did not "
                             "exist yet." % (text, moment(when)))
                continue
            lines.append("%s matches no series in the window:" % text)
            lines += find_culprits(lk, sel, w0, w1)
            lines += ["  " + note for prefix, note in NOTES if (name or "").startswith(prefix)]
        if sels and not lines:
            lines.append(operators_text(query, fine))
        hint = range_hint(lk, ranges, fine, w1)
        if hint:
            lines.append(hint)
    except Budget:
        lines.append("(the check stopped after its time budget)")
    except PromError as err:
        lines.append("(the check could not finish: %s)" % err)
    return lines


def operators_text(query, sels):
    bare = re.sub(r"\{[^}]*\}", "{}", strip_strings(query))
    reasons = []
    if re.search(r"==|!=|>=|<=|(?<![=!<>])[<>](?!=)", bare) and not re.search(r"\bbool\b", bare):
        reasons.append("a comparison (> 0, == 1) that no sample passes; it filters series out (add bool to see the values)")
    if len(sels) > 1 or re.search(r"\b(on|ignoring|group_left|group_right|and|unless)\b", bare):
        reasons.append("a join (on, group_left, and, unless, or arithmetic between two selectors) whose label values never "
                       "meet; join kube_* series on (namespace, pod) and check that both sides carry those labels")
    if not reasons:
        reasons.append("a function or a range that returns nothing for these series")
    for on in re.findall(r"\bon\s*\(([^)]*)\)", bare):
        need = [x.strip() for x in on.split(",") if x.strip()]
        for by in re.findall(r"\bby\s*\(([^)]*)\)", bare):
            have = {x.strip() for x in by.split(",") if x.strip()}
            missing = [x for x in need if x not in have]
            if have and missing:
                reasons.insert(0, "by (%s) drops %s, which on (%s) joins on: add %s to the by list" % (
                    ", ".join(sorted(have)), ", ".join(missing), ", ".join(need), " and ".join(missing)))
                break
    return "Every selector matches series, so the empty result comes from the rest of the query: " + "; or ".join(reasons) + "."


def range_hint(lk, ranges, sels, at):
    """rate() and friends need two samples in their range: a short range over a slow scrape returns nothing."""
    shortest = min((d for d in (promql_duration(r.split(":")[0]) for r in ranges) if d), default=None)
    if not shortest or shortest > 180 or not sels:
        return None
    rows = lk.instant("max(count_over_time(%s[10m]))" % sels[0].render(), at)
    count = number(rows[0]["value"][1]) if rows else 0
    if not count:
        return None
    interval = 600.0 / count
    if shortest >= 2 * interval:
        return None
    return ("A range of [%s] holds about %d sample%s here: %s is scraped about every %ds, and rate or increase need two. "
            "Use [%dm] or more." % (fmt_step(shortest), int(shortest // interval), "" if shortest // interval == 1 else "s",
                                     sels[0].name() or sels[0].render(), round(interval), max(5, math.ceil(4 * interval / 60))))


# --------------------------------------------------------------------------- errors

def error_lines(prom, err, query):
    lines = ["error from %s: %s" % (prom, err)]
    text = str(err)
    if "@" in text or ("unexpected character" in text and "@" in strip_strings(query)):
        lines.append("hint: do not use @; set time (one moment) or start and end (a timeline).")
    if "many-to-many" in text or "duplicate series" in text:
        lines.append("hint: one side of the join has several series with the same join labels (kube_pod_info can hold two "
                     "for one pod while kube-state-metrics restarts). Aggregate that side first, e.g. "
                     "max by (namespace, pod, node) (kube_pod_info{...}).")
    if "too many samples" in text or err.kind in ("timeout", "too_large") or "timed out" in text:
        lines.append("hint: narrow the window, raise step, add label filters, or aggregate with sum by or topk.")
    if "11,000 points" in text or "11000 points" in text:
        lines.append("hint: raise step.")
    m = re.match(r"(?:.*?)(\d+):(\d+): parse error", text)
    if m and "\n" not in query and int(m.group(1)) == 1 and int(m.group(2)) <= len(query) + 1:
        lines += ["  " + query, "  " + " " * (int(m.group(2)) - 1) + "^"]
    return lines


# --------------------------------------------------------------------------- commands

def parse_limit(text):
    if not text:
        return DEFAULT_LIMIT
    try:
        return max(1, min(MAX_LIMIT, int(float(text))))
    except ValueError:
        raise Usage("limit must be a number of series, such as 30")


def query_cmd(prom, query, when=None, start=None, end=None, step=None, limit=None):
    if not query or not query.strip():
        raise Usage("query is empty")
    now = time.time()
    limit = parse_limit(limit)
    notes = []
    query, pinned = handle_at(query, start is not None, when is not None)
    sels, ranges = selectors(query)
    unit, extra = unit_of(query, sels), extra_noise(sels)
    oldest = now - RETENTION[prom]
    if start is None:
        at = parse_when(when, now) if when else (parse_when(end, now) if end else now)
        if pinned is not None:
            at = pinned
            notes.append("note: ran at time %s instead of the @ in the query; pass time instead of @." % moment(at))
        if at > now:
            at = now
        if at < oldest:
            return ["no data: %s keeps %d days of data, so nothing is left at %s." % (prom, RETENTION[prom] // 86400, moment(at))]
        data, warnings = call(prom, "query", {"query": query, "time": "%.3f" % at}, timeout=QUERY_TIMEOUT, post=True)
        if data.get("resultType") in ("scalar", "string"):
            return notes + ["%s · instant at %s · %s %s" % (prom, moment(at), data["resultType"], data["result"][1])]
        rows = data.get("result") or []
        if rows:
            return notes + render_vector(prom, rows, at, limit, unit, extra) + ["warning: %s" % w for w in warnings]
        head = "no data: %s · instant at %s returned no series." % (prom, moment(at))
        reach = max([3600] + [d for d in (promql_duration(r.split(":")[0]) for r in ranges) if d])
        return notes + [head] + diagnose(prom, query, sels, ranges, at - reach, at, at)
    begin = parse_when(start, now)
    finish = min(parse_when(end, now), now) if end else now
    if finish <= begin:
        raise Usage("end must be after start")
    if finish < oldest:
        return ["no data: %s keeps %d days of data, so nothing is left in %s." % (prom, RETENTION[prom] // 86400, span(begin, finish))]
    if begin < oldest:
        notes.append("note: %s keeps %d days of data, so the window starts at %s." % (prom, RETENTION[prom] // 86400, moment(oldest)))
        begin = oldest
    seconds = parse_step(step) if step else auto_step(finish - begin)
    if not seconds or seconds <= 0:
        raise Usage("step must be like 60, 1m, 5m or 1h, not %r" % step)
    if (finish - begin) / seconds > MAX_STEPS:
        wanted = seconds
        seconds = next((s for s in NICE_STEPS if s >= (finish - begin) / MAX_STEPS), NICE_STEPS[-1])
        notes.append("note: step raised from %s to %s, to keep %d points per series at most." % (
            fmt_step(wanted), fmt_step(seconds), MAX_STEPS))
    if seconds >= 60 and seconds % 60 == 0:
        begin = math.floor(begin / seconds) * seconds
    params = {"query": query, "start": "%.3f" % begin, "end": "%.3f" % finish, "step": "%g" % seconds}
    data, warnings = call(prom, "query_range", params, timeout=QUERY_TIMEOUT, post=True)
    rows = data.get("result") or []
    if rows:
        lines = render_matrix(prom, rows, begin, finish, seconds, limit, unit, extra)
        if any(gaps_of([(float(t), 0) for t, _ in r.get("values") or []], seconds) for r in rows[:limit]):
            hint = range_hint(Lookups(prom, (10, 2)), ranges, sels, finish) if ranges else None
            if hint:
                lines.append(hint.replace("rate or increase need two", "short ranges leave gaps"))
        return notes + lines + ["warning: %s" % w for w in warnings]
    head = "no data: %s · range %s · step %s returned no series." % (prom, span(begin, finish, seconds < 60), fmt_step(seconds))
    return notes + [head] + diagnose(prom, query, sels, ranges, begin, finish)


def series_cmd(prom, match, start=None, end=None, label=None):
    if not match or not match.strip():
        raise Usage("match is empty: give a word, a metric name or a selector")
    match = match.strip()
    now = time.time()
    finish = min(parse_when(end, now), now) if end else now
    begin = parse_when(start, now) if start else finish - 3600
    if finish <= begin:
        raise Usage("end must be after start")
    notes = []
    if finish - begin > SERIES_WINDOW:
        begin = finish - SERIES_WINDOW
        notes.append("note: looked at the last 3 days of the window only.")
    lk = Lookups(prom, (60, 80))
    window = span(begin, finish)
    names = lk.names(begin, finish)
    if "{" not in match and match not in names:
        return notes + search_names(prom, lk, match, names, window)
    sels, _ = selectors(match)
    if len(sels) != 1:
        raise Usage("match must be one metric name or one selector, such as kube_pod_info{namespace=\"cs\"}")
    sel = sels[0]
    text = sel.render()
    if not sel.name() and not positive(sel.matchers):
        raise Usage("a selector without a metric name needs a filter that cannot match empty, such as {job=\"ec2\"}")
    try:
        found = lk.exists(text, begin, finish)
    except PromError as err:
        return error_lines(prom, err, match)
    if not found:
        return notes + ["no data: %s matches no series in %s." % (text, window)] + diagnose(prom, text, [sel], [], begin, finish)
    lines = notes + ["%s · %s · %s" % (prom, text, window)]
    metrics = lk.values("__name__", text, begin, finish) if lk.match_ok() else sorted(
        {s.get("__name__") for s in lk.series(text, begin, finish)})
    if len(metrics) > 1:
        lines.append("%d metric names: %s%s" % (len(metrics), ", ".join(metrics[:30]), ", …" if len(metrics) > 30 else ""))
    elif metrics:
        info = describe(lk.get("metadata", {"metric": base_name(metrics[0])}) or {}, metrics[0])
        if info:
            lines.append("%s: %s" % (metrics[0], info))
    values = label_values(lk, sel, begin, finish)
    try:
        count = lk.instant("count(%s)" % text, finish)
        lines.append("%s series at %s." % (plain(number(count[0]["value"][1])) if count else "No", moment(finish)))
    except PromError:
        pass
    if label:
        found = values.get(label)
        if found is None:
            lines.append("no label %s on these series; labels: %s" % (label, ", ".join(ordered(values))))
        else:
            shown, size = [], 0
            for v in found:
                if size + len(v) > LIST_CHARS:
                    break
                shown.append(v)
                size += len(v) + 2
            rest = len(found) - len(shown)
            lines.append("%s, %d value%s: %s%s" % (label, len(found), "" if len(found) == 1 else "s", ", ".join(shown),
                                                    ", … %d more: narrow the match with a regex on %s" % (rest, label)
                                                    if rest else ""))
        return lines
    extra = extra_noise([sel])
    lines.append("Labels, with how many values each has in the window:")
    hidden = []
    for key in ordered(k for k in values if k != "__name__"):
        vals = values[key]
        if any(is_noise(key, v, extra) for v in vals[:20]):
            hidden.append("%s %d" % (key, len(vals)))
            continue
        sample = ", ".join((v if len(v) <= 60 else v[:59] + "…") for v in vals[:6])
        lines.append("  %s (%d): %s%s" % (key, len(vals), sample, ", …" if len(vals) > 6 else ""))
    if hidden:
        lines.append("  other labels: " + ", ".join(hidden))
    return lines


def label_values(lk, sel, begin, finish):
    """{label: sorted values} of the series the selector matches in the window."""
    text = sel.render()
    if not lk.match_ok() or positive(sel.filters()):
        out = {}
        for s in lk.series(text, begin, finish):
            for k, v in s.items():
                out.setdefault(k, set()).add(v)
        return {k: sorted(v) for k, v in out.items()}
    keys = lk.get("labels", {"match[]": text, "start": "%.3f" % begin, "end": "%.3f" % finish}, post=True) or []
    with ThreadPoolExecutor(4) as pool:
        lists = list(pool.map(lambda k: lk.values(k, text, begin, finish), keys))
    return dict(zip(keys, lists))


def base_name(name):
    """Histograms and summaries keep their metadata under the name without _bucket, _sum or _count."""
    return re.sub(r"_(bucket|sum|count)$", "", name)


def describe(meta, name):
    """type and help of a metric from the metadata API, or ""."""
    info = (meta.get(name) or meta.get(base_name(name)) or [{}])[0]
    kind, text = info.get("type") or "", " ".join((info.get("help") or "").split())
    if kind == "unknown" and not text:
        return ""
    return " · ".join(x for x in (kind, text[:200]) if x)


def search_names(prom, lk, match, names, window):
    regex = bool(re.search(r"[.*+?^$|()\[\]\\]", match))
    words = [w.lower() for w in re.split(r"[\s,]+", match) if w]
    try:
        pattern = re.compile(match, re.I) if regex else None
    except re.error as err:
        raise Usage("match is not a valid regex: %s" % err)
    hit = lambda n: bool(pattern.search(n)) if pattern else any(w in n.lower() for w in words)
    found, elsewhere = sorted(n for n in names if hit(n)), False
    if not found:
        found = sorted(n for n in lk.names() if hit(n))
        elsewhere = bool(found)
    if not found:
        close = difflib.get_close_matches(match, sorted(lk.names()), n=8, cutoff=0.5)
        return ["no metric name on %s %s %s%s." % (prom, "matches" if regex else "contains", match,
                                                    "; closest: " + ", ".join(close) if close else "")]
    meta = lk.get("metadata", {}) or {}
    head = "%s · %d metric name%s %s %s%s" % (prom, len(found), "" if len(found) == 1 else "s",
                                             "match" if regex else "contain", match,
                                             " (none in %s; these exist at other times)" % window if elsewhere else " (" + window + ")")
    lines = [head]
    for n in found[:60]:
        info = describe(meta, n)
        lines.append("%s%s" % (n, "  " + info[:130] if info else ""))
    if len(found) > 60:
        lines.append("… %d more: narrow the word or the regex." % (len(found) - 60))
    return lines


def rules_cmd(prom, name=None):
    data, _ = call(prom, "rules", {}, timeout=LOOKUP_TIMEOUT)
    rules = [(g.get("name", ""), r) for g in data.get("groups") or [] for r in g.get("rules") or [] if r.get("type") == "alerting"]
    if not name or name.strip().lower() in ("firing", "active"):
        return active_alerts(prom, rules)
    want = name.strip().lower()
    text = lambda r: " ".join([r.get("query") or ""] + list((r.get("annotations") or {}).values())).lower()
    hits = [(g, r) for g, r in rules if want in r.get("name", "").lower()] or \
           [(g, r) for g, r in rules if want in g.lower()] or \
           [(g, r) for g, r in rules if want in text(r)]
    if not hits:
        close = difflib.get_close_matches(name, sorted({r.get("name", "") for _, r in rules}), n=8, cutoff=0.4)
        return ["no alerting rule on %s has %s in its name, group, expression or annotations (%d rules)%s." % (
            prom, name, len(rules), "; closest: " + ", ".join(close) if close else "")]
    if len(hits) > 8:
        lines = ["%s · %d alerting rules contain %s; narrow the name:" % (prom, len(hits), name)]
        groups = {}
        for g, r in hits:
            groups.setdefault(g, []).append(r.get("name", ""))
        lines += ["  %s: %s" % (g, ", ".join(sorted(set(ns)))) for g, ns in sorted(groups.items())]
        return lines
    lines = []
    for g, r in hits:
        alerts = r.get("alerts") or []
        state = r.get("state") or ("firing" if alerts else "inactive")
        lines.append("%s · %s · group %s · %s%s" % (prom, r.get("name"), g, state,
                                                    " (%d alerts)" % len(alerts) if alerts else ""))
        lines.append("  expr: " + " ".join((r.get("query") or "").split())[:800])
        labels = label_text(sorted((r.get("labels") or {}).items()))
        lines.append("  for %s%s" % (fmt_step(r.get("duration") or 0) if r.get("duration") else "0s",
                                     " · labels: " + labels if labels else ""))
        for key in ("summary", "message", "description"):
            text = " ".join(((r.get("annotations") or {}).get(key) or "").split())
            if text:
                lines.append("  %s: %s" % (key, text[:300]))
        for a in sorted(alerts, key=lambda a: a.get("activeAt") or "", reverse=True)[:5]:
            lines.append("  " + alert_text(a))
        if len(alerts) > 5:
            lines.append("  … %d more alerts" % (len(alerts) - 5))
    return lines


def alert_text(a):
    """state, since, the labels that name the object (not the scrape target's), value."""
    raw = a.get("labels") or {}
    target = KSM_TARGET if raw.get("job", "").startswith("kubernetes-") else KSM_TARGET - {"instance"}
    labels = label_text(sorted((k, v) for k, v in raw.items()
                               if k not in ("alertname", "severity", "type", "image") and not is_noise(k, v, target)))
    since = git_time(a.get("activeAt"))
    return "%s since %s · %s · value %s" % (a.get("state"), moment(since) if since else "?", labels or "-",
                                             plain(number(a.get("value"))))


def git_time(text):
    """2026-01-15T03:30:15.123456789Z -> unix seconds."""
    if not text:
        return None
    text = re.sub(r"(\.\d{6})\d+", r"\1", text.replace("Z", "+00:00"))
    try:
        return dt.datetime.fromisoformat(text).timestamp()
    except ValueError:
        return None


def active_alerts(prom, rules):
    alerts = [(r.get("name", ""), a) for _, r in rules for a in r.get("alerts") or [] if a.get("state") in ("firing", "pending")]
    alerts.sort(key=lambda x: x[1].get("activeAt") or "", reverse=True)
    firing = sum(1 for _, a in alerts if a.get("state") == "firing")
    lines = ["%s · %d alerts firing, %d pending (%d alerting rules)" % (prom, firing, len(alerts) - firing, len(rules))]
    lines += ["%s %s" % (name, alert_text(a)) for name, a in alerts[:30]]
    if len(alerts) > 30:
        lines.append("… %d more" % (len(alerts) - 30))
    return lines


def main(argv):
    if len(argv) < 3 or argv[1] not in ("query", "series", "rules"):
        print(__doc__.split("\n\n")[1])
        return 2
    command, prom = argv[1], argv[2]
    if prom not in PROMETHEUS:
        print("prometheus must be one of %s, not %r" % (", ".join(PROMETHEUS), prom))
        return 1
    args = [None if a.strip().lower() in ("", "none", "null") else a for a in argv[3:]]
    try:
        if command == "query":
            lines = query_cmd(prom, *(args + [None] * 6)[:6])
        elif command == "series":
            lines = series_cmd(prom, *(args + [None] * 4)[:4])
        else:
            lines = rules_cmd(prom, *(args + [None])[:1])
    except Usage as err:
        print("error: %s" % err)
        return 1
    except PromError as err:
        print("\n".join(error_lines(prom, err, args[0] if command == "query" and args else "")))
        return 1
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
