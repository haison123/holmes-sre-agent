#!/usr/bin/env python3
"""The outside services prd depends on, for the Holmes toolset platform-edge: their status pages, and requests made
from the cluster through the public internet.

    edge_tools.py status PROVIDERS START
    edge_tools.py probe  URLS

An argument that is not set is "none". Times print in ICT.

status  Open and recent incidents of the providers (comma-separated, default all): cloudflare, aws, gitlab, slack,
        docker, github. START (UTC, with an offset, or now-2h; default now-2h) keeps the incidents open at any time
        since then; AWS and GitLab publish only open ones. Also the Cloudflare data centers next to our origins,
        GitLab and Docker components that are not operational, and AWS events in our regions.
probe   GET each URL (up to 6, space- or comma-separated; https:// is added to a bare host) from the holmes pod in
        APAC, without following redirects: status, connect and TLS time, time to the first byte, total time,
        and the Cloudflare data center that answered. Public hosts only.

Why: an outage at the CDN or a cloud provider looks like an application fault from inside the cluster (Kong logs
show only 499s or 5xx), and a provider's status page often posts it 20 to 30 minutes after the first errors. A
request through the CDN and the status pages tell the two apart. Standard library only (runs in the holmes
container, which reaches the internet).
"""
import datetime as dt
import http.client
import ipaddress
import json
import re
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ICT = dt.timezone(dt.timedelta(hours=7))
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; holmes-edge/1.0)"}
WHEN = re.compile(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?(Z|[+-]\d{2}:\d{2})?$")
AGO = re.compile(r"now-(\d+)([mhd])$")
UNITS = {"m": 60, "h": 3600, "d": 86400}
MAX_INCIDENTS = 5
MAX_PROBES = 6
BODY = 220   # characters of an incident update

# kind, URL, what prd uses it for
PROVIDERS = {
    "cloudflare": ("statuspage", "https://www.cloudflarestatus.com", "CDN and proxy in front of the public hosts"),
    "aws": ("aws", "https://health.aws.amazon.com/public/currentevents", "the clusters and managed services"),
    "gitlab": ("statusio", "https://status.gitlab.com/1.0/status/5b36dc6502d06804c08349f7",
               "code, CI, container images, GitOps sources"),
    "slack": ("slack", "https://slack-status.com/api/v2.0.0", "alerts and the Slack bot"),
    "docker": ("statuspage", "https://www.dockerstatus.com", "Docker Hub images"),
    "github": ("statuspage", "https://www.githubstatus.com", "release downloads"),
}
# The Cloudflare data centers in front of our origins: us-east-1 (prod-web, prod-support) and ap-southeast-1
# (prod-core, ops-hub).
CF_COLOS = ("IAD", "SIN")
AWS_REGIONS = ("ap-southeast-1", "us-east-1", "global")
AWS_STATUS = {"0": "resolved", "1": "informational", "2": "degraded", "3": "disrupted"}
CF_ERRORS = {
    "520": "the origin sent an empty or unknown answer", "521": "the origin refused the connection",
    "522": "Cloudflare could not connect to the origin in time", "523": "Cloudflare could not reach the origin",
    "524": "the origin accepted the connection but did not answer within 100 s",
    "525": "TLS handshake with the origin failed", "526": "the origin's certificate is not valid",
    "530": "the origin is unreachable through Cloudflare (DNS or tunnel)",
}


class Usage(Exception):
    pass


# --------------------------------------------------------------------------- time

def parse_time(text, now):
    if not text:
        return now - dt.timedelta(hours=2)
    m = AGO.match(text)
    if m:
        return now - dt.timedelta(seconds=int(m.group(1)) * UNITS[m.group(2)])
    m = WHEN.match(text)
    if not m:
        raise Usage("start must look like 2026-01-15T03:30:00Z, 2026-01-15T10:30:00+07:00 or now-2h")
    zone = m.group(5) if m.group(5) and m.group(5) != "Z" else "+00:00"
    return dt.datetime.fromisoformat("%sT%s:%s:%s%s" % (m.group(1), m.group(2), m.group(3), m.group(4) or "00", zone))


def iso(value):
    """Statuspage and Slack times (2026-01-15T03:30:08.918Z, 2026-01-14T12:30:08-07:00) or epoch seconds."""
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)) or str(value).isdigit():
        return dt.datetime.fromtimestamp(int(value), dt.timezone.utc)
    text = str(value).replace("Z", "+00:00")
    text = re.sub(r"\.\d+", "", text)
    try:
        return dt.datetime.fromisoformat(text)
    except ValueError:
        return None


def ict(t, ref=None):
    """ICT, with the date unless it is the same day as ref."""
    if not t:
        return "?"
    t = t.astimezone(ICT)
    if ref and t.date() == ref.astimezone(ICT).date():
        return t.strftime("%H:%M")
    return t.strftime("%Y-%m-%d %H:%M")


def clip(text, limit=BODY):
    text = " ".join(re.sub(r"<[^>]+>", " ", str(text or "")).split())
    return text if len(text) <= limit else text[:limit - 1] + "…"


# --------------------------------------------------------------------------- status pages

def fetch(url):
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=20) as resp:
        raw = resp.read()
    for encoding in ("utf-8-sig", "utf-16"):       # the AWS feed is UTF-16
        try:
            return json.loads(raw.decode(encoding))
        except (UnicodeDecodeError, ValueError):
            continue
    raise RuntimeError("not JSON")


def overlaps(start, end, since):
    """An incident open at any time since `since`."""
    return start is not None and (end is None or end >= since)


def statuspage(name, base, since, now):
    summary = fetch(base + "/api/v2/summary.json")
    incidents = fetch(base + "/api/v2/incidents.json").get("incidents", [])
    out = ["%s: %s" % (name, summary.get("status", {}).get("description", "?"))]
    shown = 0
    for inc in incidents:
        start = iso(inc.get("started_at") or inc.get("created_at"))
        end = iso(inc.get("resolved_at"))
        if not overlaps(start, end, since) or shown == MAX_INCIDENTS:
            continue
        shown += 1
        comps = [c.get("name", "") for c in inc.get("components") or []]
        line = "  - %s (%s, %s) · from %s%s" % (inc.get("name"), inc.get("impact"), inc.get("status"), ict(start, now),
                                               ", resolved %s" % ict(end, now) if end else ", open")
        posted = iso(inc.get("created_at"))
        if posted and start and (posted - start).total_seconds() >= 600:
            line += ", posted %s" % ict(posted, now)
        if comps:
            line += " · " + ", ".join(comps[:4]) + (" and %d more" % (len(comps) - 4) if len(comps) > 4 else "")
        out.append(line)
        updates = inc.get("incident_updates") or []
        if updates:
            last = updates[0]
            out.append("    last update %s (%s): %s" % (ict(iso(last.get("created_at")), now), last.get("status"),
                                                       clip(last.get("body"))))
    if not shown:
        out[0] += " · no incident since %s" % ict(since, now)
    for m in summary.get("scheduled_maintenances") or []:
        # Cloudflare maintains a few of its 300+ data centers every day: only ours matter.
        if m.get("status") == "in_progress" and (name != "cloudflare" or any(c in m.get("name", "") for c in CF_COLOS)):
            out.append("  maintenance now: %s" % m.get("name"))
    components = summary.get("components") or []
    if name == "cloudflare":
        near = []
        for colo in CF_COLOS:
            for c in components:
                if c.get("name", "").endswith("(%s)" % colo):
                    city = re.sub(r"\s*-\s*\(\w+\)$", "", c["name"]).split(",")[0]
                    near.append("%s %s %s" % (city, colo, c.get("status", "?").replace("_", " ")))
        if near:
            out.append("  data centers near our origins: " + " · ".join(near))
    else:
        down = ["%s %s" % (c.get("name"), c.get("status", "").replace("_", " ")) for c in components
                if c.get("status") not in ("operational", None) and not c.get("group")]
        if down:
            out.append("  not operational: " + " · ".join(down[:8]))
    return out


def aws(name, url, since, now):
    events = fetch(url)
    ours, others = [], set()
    for e in events:
        m = re.match(r"arn:aws:health:([a-z0-9-]*):", e.get("arn", ""))
        region = (m.group(1) if m else "") or "global"
        if region in AWS_REGIONS:
            ours.append((region, e))
        else:
            others.add(region)
    out = ["%s (%s): %s" % (name, ", ".join(AWS_REGIONS), "%d open event%s" % (len(ours), "" if len(ours) == 1 else "s")
                           if ours else "no open event")]
    for region, e in ours[:MAX_INCIDENTS]:
        log = (e.get("event_log") or [{}])[-1]
        out.append("  - %s %s: %s (%s) · since %s" % (region, e.get("service_name"), e.get("summary"),
                                                     AWS_STATUS.get(str(e.get("status")), e.get("status")),
                                                     ict(iso(e.get("date")), now)))
        out.append("    last update %s: %s" % (ict(iso(log.get("timestamp")), now), clip(log.get("message"))))
    if others:
        out.append("  %d open event%s in other regions (%s)" % (len(others), "" if len(others) == 1 else "s",
                                                              ", ".join(sorted(others))))
    return out


def statusio(name, url, since, now):
    result = fetch(url).get("result", {})
    out = ["%s: %s" % (name, (result.get("status_overall") or {}).get("status", "?"))]
    down = ["%s %s" % (c.get("name"), c.get("status")) for c in result.get("status") or []
            if c.get("status") not in ("Operational", None)]
    if down:
        out.append("  not operational: " + " · ".join(down[:8]))
    for inc in (result.get("incidents") or [])[:MAX_INCIDENTS]:
        messages = inc.get("messages") or []
        last = messages[-1] if messages else {}
        out.append("  - %s · since %s" % (inc.get("name"), ict(iso(inc.get("datetime_open")), now)))
        if last:
            out.append("    last update %s: %s" % (ict(iso(last.get("datetime")), now), clip(last.get("details"))))
    for m in (result.get("maintenance") or {}).get("active") or []:
        out.append("  maintenance now: %s" % m.get("name"))
    if len(out) == 1:
        out[0] += " · no open incident (GitLab's page lists open ones only)"
    return out


def slack(name, base, since, now):
    current = fetch(base + "/current")
    history = fetch(base + "/history")
    seen, items = set(), []
    for inc in (current.get("active_incidents") or []) + (history if isinstance(history, list) else []):
        if inc.get("id") in seen:
            continue
        seen.add(inc.get("id"))
        start, updated = iso(inc.get("date_created")), iso(inc.get("date_updated"))
        end = updated if inc.get("status") in ("resolved", "completed") else None
        if overlaps(start, end, since):
            items.append(inc)
    out = ["%s: %s" % (name, current.get("status", "?"))]
    for inc in items[:MAX_INCIDENTS]:
        services = inc.get("services")
        services = ", ".join(services) if isinstance(services, list) else str(services or "")
        out.append("  - %s (%s, %s) · from %s · %s" % (inc.get("title"), inc.get("type"), inc.get("status"),
                                                      ict(iso(inc.get("date_created")), now), services))
    if not items:
        out[0] += " · no incident since %s" % ict(since, now)
    return out


KINDS = {"statuspage": statuspage, "aws": aws, "statusio": statusio, "slack": slack}


def cmd_status(providers, start, now=None):
    now = now or dt.datetime.now(dt.timezone.utc)
    since = parse_time(start, now)
    names = [p.strip().lower() for p in (providers or "all").split(",") if p.strip()]
    if names == ["all"]:
        names = list(PROVIDERS)
    unknown = [n for n in names if n not in PROVIDERS]
    if unknown:
        raise Usage("unknown provider %s; known: %s" % (", ".join(unknown), ", ".join(PROVIDERS)))

    def one(name):
        kind, url, _ = PROVIDERS[name]
        try:
            return KINDS[kind](name, url, since, now)
        except (urllib.error.URLError, socket.timeout, RuntimeError, ValueError, KeyError, TypeError) as err:
            return ["%s: status page not read (%s)" % (name, clip(getattr(err, "reason", None) or err, 120))]

    with ThreadPoolExecutor(len(names)) as pool:
        blocks = list(pool.map(one, names))
    lines = ["Status pages at %s ICT, incidents open since %s. They trail the first errors, often by 20 to 30 "
             "minutes, so a clean page does not clear a provider: probe it too."
             % (ict(now), ict(since, now))]
    for block in blocks:
        lines.extend(block)
    return lines


# --------------------------------------------------------------------------- probes

def target(url, resolve=socket.getaddrinfo):
    """(scheme, host, port, path) of a public http(s) URL; Usage for anything else, such as an internal address."""
    url = url.strip()
    if "://" not in url:
        url = "https://" + url
    parts = urllib.parse.urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise Usage("%s: only http or https URLs" % url)
    port = parts.port or (443 if parts.scheme == "https" else 80)
    if port not in (80, 443):
        raise Usage("%s: only ports 80 and 443" % url)
    try:
        addresses = {a[4][0] for a in resolve(parts.hostname, port, proto=socket.IPPROTO_TCP)}
    except socket.gaierror as err:
        raise Usage("%s: DNS does not resolve %s (%s)" % (url, parts.hostname, err))
    if not addresses or any(not ipaddress.ip_address(a.split("%")[0]).is_global for a in addresses):
        raise Usage("%s: %s is an internal address; probe public hosts only" % (url, parts.hostname))
    path = (parts.path or "/") + ("?" + parts.query if parts.query else "")
    return parts.scheme, parts.hostname, port, path


def probe_one(url):
    """Timings and headers of one GET, or the step where it failed."""
    try:
        scheme, host, port, path = target(url)
    except Usage as err:
        return {"url": url, "error": str(err).split(": ", 1)[1]}
    conn_cls = http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
    result = {"url": "%s://%s%s" % (scheme, host, path)}
    t0 = time.monotonic()
    conn = conn_cls(host, port, timeout=10)
    try:
        conn.connect()
        result["connect_ms"] = (time.monotonic() - t0) * 1000
        conn.sock.settimeout(25)
        conn.request("GET", path, headers=dict(HEADERS, Accept="text/html,*/*"))
        resp = conn.getresponse()
        result["ttfb_ms"] = (time.monotonic() - t0) * 1000
        body = resp.read(65536)
        result.update(total_ms=(time.monotonic() - t0) * 1000, status=resp.status, bytes=len(body),
                      more=bool(resp.read(1)), server=resp.getheader("server", ""), ray=resp.getheader("cf-ray", ""),
                      cache=resp.getheader("cf-cache-status", ""), location=resp.getheader("location", ""))
    except socket.timeout:
        step = "no connection within 10 s" if "connect_ms" not in result else "connected, no answer within 25 s"
        result.update(error=step, total_ms=(time.monotonic() - t0) * 1000)
    except (OSError, http.client.HTTPException) as err:
        result.update(error=clip("%s: %s" % (type(err).__name__, err), 120), total_ms=(time.monotonic() - t0) * 1000)
    finally:
        conn.close()
    return result


def ms(value):
    return "%s ms" % format(int(round(value)), ",")


def probe_line(r):
    if "status" not in r:
        took = " after %s" % ms(r["total_ms"]) if "total_ms" in r else ""
        return "%s → %s%s" % (r["url"], r["error"], took)
    status = str(r["status"])
    parts = ["%s → %s%s" % (r["url"], status, " (%s)" % CF_ERRORS[status] if status in CF_ERRORS else "")]
    parts.append("connect+TLS %s · first byte %s · total %s" % (ms(r["connect_ms"]), ms(r["ttfb_ms"]), ms(r["total_ms"])))
    parts.append("%s%s bytes" % (format(r["bytes"], ","), "+" if r.get("more") else ""))
    if r.get("ray"):
        colo = r["ray"].rsplit("-", 1)[-1]
        parts.append("Cloudflare %s%s" % (colo, ", cache " + r["cache"] if r.get("cache") else ""))
    elif r.get("server"):
        parts.append("server " + r["server"])
    if r.get("location"):
        parts.append("redirect to " + r["location"])
    return " · ".join(parts)


def cmd_probe(urls):
    items = [u for u in re.split(r"[\s,]+", urls or "") if u]
    if not items:
        raise Usage("give one or more URLs or hosts, e.g. https://store.example.com/ api.example.net")
    if len(items) > MAX_PROBES:
        raise Usage("at most %d URLs per call" % MAX_PROBES)
    with ThreadPoolExecutor(len(items)) as pool:
        results = list(pool.map(probe_one, items))
    lines = [probe_line(r) for r in results]
    lines.append("From the holmes pod in APAC: Cloudflare answers from a nearby data center, and a 52x there means "
                 "Cloudflare could not get an answer from the origin. Compare a failing host with a healthy one on the "
                 "same origin.")
    return lines


def main(argv):
    if len(argv) < 2 or argv[1] not in ("status", "probe"):
        print(__doc__.split("\n\n")[1])
        return 2
    args = [None if a.strip().lower() in ("", "none", "null") else a for a in argv[2:]]
    try:
        lines = cmd_status(*(args + [None] * 2)[:2]) if argv[1] == "status" else cmd_probe(" ".join(a for a in args if a))
    except Usage as err:
        print("error: %s" % err)
        return 1
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
