#!/usr/bin/env python3
"""Sentry (self-hosted 21.2, organization example) for the Holmes toolset platform-sentry: prd issues only.

    sentry_tools.py issues PROJECT START END QUERY
    sentry_tools.py issue  SHORT_ID START END

An argument that is not set is "none". START and END are UTC or carry an offset (2026-01-15T03:30:00Z,
2026-01-15T10:30:00+07:00); without them the window is the last 24 hours. Sentry keeps events for about 30 days: an
earlier START moves to the oldest events left, and the output says so. Times print in ICT.

issues  The issues with the most events in the window, grouped by issue (eventsv2 field=issue, so an issue whose
        title changes from event to event stays one row): short ID, project, events in the window, title, first and
        last seen on prd, a NEW flag when it first appeared on prd in the window, and the busiest hour.
issue   One issue by its short ID: title, culprit, level, status, first and last seen on prd, events per hour (per
        minute for a window of 3 hours or less, per day for one over 3 days), the releases its events came from, and
        its latest event's message or exception with the in-app frames, without breadcrumbs.

Built because the same checks through the generic sentry_request tool took several calls and jq filters, and jq
errors hid the HTTP errors behind them (see doc/benchmark). Env: SENTRY_API_TOKEN. Standard library only (runs in the
holmes container).
"""
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = "https://sentry.dev.example.com"
ORG = "example"
ICT = dt.timezone(dt.timedelta(hours=7))
# Cloudflare in front of Sentry refuses the Python-urllib user agent (error 1010).
HEADERS = {"User-Agent": "holmes-sentry-tools/1.0"}
WHEN = re.compile(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?(Z|[+-]\d{2}:\d{2})?$")
SHORT_ID = re.compile(r"[A-Z0-9][A-Z0-9-]*-[A-Z0-9]+$")
TOP = 10
# How long this instance keeps events (its cleanup setting); events-stats still answers a 31-day window per hour.
RETENTION = dt.timedelta(days=30)


class Usage(Exception):
    pass


def get(path, params=None):
    url = BASE + path + ("?" + urllib.parse.urlencode(params, doseq=True) if params else "")
    req = urllib.request.Request(url, headers=dict(HEADERS, Authorization="Bearer " + os.environ["SENTRY_API_TOKEN"]))
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as err:
            if err.code in (429, 502, 503, 504) and attempt < 2:
                time.sleep(2 ** attempt)
                continue
            detail = err.read(300).decode("utf-8", "replace")
            raise RuntimeError("Sentry HTTP %s on %s: %s" % (err.code, path, " ".join(detail.split())))
        except (urllib.error.URLError, OSError) as err:
            if attempt < 2:
                time.sleep(2 ** attempt)
                continue
            raise RuntimeError("cannot reach Sentry: %s" % getattr(err, "reason", err))


def parse_when(text):
    m = WHEN.match(text.strip())
    if not m:
        raise Usage("a time must be like 2026-01-15T03:30:00Z or 2026-01-15T10:30:00+07:00, not %r" % text)
    zone = m.group(5) if m.group(5) and m.group(5) != "Z" else "+00:00"
    return dt.datetime.fromisoformat("%s %s:%s:%s%s" % (m.group(1), m.group(2), m.group(3), m.group(4) or "00", zone))


def window(start, end):
    """(params for Sentry, start, end, note) with aware datetimes; the last 24 hours by default. A start older than the
    events Sentry keeps moves to the oldest ones left, and the note says so."""
    now = dt.datetime.now(dt.timezone.utc)
    if not start and not end:
        return {"statsPeriod": "24h"}, now - dt.timedelta(hours=24), now, None
    t1 = min(parse_when(end), now) if end else now
    t0 = parse_when(start) if start else t1 - dt.timedelta(hours=24)
    if t1 <= t0:
        raise Usage("end must be after start")
    oldest, note = now - RETENTION, None
    if t1 <= oldest:
        raise Usage("Sentry keeps events for about %d days, since %s: none are left in this window"
                    % (RETENTION.days, ict(oldest)))
    if t0 < oldest:
        note = "Sentry keeps events for about %d days: the window starts at %s, not %s" % (RETENTION.days, ict(oldest), ict(t0))
        t0 = oldest
    fmt = "%Y-%m-%dT%H:%M:%S"
    return ({"start": t0.astimezone(dt.timezone.utc).strftime(fmt), "end": t1.astimezone(dt.timezone.utc).strftime(fmt)},
            t0, t1, note)


def sentry_time(text):
    """2026-01-15T03:30:04.494927Z -> aware datetime, or None."""
    if not text:
        return None
    try:
        text = re.sub(r"\.(\d+)", lambda m: "." + (m.group(1) + "00000")[:6], text.replace("Z", "+00:00"))
        return dt.datetime.fromisoformat(text)
    except ValueError:
        return None


def ict(t, fmt="%Y-%m-%d %H:%M"):
    return t.astimezone(ICT).strftime(fmt) + " ICT" if t else "?"


def span(t0, t1):
    same_day = t0.astimezone(ICT).date() == t1.astimezone(ICT).date()
    return "%s to %s" % (ict(t0), ict(t1, "%H:%M" if same_day else "%Y-%m-%d %H:%M"))


def num(v):
    try:
        return "{:,}".format(int(v))
    except (TypeError, ValueError):
        return str(v)


def clip(text, limit=160):
    text = " ".join(str(text or "").split())
    return text if len(text) <= limit else text[:limit - 1] + "…"


def hourly(short_id, params, t0, t1):
    """[(time, count)] of an issue's prd events in the window: per hour, or per minute for 3 hours or less."""
    interval = "1m" if t1 - t0 <= dt.timedelta(hours=3) else "1h"
    body = get("/api/0/organizations/%s/events-stats/" % ORG,
               dict(params, yAxis="count()", interval=interval, query="issue:%s environment:prd" % short_id))
    rows = [(dt.datetime.fromtimestamp(t, dt.timezone.utc), (v or [{}])[0].get("count", 0)) for t, v in body.get("data") or []]
    return interval, rows


def busiest(rows, interval):
    if not rows or not any(c for _, c in rows):
        return "no events in the window"
    t, c = max(rows, key=lambda r: r[1])
    last = next((t2 for t2, c2 in reversed(rows) if c2), None)
    unit = "hour" if interval == "1h" else "minute"
    return "busiest %s %s with %s events, last events in the %s of %s" % (
        unit, ict(t), num(c), unit, ict(last, "%H:%M" if rows[-1][0] - rows[0][0] < dt.timedelta(days=1) else "%m-%d %H:%M"))


def prd_issues(ids):
    """{issue id: issue} with first and last seen on prd, in one call (the short-ID lookup gives any environment's)."""
    ids = [str(i) for i in ids if i]
    if not ids:
        return {}
    body = get("/api/0/organizations/%s/issues/" % ORG, {"group": ids, "environment": "prd"}) or []
    return {str(g.get("id")): g for g in body}


def cmd_issues(project=None, start=None, end=None, query=None):
    params, t0, t1, note = window(start, end)
    q = "environment:prd" + (" project:%s" % project if project else "") + (" " + query if query else "")
    body = get("/api/0/organizations/%s/eventsv2/" % ORG,
               dict(params, field=["issue", "project", "count()"], query=q, sort="-count", per_page=TOP))
    rows = [r for r in body.get("data") or [] if r.get("issue")][:TOP]
    lines = ["sentry prd · issues by events · %s%s%s" % (span(t0, t1), " · project " + project if project else "",
                                                          " · query " + query if query else "")] + ([note] if note else [])
    if not rows:
        return lines + ["no prd events in the window%s." % (" for this project or query" if project or query else "")]
    with ThreadPoolExecutor(5) as pool:
        found = pool.submit(prd_issues, [r.get("issue.id") for r in rows])
        stats = list(pool.map(lambda r: hourly(r["issue"], params, t0, t1), rows[:5])) + [None] * (len(rows) - 5)
        try:
            groups = found.result()
        except RuntimeError as err:
            groups = {}
            lines.append("(could not read titles and first seen: %s)" % err)
    for i, (row, stats) in enumerate(zip(rows, stats), 1):
        group = groups.get(str(row.get("issue.id"))) or {}
        first, last = sentry_time(group.get("firstSeen")), sentry_time(group.get("lastSeen"))
        new = first and first >= t0
        count = row.get("count()", row.get("count"))
        lines.append("%2d. %s · %s · %s events%s · on prd first %s, last %s" % (
            i, row["issue"], row.get("project") or row.get("project.name") or "?", num(count),
            " · NEW" if new else "", ict(first), ict(last)))
        lines.append("    %s%s" % (clip(group.get("title"), 200),
                                   " · culprit " + clip(group.get("culprit"), 80) if group.get("culprit") else ""))
        if stats:
            lines.append("    " + busiest(stats[1], stats[0]))
    if len(body.get("data") or []) >= TOP:
        lines.append("(the top %d only; add a project or query to see others)" % TOP)
    return lines


def frames_text(exc):
    """The in-app frames of an exception, innermost last, as function (file:line)."""
    frames = ((exc.get("stacktrace") or {}).get("frames") or [])
    mine = [f for f in frames if f.get("inApp")] or frames[-3:]
    return " < ".join("%s (%s:%s)" % (f.get("function") or "?", (f.get("filename") or f.get("module") or "?").split("/")[-1],
                                      f.get("lineNo") or "?") for f in reversed(mine[-5:]))


def cmd_issue(short_id, start=None, end=None):
    short_id = (short_id or "").strip().upper()
    if not SHORT_ID.match(short_id):
        raise Usage("give the issue's short ID, such as SHOP-API-4G")
    params, t0, t1, note = window(start, end)
    try:
        group = (get("/api/0/organizations/%s/shortids/%s/" % (ORG, urllib.parse.quote(short_id))) or {}).get("group") or {}
    except RuntimeError as err:
        if "HTTP 404" in str(err):
            return ["no issue %s in Sentry (organization %s)." % (short_id, ORG)]
        raise
    gid = group.get("id")
    lines = ["sentry %s · %s · %s · %s · %s" % (short_id, (group.get("project") or {}).get("slug", "?"), group.get("level", "?"),
                                               group.get("status", "?"), group.get("permalink") or "")]
    lines.append("title: " + clip(group.get("title"), 300))
    if group.get("culprit"):
        lines.append("culprit: " + clip(group.get("culprit"), 200))
    try:
        prd = (get("/api/0/issues/%s/" % gid, {"environment": "prd"}) or {}) if gid else {}
    except RuntimeError:
        prd = {}
    everywhere = "%s events, %s users in all environments" % (num(group.get("count")), num(group.get("userCount")))
    if prd.get("firstSeen"):
        lines.append("first seen on prd %s · last seen on prd %s · %s" % (
            ict(sentry_time(prd.get("firstSeen"))), ict(sentry_time(prd.get("lastSeen"))), everywhere))
    else:
        lines.append("no prd first seen; in all environments first seen %s, last seen %s · %s" % (
            ict(sentry_time(group.get("firstSeen"))), ict(sentry_time(group.get("lastSeen"))), everywhere))
    if note:
        lines.append(note)
    interval, rows = hourly(short_id, params, t0, t1)
    total = sum(c for _, c in rows)
    busy = [(t, c) for t, c in rows if c]
    if busy and t1 - t0 > dt.timedelta(days=3):
        days = {}
        for t, c in busy:
            day = t.astimezone(ICT).strftime("%m-%d")
            days[day] = days.get(day, 0) + c
        peak = max(busy, key=lambda r: r[1])
        lines.append("prd events per day (ICT), %s (%s in all, on %d day%s): %s · busiest hour %s with %s" % (
            span(t0, t1), num(total), len(days), "" if len(days) == 1 else "s",
            ", ".join("%s %s" % (d, num(c)) for d, c in sorted(days.items())),
            ict(peak[0], "%m-%d %H:%M"), num(peak[1])))
    elif busy:
        shown = busy if len(busy) <= 24 else sorted(sorted(busy, key=lambda r: -r[1])[:24])
        lines.append("prd events per %s, %s (%s in all, %s with events): %s%s" % (
            "hour" if interval == "1h" else "minute", span(t0, t1), num(total), len(busy),
            ", ".join("%s %s" % (t.astimezone(ICT).strftime("%m-%d %H:%M" if interval == "1h" else "%H:%M"), num(c))
                      for t, c in shown), "" if len(busy) <= 24 else " (the 24 busiest)"))
    else:
        lines.append("no prd events, %s." % span(t0, t1))
    if not gid:
        return lines
    try:
        releases = (get("/api/0/issues/%s/tags/release/" % gid, {"environment": "prd"}) or {}).get("topValues") or []
        if releases:
            lines.append("prd releases: " + ", ".join("%s (%s)" % (r.get("value", "?").split("+")[0], num(r.get("count")))
                                                  for r in releases[:4]))
        event = get("/api/0/issues/%s/events/latest/" % gid, {"environment": "prd"}) or {}
    except RuntimeError as err:
        return lines + ["(could not read the latest event: %s)" % err]
    tags = {t.get("key"): t.get("value") for t in event.get("tags") or []}
    lines.append("latest prd event %s · release %s · %s" % (
        ict(sentry_time(event.get("dateCreated")), "%Y-%m-%d %H:%M:%S"), (tags.get("release") or "?").split("+")[0],
        ", ".join("%s=%s" % (k, v) for k, v in sorted(tags.items()) if k not in ("environment", "release", "level"))[:200]))
    for entry in event.get("entries") or []:
        kind, data = entry.get("type"), entry.get("data") or {}
        if kind == "message":
            lines.append("message: " + clip(data.get("formatted") or data.get("message"), 600))
        elif kind == "exception":
            for exc in (data.get("values") or [])[-3:]:
                lines.append("exception: %s: %s" % (exc.get("type", "?"), clip(exc.get("value"), 400)))
                frames = frames_text(exc)
                if frames:
                    lines.append("  at " + clip(frames, 500))
    return lines


def main(argv):
    if len(argv) < 2 or argv[1] not in ("issues", "issue"):
        print(__doc__.split("\n\n")[1])
        return 2
    args = [None if a.strip().lower() in ("", "none", "null") else a for a in argv[2:]]
    try:
        lines = cmd_issues(*(args + [None] * 4)[:4]) if argv[1] == "issues" else cmd_issue(*(args + [None] * 3)[:3])
    except Usage as err:
        print("error: %s" % err)
        return 1
    except RuntimeError as err:
        print("error: %s" % err)
        return 1
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
