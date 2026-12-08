#!/usr/bin/env python3
"""Past RCAs of prd incidents, for the Holmes toolset platform-rca: search them and read one.

    rca_tools.py search QUERY BEFORE [CLUSTER]
    rca_tools.py get    ID_OR_SLACK_THREAD_URL

An argument that is not set is "none". Times print in ICT.

search  The records that best match QUERY (alert name, services, hosts, symptoms, status codes, topics), at most 3,
        each with its trigger, root cause, the checks that confirm it and what it is easily confused with. BEFORE is
        the incident time T: records that started at T-30m or later are left out, so the record of the incident
        being investigated (pasted again to test, or still open) never answers itself. CLUSTER ranks records of that
        cluster first.
get     One whole record, by id or by the Slack thread it came from.

The records are Markdown files with a flat YAML front matter under rca/ of the GitLab repo
example-org/sre/holmes-sre-skills, which Holmes checks out through skillRepos (chart value, values/skill-repos.yaml)
and pulls every 5 minutes. Only merged records are here, and the repo's CI refuses a merge while a record is still
status: draft, so each one was reviewed by a person. Written for 0.18.0 (2026-11-05). Standard library only.
"""
import datetime as dt
import glob
import math
import os
import re
import sys
import unicodedata

ICT = dt.timezone(dt.timedelta(hours=7))
ROOT = os.environ.get("RCA_ROOT", "/var/holmes/skill-repos/holmes-sre-skills/current")
REPOS_DIR = os.environ.get("SKILL_REPOS_DIR", "/var/holmes/skill-repos")
WEB = os.environ.get("RCA_WEB_BASE", "https://gitlab.com/example-org/sre/holmes-sre-skills/-/blob/main/")
CUTOFF = dt.timedelta(minutes=30)
MAX_HITS = 3
MAX_GET = 8000
SECTION_LINES = 2       # bullets of "How to confirm" and "Often confused with" printed per hit
LINE = 220              # characters per printed line of a record
WHEN = re.compile(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?\s*(Z|[+-]\d{2}:?\d{2})?$")
AGO = re.compile(r"now(?:-(\d+)([mhd]))?$")
UNITS = {"m": 60, "h": 3600, "d": 86400}
# Field weights: what a later alert names (services, keywords, the alert) counts most.
WEIGHTS = {"services": 3.0, "keywords": 3.0, "alert": 3.0, "title": 2.0, "symptoms": 2.0, "trigger": 2.0,
           "root_cause": 2.0, "category": 1.0, "cluster": 1.0, "body": 1.0}
STRONG = {f for f, w in WEIGHTS.items() if w >= 2.0}
STOP = set("""
a an and are as at be by for from in into is it its of on or that the then this to was were with not no all any do
""".split())
TOKEN = re.compile(r"[a-z0-9]+(?:[-_./][a-z0-9]+)*")
FIELD = re.compile(r"^([a-z_]+):\s*(.*?)\s*$")


class Usage(Exception):
    pass


# --------------------------------------------------------------------------- text

def fold(text):
    """Lower case without diacritics: "Über Naïve Façade" -> "uber naive facade"."""
    text = unicodedata.normalize("NFKD", str(text).replace("đ", "d").replace("Đ", "D"))
    return "".join(c for c in text if not unicodedata.combining(c)).lower()


def words(text):
    """Whole words of text, folded; an identifier with hyphens (ops-kafka-connect, logs-k8s) is one word."""
    return [w for w in TOKEN.findall(fold(text)) if w not in STOP and (len(w) > 1 or w.isdigit())]


def parts(word):
    return [p for p in re.split(r"[-_./]", word) if len(p) > 1 and p not in STOP] if re.search(r"[-_./]", word) else []


def tokens(text):
    """Words of text and the parts of its identifiers: "ops-kafka-connect" also gives "ops", "kafka", "connect"."""
    out = []
    for word in words(text):
        out.append(word)
        out += parts(word)
    return out


def clip(text, limit=LINE):
    text = re.sub(r"\s+", " ", str(text)).strip()
    return text if len(text) <= limit else text[:limit - 1] + "…"


# --------------------------------------------------------------------------- time

def parse_time(text, now=None):
    now = now or dt.datetime.now(dt.timezone.utc)
    text = str(text).strip()
    m = AGO.match(text)
    if m:
        return now - dt.timedelta(seconds=int(m.group(1)) * UNITS[m.group(2)]) if m.group(1) else now
    m = WHEN.match(text)
    if not m:
        raise Usage("before must be the incident time, like 2026-01-15T10:30:00+07:00, 2026-01-15T03:30:00Z or now")
    zone = m.group(5) or "+07:00"            # a bare time in a record or from a person is ICT
    if zone == "Z":
        zone = "+00:00"
    elif ":" not in zone:
        zone = zone[:3] + ":" + zone[3:]
    return dt.datetime.fromisoformat("%sT%s:%s:%s%s" % (m.group(1), m.group(2), m.group(3), m.group(4) or "00", zone))


def ict(t):
    return t.astimezone(ICT).strftime("%Y-%m-%d %H:%M") + " ICT" if t else "?"


# --------------------------------------------------------------------------- records

def scalar(value):
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        return value[1:-1]
    return None if value in ("", "null", "~") else value


def parse_front_matter(text):
    """(fields, body) of a record. The front matter is flat YAML: key: value, inline lists [a, b], quoted strings,
    null. The repo's lint (scripts/rca_lint.py) accepts only that, so this small parser reads every merged record."""
    lines = text.split("\n")
    if not lines or lines[0].strip() != "---":
        raise ValueError("no front matter")
    fields = {}
    for i, line in enumerate(lines[1:], 1):
        if line.strip() == "---":
            return fields, "\n".join(lines[i + 1:])
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        m = FIELD.match(line)
        if not m:
            raise ValueError("line %d is not key: value" % (i + 1))
        key, value = m.group(1), re.sub(r"\s+#.*$", "", m.group(2)) if not m.group(2).startswith(("'", '"')) else m.group(2)
        if value.startswith("[") and value.endswith("]"):
            fields[key] = [v for v in (scalar(x) for x in value[1:-1].split(",")) if v]
        else:
            fields[key] = scalar(value)
    raise ValueError("front matter not closed")


BULLET = re.compile(r"^(?:[-*•]|\d+[.)])\s+")


def sections(body):
    """{folded heading: [items]} of the ## sections. An item is a bullet or numbered line with the indented lines
    that continue it, or a paragraph line."""
    out, current = {}, None
    for line in body.split("\n"):
        m = re.match(r"^##\s+(.+?)\s*$", line)
        if m:
            current = fold(m.group(1))
            out[current] = []
        elif current is None or not line.strip():
            continue
        elif BULLET.match(line.strip()) and not line[:1].isspace():
            out[current].append(BULLET.sub("", line.strip()))
        elif line[:1].isspace() and out[current]:
            out[current][-1] += " " + line.strip()
        else:
            out[current].append(line.strip())
    return out


def section(secs, name, count=SECTION_LINES):
    items = next((v for k, v in secs.items() if k.startswith(fold(name))), [])
    return [clip(item) for item in items[:count]]


def root_dir():
    """The checkout of holmes-sre-skills: RCA_ROOT, else any skill repo that has an rca/ directory."""
    if os.path.isdir(os.path.join(ROOT, "rca")):
        return ROOT
    found = sorted(glob.glob(os.path.join(REPOS_DIR, "*", "current", "rca")))
    return os.path.dirname(found[0]) if found else None


def sync_note(root):
    """When the checkout last changed (Holmes flips the current symlink on a new commit) and its commit."""
    parts = []
    try:
        parts.append("synced " + ict(dt.datetime.fromtimestamp(os.lstat(root).st_mtime, dt.timezone.utc)))
    except OSError:
        pass
    try:
        with open(os.path.join(root, ".git")) as f:       # a worktree: ".git" names its git dir
            gitdir = f.read().split("gitdir:", 1)[1].strip()
        with open(os.path.join(gitdir, "HEAD")) as f:
            head = f.read().strip()
        if re.fullmatch(r"[0-9a-f]{40}", head):
            parts.append("commit " + head[:8])
    except (OSError, IndexError):
        pass
    return ", ".join(parts)


def load(root):
    records, broken = [], []
    for path in sorted(glob.glob(os.path.join(root, "rca", "**", "*.md"), recursive=True)):
        rel = os.path.relpath(path, root)
        try:
            with open(path, encoding="utf-8") as f:
                text = f.read()
            fields, body = parse_front_matter(text)
            started = parse_time(fields.get("started_at") or "")
        except (OSError, ValueError, Usage) as err:
            broken.append("%s (%s)" % (rel, err))
            continue
        fields.setdefault("id", os.path.splitext(os.path.basename(path))[0])
        records.append({"fields": fields, "body": body, "text": text, "path": rel, "started": started,
                        "secs": sections(body)})
    return records, broken


def thread_key(url):
    """channel/p<ts> of a Slack permalink, the thread's root when the link points at a reply (?thread_ts=)."""
    url = str(url or "")
    m = re.search(r"/archives/([A-Z0-9]+)/p(\d{16})", url)
    if not m:
        return None
    reply = re.search(r"[?&]thread_ts=(\d+)\.(\d+)", url)
    return "%s/p%s" % (m.group(1), reply.group(1) + reply.group(2) if reply else m.group(2))


# --------------------------------------------------------------------------- search

def field_terms(record):
    f = record["fields"]
    out = {}
    for name in WEIGHTS:
        value = record["body"] if name == "body" else f.get(name)
        if isinstance(value, list):
            value = " ".join(value)
        out[name] = tokens(value or "")
    return out


def rank(records, query, cluster=None):
    """BM25 over the fields, each field's term counts multiplied by its weight; the parts of an identifier score too.
    A record is shown when two whole query words match, one of them in a weighted field (services, keywords, alert,
    title, symptoms, trigger, root cause), or when a whole identifier names its services, keywords or alert: one
    shared word such as "lag" or "499", or a shared part such as "logs" of logs-kong and logs-k8s, is not a
    precedent."""
    whole = list(dict.fromkeys(words(query)))
    terms = list(dict.fromkeys(tokens(query)))
    if not terms or not records:
        return []
    docs = []
    for r in records:
        per_field = field_terms(r)
        tf, length = {}, 0.0
        for name, field_words in per_field.items():
            w = WEIGHTS[name]
            length += w * len(field_words)
            for word in field_words:
                tf[word] = tf.get(word, 0.0) + w
        docs.append((r, per_field, tf, length))
    n = len(docs)
    avg = sum(d[3] for d in docs) / n or 1.0
    k1, b = 1.2, 0.75
    hits = []
    for r, per_field, tf, length in docs:
        score = 0.0
        for t in terms:
            if t not in tf:
                continue
            df = sum(1 for d in docs if t in d[2])
            idf = math.log(1 + (n - df + 0.5) / (df + 0.5))
            score += idf * tf[t] * (k1 + 1) / (tf[t] + k1 * (1 - b + b * length / avg))
        matched = [t for t in whole if t in tf]
        strong = any(t in per_field[name] for t in matched for name in STRONG)
        named = any(parts(t) and t in per_field[name] for t in matched for name in ("services", "keywords", "alert"))
        if not named and (len(matched) < 2 or not strong):
            continue
        if cluster and fold(r["fields"].get("cluster") or "") == fold(cluster):
            score *= 1.2
        hits.append((score, matched, r))
    hits.sort(key=lambda h: (-h[0], -h[2]["started"].timestamp()))
    return hits[:MAX_HITS]


def hit_lines(i, score, matched, r):
    f = r["fields"]
    flag = "" if (f.get("status") or "") == "verified" else " · NOT VERIFIED (status %s)" % (f.get("status") or "?")
    lines = ["%d. %s · %s · %s · %s · score %.1f · matched: %s%s" % (
        i, f.get("id"), ict(r["started"]), f.get("cluster") or "?", f.get("category") or "?", score,
        ", ".join(matched[:8]), flag)]
    lines.append("   Title: " + clip(f.get("title") or ""))
    lines.append("   Trigger: " + clip(f.get("trigger") or "?"))
    lines.append("   Root cause: " + clip(f.get("root_cause") or "?"))
    for label, name in (("Confirm", "How to confirm"), ("Easily confused with", "Often confused with")):
        for j, item in enumerate(section(r["secs"], name)):
            lines.append("   %s: %s" % (label if j == 0 else " " * len(label), item))
    lines.append("   Link: " + WEB + r["path"])
    return lines


def cmd_search(query, before, cluster=None, now=None):
    if not query:
        raise Usage("give the alert name, services, hosts and symptoms as query")
    if not before:
        raise Usage("before is required: the incident time T (the alert's or the question's time), not now")
    root = root_dir()
    if not root:
        return ["The RCA repo is not checked out yet (%s): no past RCA can be compared. Write \"Precedent: past "
                "RCAs could not be checked\"." % ROOT]
    t = parse_time(before, now)
    records, broken = load(root)
    usable = [r for r in records if r["started"] < t - CUTOFF]
    hits = rank(usable, query, cluster)
    head = "Past RCAs: compared %d record(s) that started before %s (%s)." % (len(usable), ict(t - CUTOFF), sync_note(root))
    out = [head]
    if not hits:
        out.append("No past RCA matches. In the answer: \"Precedent: no similar RCA (checked %d RCAs)\"."
                   % len(usable))
    for i, (score, matched, r) in enumerate(hits, 1):
        out += hit_lines(i, score, matched, r)
    if hits:
        out.append("A past RCA is a hypothesis: it matches only when its Confirm checks give the same pattern on this "
                   "incident's data. rca_get ID prints a whole record. Cite the id and link exactly as printed.")
    if broken:
        out.append("Unreadable records (skipped): " + "; ".join(broken[:5]))
    return out


def cmd_get(ref):
    if not ref:
        raise Usage("give a record id (RCA-2026-01-15-...) or the Slack thread link")
    root = root_dir()
    if not root:
        return ["The RCA repo is not checked out yet (%s)." % ROOT]
    records, _ = load(root)
    key = thread_key(ref)
    if key:
        found = [r for r in records if thread_key(r["fields"].get("slack_thread")) == key]
        if not found:
            return ["No RCA records this Slack thread yet (%d record(s) in the repo)." % len(records)]
    else:
        want = ref.strip().strip("`").lower()
        found = [r for r in records if (r["fields"].get("id") or "").lower() == want
                 or os.path.splitext(os.path.basename(r["path"]))[0].lower() == want]
        if not found:
            ids = [r["fields"].get("id") for r in records]
            return ["No RCA with id %s. Ids: %s" % (ref, ", ".join(ids[-30:]) or "none")]
    r = found[0]
    text = r["text"] if len(r["text"]) <= MAX_GET else r["text"][:MAX_GET] + "\n…(cut at %d characters)" % MAX_GET
    return ["%s · path %s · link %s" % (r["fields"].get("id"), r["path"], WEB + r["path"]), text.rstrip()]


def main(argv):
    if len(argv) < 2 or argv[1] not in ("search", "get"):
        print(__doc__.split("\n\n")[1])
        return 2
    args = [None if a.strip().lower() in ("", "none", "null") else a for a in argv[2:]]
    try:
        if argv[1] == "search":
            lines = cmd_search(*(args + [None] * 3)[:3])
        else:
            lines = cmd_get(" ".join(a for a in args if a))
    except Usage as err:
        print("error: %s" % err)
        return 1
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
