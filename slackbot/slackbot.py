#!/usr/bin/env python3
"""holmes-slackbot: answer questions about production in Slack threads with HolmesGPT.

The bot connects to Slack with Socket Mode (an outbound WebSocket, so it needs no ingress) and reacts to:

- an @mention of the bot in an allowed channel (MENTION_CHANNEL_IDS) by an allowed user (MENTION_USER_IDS; anyone
  when empty):
  the bot reads the thread so far, passes it to HolmesGPT with the question and answers in the thread. A bare
  @mention in a thread asks for an analysis of the thread's first message, such as an alert;
- only when WATCH_CHANNEL_IDS is set, a new top-level message in a watched channel, which starts a thread: from an
  alert bot (ALERT_BOT_IDS; firing alerts once per DEDUP_TTL_SECONDS), or, with WATCH_HUMAN_MESSAGES, from a
  person in WATCH_USER_IDS (MENTION_USER_IDS when unset; a pasted or forwarded alert, or a question). The answer goes in that thread. The
  Slack app then also needs the message.channels and message.groups events.

- "@<bot> CREATE RCA" in a thread, when RCA_GITLAB_TOKEN is set: Holmes drafts an RCA record of the thread's
  incident (skill rca-draft of the holmes-sre-skills repo) and the bot opens or updates a merge request with it in
  RCA_GITLAB_PROJECT. Once a person reviews and merges it, the platform-rca tools find it.

Investigations run on worker threads; Slack events are acknowledged immediately.
Dependencies: slack_sdk. Python 3.9+.
"""
import json
import logging
import os
import queue
import re
import signal
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Dict, List, Optional, Pattern, Set, Tuple

from slack_sdk.errors import SlackApiError
from slack_sdk.http_retry.builtin_handlers import RateLimitErrorRetryHandler
from slack_sdk.socket_mode import SocketModeClient
from slack_sdk.socket_mode.request import SocketModeRequest
from slack_sdk.socket_mode.response import SocketModeResponse
from slack_sdk.web import WebClient

SLACK_MAX_CHARS = 3800           # a plain mrkdwn text message (fallback)
MARKDOWN_MAX_CHARS = 11500       # markdown_text takes up to 12,000 characters
# Errors after which a markdown_text post is retried as mrkdwn text (an older workspace or API).
MARKDOWN_FALLBACK = {"invalid_arguments", "invalid_arg_name", "markdown_text_conflict", "not_allowed_token_type"}
ALERT_TEXT_MAX_CHARS = 6000
THREAD_MESSAGE_MAX_CHARS = 2000
THREAD_PAGE_SIZE = 200          # conversations.replies; internal apps keep the 1000 cap and Tier 3 rate limit
THREAD_MAX_PAGES = 5
MAX_REPLY_MESSAGES = 4
ICT = timezone(timedelta(hours=7))   # Asia/Ho_Chi_Minh, no daylight saving

# Sent as additional_system_prompt with every request (override with HOLMES_STYLE), followed by day_list().
# Same shape as the holmes-chat client, adapted to Slack, which renders neither Markdown tables nor headings
# (md_to_slack turns headings into bold lines).
DEFAULT_STYLE = (
    "Reply in English unless the question itself is written in another language; alerts and logs in the "
    "thread do not count. The answer is posted in a Slack thread for engineers: lean and easy to scan, no "
    "preface, and never mention skills, tools or how you investigated. Start with a conclusion of 1-3 lines, "
    "then the evidence as short bullets, without source tags in brackets, \"(inferred)\" marks or tool names, "
    "then what you did not check, then next steps if there are "
    "any. If a fetched skill defines answer sections, use them exactly as written. Slack renders the answer as "
    "Markdown: put in **bold** the facts an engineer acts on (whether it is over, the trigger, the numbers that "
    "matter); put in `code` every identifier (service, pod, node, image tag, commit id, metric, index, host); "
    "add at most one short ``` block, only for a log line or a query that is the evidence. A table only for 3 or "
    "more rows of the same fields. Keep it under about 25 lines. Do not embed graphs (<< >>). Do not restate the "
    "question. Engineers read times in ICT (GMT+7), as Slack shows them: write every time in ICT, converting the UTC "
    "times tools and logs print (09:59:05Z is 16:59:05), and never write a UTC time. When the answer leans on a past "
    "RCA, say so in one line \"Precedent: [id](link)\" with the id and link the tool printed."
)
# A bare @mention in a thread.
THREAD_QUESTION = ("Analyze the thread's first message: what happened, why, what it affected, and whether it is "
                   "still going on.")

# "@<bot> CREATE RCA" in a thread opens an MR in the agent's skills repo. Holmes writes the record from the thread
# with skill rca-draft (holmes-sre-skills repo), the bot checks its shape, forces status: draft and the thread link,
# and commits it on a branch per thread with an MR. The repo's CI refuses a merge while a record is draft, so only
# a record a person reviewed reaches the platform-rca tools.
_CREATE_RCA = re.compile(r"create\s+rca\b[\s:.\-]*", re.IGNORECASE)
RCA_STYLE = (
    "Write in English. Answer with exactly one Markdown document, the RCA record that the skill rca-draft "
    "defines: it starts with the line ---, nothing comes before or after it, and it is not inside a code fence. Never "
    "mention skills or tools. Write every time in ICT (GMT+7) with its date."
)
RCA_ID = re.compile(r"^RCA-(\d{4})-\d{2}-\d{2}-[a-z0-9]+(?:-[a-z0-9]+)*$")
RCA_REQUIRED = ("id", "title", "started_at", "cluster", "services", "keywords", "category", "trigger", "root_cause")
RCA_SECTIONS = ("Signals", "How to confirm", "Often confused with")
RCA_MESSAGE_MAX_CHARS = 4000     # a Holmes answer is up to about 2,200 characters, a person's correction is short
RCA_DRAFT_MAX_CHARS = 2500       # of a rejected draft posted back for a manual MR

log = logging.getLogger("holmes-slackbot")


# --------------------------------------------------------------------------- config

def _env(env: Dict[str, str], name: str, default: str = "") -> str:
    return env.get(name, default).strip()


def _env_int(env: Dict[str, str], name: str, default: int) -> int:
    raw = _env(env, name)
    return int(raw) if raw else default


def _env_bool(env: Dict[str, str], name: str, default: bool) -> bool:
    raw = _env(env, name).lower()
    return default if not raw else raw in ("1", "true", "yes", "on")


def _env_set(env: Dict[str, str], name: str) -> Set[str]:
    return {item.strip() for item in _env(env, name).split(",") if item.strip()}


@dataclass
class Config:
    slack_bot_token: str
    slack_app_token: str
    slack_api_base: str
    holmes_url: str
    holmes_api_key: str
    holmes_model: str
    holmes_model_deep: str
    holmes_timeout: int
    holmes_style: str
    watch_channels: Set[str]
    alert_bot_ids: Set[str]
    mention_channels: Set[str]
    mention_users: Set[str]
    watch_humans: bool
    watch_users: Set[str]
    enable_mentions: bool
    severities: Tuple[str, ...]
    skip_pattern: Pattern[str]
    dedup_ttl: int
    max_per_hour: int
    workers: int
    queue_max: int
    thread_history: int
    reactions: bool
    progress: bool
    progress_seconds: int
    holmes_idle: int
    dry_run: bool
    port: int
    shutdown_grace: int
    rca_gitlab_url: str
    rca_gitlab_token: str
    rca_project: str
    rca_target_branch: str

    @classmethod
    def from_env(cls, env: Optional[Dict[str, str]] = None) -> "Config":
        env = dict(os.environ) if env is None else env
        watch = _env_set(env, "WATCH_CHANNEL_IDS")
        cfg = cls(
            slack_bot_token=_env(env, "SLACK_BOT_TOKEN"),
            slack_app_token=_env(env, "SLACK_APP_TOKEN"),
            slack_api_base=_env(env, "SLACK_API_BASE", "https://slack.com/api/"),
            holmes_url=_env(env, "HOLMES_URL", "http://holmesgpt-holmes.holmesgpt.svc").rstrip("/"),
            holmes_api_key=_env(env, "HOLMES_API_KEY"),
            holmes_model=_env(env, "HOLMES_MODEL", "deepseek-flash"),
            holmes_model_deep=_env(env, "HOLMES_MODEL_DEEP", "deepseek-pro"),
            holmes_timeout=_env_int(env, "HOLMES_TIMEOUT_SECONDS", 900),
            holmes_style=_env(env, "HOLMES_STYLE", DEFAULT_STYLE),
            watch_channels=watch,
            alert_bot_ids=_env_set(env, "ALERT_BOT_IDS"),
            # Slack only sends app_mention from channels the bot was invited to, so "*" means those channels.
            mention_channels=_env_set(env, "MENTION_CHANNEL_IDS") or set(watch) or {"*"},
            mention_users=_env_set(env, "MENTION_USER_IDS"),
            watch_humans=_env_bool(env, "WATCH_HUMAN_MESSAGES", False),
            # Mentions can be open to anyone while only a few people's new messages start an investigation
            # without a mention: a channel's every message would otherwise be one.
            watch_users=_env_set(env, "WATCH_USER_IDS") or _env_set(env, "MENTION_USER_IDS"),
            enable_mentions=_env_bool(env, "ENABLE_MENTIONS", True),
            severities=tuple(s.strip().lower() for s in _env(env, "SEVERITIES", "critical,warning").split(",") if s.strip()),
            skip_pattern=re.compile(_env(env, "SKIP_PATTERN", r"\[RESOLVED"), re.IGNORECASE),
            dedup_ttl=_env_int(env, "DEDUP_TTL_SECONDS", 4 * 3600),
            max_per_hour=_env_int(env, "MAX_INVESTIGATIONS_PER_HOUR", 30),
            workers=_env_int(env, "WORKERS", 2),
            queue_max=_env_int(env, "QUEUE_MAX", 50),
            thread_history=_env_int(env, "THREAD_HISTORY_MESSAGES", 30),
            reactions=_env_bool(env, "REACTIONS", True),
            progress=_env_bool(env, "PROGRESS", True),
            progress_seconds=_env_int(env, "PROGRESS_SECONDS", 20),
            holmes_idle=_env_int(env, "HOLMES_IDLE_SECONDS", 300),
            dry_run=_env_bool(env, "DRY_RUN", False),
            port=_env_int(env, "PORT", 8080),
            shutdown_grace=_env_int(env, "SHUTDOWN_GRACE_SECONDS", 600),
            # CREATE RCA: off without a token. A project access token of the RCA repo (Developer, api); it never
            # reaches the holmes pod, whose bash tool can read its env.
            rca_gitlab_url=_env(env, "RCA_GITLAB_URL", "https://gitlab.com").rstrip("/"),
            rca_gitlab_token=_env(env, "RCA_GITLAB_TOKEN"),
            rca_project=_env(env, "RCA_GITLAB_PROJECT", "example-org/sre/holmes-sre-skills"),
            rca_target_branch=_env(env, "RCA_TARGET_BRANCH", "main"),
        )
        if not cfg.slack_api_base.endswith("/"):
            cfg.slack_api_base += "/"
        missing = [name for name, value in (("SLACK_BOT_TOKEN", cfg.slack_bot_token), ("SLACK_APP_TOKEN", cfg.slack_app_token),
                                             ("HOLMES_API_KEY", cfg.holmes_api_key)) if not value]
        if missing:
            raise ValueError("missing required env: " + ", ".join(missing))
        if not cfg.watch_channels and not cfg.enable_mentions:
            raise ValueError("nothing to do: set WATCH_CHANNEL_IDS or ENABLE_MENTIONS=true")
        return cfg


# --------------------------------------------------------------------------- bookkeeping

class Metrics:
    COUNTERS = {
        "events_received": "Slack events received over Socket Mode.",
        "alerts_seen": "Top-level alert-bot messages in watched channels.",
        "alerts_skipped": "Alert messages skipped by SKIP_PATTERN or the severity filter.",
        "alerts_deduplicated": "Alert messages skipped because they were investigated within DEDUP_TTL_SECONDS.",
        "threads_seen": "Top-level messages by people in watched channels that were investigated (WATCH_HUMAN_MESSAGES).",
        "mentions_received": "@mentions of the bot.",
        "mentions_rejected": "@mentions in channels outside MENTION_CHANNEL_IDS or by users outside MENTION_USER_IDS.",
        "jobs_queued": "Investigations queued.",
        "jobs_dropped_queue_full": "Investigations dropped because the queue was full.",
        "rate_limited": "Investigations refused by MAX_INVESTIGATIONS_PER_HOUR.",
        "investigations_ok": "Investigations that returned an analysis.",
        "investigations_failed": "Investigations that failed or timed out.",
        "slack_posts_ok": "Replies posted to Slack.",
        "slack_posts_failed": "Slack replies that failed.",
        "progress_updates": "Edits of the progress message while Holmes works.",
        "rca_drafts": "CREATE RCA requests that opened or updated a merge request.",
        "rca_failed": "CREATE RCA requests that failed: Holmes, an invalid draft or GitLab.",
    }

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters = {name: 0 for name in self.COUNTERS}
        self.queue_depth: Callable[[], int] = lambda: 0
        self.connected: Callable[[], bool] = lambda: False

    def inc(self, name: str, n: int = 1) -> None:
        with self._lock:
            self._counters[name] += n

    def get(self, name: str) -> int:
        with self._lock:
            return self._counters[name]

    def render(self) -> str:
        lines = []
        with self._lock:
            for name, help_text in self.COUNTERS.items():
                metric = f"holmes_slackbot_{name}_total"
                lines += [f"# HELP {metric} {help_text}", f"# TYPE {metric} counter", f"{metric} {self._counters[name]}"]
        lines += ["# HELP holmes_slackbot_queue_depth Investigations waiting in the queue.",
                  "# TYPE holmes_slackbot_queue_depth gauge", f"holmes_slackbot_queue_depth {self.queue_depth()}",
                  "# HELP holmes_slackbot_socket_connected 1 when the Socket Mode connection is up.",
                  "# TYPE holmes_slackbot_socket_connected gauge", f"holmes_slackbot_socket_connected {int(self.connected())}"]
        return "\n".join(lines) + "\n"


class Deduper:
    """Remembers keys for `ttl` seconds."""

    def __init__(self, ttl: int, clock: Callable[[], float] = time.monotonic) -> None:
        self.ttl = ttl
        self.clock = clock
        self._expires: Dict[str, float] = {}
        self._lock = threading.Lock()

    def claim(self, keys: List[str]) -> List[str]:
        """Return the keys not seen within ttl and mark them as seen."""
        now = self.clock()
        with self._lock:
            for key in [k for k, exp in self._expires.items() if exp <= now]:
                del self._expires[key]
            new = [k for k in dict.fromkeys(keys) if k not in self._expires]
            for key in new:
                self._expires[key] = now + self.ttl
            return new

    def release(self, keys: List[str]) -> None:
        with self._lock:
            for key in keys:
                self._expires.pop(key, None)


class RateLimiter:
    """At most `per_hour` events in any sliding hour; 0 disables the limit."""

    def __init__(self, per_hour: int, clock: Callable[[], float] = time.monotonic) -> None:
        self.per_hour = per_hour
        self.clock = clock
        self._events: deque = deque()
        self._lock = threading.Lock()

    def allow(self) -> bool:
        if self.per_hour <= 0:
            return True
        now = self.clock()
        with self._lock:
            while self._events and self._events[0] <= now - 3600:
                self._events.popleft()
            if len(self._events) >= self.per_hour:
                return False
            self._events.append(now)
            return True


# --------------------------------------------------------------------------- reading Slack messages

_STATUS_RE = re.compile(r"\[(FIRING|RESOLVED)(?::\d+)?\]\s*(?:\[([A-Za-z]+)\])?", re.IGNORECASE)
_FINGERPRINT_RE = re.compile(r"fp:([0-9a-f]{16})")
_SLACK_REF = re.compile(r"<([^<>|]+)(?:\|([^<>]*))?>")
_DEEP_PREFIX = re.compile(r"pro\s*:\s*", re.IGNORECASE)


def slack_to_plain(text: str) -> str:
    """Slack's encoding in event text (<url|label>, <@U1>, <#C1|name>, <!here>, &amp;) as plain text."""
    def ref(match: "re.Match[str]") -> str:
        target, label = match.group(1), match.group(2)
        if target[0] in "@#":
            return target[0] + (label or target[1:]).lstrip("@#")
        if target[0] == "!":
            return label or "@" + target[1:].split("^")[0]
        return f"{label} ({target})" if label and label != target else target
    return _SLACK_REF.sub(ref, text).replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")


def ts_key(ts: str) -> Tuple[int, int]:
    """Slack ts ("1700000000.000100") as an exactly ordered pair."""
    seconds, _, micros = (ts or "0").partition(".")
    return int(seconds or 0), int(micros or 0)


def ict(ts: str) -> str:
    return datetime.fromtimestamp(ts_key(ts)[0], ICT).strftime("%Y-%m-%d %H:%M")


def day_list(now: Optional[datetime] = None) -> str:
    """Holmes gives the model the UTC date without a weekday. Same line as the holmes-chat client: without it, a
    Slack copy dated "Friday [4:56 PM]" can be read as minutes ago rather than days ago."""
    now = (now or datetime.now(timezone.utc)).astimezone(ICT)
    days = ", ".join((now - timedelta(days=i)).strftime("%a %Y-%m-%d") for i in range(1, 8))
    return (f"Asked on {now:%A %Y-%m-%d %H:%M} ICT ({now.astimezone(timezone.utc):%H:%M} UTC). "
            f"The 7 days before (ICT): {days}.")


def message_text(message: dict) -> str:
    """Readable text of a Slack message: its text, its attachments (Alertmanager: title, text, fields; uptime
    monitors such as UptimeRobot: blocks inside the coloured attachment) and its blocks. Buttons and other inputs
    are left out."""
    parts: List[str] = []

    def add(value: object) -> None:
        if isinstance(value, str):
            value = value.strip()
            if value and value not in parts:
                parts.append(value)

    def walk_blocks(node: object) -> None:
        if isinstance(node, dict):
            if node.get("type") == "actions":
                return  # buttons, menus
            if node.get("type") in ("mrkdwn", "plain_text"):
                add(node.get("text"))
            for value in node.values():
                if isinstance(value, (dict, list)):
                    walk_blocks(value)
        elif isinstance(node, list):
            for item in node:
                walk_blocks(item)

    add(message.get("text"))
    for attachment in message.get("attachments") or []:
        before = len(parts)
        for key in ("pretext", "title", "text"):
            add(attachment.get(key))
        for fld in attachment.get("fields") or []:
            title, value = fld.get("title", ""), fld.get("value", "")
            add(f"{title}: {value}" if title else value)
        walk_blocks(attachment.get("blocks") or [])
        if len(parts) == before:
            add(attachment.get("fallback"))
    walk_blocks(message.get("blocks") or [])
    return "\n".join(parts)


@dataclass
class AlertInfo:
    status: Optional[str]
    severity: Optional[str]
    fingerprints: List[str]
    title_key: str


def parse_alert(text: str) -> AlertInfo:
    status = severity = None
    match = _STATUS_RE.search(text)
    if match:
        status = match.group(1).upper()
        severity = match.group(2).lower() if match.group(2) else None
    first_line = next((line.strip() for line in text.splitlines() if line.strip()), "")
    title_key = re.sub(r"\s+", " ", re.sub(r"\[(FIRING|RESOLVED):\d+\]", r"[\1]", first_line, flags=re.IGNORECASE))[:200]
    return AlertInfo(status, severity, sorted(set(_FINGERPRINT_RE.findall(text))), title_key)


def clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit] + "\n…(truncated)"


# Credentials that must never reach Slack or the log, whatever the model was led to print: the holmes bash tool
# can read the holmes pod env and ServiceAccount token, and a thread or a log line can carry instructions.
# Slack, GitLab, OpenAI-style (DeepSeek, OpenRouter) and AWS keys, JWTs, private keys; the bot's own secrets by value.
_SECRET_RE = re.compile(
    r"\bxox[a-z]-[A-Za-z0-9-]{10,}|\bxapp-\d-[A-Za-z0-9-]{10,}"
    r"|\bgl(?:pat|dt|rt|ptt|cbt|imt|agent|ffct|soat|ft|oas)-[A-Za-z0-9_.\-]{20,}"
    r"|\bsk-[A-Za-z0-9_\-]{20,}|\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"
    r"|\beyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}"
    r"|-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|\Z)")
REDACTED = "[redacted]"


def redact(text: str, secrets: Tuple[str, ...] = ()) -> Tuple[str, int]:
    """Text with credentials replaced by REDACTED, and how many were replaced."""
    count = 0
    for secret in secrets:
        if len(secret) >= 8 and secret in text:
            count += text.count(secret)
            text = text.replace(secret, REDACTED)
    text, found = _SECRET_RE.subn(REDACTED, text)
    return text, count + found


@dataclass
class ThreadMessage:
    ts: str
    role: str                      # "alert" (another bot), "holmes" (this bot) or "user"
    text: str


# A date and time as alert bots print them: day first (23-01-2026 03:30:07) or ISO (2026-01-23 03:30), with an
# optional AM/PM or zone after it. Some alerts print UTC on a 12-hour clock without AM/PM (03:30 for 15:30 UTC,
# 22:30 ICT); a model that reads that as ICT investigates the wrong night. Listing the readings is arithmetic, so
# the bot does it; which one is right, only the data can say.
_ALERT_TIME = re.compile(
    r"(?<![\d.:/-])(?:(?P<d>\d{1,2})[-/.](?P<mo>\d{1,2})[-/.](?P<y>\d{4})|(?P<y2>\d{4})-(?P<mo2>\d{1,2})-(?P<d2>\d{1,2}))"
    r"[ T,]+(?P<h>\d{1,2}):(?P<mi>\d{2})(?::(?P<s>\d{2}))?(?:[.,]\d+)?(?![\d:])"
    r"(?:\s*(?P<ampm>[ap]\.?m\b\.?)|\s*(?P<zone>z\b|utc\b|gmt\b|ict\b|[+-]\d{2}:?\d{2}))?", re.IGNORECASE)
MAX_ALERT_TIMES = 3
READING_SLACK = timedelta(minutes=5)   # a bot posts within seconds of its window; clocks may drift a little


def time_readings(text: str, posted_ts: str, where: str) -> str:
    """The possible readings in ICT of the zoneless times an alert printed in text (with seconds, or two or more),
    latest first, without those later than the posting time: as ICT, as UTC, and on a 12-hour clock without AM/PM
    also 12 hours apart. "" when there is none."""
    found: List[Tuple[datetime, bool, bool]] = []     # (time as written, 24-hour by AM/PM, has seconds)
    for m in _ALERT_TIME.finditer(text or ""):
        if m.group("zone"):
            continue                                    # explicit zone: nothing to guess
        g = m.groupdict()
        y, mo, d = (g["y"], g["mo"], g["d"]) if g["y"] else (g["y2"], g["mo2"], g["d2"])
        h = int(g["h"])
        if g["ampm"]:
            if not 1 <= h <= 12:
                continue
            h = h % 12 + (12 if g["ampm"].lower().startswith("p") else 0)
        try:
            when = datetime(int(y), int(mo), int(d), h, int(g["mi"]), int(g["s"] or 0))
        except ValueError:
            continue
        item = (when, bool(g["ampm"]), g["s"] is not None)
        if item not in found:
            found.append(item)
        if len(found) == MAX_ALERT_TIMES:
            break
    if not found or (len(found) < 2 and not found[0][2]):
        return ""       # one time without seconds: typed by a person (people write ICT), not printed by an alert
    twelve = all(not ampm and 1 <= t.hour <= 12 for t, ampm, _ in found)
    shifts = [("ICT", 0, False), ("UTC", 0, True)]
    if twelve:
        shifts += [("ICT on a 12-hour clock", 12, False), ("UTC on a 12-hour clock", 12, True)]
    posted = datetime.fromtimestamp(ts_key(posted_ts)[0], ICT)
    readings = []
    for label, hours, utc in shifts:
        times, last = [], None
        for t, _, _ in found:
            if hours:
                t = t.replace(hour=0) if t.hour == 12 else t + timedelta(hours=12)   # 12:30 is also 00:30
            t = t.replace(tzinfo=timezone.utc if utc else ICT).astimezone(ICT)
            while last and t < last:                       # a window across midnight
                t += timedelta(days=1)
            times.append(t)
            last = t
        if max(times) <= posted + READING_SLACK:
            readings.append((times, label))
    if not readings:
        return ""
    def span(times: List[datetime]) -> str:
        # In the form the tools take: a model that converts the readings to UTC itself can get one wrong.
        out = [t.strftime("%Y-%m-%dT%H:%M:%S+07:00") for t in times]
        return (" to " if len(times) == 2 else ", ").join(out)

    readings.sort(key=lambda r: r[0][0], reverse=True)
    day_first = any(t.day <= 12 and t.month <= 12 and t.day != t.month for t, _, _ in found)
    return (f"The times in {where} carry no zone. Alerts print ICT or UTC, some on a 12-hour clock without AM/PM, "
            f"and a pasted alert can be older than its post. Their readings, latest first, in ICT as the tools take "
            f"them, without those after the post at {posted:%Y-%m-%d %H:%M} ICT"
            + (" (dates read day first)" if day_first else "") + ":\n"
            + "\n".join(f"- {span(times)} if {label}" for times, label in readings) + "\n"
            "Before investigating, count what the alert counts in each window, in one turn, passing these times to the "
            "tools as written, and keep the reading whose count matches the alert's numbers (conventions, Incident "
            "time).")


def transcript_lines(transcript: List[ThreadMessage], omitted: int = 0, limit: int = THREAD_MESSAGE_MAX_CHARS) -> List[str]:
    lines = [f"[{ict(m.ts)}] [{m.role}] {clip(m.text, max(ALERT_TEXT_MAX_CHARS, limit) if i == 0 else limit)}"
             for i, m in enumerate(transcript)]   # the first message, often an alert, may be long
    if omitted:
        lines.insert(1, f"(... {omitted} earlier replies left out ...)")
    return lines


def mention_prompt(question: str, asked_ts: str, transcript: List[ThreadMessage], omitted: int = 0) -> str:
    if not transcript:
        readings = time_readings(question, asked_ts, "the message")
        return f"Question asked in Slack at {ict(asked_ts)} ICT:\n{question}" + (f"\n\n{readings}" if readings else "")
    lines = transcript_lines(transcript, omitted)
    readings = time_readings(transcript[0].text, transcript[0].ts, "the thread's first message")
    return (
        "A question asked in a Slack thread. The thread before it, oldest first, with each message's time in ICT; "
        "[alert] is a message from an alert bot, [holmes] one of your earlier answers:\n" + "\n".join(lines) + "\n\n"
        f"Question asked at {ict(asked_ts)} ICT: {question}\n"
        "Answer it, and investigate with your tools when the thread does not already answer it. Times inside a "
        "message belong to the event: a date written there wins over the posting time, which is later for a "
        "pasted or shared alert. "
        + (readings or "A time without a zone can be ICT or UTC, also on a 12-hour clock: check it against the data "
                       "(conventions, Incident time).")
    )


def rca_prompt(link: str, notes: str, user: str, asked_ts: str, transcript: List[ThreadMessage], omitted: int = 0) -> str:
    """CREATE RCA: the whole thread, each message up to RCA_MESSAGE_MAX_CHARS, and the rules that keep the draft to
    what the thread established."""
    return (
        f"CREATE RCA. Write the RCA record of the incident discussed in this Slack thread, with skill rca-draft.\n"
        f"Thread link: {link}\nRequested at {ict(asked_ts)} ICT by Slack user {user or 'unknown'}.\n"
        + (f"Notes from the requester (they override the thread): {notes}\n" if notes else "")
        + "The thread, oldest first, with each message's time in ICT; [alert] is a message from an alert bot, [holmes] "
        "one of your earlier answers, [user] a person:\n" + "\n".join(transcript_lines(transcript, omitted, RCA_MESSAGE_MAX_CHARS))
        + "\n\nUse only what the thread established; what a person wrote overrides a Holmes answer, a later answer an "
        "earlier one. Do not investigate again: the only tools to call are rca_get with the thread link and "
        "rca_search. Answer with the record only."
    )


def _front_matter_bounds(record: str) -> Tuple[int, int]:
    """Line indexes of the opening and closing --- of the front matter, or (-1, -1)."""
    lines = record.split("\n")
    if not lines or lines[0].strip() != "---":
        return -1, -1
    end = next((i for i, line in enumerate(lines[1:], 1) if line.strip() == "---"), -1)
    return (0, end) if end > 0 else (-1, -1)


def extract_record(text: str) -> str:
    """The record in an answer: inside a ```markdown fence if the model added one, else from the first --- line."""
    text = strip_skill_banner(text or "").strip()
    fenced = re.search(r"```[a-zA-Z]*[ \t]*\n(---[ \t]*\n.*?)\n```", text, re.S)
    if fenced:
        text = fenced.group(1)
    else:
        start = re.search(r"(?m)^---[ \t]*$", text)
        if not start:
            return ""
        text = text[start.start():]
    return text.strip() + "\n"


def record_fields(record: str) -> Dict[str, str]:
    """The front matter's key: value lines, values as written (lists stay "[a, b]", quotes are dropped)."""
    start, end = _front_matter_bounds(record)
    out = {}
    for line in record.split("\n")[start + 1:end] if end > 0 else []:
        m = re.match(r"^([a-z_]+):\s*(.*?)\s*$", line)
        if m:
            value = m.group(2)
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            out[m.group(1)] = value
    return out


def set_field(record: str, key: str, value: str) -> str:
    """Replace key's line in the front matter, or add it before the closing ---."""
    start, end = _front_matter_bounds(record)
    if end < 0:
        return record
    lines = record.split("\n")
    for i in range(start + 1, end):
        if re.match(rf"^{re.escape(key)}:", lines[i]):
            lines[i] = f"{key}: {value}"
            return "\n".join(lines)
    lines.insert(end, f"{key}: {value}")
    return "\n".join(lines)


def check_record(text: str, link: str) -> Tuple[str, Dict[str, str], List[str]]:
    """(record, its fields, problems) of a draft: status forced to draft and slack_thread to the thread's link,
    since the bot knows them better than the model. The repo's CI runs the full checks."""
    record = extract_record(text)
    if not record or _front_matter_bounds(record)[1] < 0:
        return record, {}, ["no front matter (the draft must start with a --- line)"]
    record = set_field(set_field(record, "status", "draft"), "slack_thread", link)
    fields = record_fields(record)
    problems = [f"missing field `{key}`" for key in RCA_REQUIRED if not fields.get(key) or fields[key] in ("[]", "null")]
    if fields.get("id") and not RCA_ID.match(fields["id"]):
        problems.append(f"id `{fields['id']}` does not match RCA-YYYY-MM-DD-short-name")
    body = record.split("\n", _front_matter_bounds(record)[1] + 1)[-1]
    problems += [f"missing section `## {name}`" for name in RCA_SECTIONS if not re.search(rf"(?m)^##\s+{name}\b", body)]
    return record, fields, problems


# --------------------------------------------------------------------------- gitlab

class GitLabError(Exception):
    pass


class GitLabClient:
    """The few GitLab REST calls CREATE RCA needs, with a project access token (header PRIVATE-TOKEN)."""

    def __init__(self, base_url: str, token: str, project: str, target_branch: str, timeout: float = 20.0) -> None:
        self.api = f"{base_url.rstrip('/')}/api/v4/projects/{urllib.parse.quote(project, safe='')}"
        self.token, self.target, self.timeout = token, target_branch, timeout

    def _call(self, method: str, path: str, query: Optional[dict] = None, body: Optional[dict] = None,
              missing_ok: bool = False):
        url = self.api + path + ("?" + urllib.parse.urlencode(query) if query else "")
        req = urllib.request.Request(url, method=method, data=json.dumps(body).encode() if body is not None else None,
                                     headers={"PRIVATE-TOKEN": self.token, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode() or "null")
        except urllib.error.HTTPError as err:
            if missing_ok and err.code == 404:
                return None
            detail = err.read()[:200].decode(errors="replace")
            raise GitLabError(f"{method} {path}: HTTP {err.code} {detail}") from None
        except (OSError, ValueError) as err:
            raise GitLabError(f"{method} {path}: {err}") from None

    def has_file(self, path: str, ref: str) -> bool:
        return self._call("GET", f"/repository/files/{urllib.parse.quote(path, safe='')}", {"ref": ref},
                          missing_ok=True) is not None

    def has_branch(self, branch: str) -> bool:
        return self._call("GET", f"/repository/branches/{urllib.parse.quote(branch, safe='')}", missing_ok=True) is not None

    def added_files(self, branch: str) -> List[str]:
        diff = self._call("GET", "/repository/compare", {"from": self.target, "to": branch}) or {}
        return [d.get("new_path", "") for d in diff.get("diffs") or [] if d.get("new_file")]

    def save_record(self, record: str, rca_id: str, title: str, branch: str, link: str, user: str) -> Tuple[dict, str]:
        """Commit the record on branch (from the target branch when new) and return (open MR, "create" or
        "update"). A later CREATE RCA in the same thread updates the same branch and MR; when the id changed, the file
        the branch had added under the old id goes."""
        path = f"rca/{RCA_ID.match(rca_id).group(1)}/{rca_id}.md"
        exists = self.has_branch(branch)
        ref = branch if exists else self.target
        actions = [{"action": "delete", "file_path": old} for old in (self.added_files(branch) if exists else [])
                   if old != path and old.startswith("rca/") and old.endswith(".md")]
        action = "update" if self.has_file(path, ref) else "create"
        actions.append({"action": action, "file_path": path, "content": record})
        commit = {"branch": branch, "commit_message": f"rca: {rca_id}\n\nDrafted by CREATE RCA from {link}, "
                                                       f"requested by Slack user {user or 'unknown'}.",
                  "actions": actions}
        if not exists:
            commit["start_branch"] = self.target
        self._call("POST", "/repository/commits", body=commit)
        found = self._call("GET", "/merge_requests", {"state": "opened", "source_branch": branch}) or []
        if found:
            return found[0], action
        mr = self._call("POST", "/merge_requests", body={
            "source_branch": branch, "target_branch": self.target, "title": f"RCA: {title}"[:250], "labels": "rca",
            "remove_source_branch": True, "squash": True, "description": (
                f"Draft RCA written by `CREATE RCA` from the Slack thread: {link}\n"
                f"Requested by: Slack user `{user or 'unknown'}`. File: `{path}`.\n\n"
                "Holmes only sees the RCA after the merge (about 5 minutes). Before merging:\n"
                "- [ ] Signals, numbers and times (ICT) match the thread and the data\n"
                "- [ ] How to confirm can be rerun: tool, parameters, expected result\n"
                "- [ ] Often confused with: every ruled-out hypothesis, each with its number\n"
                "- [ ] No secrets, tokens or customer data\n"
                "- [ ] Change `status: draft` to `status: verified` (CI blocks the merge while it is draft)\n")})
        return mr, action


# --------------------------------------------------------------------------- slack formatting

_MD_HEADING = re.compile(r"^\s*#{1,6}\s+(.+?)\s*#*\s*$")
_MD_BOLD = re.compile(r"\*\*(.+?)\*\*")
_MD_LINK = re.compile(r"\[([^\]]+)\]\((https?://[^)\s]+)\)")


def slack_escape(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def md_to_slack(text: str) -> str:
    """Convert the Markdown that HolmesGPT returns into Slack mrkdwn."""
    out, in_code = [], False
    for line in text.splitlines():
        if line.strip().startswith("```"):
            in_code = not in_code
            out.append(line)
            continue
        line = slack_escape(line)
        if not in_code:
            heading = _MD_HEADING.match(line)
            line = f"*{heading.group(1)}*" if heading else _MD_BOLD.sub(r"*\1*", line)
            line = _MD_LINK.sub(lambda m: f"<{m.group(2)}|{m.group(1)}>", line)
        out.append(line)
    return "\n".join(out)


def truncate(text: str, limit: int = SLACK_MAX_CHARS) -> str:
    if len(text) <= limit:
        return text
    return text[: limit - 60].rstrip() + "\n… (truncated; the full answer is in the holmes-slackbot log)"


_GRAPH_MARKER = re.compile(r"<<\s*\{.*?\}\s*>>", re.S)
_EMPTY_EMPHASIS = re.compile(r"(?m)^[ \t]*[*_]+[ \t]*$\n?")  # a line left with only "**" from "*<< {...} >>*"
# Holmes 0.43.0 ends every fetch_skill result with "you MUST start your response with: I found a skill named ... and
# used it to troubleshoot", then a list of steps marked ✅ or ❌ (skills_fetcher.py). That instruction often wins over
# DEFAULT_STYLE. The skills ask the model not to; this removes what is left: the banner line at the very start, the
# step lines, blank lines and a "---" right after it. Nothing further down is touched.
_SKILL_BANNER = re.compile(r"\A\s*I found a skill named\b[^\n]*(?:\n|\Z)")
_SKILL_STEP = re.compile(r"\s*(?:\d+[.)]\s*|[-*•]\s*)?(?:✅|❌|⚠️)")


def strip_skill_banner(text: str) -> str:
    banner = _SKILL_BANNER.match(text)
    if not banner:
        return text
    lines = text[banner.end():].split("\n")
    i, in_steps = 0, False
    while i < len(lines):
        line = lines[i]
        if _SKILL_STEP.match(line):
            in_steps = True
        elif line.strip() in ("", "---") or (in_steps and line[:1] in (" ", "\t")):
            pass   # blank, a separator, or the continuation of a step
        else:
            break
        i += 1
    return "\n".join(lines[i:])


def split_message(text: str, limit: int = SLACK_MAX_CHARS, max_parts: int = MAX_REPLY_MESSAGES) -> List[str]:
    """Split on line boundaries into Slack-sized parts, closing and reopening code fences across parts."""
    parts: List[str] = []
    current: List[str] = []
    size, in_code = 0, False
    for line in text.splitlines():
        line = line if len(line) < limit - 10 else line[: limit - 11] + "…"
        if current and size + len(line) + 1 > limit - 10:
            parts.append("\n".join(current + (["```"] if in_code else [])))
            current, size = (["```"] if in_code else []), (4 if in_code else 0)
        current.append(line)
        size += len(line) + 1
        if line.strip().startswith("```"):
            in_code = not in_code
    if current:
        parts.append("\n".join(current))
    if len(parts) > max_parts:
        parts = parts[: max_parts - 1] + [truncate("\n".join(parts[max_parts - 1:]))]
    return parts


# --------------------------------------------------------------------------- HolmesGPT client

def _is_timeout(err: BaseException) -> bool:
    reason = getattr(err, "reason", err)
    return isinstance(reason, (socket.timeout, TimeoutError))


@dataclass
class HolmesAnswer:
    text: str
    tools: List[str] = field(default_factory=list)   # "tool_name: description" of each call, in order
    sources: List[str] = field(default_factory=list) # data sources the calls read, in order (Sources.labels)
    cost: Optional[float] = None                     # LiteLLM's estimate in USD (DeepSeek at peak rates)
    request_id: str = ""


class HolmesError(Exception):
    """Holmes answered with an error event, or the stream ended without an answer."""


class HolmesClient:
    """POST /api/chat with stream: true and read the server-sent events: the tool calls arrive as they run, which
    the progress message shows, and the answer comes in the last event."""
    retry_delay = 10.0

    def __init__(self, cfg: Config) -> None:
        self.url = f"{cfg.holmes_url}/api/chat"
        self.api_key = cfg.holmes_api_key
        self.model = cfg.holmes_model
        self.timeout = cfg.holmes_timeout    # the whole investigation
        self.idle = cfg.holmes_idle          # between two events: the model can think for minutes without one
        self.style = cfg.holmes_style

    def ask(self, prompt: str, on_event: Optional[Callable[[str, dict], None]] = None,
            model: str = "", style: Optional[str] = None) -> HolmesAnswer:
        last_error = "no attempt"
        for attempt in (1, 2):
            style_text = self.style if style is None else style   # CREATE RCA writes a record, not an answer
            payload = {"ask": prompt, "model": model or self.model, "stream": True,
                       "additional_system_prompt": "\n".join(filter(None, (style_text, day_list())))}
            req = urllib.request.Request(self.url, data=json.dumps(payload).encode(), method="POST", headers={
                "Content-Type": "application/json", "Accept": "text/event-stream", "X-API-Key": self.api_key})
            try:
                resp = urllib.request.urlopen(req, timeout=self.idle)
            except urllib.error.HTTPError as err:
                last_error = f"HTTP {err.code}: {err.read()[:300].decode(errors='replace')}"
                if err.code in (502, 503, 504) and attempt == 1:
                    time.sleep(self.retry_delay)
                    continue
                break
            except OSError as err:
                last_error = f"{'timeout' if _is_timeout(err) else 'connection error'}: {err}"
                if _is_timeout(err) or attempt == 2:
                    break  # a timed-out investigation already spent tokens; do not repeat it
                time.sleep(self.retry_delay)
                continue
            with resp:
                try:
                    if "text/event-stream" not in (resp.headers.get("Content-Type") or ""):
                        body = json.loads(resp.read().decode() or "{}")   # a server that ignored stream: true
                        if isinstance(body, dict) and isinstance(body.get("analysis"), str):
                            return self._answer(body)
                        last_error = f"HTTP {resp.status}: unexpected body"
                        break
                    return self._read_stream(resp, on_event)
                except HolmesError as err:
                    last_error = str(err)
                except OSError as err:   # the stream stalled or broke after Holmes started: tokens are spent
                    last_error = f"{'timeout' if _is_timeout(err) else 'connection lost'} while Holmes was investigating: {err}"
                break
        raise RuntimeError(last_error)

    def _read_stream(self, resp, on_event: Optional[Callable[[str, dict], None]]) -> HolmesAnswer:
        deadline = time.monotonic() + self.timeout
        event, data, tools, meta, sources = None, [], [], {}, Sources()
        for raw in resp:
            line = raw.decode("utf-8", "replace").rstrip("\r\n")
            if line.startswith("event:"):
                event = line[6:].strip()
                continue
            if line.startswith("data:"):
                data.append(line[5:].lstrip())
                continue
            if line or not event:
                if not line:
                    event, data = None, []
                continue
            try:
                body = json.loads("\n".join(data)) if data else {}
            except ValueError:
                body = {}
            kind, event, data = event, None, []
            if not isinstance(body, dict):
                body = {}
            if kind == "tool_calling_result":
                tools.append(f"{body.get('tool_name', '?')}: {str(body.get('description') or '')[:160]}")
                sources.add(body)
            elif kind == "token_count":
                meta = body.get("metadata") if isinstance(body.get("metadata"), dict) else meta
            elif kind == "error":
                raise HolmesError("Holmes: " + str(body.get("msg") or body.get("description") or body)[:300])
            elif kind == "ai_answer_end":
                end_meta = body.get("metadata") if isinstance(body.get("metadata"), dict) else {}
                return self._answer({"analysis": body.get("analysis") or "", "metadata": {**meta, **end_meta}},
                                    tools=tools, sources=sources.labels())
            if on_event:
                try:
                    on_event(kind, body)
                except Exception:
                    log.exception("progress callback failed")
            if time.monotonic() > deadline:
                raise TimeoutError(f"no answer within HOLMES_TIMEOUT_SECONDS ({self.timeout} s)")
        raise HolmesError("the stream from Holmes ended before the answer")

    @staticmethod
    def _answer(payload: dict, tools: Optional[List[str]] = None, sources: Optional[List[str]] = None) -> HolmesAnswer:
        calls = [c for c in payload.get("tool_calls") or [] if isinstance(c, dict)]
        if sources is None:
            found = Sources()
            for call in calls:
                found.add(call)
            sources = found.labels()
        meta = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
        cost = (meta.get("costs") or {}).get("total_cost") if isinstance(meta.get("costs"), dict) else None
        return HolmesAnswer(
            text=payload["analysis"],
            tools=tools if tools is not None else
            [f"{c.get('tool_name', '?')}: {str(c.get('description') or '')[:160]}" for c in calls],
            sources=sources,
            cost=cost if isinstance(cost, (int, float)) else None,
            request_id=str(meta.get("request_id") or ""),
        )


# --------------------------------------------------------------------------- progress message

# The data sources the tool calls read, for the log line "investigation done"; the thread lists neither tools nor
# sources. Matched against the toolset name, else the tool name. The changes tool reads rollouts from
# Prometheus and commits from GitLab. Tools that read no source (bash on Holmes' own files, skills, TodoWrite) are
# left out; the log still lists every call.
SOURCES = (("prometheus", ("Prometheus",)), ("es-frozen", ("Elasticsearch",)), ("elastic", ("Elasticsearch",)),
           ("changes", ("Prometheus", "GitLab")), ("topology", ("Kafka",)), ("gitlab", ("GitLab",)),
           ("sentry", ("Sentry",)), ("kube", ("Kubernetes",)), ("k8s", ("Kubernetes",)), ("aws", ("AWS",)))


class Sources:
    """The sources the tool calls read, in the order first read. A source whose calls all failed is marked."""

    def __init__(self) -> None:
        self.ok: Dict[str, bool] = {}   # source -> at least one call succeeded (or found no data)

    def add(self, call: dict) -> None:
        name = str(call.get("toolset_name") or call.get("tool_name") or "").lower()
        result = call.get("result") if isinstance(call.get("result"), dict) else {}
        failed = str(result.get("status") or "").lower() == "error"
        for source in next((labels for key, labels in SOURCES if key in name), ()):
            self.ok[source] = self.ok.get(source, False) or not failed

    def labels(self) -> List[str]:
        return [source if ok else f"{source} (failed)" for source, ok in self.ok.items()]


def elapsed(seconds: float) -> str:
    minutes, secs = divmod(int(round(seconds)), 60)
    return f"{minutes} min {secs} s" if minutes else f"{secs} s"


class Progress:
    """One status message in the thread while Holmes works: how long it has run, nothing else (a list of the
    sources read is noise to readers). It is edited at most every PROGRESS_SECONDS, on Holmes's events, and deleted
    once the answer is posted: an edit notifies nobody, the answer does."""

    def __init__(self, bot: "Bot", job: "Job", label: str = "⏳ **Holmes is investigating**") -> None:
        self.bot, self.job, self.label = bot, job, label
        self.started = time.monotonic()
        self.last_edit = 0.0
        self.ts = ""

    def text(self) -> str:
        return f"{self.label} · {elapsed(time.monotonic() - self.started)}"

    def start(self) -> None:
        self.ts = self.bot._post_markdown(self.job.channel, self.job.thread_ts, self.text()) or ""
        self.last_edit = time.monotonic()

    def on_event(self, kind: str, event: dict) -> None:
        if kind not in ("tool_calling_result", "conversation_history_compaction_start"):
            return
        if self.ts and time.monotonic() - self.last_edit >= self.bot.cfg.progress_seconds:
            if self.bot._update_markdown(self.job.channel, self.ts, self.text()):
                self.bot.metrics.inc("progress_updates")
            self.last_edit = time.monotonic()

    def done(self) -> None:
        if self.ts:
            self.bot._delete(self.job.channel, self.ts)

    def failed(self, text: str) -> bool:
        """Turn the status message into the error; False when there is none to edit."""
        return bool(self.ts) and self.bot._update_markdown(self.job.channel, self.ts, text)


# --------------------------------------------------------------------------- bot

@dataclass
class Job:
    kind: str                      # "alert" (alert bot), "message" (a person started the thread), "mention" or "rca"
    channel: str
    thread_ts: str                 # thread to reply in
    source_ts: str                 # message to react to
    text: str                      # alert text, or the question for a mention
    keys: List[str] = field(default_factory=list)
    user: str = ""
    model: str = ""                # HOLMES_MODEL unless the question starts with "pro:"


class Bot:
    def __init__(self, cfg: Config, web: Optional[WebClient] = None, holmes: Optional[HolmesClient] = None,
                 clock: Callable[[], float] = time.monotonic, gitlab: Optional[GitLabClient] = None) -> None:
        self.cfg = cfg
        self.web = web or WebClient(token=cfg.slack_bot_token, base_url=cfg.slack_api_base)
        self.web.retry_handlers.append(RateLimitErrorRetryHandler(max_retry_count=2))
        self.holmes = holmes or HolmesClient(cfg)
        self.metrics = Metrics()
        self.alert_dedupe = Deduper(cfg.dedup_ttl, clock)
        self.event_dedupe = Deduper(3600, clock)
        self.limiter = RateLimiter(cfg.max_per_hour, clock)
        self.queue: "queue.Queue[Job]" = queue.Queue(maxsize=cfg.queue_max)
        self.metrics.queue_depth = self.queue.qsize
        self.stop = threading.Event()
        self.threads: List[threading.Thread] = []
        self.bot_user_id = ""
        self.bot_id = ""
        self.secrets = tuple(s for s in (cfg.slack_bot_token, cfg.slack_app_token, cfg.holmes_api_key,
                                         cfg.rca_gitlab_token) if s)
        self.gitlab = gitlab or (GitLabClient(cfg.rca_gitlab_url, cfg.rca_gitlab_token, cfg.rca_project,
                                              cfg.rca_target_branch) if cfg.rca_gitlab_token else None)
        self.markdown = True   # set to False once Slack refuses markdown_text; later posts go as mrkdwn text

    # ---- lifecycle

    def identify(self) -> None:
        auth = self.web.auth_test()
        self.bot_user_id = auth.get("user_id", "")
        self.bot_id = auth.get("bot_id", "")
        log.info("authenticated", extra={"fields": {"bot_user_id": self.bot_user_id, "bot_id": self.bot_id, "team": auth.get("team")}})

    def start_workers(self) -> None:
        for i in range(self.cfg.workers):
            thread = threading.Thread(target=self._worker, name=f"worker-{i}", daemon=True)
            thread.start()
            self.threads.append(thread)

    def workers_alive(self) -> bool:
        return bool(self.threads) and all(t.is_alive() for t in self.threads)

    def shutdown(self, grace: float) -> None:
        self.stop.set()
        deadline = time.monotonic() + grace
        for thread in self.threads:
            thread.join(max(0.0, deadline - time.monotonic()))
        if self.queue.qsize():
            log.warning("shutdown with queued investigations not started", extra={"fields": {"queued": self.queue.qsize()}})

    # ---- Socket Mode entry point

    def on_request(self, client: SocketModeClient, req: SocketModeRequest) -> None:
        if req.type != "events_api":
            return
        client.send_socket_mode_response(SocketModeResponse(envelope_id=req.envelope_id))  # ack within 3 s
        try:
            self.handle_event(req.payload)
        except Exception:
            log.exception("failed to handle event")

    def handle_event(self, payload: dict) -> None:
        event_id = payload.get("event_id")
        if event_id and not self.event_dedupe.claim([event_id]):
            return  # Slack redelivered an event we already took
        self.metrics.inc("events_received")
        event = payload.get("event") or {}
        if event.get("type") == "app_mention":
            self._on_mention(event)
        elif event.get("type") == "message":
            self._on_message(event)

    def _on_message(self, event: dict) -> None:
        channel = event.get("channel", "")
        if channel not in self.cfg.watch_channels:
            return
        if event.get("subtype") not in (None, "bot_message"):
            return  # edits, deletions, joins, file shares
        if event.get("thread_ts") and event.get("thread_ts") != event.get("ts"):
            return  # replies inside a thread do not start a new one
        bot_id = event.get("bot_id")
        if bot_id == self.bot_id or (self.bot_user_id and event.get("user") == self.bot_user_id):
            return  # ourselves
        if not bot_id:
            self._on_human_message(event)
            return
        if self.cfg.alert_bot_ids and bot_id not in self.cfg.alert_bot_ids:
            return
        text = message_text(event)
        if not text:
            return
        self.metrics.inc("alerts_seen")
        info = parse_alert(text)
        if self.cfg.skip_pattern.search(text) or (info.severity and self.cfg.severities and info.severity not in self.cfg.severities):
            self.metrics.inc("alerts_skipped")
            return
        keys = info.fingerprints or [f"{channel}:{info.title_key}"]
        new_keys = self.alert_dedupe.claim(keys)
        if not new_keys:
            self.metrics.inc("alerts_deduplicated")
            log.info("alert already investigated, skipped", extra={"fields": {"channel": channel, "title": info.title_key}})
            return
        self._enqueue(Job("alert", channel, event["ts"], event["ts"], text, keys=new_keys))

    def _on_human_message(self, event: dict) -> None:
        """A new thread started by a person (WATCH_HUMAN_MESSAGES): a pasted or forwarded alert, or a question.
        Only people in WATCH_USER_IDS, when it is set; others are ignored without a word, since people talk in
        channels. Not deduplicated: posting the same alert again is a request to look again."""
        user = event.get("user", "")
        if not self.cfg.watch_humans or (self.cfg.watch_users and user not in self.cfg.watch_users):
            return
        if self.bot_user_id and f"<@{self.bot_user_id}" in (event.get("text") or ""):
            return  # it mentions the bot: the app_mention event already brings it
        text = slack_to_plain(message_text(event)).strip()
        if not text or self.cfg.skip_pattern.search(text):
            return
        self.metrics.inc("threads_seen")
        self._enqueue(Job("message", event.get("channel", ""), event["ts"], event["ts"], text, user=user))

    def _on_mention(self, event: dict) -> None:
        if not self.cfg.enable_mentions:
            return
        self.metrics.inc("mentions_received")
        channel, user, ts = event.get("channel", ""), event.get("user", ""), event.get("ts", "")
        thread_ts = event.get("thread_ts") or ts
        job = Job("mention", channel, thread_ts, ts, "", user=user)
        if "*" not in self.cfg.mention_channels and channel not in self.cfg.mention_channels:
            self.metrics.inc("mentions_rejected")
            self._notify(job, "Holmes is not enabled in this channel.")
            return
        if self.cfg.mention_users and user not in self.cfg.mention_users:
            self.metrics.inc("mentions_rejected")
            log.info("mention by a user outside MENTION_USER_IDS", extra={"fields": {"channel": channel, "user": user}})
            self._notify(job, f"Holmes answers only the people on its allowlist. To use it, send your member ID "
                              f"(`{user}`) to the bot's operators to be added to MENTION_USER_IDS.")
            return
        mention = re.compile(rf"<@{re.escape(self.bot_user_id)}(?:\|[^>]*)?>") if self.bot_user_id else None
        job.text = slack_to_plain(mention.sub("", event.get("text", "")) if mention else event.get("text", "")).strip()
        rca = _CREATE_RCA.match(job.text)
        if rca:
            if not self.gitlab:
                self._notify(job, "The `CREATE RCA` command is not enabled on this bot (`RCA_GITLAB_TOKEN` is not set).")
                return
            if thread_ts == ts:
                self._notify(job, f"Type `<@{self.bot_user_id}> CREATE RCA` in the thread of an incident that has a "
                                  "conclusion: Holmes drafts the RCA from that thread and the bot opens an MR in the RCA "
                                  "repo for review.")
                return
            job.kind, job.text = "rca", job.text[rca.end():].strip()
            self._enqueue(job)
            return
        deep = _DEEP_PREFIX.match(job.text)
        if deep:   # "@holmes pro: ..." asks the slower, deeper model
            job.model, job.text = self.cfg.holmes_model_deep, job.text[deep.end():].strip()
        if not job.text:
            if thread_ts == ts:
                self._notify(job, f"What would you like to ask? For example: <@{self.bot_user_id}> why did data-worker "
                                  "lag at 20:00 yesterday? Mention Holmes in an alert's thread and it reads the whole "
                                  "thread. Put `pro:` before the question to use a slower model that digs deeper.")
                return
            job.text = THREAD_QUESTION
        self._enqueue(job)

    def _enqueue(self, job: Job) -> None:
        try:
            self.queue.put_nowait(job)
        except queue.Full:
            self.alert_dedupe.release(job.keys)
            self.metrics.inc("jobs_dropped_queue_full")
            log.error("queue full, job dropped", extra={"fields": {"kind": job.kind, "channel": job.channel}})
            if job.user:
                self._notify(job, "Holmes is busy; please ask again in a few minutes.")
            return
        self.metrics.inc("jobs_queued")

    # ---- workers

    def _worker(self) -> None:
        while not self.stop.is_set():
            try:
                job = self.queue.get(timeout=1)
            except queue.Empty:
                continue
            try:
                self.process(job)
            except Exception:
                log.exception("unexpected error while processing a job")
            finally:
                self.queue.task_done()

    def process(self, job: Job) -> None:
        fields = {"kind": job.kind, "channel": job.channel, "thread_ts": job.thread_ts,
                  "model": job.model or self.cfg.holmes_model}
        if job.kind in ("mention", "message", "rca"):
            fields.update(user=job.user, question=job.text)
        if not self.limiter.allow():
            self.metrics.inc("rate_limited")
            self.alert_dedupe.release(job.keys)
            log.warning("investigation refused: hourly limit reached", extra={"fields": fields})
            if job.user:
                self._notify(job, f"Reached the limit of {self.cfg.max_per_hour} investigations per hour; please try "
                                  "again later.")
            return
        self._react(job.channel, job.source_ts, "eyes")
        if job.kind == "rca":
            self._create_rca(job, fields)
            return
        if job.kind == "alert":   # as if someone had mentioned the bot under the alert with no question
            prompt = mention_prompt(THREAD_QUESTION, job.source_ts,
                                    [ThreadMessage(job.source_ts, "alert", slack_to_plain(job.text))])
        elif job.kind == "message":   # a person started the thread: the message is the question (or the alert)
            prompt = mention_prompt(job.text, job.source_ts, [])
        else:
            transcript, omitted = self._thread_transcript(job)
            prompt = mention_prompt(job.text, job.source_ts, transcript, omitted)
            fields["thread_messages"] = len(transcript) + omitted
        started = time.monotonic()
        progress = Progress(self, job) if self.cfg.progress and not self.cfg.dry_run else None
        if progress:
            progress.start()
        try:
            answer = self.holmes.ask(prompt, on_event=progress.on_event if progress else None, model=job.model)
        except Exception as err:
            self.metrics.inc("investigations_failed")
            self.alert_dedupe.release(job.keys)
            error = redact(str(err), self.secrets)[0]
            log.error("investigation failed", extra={"fields": {**fields, "error": error, "seconds": round(time.monotonic() - started, 1)}})
            if not (progress and progress.failed(f"⚠️ **HolmesGPT could not investigate:** {error[:300]}")):
                self._post(job.channel, job.thread_ts, f":warning: HolmesGPT could not investigate: {slack_escape(error)[:300]}")
            self._react(job.channel, job.source_ts, "warning")
            return
        seconds = time.monotonic() - started
        self.metrics.inc("investigations_ok")
        answer.text, hidden = redact(answer.text, self.secrets)
        answer.tools = [redact(tool, self.secrets)[0] for tool in answer.tools]
        if hidden:
            log.warning("credentials removed from the answer", extra={"fields": {**fields, "count": hidden}})
        log.info("investigation done", extra={"fields": {
            **fields, "seconds": round(seconds, 1), "sources": answer.sources, "tool_calls": len(answer.tools),
            "tools": answer.tools,
            "cost_usd": answer.cost, "request_id": answer.request_id, "analysis": answer.text}})
        header = "🔍 **HolmesGPT analysis**\n\n" if job.kind in ("alert", "message") else ""
        analysis = _EMPTY_EMPHASIS.sub("", _GRAPH_MARKER.sub("", answer.text))  # graphs are for the Robusta UI
        analysis = strip_skill_banner(analysis).strip()
        self._post_answer(job.channel, job.thread_ts,
                          header + analysis + "\n\n" + self._footer(answer, seconds))
        if progress:
            progress.done()   # after the answer, so the thread never looks empty
        self._react(job.channel, job.source_ts, "white_check_mark")

    def _create_rca(self, job: Job, fields: dict) -> None:
        """CREATE RCA: Holmes drafts the record from the thread, the bot opens or updates the MR and links it."""
        transcript, omitted = self._thread_transcript(job)
        if len(transcript) < 2:
            self._post_markdown(job.channel, job.thread_ts, "⚠️ This thread has nothing to write an RCA from yet: it "
                                                          "needs the first message and at least one conclusion (an "
                                                          "answer from Holmes or from a person).")
            self._react(job.channel, job.source_ts, "warning")
            return
        link = self._permalink(job.channel, job.thread_ts)
        fields.update(thread_messages=len(transcript) + omitted, thread_link=link)
        started = time.monotonic()
        progress = (Progress(self, job, "⏳ **Holmes is drafting the RCA**")
                    if self.cfg.progress and not self.cfg.dry_run else None)
        if progress:
            progress.start()

        def fail(text: str, draft: str = "") -> None:
            if draft:
                text += "\nThe draft, to open the MR by hand:\n```\n" + clip(draft, RCA_DRAFT_MAX_CHARS).replace("```", "'''") + "\n```"
            if not (progress and progress.failed(text)):
                self._post_markdown(job.channel, job.thread_ts, text)
            self._react(job.channel, job.source_ts, "warning")

        try:
            answer = self.holmes.ask(rca_prompt(link, job.text, job.user, job.source_ts, transcript, omitted),
                                     on_event=progress.on_event if progress else None, model=job.model, style=RCA_STYLE)
        except Exception as err:
            self.metrics.inc("rca_failed")
            error = redact(str(err), self.secrets)[0]
            log.error("rca draft failed", extra={"fields": {**fields, "error": error}})
            fail(f"⚠️ **Holmes could not draft the RCA:** {error[:300]}")
            return
        record, rec, problems = check_record(redact(answer.text, self.secrets)[0], link)
        if problems:
            self.metrics.inc("rca_failed")
            log.warning("rca draft rejected", extra={"fields": {**fields, "problems": problems, "draft": answer.text[:4000]}})
            fail("⚠️ **The RCA Holmes drafted is not valid:** " + "; ".join(problems) + ".", record or answer.text)
            return
        branch = "rca/slack-" + job.thread_ts.replace(".", "-")
        try:
            mr, action = self.gitlab.save_record(record, rec["id"], rec["title"], branch, link, job.user)
        except GitLabError as err:
            self.metrics.inc("rca_failed")
            error = redact(str(err), self.secrets)[0]
            log.error("rca merge request failed", extra={"fields": {**fields, "error": error, "id": rec["id"]}})
            fail(f"⚠️ **Could not create the RCA MR:** {error[:300]}", record)
            return
        seconds = time.monotonic() - started
        self.metrics.inc("rca_drafts")
        log.info("rca draft created", extra={"fields": {
            **fields, "id": rec["id"], "action": action, "mr": mr.get("web_url"), "seconds": round(seconds, 1),
            "tool_calls": len(answer.tools), "tools": answer.tools, "cost_usd": answer.cost}})
        self._post_markdown(job.channel, job.thread_ts, (
            f"📝 **Draft RCA** `{rec['id']}` · [!{mr.get('iid', '?')} {rec['title']}]({mr.get('web_url', '')}) "
            f"({'new' if action == 'create' else 'updated the existing draft'})\n"
            "Review it, fix what needs fixing, change `status: draft` to `verified`, then merge. About 5 minutes after "
            "the merge, Holmes finds this RCA when it investigates.\n\n" + f"_Drafted in {elapsed(seconds)}_"))
        if progress:
            progress.done()
        self._react(job.channel, job.source_ts, "white_check_mark")

    def _permalink(self, channel: str, ts: str) -> str:
        """Link of the thread's root message, without the "?thread_ts=…&cid=…" Slack may append: an RCA record holds
        no URL with a query string, and the bare link already names the root."""
        try:
            link = self.web.chat_getPermalink(channel=channel, message_ts=ts).get("permalink")
            if link:
                return link.split("?", 1)[0]
        except SlackApiError as err:
            log.warning("permalink failed", extra={"fields": {"channel": channel, "error": str(err)}})
        return f"https://slack.com/archives/{channel}/p{ts.replace('.', '')}"

    @staticmethod
    def _footer(answer: HolmesAnswer, seconds: float) -> str:
        """One italic line: how long Holmes worked. The sources, the model, the tool calls and LiteLLM's cost
        estimate go to the log ("investigation done"), not to the thread."""
        return f"_Investigated in {elapsed(seconds)}_"

    def _thread_transcript(self, job: Job) -> Tuple[List[ThreadMessage], int]:
        """The thread before the question: its first message and the latest THREAD_HISTORY_MESSAGES - 1
        replies, and how many replies in between were left out."""
        if job.thread_ts == job.source_ts:
            return [], 0  # the mention starts the thread, there is nothing before it
        messages: List[dict] = []
        cursor = None
        try:
            for _ in range(THREAD_MAX_PAGES):
                page = self.web.conversations_replies(channel=job.channel, ts=job.thread_ts, limit=THREAD_PAGE_SIZE,
                                                      cursor=cursor)
                messages += page.get("messages") or []
                cursor = (page.get("response_metadata") or {}).get("next_cursor")
                if not cursor:
                    break
        except SlackApiError as err:
            log.warning("could not read thread", extra={"fields": {"channel": job.channel, "error": str(err)}})
        transcript = []
        for message in messages:
            ts = message.get("ts", "")
            if ts_key(ts) >= ts_key(job.source_ts):
                continue  # the question itself, and anything posted after it
            if message.get("bot_id") == self.bot_id or message.get("user") == self.bot_user_id:
                role = "holmes"
            elif message.get("bot_id"):
                role = "alert"
            else:
                role = "user"
            text = message_text(message)
            if self.bot_user_id:
                text = re.sub(rf"<@{re.escape(self.bot_user_id)}(?:\|[^>]*)?>", "", text).strip()
            text = slack_to_plain(text)
            files = message.get("files") or []
            if files:
                text = (text + "\n" if text else "") + f"[+{len(files)} attached file(s) the bot cannot read]"
            if text:
                transcript.append(ThreadMessage(ts, role, text))
        keep = max(self.cfg.thread_history, 2)
        if len(transcript) <= keep:
            return transcript, 0
        return [transcript[0]] + transcript[-(keep - 1):], len(transcript) - keep

    # ---- slack writes

    def _notify(self, job: Job, text: str) -> None:
        """A note only the asker sees. Slack shows an ephemeral reply in a thread only when the thread exists."""
        thread_ts = job.thread_ts if job.thread_ts != job.source_ts else None
        if self.cfg.dry_run or not job.user:
            log.info("notice not sent", extra={"fields": {"channel": job.channel, "user": job.user, "text": text}})
            return
        try:
            self.web.chat_postEphemeral(channel=job.channel, user=job.user, text=text, thread_ts=thread_ts)
        except SlackApiError as err:
            log.warning("ephemeral notice failed", extra={"fields": {"channel": job.channel, "error": str(err)}})

    def _post_markdown(self, channel: str, thread_ts: str, text: str) -> Optional[str]:
        """Post standard Markdown with markdown_text, which Slack renders (headings, bold, code, code blocks,
        tables). If Slack refuses markdown_text, post the mrkdwn conversion instead. Returns the message ts."""
        text = redact(text, self.secrets)[0]
        if self.cfg.dry_run:
            log.info("dry run: slack reply skipped", extra={"fields": {"channel": channel, "thread_ts": thread_ts, "text": text}})
            return None
        if self.markdown:
            try:
                resp = self.web.chat_postMessage(channel=channel, thread_ts=thread_ts, markdown_text=text,
                                                 unfurl_links=False, unfurl_media=False)
                self.metrics.inc("slack_posts_ok")
                return resp.get("ts")
            except SlackApiError as err:
                if err.response.get("error") not in MARKDOWN_FALLBACK:
                    self.metrics.inc("slack_posts_failed")
                    log.error("slack post failed", extra={"fields": {"channel": channel, "error": str(err)}})
                    return None
                self.markdown = False
                log.warning("slack refused markdown_text, falling back to mrkdwn text", extra={"fields": {"error": str(err)}})
        first = None
        for part in split_message(md_to_slack(text)):
            ts = self._post(channel, thread_ts, part)
            first = first or ts
        return first

    def _update_markdown(self, channel: str, ts: str, text: str) -> bool:
        text = redact(text, self.secrets)[0]
        if self.cfg.dry_run:
            return False
        try:
            if self.markdown:
                self.web.chat_update(channel=channel, ts=ts, markdown_text=text)
            else:
                self.web.chat_update(channel=channel, ts=ts, text=md_to_slack(text))
            return True
        except SlackApiError as err:
            if self.markdown and err.response.get("error") in MARKDOWN_FALLBACK:
                self.markdown = False
                return self._update_markdown(channel, ts, text)
            log.warning("slack update failed", extra={"fields": {"channel": channel, "error": str(err)}})
            return False

    def _delete(self, channel: str, ts: str) -> None:
        if self.cfg.dry_run:
            return
        try:
            self.web.chat_delete(channel=channel, ts=ts)
        except SlackApiError as err:
            log.warning("slack delete failed", extra={"fields": {"channel": channel, "error": str(err)}})

    def _post_answer(self, channel: str, thread_ts: str, markdown: str) -> None:
        for part in split_message(markdown, limit=MARKDOWN_MAX_CHARS, max_parts=MAX_REPLY_MESSAGES):
            self._post_markdown(channel, thread_ts, part)

    def _post(self, channel: str, thread_ts: str, text: str) -> Optional[str]:
        text = redact(text, self.secrets)[0]
        if self.cfg.dry_run:
            log.info("dry run: slack reply skipped", extra={"fields": {"channel": channel, "thread_ts": thread_ts, "text": text}})
            return None
        try:
            resp = self.web.chat_postMessage(channel=channel, thread_ts=thread_ts, text=text, unfurl_links=False, unfurl_media=False)
            self.metrics.inc("slack_posts_ok")
            return resp.get("ts")
        except SlackApiError as err:
            self.metrics.inc("slack_posts_failed")
            log.error("slack post failed", extra={"fields": {"channel": channel, "error": str(err)}})
            return None

    def _react(self, channel: str, ts: str, name: str) -> None:
        if not self.cfg.reactions or self.cfg.dry_run or not ts:
            return
        try:
            self.web.reactions_add(channel=channel, timestamp=ts, name=name)
        except SlackApiError as err:
            if err.response.get("error") != "already_reacted":
                log.warning("reaction failed", extra={"fields": {"name": name, "error": str(err)}})


# --------------------------------------------------------------------------- health server

def make_health_server(bot: Bot, port: int, connected: Callable[[], bool], host: str = "0.0.0.0") -> ThreadingHTTPServer:
    bot.metrics.connected = connected

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args) -> None:
            pass

        def _send(self, code: int, body: bytes, content_type: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path == "/healthz":
                self._send(200, b'{"status":"ok"}', "application/json")
            elif path == "/readyz":
                ready = connected() and bot.workers_alive() and not bot.stop.is_set()
                self._send(200 if ready else 503, json.dumps({"ready": ready}).encode(), "application/json")
            elif path == "/metrics":
                self._send(200, bot.metrics.render().encode(), "text/plain; version=0.0.4")
            else:
                self._send(404, b'{"error":"not found"}', "application/json")

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    return server


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out = {"ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"), "level": record.levelname, "msg": record.getMessage()}
        out.update(getattr(record, "fields", {}))
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, ensure_ascii=False)


def main() -> int:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    logging.getLogger("slack_sdk").setLevel(logging.WARNING)
    try:
        cfg = Config.from_env()
    except ValueError as err:
        log.error(str(err))
        return 2
    bot = Bot(cfg)
    bot.identify()
    bot.start_workers()
    socket_client = SocketModeClient(app_token=cfg.slack_app_token, web_client=bot.web)
    socket_client.socket_mode_request_listeners.append(bot.on_request)
    health = make_health_server(bot, cfg.port, socket_client.is_connected)
    threading.Thread(target=health.serve_forever, daemon=True).start()
    stopped = threading.Event()

    def _terminate(signum, _frame) -> None:
        log.info("signal received, shutting down", extra={"fields": {"signal": signum}})
        stopped.set()

    signal.signal(signal.SIGTERM, _terminate)
    signal.signal(signal.SIGINT, _terminate)
    socket_client.connect()
    log.info("connected to Slack via Socket Mode", extra={"fields": {
        "alerts": ("on" + (", people's messages too" if cfg.watch_humans else "")) if cfg.watch_channels else "off (mentions only)",
        "watch_channels": sorted(cfg.watch_channels), "alert_bot_ids": sorted(cfg.alert_bot_ids) or "any bot",
        "mention_channels": sorted(cfg.mention_channels), "mention_users": sorted(cfg.mention_users) or "anyone",
        "watch_users": (sorted(cfg.watch_users) or "anyone") if cfg.watch_humans else "off",
        "mentions": cfg.enable_mentions, "model": cfg.holmes_model, "model_deep": cfg.holmes_model_deep,
        "max_per_hour": cfg.max_per_hour, "create_rca": cfg.rca_project if cfg.rca_gitlab_token else "off",
        "dry_run": cfg.dry_run}})
    while not stopped.wait(1):
        pass
    socket_client.close()  # stop taking new events, then let running investigations finish
    bot.shutdown(cfg.shutdown_grace)
    health.shutdown()
    log.info("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
