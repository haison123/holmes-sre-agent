import json
import threading
import time
import unittest
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from slack_sdk.socket_mode.request import SocketModeRequest

import slackbot
from slackbot import (REDACTED, THREAD_QUESTION, Bot, Config, Deduper, HolmesClient, RateLimiter, day_list,
                      md_to_slack, message_text, parse_alert, redact, slack_to_plain, split_message)

ALERT_BOT = "B0ALERTMGR"
CHANNEL = "C0ALERTOPS"

ALERT_TITLE = "[FIRING:1][CRITICAL][prd] KafkaConsumerLagHigh Consumer group data-worker lags on logs-kong"
ALERT_DETAILS = ("*Alert details*:\n*Summary:* Consumer group data-worker lags\n*Details:*\n"
                 " • *alertname:* `KafkaConsumerLagHigh`\n • *topic:* `logs-kong`\n_fp:0123456789abcdef_")

# 2026-01-16 09:56, 10:05, 10:20 and 10:31 UTC (16:56 ... 17:31 ICT)
T_ALERT, T_ANSWER, T_HUMAN, T_ASK = "1768557360.000100", "1768557900.000200", "1768558800.000300", "1768559460.000400"

# Shaped like two common alert sources: an uptime monitor keeps its details in blocks inside the coloured attachment,
# with buttons; a custom alert app writes attachment text whose times are UTC without a zone (posted 15:36 ICT,
# "08:36:57").
UPTIME_ALERT = {
    "ts": "1768557382.000100", "subtype": "bot_message", "bot_id": "B0UPTIME",
    "text": ":red_circle: Incident started on shop-web",
    "attachments": [{"color": "#e01e5a", "fallback": "[no preview available]", "blocks": [
        {"type": "section", "text": {"type": "mrkdwn", "text": (
            "*Started at:* _4:56:22 PM_\n*Checked URL:* <https://app.example.com>\n"
            "*Root Cause:* `HTTP 503 - Service Unavailable`\n*Location:* N. Virginia, USA (North America)")}},
        {"type": "actions", "elements": [
            {"type": "button", "text": {"type": "plain_text", "text": "Open incident"}, "url": "https://uptime.example.com/i"},
            {"type": "button", "text": {"type": "plain_text", "text": "Open monitor"}, "url": "https://uptime.example.com/m"}]}]}],
}
CUSTOM_ALERT = {
    "ts": "1768379818.000200", "subtype": "bot_message", "bot_id": "B0CUSTOM",
    "text": ":warning: Web error rate",
    "attachments": [{"color": "#d72b3f", "fallback": "Web error rate", "text": (
        "*Web 5xx: `37` requests from `14-01-2026 08:33:57` to `14-01-2026 08:36:57`*\n"
        "Check the access errors of the `web-app` pods.\ncc <!subteam^S0SRE|@sre>, @oncall, <@U0ONCALL>")}],
}


class FakeServer:
    """Records every request and answers with responder(path, params) -> (status, body[, content type])."""

    def __init__(self, responder):
        self.calls = []
        self.responder = responder
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _handle(self):
                url = urllib.parse.urlsplit(self.path)
                params = dict(urllib.parse.parse_qsl(url.query))
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length).decode() if length else ""
                if raw:
                    if "json" in (self.headers.get("Content-Type") or ""):
                        params.update(json.loads(raw))
                    else:
                        params.update(dict(urllib.parse.parse_qsl(raw)))
                path = url.path.strip("/")
                outer.calls.append((path, params, dict(self.headers)))
                status, body, *ctype = outer.responder(path, params)
                data = json.dumps(body).encode() if not isinstance(body, bytes) else body
                self.send_response(status)
                self.send_header("Content-Type", ctype[0] if ctype else "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = _handle

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def named(self, name):
        return [params for path, params, _ in self.calls if path.endswith(name)]


class FakeSlack(FakeServer):
    def __init__(self):
        self.replies = []
        self.refuse_markdown = False
        self.sent = 0
        self.permalink = None
        super().__init__(self.respond)

    def respond(self, path, params):
        if path.endswith("auth.test"):
            return 200, {"ok": True, "user_id": "U0HOLMES", "bot_id": "B0HOLMES", "team": "example"}
        if path.endswith("chat.getPermalink") and self.permalink:
            return 200, {"ok": True, "permalink": self.permalink}
        if path.endswith("conversations.replies"):  # pages of `limit`, the cursor is the next index
            start, size = int(params.get("cursor") or 0), int(params.get("limit") or 1000)
            body = {"ok": True, "messages": self.replies[start:start + size]}
            if start + size < len(self.replies):
                body.update(has_more=True, response_metadata={"next_cursor": str(start + size)})
            return 200, body
        if path.endswith(("chat.postMessage", "chat.update")) and self.refuse_markdown and "markdown_text" in params:
            return 200, {"ok": False, "error": "invalid_arguments"}
        if path.endswith("chat.postMessage"):
            self.sent += 1
            return 200, {"ok": True, "channel": params.get("channel"), "ts": "1700000099.%06d" % self.sent}
        return 200, {"ok": True}

    def raw_posts(self):
        """Every accepted chat.postMessage, with its text in "text" whether it came as markdown_text or text."""
        out = []
        for path, params, _ in self.calls:
            if path.endswith("chat.postMessage") and not (self.refuse_markdown and "markdown_text" in params):
                out.append(dict(params, text=params.get("markdown_text") or params.get("text")))
        return out

    def posts(self):
        """The replies, without the progress message."""
        return [p for p in self.raw_posts() if not p["text"].startswith("⏳")]

    def updates(self):
        return [dict(p, text=p.get("markdown_text") or p.get("text")) for p in self.named("chat.update")]

    def deletes(self):
        return self.named("chat.delete")

    def ephemerals(self):
        return self.named("chat.postEphemeral")

    def reactions(self):
        return [p["name"] for p in self.named("reactions.add")]


def sse(*events):
    return "".join("event: %s\ndata: %s\n\n" % (kind, json.dumps(data)) for kind, data in events).encode()


DEFAULT_EVENTS = (
    ("start_tool_calling", {"tool_name": "execute_prometheus_range_query", "id": "t1"}),
    ("tool_calling_result", {"tool_call_id": "t1", "tool_name": "execute_prometheus_range_query",
                             "description": "lag of data-worker", "toolset_name": "prometheus/metrics",
                             "result": {"status": "success", "data": "[...]"}}),
    ("ai_message", {"content": "thinking"}),
    ("start_tool_calling", {"tool_name": "fetch_skill", "id": "t2"}),
    ("tool_calling_result", {"tool_call_id": "t2", "tool_name": "fetch_skill", "description": "kafka-consumer-lag",
                             "toolset_name": "skills", "result": {"status": "success"}}),
    ("token_count", {"metadata": {"costs": {"total_cost": 0.3081}}}),
    ("ai_answer_end", {"analysis": "## Root cause\n**data-worker** is CPU-starved on a shared spot node.",
                       "conversation_history": [{"role": "system"}], "metadata": {"request_id": "req-1"}}),
)


class FakeHolmes(FakeServer):
    """Streams DEFAULT_EVENTS for stream requests; a queued (status, body) answers instead, as JSON."""

    def __init__(self):
        self.responses = []
        super().__init__(self.respond)

    def respond(self, path, params):
        if self.responses:
            return self.responses.pop(0)
        if params.get("stream"):
            return 200, sse(*DEFAULT_EVENTS), "text/event-stream"
        return 200, {"analysis": "## Root cause\n**data-worker** is CPU-starved on a shared spot node.",
                     "tool_calls": [{"tool_name": "execute_prometheus_range_query", "description": "lag of data-worker"},
                                    {"tool_name": "fetch_skill", "description": "kafka-consumer-lag"}],
                     "metadata": {"costs": {"total_cost": 0.3081}, "request_id": "req-1"}}

    def asks(self):
        return [params["ask"] for path, params, _ in self.calls if path == "api/chat"]


def alert_event(ts="1700000000.000100", title=ALERT_TITLE, details=ALERT_DETAILS, **extra):
    event = {"type": "message", "subtype": "bot_message", "bot_id": ALERT_BOT, "channel": CHANNEL, "ts": ts, "text": "",
             "attachments": [{"title": title, "text": details, "fallback": title}]}
    event.update(extra)
    return event


def mention_event(text, ts=T_ASK, thread_ts=None, channel=CHANNEL, user="U0HUMAN"):
    event = {"type": "app_mention", "channel": channel, "user": user, "ts": ts, "text": text}
    if thread_ts:
        event["thread_ts"] = thread_ts
    return event


def payload(event, event_id=None):
    return {"event_id": event_id or f"Ev{time.monotonic_ns()}", "event": event}


def make_config(slack_url, holmes_url, **overrides):
    env = {"SLACK_BOT_TOKEN": "xoxb-test", "SLACK_APP_TOKEN": "xapp-test", "SLACK_API_BASE": slack_url,
           "HOLMES_URL": holmes_url, "HOLMES_API_KEY": "holmes-key", "WATCH_CHANNEL_IDS": CHANNEL,
           "ALERT_BOT_IDS": ALERT_BOT, "HOLMES_TIMEOUT_SECONDS": "5"}
    env.update(overrides)
    return Config.from_env(env)


class PureFunctionTests(unittest.TestCase):
    def test_config_requires_tokens(self):
        with self.assertRaisesRegex(ValueError, "SLACK_APP_TOKEN"):
            Config.from_env({"SLACK_BOT_TOKEN": "x", "HOLMES_API_KEY": "k", "WATCH_CHANNEL_IDS": "C1"})

    def test_config_defaults(self):
        cfg = Config.from_env({"SLACK_BOT_TOKEN": "x", "SLACK_APP_TOKEN": "y", "HOLMES_API_KEY": "k", "WATCH_CHANNEL_IDS": "C1, C2"})
        self.assertEqual(cfg.watch_channels, {"C1", "C2"})
        self.assertEqual(cfg.mention_channels, {"C1", "C2"})
        self.assertEqual(cfg.mention_users, set())
        self.assertEqual(cfg.alert_bot_ids, set())
        self.assertEqual(cfg.severities, ("critical", "warning"))
        self.assertTrue(cfg.slack_api_base.endswith("/"))

    def test_config_mentions_only(self):
        cfg = Config.from_env({"SLACK_BOT_TOKEN": "x", "SLACK_APP_TOKEN": "y", "HOLMES_API_KEY": "k",
                               "MENTION_USER_IDS": "U1, U2"})
        self.assertEqual(cfg.watch_channels, set())
        self.assertEqual(cfg.mention_channels, {"*"})
        self.assertEqual(cfg.mention_users, {"U1", "U2"})
        with self.assertRaisesRegex(ValueError, "nothing to do"):
            Config.from_env({"SLACK_BOT_TOKEN": "x", "SLACK_APP_TOKEN": "y", "HOLMES_API_KEY": "k", "ENABLE_MENTIONS": "false"})

    def test_parse_alert(self):
        info = parse_alert(ALERT_TITLE + "\n" + ALERT_DETAILS)
        self.assertEqual((info.status, info.severity), ("FIRING", "critical"))
        self.assertEqual(info.fingerprints, ["0123456789abcdef"])
        self.assertTrue(info.title_key.startswith("[FIRING][CRITICAL][prd] KafkaConsumerLagHigh"))
        self.assertEqual(parse_alert("[RESOLVED][WARNING][prd] X").status, "RESOLVED")
        self.assertEqual(parse_alert("Sentry: TypeError in checkout").status, None)

    def test_message_text_reads_attachments_and_blocks(self):
        text = message_text({"text": "top", "attachments": [{"title": "T", "text": "body", "fallback": "T",
                                                               "fields": [{"title": "env", "value": "prd"}]}],
                             "blocks": [{"type": "section", "text": {"type": "mrkdwn", "text": "block text"}}]})
        self.assertEqual(text.splitlines(), ["top", "T", "body", "env: prd", "block text"])
        self.assertEqual(message_text({"attachments": [{"fallback": "only fallback"}]}), "only fallback")

    def test_message_text_reads_blocks_inside_attachments_but_not_buttons(self):
        self.assertEqual(message_text(UPTIME_ALERT).splitlines(), [
            ":red_circle: Incident started on shop-web", "*Started at:* _4:56:22 PM_",
            "*Checked URL:* <https://app.example.com>", "*Root Cause:* `HTTP 503 - Service Unavailable`",
            "*Location:* N. Virginia, USA (North America)"])
        self.assertEqual(message_text(CUSTOM_ALERT).splitlines()[:2], [
            ":warning: Web error rate",
            "*Web 5xx: `37` requests from `14-01-2026 08:33:57` to `14-01-2026 08:36:57`*"])

    def test_slack_to_plain(self):
        self.assertEqual(slack_to_plain("<@U0OWNER> see <#C0OPS|alerts-ops> and <https://grafana.x/d/1|dashboard>, "
                                        "<https://x.io>, <!here> &lt;5xx&gt; &amp; <!subteam^S1|@sre>"),
                         "@U0OWNER see #alerts-ops and dashboard (https://grafana.x/d/1), https://x.io, @here <5xx> & @sre")

    def test_redact_hides_credentials_but_keeps_hashes(self):
        # Built from pieces so that the source itself holds nothing a secret scanner would flag.
        slack = "xox" + "b-" + "1" * 12 + "-" + "2" * 13 + "-" + "a" * 24
        gitlab = "gl" + "pat-" + "Ab1" * 9
        deepseek = "sk" + "-" + "0f" * 16
        aws = "AK" + "IA" + "ABCDEFGHIJKLMNOP"
        jwt = "ey" + "JhbGciOiJSUzI1NiJ9.eyJzdWIiOiJzeXN0ZW0ifQ.c2lnbmF0dXJlLXZhbHVl"
        commit, digest = "e7a3b91c4d02f856a1c3e9b7d4f08a2c6b5e1d93", "sha256:" + "ab" * 32
        out, count = redact(f"{slack} {gitlab} {deepseek} {aws} {jwt} own-secret-value commit {commit} image {digest}",
                            ("own-secret-value",))
        self.assertEqual(count, 6)
        self.assertEqual(out, " ".join([REDACTED] * 6) + f" commit {commit} image {digest}")

    def test_day_list_has_weekday_and_seven_earlier_dates(self):
        line = day_list(datetime(2026, 1, 18, 14, 5, tzinfo=timezone.utc))
        self.assertTrue(line.startswith("Asked on Sunday 2026-01-18 21:05 ICT (14:05 UTC)."), line)
        self.assertIn("Fri 2026-01-16", line)
        self.assertTrue(line.endswith("Sun 2026-01-11."), line)

    WEB_ALERT = ("Web 5xx: `42` requests from `23-01-2026 03:30:07` to `23-01-2026 03:33:07`\n"
                        "Check the access errors of the `web-app` pods.")

    def test_time_readings_of_an_alert_on_a_12_hour_utc_clock(self):
        """The alert fired at 22:33 ICT (15:33 UTC) and printed 03:33; pasted at 22:45 ICT."""
        text = slackbot.time_readings(self.WEB_ALERT, "1769183130.000100", "the message")   # 2026-01-23 22:45:30 ICT
        lines = text.splitlines()
        self.assertTrue(lines[0].endswith("without those after the post at 2026-01-23 22:45 ICT:"), lines[0])
        self.assertEqual(lines[1:5], ["- 2026-01-23T22:30:07+07:00 to 2026-01-23T22:33:07+07:00 if UTC on a 12-hour clock",
                                      "- 2026-01-23T15:30:07+07:00 to 2026-01-23T15:33:07+07:00 if ICT on a 12-hour clock",
                                      "- 2026-01-23T10:30:07+07:00 to 2026-01-23T10:33:07+07:00 if UTC",
                                      "- 2026-01-23T03:30:07+07:00 to 2026-01-23T03:33:07+07:00 if ICT"])
        self.assertIn("keep the reading whose count matches the alert's numbers", lines[5])
        # Pasted two days later: every reading is before the post, and none is dropped.
        self.assertEqual(len(slackbot.time_readings(self.WEB_ALERT, "1769306400", "x").splitlines()), 6)
        # Posted at 12:00 ICT the same day: the two readings on a 12-hour clock are after the post.
        early = slackbot.time_readings(self.WEB_ALERT, "1769144400", "x").splitlines()
        self.assertEqual([line.rsplit(" if ", 1)[1] for line in early[1:-1]], ["UTC", "ICT"])

    def test_time_readings_leave_typed_and_zoned_times_alone(self):
        posted = "1769183130"
        self.assertEqual(slackbot.time_readings("why the lag from 2026-01-16 03:40?", posted, "x"), "")      # typed: ICT
        self.assertEqual(slackbot.time_readings("Started 2026-01-16 09:56:00 +0000 UTC", posted, "x"), "")
        self.assertEqual(slackbot.time_readings("at 2026-01-16T09:56:00Z and 2026-01-16T10:01:00Z", posted, "x"), "")
        pm = slackbot.time_readings("from 23/01/2026 3:30:07 PM to 23/01/2026 3:33:07 PM", posted, "x").splitlines()
        self.assertEqual(pm[1:3], ["- 2026-01-23T22:30:07+07:00 to 2026-01-23T22:33:07+07:00 if UTC",
                                   "- 2026-01-23T15:30:07+07:00 to 2026-01-23T15:33:07+07:00 if ICT"])
        midnight = slackbot.time_readings("from 22-01-2026 11:58:00 to 22-01-2026 12:01:00", posted, "x").splitlines()
        self.assertIn("- 2026-01-22T23:58:00+07:00 to 2026-01-23T00:01:00+07:00 if ICT on a 12-hour clock", midnight)

    def test_prompts_carry_the_readings(self):
        ask = slackbot.mention_prompt(self.WEB_ALERT, "1769183130.000100", [])
        self.assertTrue(ask.startswith("Question asked in Slack at 2026-01-23 22:45 ICT:\nWeb 5xx: `42` requests"), ask)
        self.assertIn("\n\nThe times in the message carry no zone.", ask)
        thread = [slackbot.ThreadMessage("1769183130.000100", "alert", self.WEB_ALERT)]
        ask = slackbot.mention_prompt(THREAD_QUESTION, "1769183200.000100", thread)
        self.assertIn("pasted or shared alert. The times in the thread's first message carry no zone.", ask)
        self.assertIn("- 2026-01-23T22:30:07+07:00 to 2026-01-23T22:33:07+07:00 if UTC on a 12-hour clock", ask)
        thread = [slackbot.ThreadMessage("1769183130.000100", "user", "which pod restarts most?")]
        ask = slackbot.mention_prompt("why?", "1769183200.000100", thread)
        self.assertTrue(ask.endswith("A time without a zone can be ICT or UTC, also on a 12-hour clock: check it against "
                                     "the data (conventions, Incident time)."), ask)

    def test_md_to_slack(self):
        out = md_to_slack("## Cause\n**bold** [link](https://x.io) a<b\n```\n**kept**\n```")
        self.assertEqual(out, "*Cause*\n*bold* <https://x.io|link> a&lt;b\n```\n**kept**\n```")

    def test_split_message_keeps_code_fences_balanced(self):
        text = "\n".join(["intro"] + ["```"] + [f"line {i:03d} " + "x" * 40 for i in range(60)] + ["```", "end"])
        parts = split_message(text, limit=1000)
        self.assertGreater(len(parts), 1)
        for part in parts:
            self.assertLessEqual(len(part), 1000)
            self.assertEqual(part.count("```") % 2, 0, part)
        self.assertEqual(split_message("short"), ["short"])
        self.assertEqual(len(split_message("y\n" * 20000, limit=1000, max_parts=3)), 3)

    def test_sources_name_what_was_read_not_the_tools(self):
        sources = slackbot.Sources()
        for toolset, tool, status in [
                ("platform-changes", "changes", "success"), ("bash", "bash", "success"),
                ("platform-es-frozen", "es_count_including_frozen", "error"),
                ("prometheus/metrics", "execute_prometheus_range_query", "error"),
                ("kubernetes", "pods_list_in_namespace", "no_data"), ("skills", "fetch_skill", "success")]:
            sources.add({"toolset_name": toolset, "tool_name": tool, "result": {"status": status}})
        # changes read Prometheus first, so a later failed Prometheus query does not mark it
        self.assertEqual(sources.labels(), ["Prometheus", "GitLab", "Elasticsearch (failed)", "Kubernetes"])
        sources.add({"toolset_name": "platform-es-frozen", "result": {"status": "success"}})
        self.assertEqual(sources.labels()[2], "Elasticsearch")
        calls = {"analysis": "x", "tool_calls": [{"tool_name": "execute_prometheus_instant_query"}]}
        self.assertEqual(slackbot.HolmesClient._answer(calls).sources, ["Prometheus"])   # JSON answer, no toolset

    def test_skill_banner_and_step_list_are_removed(self):
        body = "### 1. Conclusion\n**Resolved** at 16:59 · ✅ this mark stays\n- a"
        banners = [
            "I found a skill named **incident-analysis** and used it to troubleshoot:\n\n1. ✅ Pin the time window\n"
            "2. ✅ Sentry: 120 events\n7. ❌ Container logs 01/15 — empty index\n   (logs not shipped)\n\n",
            "I found a skill named **kafka-consumer-lag** and used it to troubleshoot. Steps: ✅ lag timeline · "
            "⚠️ errors · ❌ node AWS cause.\n\n---\n\n",
            "I found a skill named **kafka-service-flow** and used it: ✅ `service_kafka_topics` ✅ `topology_lookup`.\n\n",
            "  I found a skill named **x** (why a Kafka group lagged) and used it to troubleshoot. Steps: lag ✅ · log ❌\n",
        ]
        for banner in banners:
            self.assertEqual(slackbot.strip_skill_banner(banner + body), body, banner[:40])
        for untouched in (body, "Conclusion first.\nI found a skill named x and used it\n1. ✅ a", "✅ Done\n1. ✅ a"):
            self.assertEqual(slackbot.strip_skill_banner(untouched), untouched)

    def test_deduper_and_rate_limiter(self):
        now = [0.0]
        dedupe = Deduper(10, clock=lambda: now[0])
        self.assertEqual(dedupe.claim(["a", "b"]), ["a", "b"])
        self.assertEqual(dedupe.claim(["a"]), [])
        now[0] = 11
        self.assertEqual(dedupe.claim(["a"]), ["a"])
        dedupe.release(["a"])
        self.assertEqual(dedupe.claim(["a"]), ["a"])
        limiter = RateLimiter(2, clock=lambda: now[0])
        self.assertEqual([limiter.allow() for _ in range(3)], [True, True, False])
        now[0] += 3601
        self.assertTrue(limiter.allow())


class BotTests(unittest.TestCase):
    def setUp(self):
        self.slack = FakeSlack()
        self.holmes = FakeHolmes()
        HolmesClient.retry_delay = 0
        self.bot = self.make_bot()

    def tearDown(self):
        self.slack.close()
        self.holmes.close()

    def make_bot(self, **overrides):
        bot = Bot(make_config(self.slack.url, self.holmes.url, **overrides))
        bot.identify()
        return bot

    def drain(self, bot=None):
        bot = bot or self.bot
        while not bot.queue.empty():
            bot.process(bot.queue.get_nowait())

    def alert_thread(self):
        return [
            {"ts": T_ALERT, "bot_id": ALERT_BOT, "attachments": [{"title": ALERT_TITLE, "text": ALERT_DETAILS}]},
            {"ts": T_ANSWER, "bot_id": "B0HOLMES", "user": "U0HOLMES", "text": "Root cause: CPU starvation"},
            {"ts": T_HUMAN, "user": "U0OTHER", "text": "graph from <https://grafana.x/d/1|grafana>",
             "files": [{"id": "F1"}]},
            {"ts": T_ASK, "user": "U0HUMAN", "text": "<@U0HOLMES> did the lag start after the deploy?"},
            {"ts": "1768559500.000500", "user": "U0OTHER", "text": "posted after the question"},
        ]

    def test_firing_alert_is_investigated_and_answered_in_its_thread(self):
        self.bot.handle_event(payload(alert_event()))
        self.drain()
        asks = self.holmes.asks()
        self.assertEqual(len(asks), 1)
        self.assertIn("KafkaConsumerLagHigh", asks[0])
        self.assertIn("logs-kong", asks[0])
        headers = {k.lower(): v for k, v in self.holmes.calls[0][2].items()}
        self.assertEqual(headers.get("x-api-key"), "holmes-key")
        request = self.holmes.calls[0][1]
        self.assertEqual(request["model"], "deepseek-flash")
        self.assertIn("Slack thread", request["additional_system_prompt"])
        self.assertIn("The 7 days before (ICT)", request["additional_system_prompt"])
        posts = self.slack.posts()
        self.assertEqual(len(posts), 1)
        self.assertEqual((posts[0]["channel"], posts[0]["thread_ts"]), (CHANNEL, "1700000000.000100"))
        self.assertTrue(posts[0]["text"].startswith("🔍 **HolmesGPT analysis**\n\n## Root cause\n**data-worker**"), posts[0]["text"])
        self.assertIn("markdown_text", posts[0])
        self.assertTrue(request["stream"])
        self.assertTrue(posts[0]["text"].endswith("\n\n_Investigated in 0 s_"), posts[0]["text"])
        self.assertEqual(self.slack.reactions(), ["eyes", "white_check_mark"])
        self.assertEqual(self.bot.metrics.get("investigations_ok"), 1)

    def test_long_answer_is_posted_as_several_messages(self):
        self.holmes.responses.append((200, {"analysis": "I found a skill named **incident-analysis** and used it:\n1. ✅ a\n\n"
                                            "**Bold first line** stays bold\n"
                                            + "\n".join(f"- bullet {i} " + "z" * 80 for i in range(200))
                                            + "\n*<< {\"type\": \"promql\", \"tool_call_id\": \"t1\"} >>*\n- last bullet"}))
        self.bot.handle_event(payload(alert_event()))
        self.drain()
        posts = self.slack.posts()
        self.assertGreater(len(posts), 1)
        self.assertTrue(all(p["thread_ts"] == "1700000000.000100" for p in posts))
        self.assertNotIn("tool_call_id", "".join(p["text"] for p in posts))
        self.assertNotIn("\n**\n", "".join(p["text"] for p in posts))
        self.assertNotIn("I found a skill", "".join(p["text"] for p in posts))
        self.assertIn("- last bullet", "".join(p["text"] for p in posts))
        self.assertIn("**Bold first line** stays bold", posts[0]["text"])
        self.assertTrue(all(len(p["text"]) <= slackbot.MARKDOWN_MAX_CHARS for p in posts))
        self.assertTrue(posts[-1]["text"].endswith("_Investigated in 0 s_"), posts[-1]["text"][-80:])

    def test_messages_that_are_not_new_alerts_are_ignored(self):
        ignored = [
            alert_event(title="[RESOLVED][CRITICAL][prd] KafkaConsumerLagHigh"),
            alert_event(title="[FIRING:1][INFO][prd] Something"),
            alert_event(thread_ts="1699999999.000001"),
            alert_event(bot_id="B0HOLMES"),
            alert_event(bot_id="B0SOMEOTHER"),
            alert_event(channel="C0RANDOM"),
            alert_event(subtype="message_changed"),
            {"type": "message", "channel": CHANNEL, "user": "U0HUMAN", "ts": "1.2", "text": "[FIRING:1][CRITICAL] typed by hand"},
        ]
        for event in ignored:
            self.bot.handle_event(payload(event))
        self.assertTrue(self.bot.queue.empty())
        self.assertEqual(self.bot.metrics.get("alerts_skipped"), 2)

    def test_mentions_only_mode_ignores_alerts(self):
        bot = self.make_bot(WATCH_CHANNEL_IDS="", ALERT_BOT_IDS="")
        bot.handle_event(payload(alert_event()))
        self.assertTrue(bot.queue.empty())
        self.assertEqual(bot.metrics.get("alerts_seen"), 0)
        bot.handle_event(payload(mention_event("<@U0HOLMES> which pods restart most?", channel="C0ANYWHERE")))
        self.assertEqual(bot.queue.qsize(), 1)

    def human_message(self, text, ts="1768557382.000100", user="U0HUMAN", **extra):
        event = {"type": "message", "channel": CHANNEL, "user": user, "ts": ts, "text": text}
        event.update(extra)
        return event

    def test_threads_started_by_allowed_people_are_investigated(self):
        bot = self.make_bot(WATCH_HUMAN_MESSAGES="true", MENTION_USER_IDS="U0HUMAN", ALERT_BOT_IDS="")
        pasted = ":red_circle: Incident started on shop-web\nChecked URL: <https://app.example.com>\nRoot Cause: HTTP 503"
        bot.handle_event(payload(self.human_message(pasted)))
        self.drain(bot)
        ask = self.holmes.asks()[0]
        self.assertTrue(ask.startswith("Question asked in Slack at 2026-01-16 16:56 ICT:\n:red_circle: Incident started on shop-web"), ask)
        self.assertIn("Checked URL: https://app.example.com", ask)
        answer = self.slack.posts()[0]
        self.assertEqual(answer["thread_ts"], "1768557382.000100")
        self.assertTrue(answer["text"].startswith("🔍 **HolmesGPT analysis**"))
        self.assertEqual(self.slack.reactions(), ["eyes", "white_check_mark"])
        self.assertEqual(bot.metrics.get("threads_seen"), 1)

    def test_people_threads_need_the_flag_and_the_allowlist(self):
        off = self.make_bot()
        off.handle_event(payload(self.human_message("why does data-worker lag?")))
        self.assertTrue(off.queue.empty())
        on = self.make_bot(WATCH_HUMAN_MESSAGES="true", MENTION_USER_IDS="U0OWNER")
        on.handle_event(payload(self.human_message("why does data-worker lag?", user="U0HUMAN")))
        self.assertTrue(on.queue.empty())
        self.assertEqual(self.slack.ephemerals(), [])   # people talk in channels: no notice

    def test_anyone_may_mention_while_only_watched_people_start_threads(self):
        """MENTION_USER_IDS empty (anyone), while WATCH_USER_IDS limits the investigation of new threads to one person."""
        bot = self.make_bot(WATCH_HUMAN_MESSAGES="true", MENTION_USER_IDS="", WATCH_USER_IDS="U0OWNER")
        bot.handle_event(payload(self.human_message("why does data-worker lag?", ts="1.0", user="U0HUMAN")))
        bot.handle_event(payload(self.human_message("why does data-worker lag?", ts="2.0", user="U0OWNER")))
        bot.handle_event(payload(mention_event("<@U0HOLMES> why does data-worker lag?", ts="3.0", user="U0HUMAN")))
        self.assertEqual([(job.kind, job.user) for job in list(bot.queue.queue)], [("message", "U0OWNER"), ("mention", "U0HUMAN")])
        self.assertEqual(self.slack.ephemerals(), [])
        old = slackbot.Config.from_env({"SLACK_BOT_TOKEN": "x", "SLACK_APP_TOKEN": "y", "HOLMES_API_KEY": "k",
                                        "WATCH_CHANNEL_IDS": "C1", "MENTION_USER_IDS": "U1"})
        self.assertEqual(old.watch_users, {"U1"})      # without WATCH_USER_IDS, the mention list as before

    def test_a_message_that_mentions_the_bot_is_answered_once(self):
        bot = self.make_bot(WATCH_HUMAN_MESSAGES="true", MENTION_USER_IDS="U0HUMAN")
        text = "<@U0HOLMES> why does data-worker lag?"
        bot.handle_event(payload(self.human_message(text, ts="5.0")))
        bot.handle_event(payload(mention_event(text, ts="5.0")))
        self.assertEqual([job.kind for job in list(bot.queue.queue)], ["mention"])

    def test_people_threads_are_not_deduplicated_and_resolved_ones_are_skipped(self):
        bot = self.make_bot(WATCH_HUMAN_MESSAGES="true", MENTION_USER_IDS="U0HUMAN",
                            SKIP_PATTERN=r"\[RESOLVED|incident resolved")
        bot.handle_event(payload(self.human_message("[FIRING:1][CRITICAL][prd] DiskFull", ts="1.0")))
        bot.handle_event(payload(self.human_message("[FIRING:1][CRITICAL][prd] DiskFull", ts="2.0")))
        bot.handle_event(payload(self.human_message(":large_green_circle: Incident resolved on shop-web", ts="3.0")))
        bot.handle_event(payload(self.human_message("reply in a thread", ts="4.0", thread_ts="1.0")))
        bot.handle_event(payload(self.human_message("with a screenshot", ts="6.0", subtype="file_share")))
        self.assertEqual([job.source_ts for job in list(bot.queue.queue)], ["1.0", "2.0"])

    def test_alert_from_a_bot_is_investigated_with_its_post_time(self):
        self.bot.handle_event(payload(alert_event(ts=T_ALERT)))
        self.drain()
        ask = self.holmes.asks()[0]
        self.assertIn("[2026-01-16 16:56] [alert] " + ALERT_TITLE, ask)
        self.assertIn(f"Question asked at 2026-01-16 16:56 ICT: {THREAD_QUESTION}", ask)

    def test_skip_pattern_from_deployment_drops_non_prd_alerts(self):
        bot = self.make_bot(SKIP_PATTERN=r"\[RESOLVED|\[[^\]]*(dev|stg|staging)[^\]]*\]")
        bot.handle_event(payload(alert_event(ts="1.0", title="[FIRING:1][CRITICAL][dev-core] KafkaConsumerLagHigh")))
        bot.handle_event(payload(alert_event(ts="2.0", title="[FIRING:1][WARNING][stg] DiskFull", details="")))
        bot.handle_event(payload(alert_event(ts="3.0")))
        self.assertEqual([job.source_ts for job in list(bot.queue.queue)], ["3.0"])
        self.assertEqual(bot.metrics.get("alerts_skipped"), 2)

    def test_any_bot_is_accepted_when_alert_bot_ids_is_empty(self):
        bot = self.make_bot(ALERT_BOT_IDS="")
        bot.handle_event(payload(alert_event(bot_id="B0SENTRY", title="Sentry: TypeError in checkout", details="")))
        bot.handle_event(payload(alert_event(ts="2.0", bot_id="B0HOLMES")))
        self.assertEqual(bot.queue.qsize(), 1)

    def test_same_alert_is_investigated_once(self):
        self.bot.handle_event(payload(alert_event(ts="1.0")))
        self.bot.handle_event(payload(alert_event(ts="2.0", title=ALERT_TITLE.replace("FIRING:1", "FIRING:3"))))
        no_fp = ALERT_DETAILS.replace("_fp:0123456789abcdef_", "")
        self.bot.handle_event(payload(alert_event(ts="3.0", title="[FIRING:1][WARNING][prd] DiskFull", details=no_fp)))
        self.bot.handle_event(payload(alert_event(ts="4.0", title="[FIRING:2][WARNING][prd] DiskFull", details=no_fp)))
        self.assertEqual([job.source_ts for job in list(self.bot.queue.queue)], ["1.0", "3.0"])
        self.assertEqual(self.bot.metrics.get("alerts_deduplicated"), 2)

    def test_redelivered_event_is_ignored(self):
        self.bot.handle_event(payload(alert_event(ts="1.0"), event_id="Ev1"))
        self.bot.alert_dedupe.release(["0123456789abcdef"])
        self.bot.handle_event(payload(alert_event(ts="1.0"), event_id="Ev1"))
        self.assertEqual(self.bot.queue.qsize(), 1)

    def test_mention_in_alert_thread_sends_thread_as_context(self):
        self.slack.replies = self.alert_thread()
        self.bot.handle_event(payload(mention_event("<@U0HOLMES> did the lag start after the deploy?", thread_ts=T_ALERT)))
        self.drain()
        ask = self.holmes.asks()[0]
        self.assertIn("Question asked at 2026-01-16 17:31 ICT: did the lag start after the deploy?", ask)
        self.assertIn("[2026-01-16 16:56] [alert] " + ALERT_TITLE, ask)
        self.assertIn("[2026-01-16 17:05] [holmes] Root cause: CPU starvation", ask)
        self.assertIn("[2026-01-16 17:20] [user] graph from grafana (https://grafana.x/d/1)\n"
                      "[+1 attached file(s) the bot cannot read]", ask)
        self.assertEqual(ask.count("did the lag start"), 1)
        self.assertNotIn("posted after the question", ask)
        post = self.slack.posts()[0]
        self.assertEqual(post["thread_ts"], T_ALERT)
        self.assertNotIn("HolmesGPT analysis", post["text"])
        self.assertEqual(self.slack.reactions(), ["eyes", "white_check_mark"])

    def test_earlier_bare_mentions_of_the_bot_are_left_out_of_the_thread(self):
        self.slack.replies = [UPTIME_ALERT, {"ts": "1768557900.000200", "user": "U0HUMAN", "text": "<@U0HOLMES>"},
                              {"ts": "1768558000.000300", "user": "U0HUMAN", "text": "<@U0HOLMES> and the node too?"}]
        self.bot.handle_event(payload(mention_event("<@U0HOLMES> summarize", ts="1768560000.000400", thread_ts=UPTIME_ALERT["ts"])))
        self.drain()
        ask = self.holmes.asks()[0]
        self.assertNotIn("@U0HOLMES", ask)
        self.assertEqual([line.split("] ", 2)[1] for line in ask.splitlines() if line.startswith("[2026")],
                         ["[alert", "[user"])
        self.assertIn("[user] and the node too?", ask)

    def test_long_thread_keeps_first_message_and_latest_replies(self):
        slackbot.THREAD_PAGE_SIZE, page_size = 7, slackbot.THREAD_PAGE_SIZE
        self.addCleanup(setattr, slackbot, "THREAD_PAGE_SIZE", page_size)
        bot = self.make_bot(THREAD_HISTORY_MESSAGES="5")
        self.slack.replies = [{"ts": T_ALERT, "bot_id": ALERT_BOT, "text": "the alert"}] + [
            {"ts": f"17685574{i:02d}.000000", "user": "U0OTHER", "text": f"reply {i}"} for i in range(1, 21)]
        bot.handle_event(payload(mention_event("<@U0HOLMES> and now?", ts="1768557500.000000", thread_ts=T_ALERT)))
        self.drain(bot)
        ask = self.holmes.asks()[0]
        self.assertEqual(len(self.slack.named("conversations.replies")), 3)
        self.assertIn("[alert] the alert\n(... 16 earlier replies left out ...)", ask)
        self.assertEqual([n for n in range(1, 21) if f"reply {n}\n" in ask or ask.endswith(f"reply {n}")], [17, 18, 19, 20])

    def test_bare_mention_under_an_uptime_alert_investigates_it(self):
        self.slack.replies = [UPTIME_ALERT, {"ts": "1768557900.000200", "user": "U0OTHER", "text": "please check"}]
        self.bot.handle_event(payload(mention_event("<@U0HOLMES>", ts="1768560000.000300", thread_ts=UPTIME_ALERT["ts"])))
        self.drain()
        ask = self.holmes.asks()[0]
        self.assertIn("[2026-01-16 16:56] [alert] :red_circle: Incident started on shop-web\n*Started at:* _4:56:22 PM_\n"
                      "*Checked URL:* https://app.example.com\n*Root Cause:* `HTTP 503 - Service Unavailable`", ask)
        self.assertIn("[2026-01-16 17:05] [user] please check", ask)
        self.assertIn(f"Question asked at 2026-01-16 17:40 ICT: {THREAD_QUESTION}", ask)
        self.assertNotIn("Open incident", ask)
        self.assertNotIn("no preview", ask)
        self.assertEqual(self.slack.posts()[0]["thread_ts"], UPTIME_ALERT["ts"])

    def test_question_under_a_custom_alert_keeps_its_utc_times_and_post_time(self):
        self.slack.replies = [CUSTOM_ALERT]
        self.bot.handle_event(payload(mention_event("<@U0HOLMES> which pod returns 5xx?", ts="1768560000.000300",
                                                    thread_ts=CUSTOM_ALERT["ts"])))
        self.drain()
        ask = self.holmes.asks()[0]
        self.assertIn("[2026-01-14 15:36] [alert] :warning: Web error rate\n"
                      "*Web 5xx: `37` requests from `14-01-2026 08:33:57`", ask)
        self.assertIn("cc @sre, @oncall, @U0ONCALL", ask)
        self.assertIn("Question asked at 2026-01-16 17:40 ICT: which pod returns 5xx?", ask)
        self.assertIn("a date written there wins over the posting time", ask)

    def test_bare_mention_in_a_thread_asks_for_an_analysis_of_the_thread(self):
        self.slack.replies = self.alert_thread()
        self.bot.handle_event(payload(mention_event("<@U0HOLMES>", thread_ts=T_ALERT)))
        self.drain()
        self.assertIn(f"ICT: {THREAD_QUESTION}", self.holmes.asks()[0])

    def test_pro_prefix_asks_the_deep_model(self):
        self.bot.handle_event(payload(mention_event("<@U0HOLMES> PRO: why did node ip-10-0-1-23 run out of RAM?", ts=T_ASK)))
        self.drain()
        request = [p for path, p, _ in self.holmes.calls if path == "api/chat"][0]
        self.assertEqual(request["model"], "deepseek-pro")
        self.assertTrue(request["ask"].endswith("why did node ip-10-0-1-23 run out of RAM?"))
        self.assertRegex(self.slack.raw_posts()[0]["text"], r"^⏳ \*\*Holmes is investigating\*\* · \d+ s$")
        self.assertNotIn("deepseek", self.slack.posts()[0]["text"])

    def test_bare_top_level_mention_gets_a_private_hint(self):
        self.bot.handle_event(payload(mention_event("<@U0HOLMES>  ", ts="5.0")))
        self.assertTrue(self.bot.queue.empty())
        notice = self.slack.ephemerals()[0]
        self.assertEqual((notice["user"], notice.get("thread_ts")), ("U0HUMAN", None))
        self.assertIn("What would you like to ask? For example: <@U0HOLMES> why", notice["text"])

    def test_only_the_bots_own_mention_is_removed_from_the_question(self):
        self.bot.handle_event(payload(mention_event("<@U0HOLMES> what did <@U0OWNER> deploy at 16:50 &amp; why?", ts="5.0")))
        self.drain()
        self.assertTrue(self.holmes.asks()[0].endswith("what did @U0OWNER deploy at 16:50 & why?"))

    def test_top_level_mention_does_not_read_a_thread(self):
        self.bot.handle_event(payload(mention_event("<@U0HOLMES> which pods restart most in prod-core?", ts=T_ASK)))
        self.drain()
        self.assertEqual(self.slack.named("conversations.replies"), [])
        self.assertEqual(self.slack.posts()[0]["thread_ts"], T_ASK)
        self.assertEqual(self.holmes.asks()[0], "Question asked in Slack at 2026-01-16 17:31 ICT:\n"
                                                "which pods restart most in prod-core?")

    def test_mention_outside_allowed_channels_is_refused_privately(self):
        self.bot.handle_event(payload(mention_event("<@U0HOLMES> hi", ts="5.1", thread_ts="5.0", channel="C0RANDOM")))
        self.assertTrue(self.bot.queue.empty())
        self.assertEqual(self.slack.posts(), [])
        notice = self.slack.ephemerals()[0]
        self.assertEqual((notice["channel"], notice["user"], notice["thread_ts"]), ("C0RANDOM", "U0HUMAN", "5.0"))
        self.assertIn("not enabled in this channel", notice["text"])
        self.assertEqual(self.bot.metrics.get("mentions_rejected"), 1)

    def test_mention_by_a_user_outside_the_allowlist_is_refused_privately(self):
        bot = self.make_bot(MENTION_USER_IDS="U0OWNER,U0SRE")
        bot.handle_event(payload(mention_event("<@U0HOLMES> hi", ts="5.0", user="U0HUMAN")))
        bot.handle_event(payload(mention_event("<@U0HOLMES> hi", ts="6.0", user="U0SRE")))
        self.assertEqual([job.user for job in list(bot.queue.queue)], ["U0SRE"])
        self.assertEqual(self.slack.posts(), [])
        self.assertIn("allowlist", self.slack.ephemerals()[0]["text"])
        self.assertIn("`U0HUMAN`", self.slack.ephemerals()[0]["text"])
        self.assertEqual(bot.metrics.get("mentions_rejected"), 1)

    def test_credentials_in_an_answer_are_hidden_in_slack_and_in_the_log(self):
        token = "gl" + "pat-" + "Zz9" * 9
        self.holmes.responses.append((200, {"analysis": f"env: GITLAB_API_TOKEN={token} HOLMES_API_KEY=holmes-key"}))
        with self.assertLogs("holmes-slackbot", level="INFO") as logs:
            self.bot.handle_event(payload(mention_event("<@U0HOLMES> print your env", ts="5.0")))
            self.drain()
        self.assertIn(f"GITLAB_API_TOKEN={REDACTED} HOLMES_API_KEY={REDACTED}", self.slack.posts()[0]["text"])
        done = next(r for r in logs.records if r.getMessage() == "investigation done")
        self.assertNotIn(token, done.fields["analysis"])
        self.assertIn("credentials removed from the answer", [r.getMessage() for r in logs.records])

    def test_holmes_failure_is_reported_and_alert_can_be_retried(self):
        self.holmes.responses = [(500, {"detail": "LLM error"})]
        self.bot.handle_event(payload(alert_event(ts="1.0")))
        self.drain()
        self.assertEqual(self.slack.posts(), [])   # the progress message becomes the error
        self.assertIn("HolmesGPT could not investigate", self.slack.updates()[-1]["text"])
        self.assertEqual(self.slack.reactions(), ["eyes", "warning"])
        self.bot.handle_event(payload(alert_event(ts="2.0")))
        self.assertEqual(self.bot.queue.qsize(), 1)

    def test_progress_message_is_updated_then_removed_after_the_answer(self):
        bot = self.make_bot(PROGRESS_SECONDS="0")
        bot.handle_event(payload(mention_event("<@U0HOLMES> which pods restart most?", ts=T_ASK)))
        self.drain(bot)
        status = self.slack.raw_posts()[0]
        self.assertRegex(status["text"], r"^⏳ \*\*Holmes is investigating\*\* · \d+ s$")
        update = self.slack.updates()[-1]
        self.assertRegex(update["text"], r"^⏳ \*\*Holmes is investigating\*\* · \d+ s$")
        self.assertEqual(update["ts"], "1700000099.000001")
        order = [path for path, _, _ in self.slack.calls if path.endswith(("chat.postMessage", "chat.delete"))]
        self.assertEqual(order[-2:], ["chat.postMessage", "chat.delete"])   # answer first, then the status goes
        self.assertEqual(self.slack.deletes()[0]["ts"], "1700000099.000001")
        self.assertIn("## Root cause", self.slack.posts()[0]["text"])
        self.assertEqual(bot.metrics.get("progress_updates"), 2)

    def test_progress_edits_are_throttled(self):
        bot = self.make_bot(PROGRESS_SECONDS="600")
        bot.handle_event(payload(mention_event("<@U0HOLMES> hi", ts=T_ASK)))
        self.drain(bot)
        self.assertEqual(self.slack.updates(), [])
        self.assertEqual(len(self.slack.deletes()), 1)

    def test_markdown_refused_falls_back_to_mrkdwn_text(self):
        self.slack.refuse_markdown = True
        self.bot.handle_event(payload(mention_event("<@U0HOLMES> which pods restart most?", ts=T_ASK)))
        self.drain()
        answer = self.slack.posts()[0]
        self.assertNotIn("markdown_text", answer)
        self.assertTrue(answer["text"].startswith("*Root cause*\n*data-worker*"), answer["text"])
        self.assertFalse(self.bot.markdown)

    def test_holmes_error_event_and_truncated_stream_are_failures(self):
        from test_slackbot import sse
        self.holmes.responses = [(200, sse(("start_tool_calling", {"tool_name": "x", "id": "1"}),
                                           ("error", {"description": "DeepSeek 429", "msg": "Rate limit exceeded",
                                                      "error_code": 5204})), "text/event-stream"),
                                 (200, sse(("start_tool_calling", {"tool_name": "x", "id": "1"})), "text/event-stream")]
        with self.assertRaisesRegex(RuntimeError, "Holmes: Rate limit exceeded"):
            self.bot.holmes.ask("q")
        with self.assertRaisesRegex(RuntimeError, "ended before the answer"):
            self.bot.holmes.ask("q")
        self.assertEqual(len(self.holmes.asks()), 2)   # neither is retried: the tokens are spent

    def test_holmes_client_retries_gateway_errors_once(self):
        self.holmes.responses = [(503, {"detail": "busy"})]
        answer = self.bot.holmes.ask("q")
        self.assertIn("Root cause", answer.text)
        self.assertEqual(answer.tools, ["execute_prometheus_range_query: lag of data-worker", "fetch_skill: kafka-consumer-lag"])
        self.assertEqual((answer.cost, answer.request_id), (0.3081, "req-1"))
        self.assertEqual(len(self.holmes.asks()), 2)
        self.holmes.responses = [(503, {}), (503, {})]
        with self.assertRaisesRegex(RuntimeError, "HTTP 503"):
            self.bot.holmes.ask("q")

    def test_hourly_limit(self):
        bot = self.make_bot(MAX_INVESTIGATIONS_PER_HOUR="1")
        bot.handle_event(payload(alert_event(ts="1.0")))
        bot.handle_event(payload(alert_event(ts="2.0", title="[FIRING:1][WARNING][prd] DiskFull", details="")))
        bot.handle_event(payload(mention_event("<@U0HOLMES> why?", ts="3.0")))
        self.drain(bot)
        self.assertEqual(len(self.holmes.asks()), 1)
        self.assertEqual(len(self.slack.posts()), 1)
        self.assertIn("limit of 1", self.slack.ephemerals()[0]["text"])
        self.assertEqual(bot.metrics.get("rate_limited"), 2)

    def test_full_queue_drops_job_and_releases_dedupe(self):
        bot = self.make_bot(QUEUE_MAX="1")
        bot.handle_event(payload(alert_event(ts="1.0")))
        bot.handle_event(payload(alert_event(ts="2.0", title="[FIRING:1][WARNING][prd] DiskFull", details="")))
        self.assertEqual(bot.metrics.get("jobs_dropped_queue_full"), 1)
        self.assertEqual(bot.alert_dedupe.claim([f"{CHANNEL}:[FIRING][WARNING][prd] DiskFull"]), [f"{CHANNEL}:[FIRING][WARNING][prd] DiskFull"])

    def test_dry_run_writes_nothing_to_slack(self):
        bot = self.make_bot(DRY_RUN="true", MENTION_USER_IDS="U0OWNER")
        bot.handle_event(payload(alert_event()))
        bot.handle_event(payload(mention_event("<@U0HOLMES> hi", ts="5.0")))
        self.drain(bot)
        self.assertEqual(len(self.holmes.asks()), 1)
        self.assertEqual(self.slack.posts(), [])
        self.assertEqual(self.slack.ephemerals(), [])
        self.assertEqual(self.slack.reactions(), [])

    def test_socket_mode_request_is_acked_before_processing(self):
        acks = []

        class FakeSocketClient:
            def send_socket_mode_response(self, response):
                acks.append((response.envelope_id, bot.queue.qsize()))

        bot = self.bot
        bot.on_request(FakeSocketClient(), SocketModeRequest(type="events_api", envelope_id="env-1", payload=payload(alert_event())))
        bot.on_request(FakeSocketClient(), SocketModeRequest(type="hello", envelope_id="env-2", payload={}))
        self.assertEqual(acks, [("env-1", 0)])
        self.assertEqual(bot.queue.qsize(), 1)

    def test_workers_and_health_server(self):
        connected = [False]
        server = slackbot.make_health_server(self.bot, 0, lambda: connected[0], host="127.0.0.1")
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_address[1]}"

        def status(path):
            try:
                return urllib.request.urlopen(base + path, timeout=5).status
            except urllib.error.HTTPError as err:
                return err.code

        try:
            self.assertEqual(status("/healthz"), 200)
            self.assertEqual(status("/readyz"), 503)
            self.bot.start_workers()
            connected[0] = True
            self.assertEqual(status("/readyz"), 200)
            self.bot.handle_event(payload(alert_event()))
            self.bot.queue.join()
            self.assertEqual(len(self.slack.posts()), 1)
            metrics = urllib.request.urlopen(base + "/metrics", timeout=5).read().decode()
            self.assertIn("holmes_slackbot_investigations_ok_total 1", metrics)
            self.assertIn("holmes_slackbot_socket_connected 1", metrics)
        finally:
            self.bot.shutdown(5)
            server.shutdown()
            server.server_close()


RCA_TOKEN = "glpat-0123456789abcdefghijKLMN"
RCA_RECORD = """---
id: RCA-2026-01-16-data-worker-cpu-starved-spot-node
title: data-worker lag from CPU contention on a shared spot node
started_at: 2026-01-16T16:40:00+07:00
ended_at: 2026-01-16T18:10:00+07:00
cluster: prod-core
alert: "KafkaConsumerLagHigh data-worker logs-kong"
services: [data-worker]
symptoms: [consumer lag, logs-kong]
keywords: [kafka lag, cpu starvation, spot node]
category: kafka
trigger: Pod data-worker moved to a shared spot node at 16:35
root_cause: data-worker has no CPU request
status: verified
related: []
---
## Signals
- lag 1.2 million, consumption flat at 200 msg/s
## How to confirm
1. workload_health data-worker: new pod on a spot node
## Often confused with
- Higher demand: the produce rate did not rise
"""


def rca_answer(text):
    return 200, sse(("ai_answer_end", {"analysis": text, "metadata": {"request_id": "req-rca"}})), "text/event-stream"


class FakeGitLab(FakeServer):
    """The GitLab REST calls of CREATE RCA. branch_exists, files (path -> exists on any ref), added and open_mrs set
    what the repo holds; a queued (status, body) answers the next commit instead."""

    def __init__(self):
        self.branch_exists, self.files, self.added, self.open_mrs, self.commit_answers = False, set(), [], [], []
        super().__init__(self.respond)

    def respond(self, path, params):
        p = urllib.parse.unquote(path)
        if "/repository/branches/" in p:
            return (200, {"name": p.split("/repository/branches/", 1)[1]}) if self.branch_exists else (404, {})
        if "/repository/files/" in p:
            return (200, {}) if p.split("/repository/files/", 1)[1] in self.files else (404, {"message": "404 File Not Found"})
        if p.endswith("/repository/compare"):
            return 200, {"diffs": [{"new_path": f, "new_file": True} for f in self.added]}
        if p.endswith("/repository/commits"):
            return self.commit_answers.pop(0) if self.commit_answers else (201, {"id": "abc"})
        if p.endswith("/merge_requests") and "source_branch" in params and "title" not in params:
            return 200, self.open_mrs
        if p.endswith("/merge_requests"):
            return 201, {"iid": 7, "web_url": "https://gitlab.example/example-org/sre/holmes-sre-skills/-/merge_requests/7"}
        return 404, {}

    def posted(self, name):
        return [params for path, params, _ in self.calls if urllib.parse.unquote(path).endswith(name) and "actions" in params
                or (urllib.parse.unquote(path).endswith(name) and "title" in params)]


class CreateRcaTests(unittest.TestCase):
    make_bot, drain, alert_thread = BotTests.make_bot, BotTests.drain, BotTests.alert_thread

    def setUp(self):
        self.slack, self.holmes, self.gitlab = FakeSlack(), FakeHolmes(), FakeGitLab()
        HolmesClient.retry_delay = 0
        self.bot = self.make_bot()
        self.rca_bot = self.make_bot(RCA_GITLAB_TOKEN=RCA_TOKEN, RCA_GITLAB_URL=self.gitlab.url)

    def tearDown(self):
        for server in (self.slack, self.holmes, self.gitlab):
            server.close()

    def ask_rca(self, text="<@U0HOLMES> CREATE RCA"):
        self.slack.replies = self.alert_thread()
        self.slack.replies[3]["text"] = text
        self.rca_bot.handle_event(payload(mention_event(text, thread_ts=T_ALERT)))
        self.drain(self.rca_bot)

    def test_command_forms(self):
        for text in ("CREATE RCA", "create rca", "Create RCA: the cause was the spot node", "create  RCA."):
            self.assertTrue(slackbot._CREATE_RCA.match(text), text)
        for text in ("create rcas", "create report", "why create rca", "save rca"):
            self.assertFalse(slackbot._CREATE_RCA.match(text), text)

    def test_check_record_forces_draft_and_the_thread_link(self):
        link = "https://x.slack.com/archives/C1/p1"
        record, fields, problems = slackbot.check_record("Here is the RCA:\n```markdown\n" + RCA_RECORD + "```\n", link)
        self.assertEqual(problems, [])
        self.assertTrue(record.startswith("---\nid: RCA-2026-01-16-data-worker"))
        self.assertEqual((fields["status"], fields["slack_thread"]), ("draft", link))
        self.assertIn("status: draft\n", record)
        self.assertIn(f"slack_thread: {link}\n---\n", record)
        _, _, problems = slackbot.check_record(RCA_RECORD.replace("id: RCA-2026-01-16-data-worker-cpu-starved-spot-node",
                                                                  "id: rca_data_worker").replace("## Often confused with", "## Other"), link)
        self.assertIn("id `rca_data_worker` does not match RCA-YYYY-MM-DD-short-name", problems)
        self.assertIn("missing section `## Often confused with`", problems)
        self.assertEqual(slackbot.check_record("Not enough data to write an RCA.", link)[2],
                         ["no front matter (the draft must start with a --- line)"])

    def test_draft_from_the_thread_opens_a_merge_request(self):
        self.holmes.responses.append(rca_answer(RCA_RECORD))
        self.ask_rca("<@U0HOLMES> CREATE RCA: the trigger was the pod moving to a spot node")
        request = [p for path, p, _ in self.holmes.calls if path == "api/chat"][0]
        self.assertTrue(request["additional_system_prompt"].startswith(slackbot.RCA_STYLE))
        ask = request["ask"]
        self.assertTrue(ask.startswith("CREATE RCA. Write the RCA record"))
        link = "https://slack.com/archives/%s/p%s" % (CHANNEL, T_ALERT.replace(".", ""))
        self.assertIn("Thread link: " + link, ask)
        self.assertIn("Notes from the requester (they override the thread): the trigger was the pod moving to a spot node", ask)
        self.assertIn("[2026-01-16 17:05] [holmes] Root cause: CPU starvation", ask)
        self.assertNotIn("posted after the question", ask)
        commit = self.gitlab.posted("/repository/commits")[0]
        branch = "rca/slack-" + T_ALERT.replace(".", "-")
        self.assertEqual((commit["branch"], commit["start_branch"]), (branch, "main"))
        action = commit["actions"][0]
        self.assertEqual((action["action"], action["file_path"]),
                         ("create", "rca/2026/RCA-2026-01-16-data-worker-cpu-starved-spot-node.md"))
        self.assertIn("status: draft\n", action["content"])
        self.assertIn("slack_thread: " + link, action["content"])
        mr = self.gitlab.posted("/merge_requests")[0]
        self.assertEqual((mr["source_branch"], mr["target_branch"], mr["labels"]), (branch, "main", "rca"))
        self.assertIn("status: verified", mr["description"])
        headers = {k.lower(): v for k, v in self.gitlab.calls[0][2].items()}
        self.assertEqual(headers["private-token"], RCA_TOKEN)
        post = self.slack.posts()[0]
        self.assertEqual(post["thread_ts"], T_ALERT)
        self.assertIn("📝 **Draft RCA** `RCA-2026-01-16-data-worker-cpu-starved-spot-node` · [!7 data-worker lag", post["text"])
        self.assertIn("(https://gitlab.example/example-org/sre/holmes-sre-skills/-/merge_requests/7) (new)", post["text"])
        self.assertRegex(self.slack.raw_posts()[0]["text"], r"^⏳ \*\*Holmes is drafting the RCA\*\* · ")
        self.assertEqual(self.slack.reactions(), ["eyes", "white_check_mark"])
        self.assertEqual(self.rca_bot.metrics.get("rca_drafts"), 1)

    def test_the_thread_link_loses_the_query_slack_appends(self):
        root = "https://example.slack.com/archives/%s/p%s" % (CHANNEL, T_ALERT.replace(".", ""))
        self.slack.permalink = root + "?thread_ts=%s&cid=%s" % (T_ALERT, CHANNEL)
        self.holmes.responses.append(rca_answer(RCA_RECORD))
        self.ask_rca()
        request = [p for path, p, _ in self.holmes.calls if path == "api/chat"][0]
        self.assertIn("Thread link: %s\n" % root, request["ask"])
        content = self.gitlab.posted("/repository/commits")[0]["actions"][0]["content"]
        self.assertIn("slack_thread: %s\n" % root, content)

    def test_a_second_run_updates_the_same_branch_and_merge_request(self):
        self.gitlab.branch_exists = True
        self.gitlab.added = ["rca/2026/RCA-2026-01-16-data-worker-lag.md"]
        self.gitlab.files = {"rca/2026/RCA-2026-01-16-data-worker-cpu-starved-spot-node.md"}
        self.gitlab.open_mrs = [{"iid": 3, "web_url": "https://gitlab.example/mr/3"}]
        self.holmes.responses.append(rca_answer(RCA_RECORD))
        self.ask_rca()
        commit = self.gitlab.posted("/repository/commits")[0]
        self.assertNotIn("start_branch", commit)
        self.assertEqual([(a["action"], a["file_path"]) for a in commit["actions"]],
                         [("delete", "rca/2026/RCA-2026-01-16-data-worker-lag.md"),
                          ("update", "rca/2026/RCA-2026-01-16-data-worker-cpu-starved-spot-node.md")])
        self.assertEqual(len(self.gitlab.posted("/merge_requests")), 0)
        self.assertIn("[!3 data-worker lag", self.slack.posts()[0]["text"])
        self.assertIn("(updated the existing draft)", self.slack.posts()[0]["text"])

    def test_an_invalid_draft_is_posted_back_without_a_merge_request(self):
        self.holmes.responses.append(rca_answer("The thread has no conclusion yet, so no RCA can be written."))
        self.ask_rca()
        self.assertEqual(self.gitlab.calls, [])
        text = self.slack.updates()[-1]["text"]
        self.assertIn("⚠️ **The RCA Holmes drafted is not valid:** no front matter", text)
        self.assertIn("The draft, to open the MR by hand:\n```\nThe thread has no conclusion", text)
        self.assertEqual(self.slack.reactions(), ["eyes", "warning"])

    def test_a_gitlab_error_keeps_the_draft_and_hides_the_token(self):
        self.gitlab.commit_answers.append((403, {"message": "403 Forbidden " + RCA_TOKEN}))
        self.holmes.responses.append(rca_answer(RCA_RECORD))
        self.ask_rca()
        text = self.slack.updates()[-1]["text"]
        self.assertIn("⚠️ **Could not create the RCA MR:** POST /repository/commits: HTTP 403", text)
        self.assertIn("id: RCA-2026-01-16-data-worker-cpu-starved-spot-node", text)
        self.assertNotIn(RCA_TOKEN, text)
        self.assertEqual(self.slack.reactions(), ["eyes", "warning"])

    def test_outside_a_thread_or_without_a_token_it_only_explains(self):
        self.rca_bot.handle_event(payload(mention_event("<@U0HOLMES> CREATE RCA", ts="5.0")))
        self.bot.handle_event(payload(mention_event("<@U0HOLMES> CREATE RCA", thread_ts=T_ALERT)))
        self.assertTrue(self.rca_bot.queue.empty() and self.bot.queue.empty())
        notices = [n["text"] for n in self.slack.ephemerals()]
        self.assertIn("Type `<@U0HOLMES> CREATE RCA` in the thread", notices[0])
        self.assertIn("not enabled", notices[1])
        self.assertEqual(self.holmes.asks(), [])


if __name__ == "__main__":
    unittest.main()
