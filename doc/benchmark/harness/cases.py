"""Phase 0 eval set (2026-10-19): 4 past incidents still inside Prometheus retention and 3 everyday questions.
Each case is asked the way the Slack bot asks it: an alert as the first message of a thread, or a person's message.
Incident dates, names and figures here are illustrative; replace them with incidents of your own environment."""
ALERTS = {
    "503": {"ts": "1791448868.000100", "bot_id": "B0UPTIME", "text": ":red_circle: Incident started on shop-web",
            "attachments": [{"color": "#e01e5a", "blocks": [{"type": "section", "text": {"type": "mrkdwn", "text": (
                "*Started at:* _3:41:08 PM_\n*Duration:* 2 minutes and 41 seconds\n*Checked URL:* <https://app.example.com|app.example.com>\n"
                "*Root Cause:* `HTTP 503 - Service Unavailable`\n*Location:* N. Virginia, USA (North America)")}}]}]},
    "499": {"ts": "1791288941.000200", "bot_id": "B0CUSTOM", "text": ":warning: Web access errors",
            "attachments": [{"color": "#d72b3f", "text": (
                "*Web 499: `84` requests from `06-10-2026 12:12:40` to `06-10-2026 12:15:40`*\n"
                "Check the access errors of the `web-app` pods.\ncc @oncall")}]},
    # 2026-11-05 additions (dependency check): another uptime alert, and a web alert whose hh is a 12-hour UTC
    # clock (02:03 = 14:03 UTC = 21:03 ICT).
    "503-2": {"ts": "1790237500.000300", "bot_id": "B0UPTIME", "text": ":red_circle: Incident started on shop-web",
              "attachments": [{"color": "#e01e5a", "blocks": [{"type": "section", "text": {"type": "mrkdwn", "text": (
                  "*Started at:* _3:11:40 PM_\n*Checked URL:* <https://app.example.com|app.example.com>\n"
                  "*Root Cause:* `HTTP 503 - Service Unavailable`\n*Location:* Ohio, USA (North America)")}}]}]},
    "499-2": {"ts": "1792505201.000400", "bot_id": "B0CUSTOM", "text": ":warning: Web access errors",
              "attachments": [{"color": "#d72b3f", "text": (
                  "*Web 499: `97` requests from `20-10-2026 02:03:40` to `20-10-2026 02:06:40`*\n"
                  "Check the access errors of the `web-app` pods.\ncc @oncall")}]},
}
CASES = {
    "I1": {"title": "Sentry cs-message-worker, prod-core 2026-09-29 10:12 ICT", "kind": "message", "text": (
        "Sentry reported `cs-message-worker` at 10:12 ICT on 2026-09-29: \"An error occurred using the connection to "
        "database 'cs' on server 'tcp://postgres-master.int.example.com:5432'\" (issue CS-MESSAGE-WORKER-2K, 540 events in "
        "about 40 seconds). Is something wrong with the cs database? Why?")},
    "I2": {"title": "Uptime 503 app.example.com, prod-core 2026-10-08 15:41 ICT", "kind": "alert", "alert": "503"},
    "I3": {"title": "Web 499 alert, prod-web 2026-10-06 19:12 ICT", "kind": "alert", "alert": "499"},
    "I4": {"title": "Kafka lag data-worker / kong-web-log, core 2026-10-09 morning", "kind": "message", "text": (
        "Group data-worker on topic kong-web-log (core Kafka) lagged up to about 2.1 million on Friday morning, "
        "2026-10-09, peaking around 8:40. Why?")},
    "I5": {"title": "Uptime 503 app.example.com, prod-core 2026-09-24 15:11 ICT", "kind": "alert", "alert": "503-2"},
    "I6": {"title": "Web 499 alert, prod-web 2026-10-20 21:03 ICT (Cloudflare)", "kind": "alert",
           "alert": "499-2"},
    "I7": {"title": "logs-k8s volume, prod-core 2026-10-15 18:20 ICT", "kind": "message", "text": (
        "logs-k8s grew very sharply between 18:20 and 18:50 ICT on 2026-10-15. Which service is writing so many logs, "
        "and why?")},
    "Q1": {"title": "Kafka flow of shop-order", "kind": "message", "text": (
        "Which Kafka topics does shop-order read and write, and who reads the topics it writes?")},
    "Q2": {"title": "Top 5 prod Sentry issues in 24 hours", "kind": "message", "text": (
        "What are the 5 prod Sentry issues with the most events in the last 24 hours? Did any new issue appear in those "
        "24 hours?")},
    "Q3": {"title": "Diff cs-order-admin 1.4.1 -> 1.4.2", "kind": "message", "text": (
        "What changed between cs-order-admin 1.4.2 and 1.4.1? Could any change increase memory use?")},
}
ARMS = {"A": "deepseek-flash", "C": "deepseek-pro", "D": "deepseek-pro-low"}
