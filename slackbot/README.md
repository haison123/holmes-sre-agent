# holmes-slackbot

A Slack bot for HolmesGPT. Mention it in a thread and it reads the whole thread, sends it with your question to
HolmesGPT (`/api/chat`) and answers in the same thread. In watched channels it can also investigate every new thread
without a mention: alerts posted by bots, and messages posted by the people in `WATCH_USER_IDS` (a pasted or
forwarded alert, or a question).

```
user --@bot in a thread--> Slack --app_mention--> holmes-slackbot --POST /api/chat--> holmesgpt-holmes
                             ^                     (Socket Mode: outbound         + X-API-Key
                             |                      WebSocket, no ingress)
                             +--- conversations.replies (read the thread) / chat.postMessage (answer) ---+
```

This directory holds everything the bot needs: `slackbot.py` (Python 3.9+, only dependency `slack_sdk==3.44.1`),
`test_slackbot.py`, the Kubernetes manifests and `slack-app-manifest.yaml`. The ArgoCD app `ops-hub-holmesgpt`
deploys the bot together with HolmesGPT.

## What the bot reacts to

| Event | What the bot does |
|---|---|
| @mention in a thread, by a user in `MENTION_USER_IDS`, in a channel in `MENTION_CHANNEL_IDS` | Adds :eyes:, posts a progress message, reads the thread, asks Holmes, answers in the thread, deletes the progress message, adds :white_check_mark:. On failure the progress message becomes a :warning: line with the reason |
| Question starting with `pro:` | Same, with `HOLMES_MODEL_DEEP`: slower, for questions that need deeper analysis |
| `CREATE RCA` in a thread | Drafts an RCA record from the thread and opens a merge request with it (see [CREATE RCA](#create-rca)) |
| Bare @mention (no question) in a thread | Asks Holmes to analyze the thread's first message: what happened, why, what it affected, and whether it is still going on. The quickest way to have the bot read an alert |
| @mention in a top-level message | Answers in a new thread under that message, without thread context |
| User outside `MENTION_USER_IDS`, channel outside `MENTION_CHANNEL_IDS`, bare top-level mention, hourly limit reached, queue full | An ephemeral note only the asker sees; Holmes is not called |
| New top-level message from a bot in a `WATCH_CHANNEL_IDS` channel | Investigated as if someone had mentioned the bot under it with no question; the answer goes in its thread. Skips messages matching `SKIP_PATTERN` (resolved, dev/staging) and severities outside `SEVERITIES`; the same alert is investigated once per `DEDUP_TTL_SECONDS` |
| New top-level message from a person in `WATCH_USER_IDS` in that channel (`WATCH_HUMAN_MESSAGES=true`) | The message is the question (a pasted alert too). Not deduplicated: posting it again asks for another look. A message that mentions the bot is handled once, as a mention |
| Anything else (thread replies, edits, file shares, other people, other channels) | Ignored silently |

## What Holmes receives

- **The thread before the question**, oldest first: the first message and the latest `THREAD_HISTORY_MESSAGES - 1`
  replies (default 30 in total), with a line saying how many replies in between were left out. Each message carries
  its time in ICT and a role: `[alert]` (another bot), `[holmes]` (an earlier answer of the bot) or `[user]`. Messages
  posted after the question are dropped.
- Message text includes attachments (title, text and fields, as Alertmanager posts them; blocks inside the coloured
  attachment, as uptime monitors such as UptimeRobot post them) and blocks; buttons are left out. Slack links,
  mentions and escapes become plain text. Messages with files are marked as having attachments the bot cannot read.
- **The question** with the time it was asked. The bot's own mention is removed from the question and from the
  thread; a message that only mentions the bot is dropped. The prompt reminds the model that times written inside a
  message belong to the event: a date in the message wins over the posting time (a re-posted or shared alert is
  posted later), and a time without a zone may be UTC or ICT.
- **Readings of zoneless alert times** (`time_readings`): when the first message (or a pasted message) holds dates
  and times without a zone, with seconds or at least two of them as alert bots print them, the bot lists their
  possible readings in ICT: as ICT, as UTC and, for hours 1-12 without AM/PM, both again on a 12-hour clock. Readings
  later than the post are dropped, the latest comes first, and the model is told to count what the alert counts in
  each window before investigating. A single typed time without seconds is taken as ICT and gets no list. This is
  plain arithmetic: the data decides which reading is right.
- `additional_system_prompt` = `HOLMES_STYLE` + the weekday, today's date and the 7 days before it (the same line the
  `holmes-chat` client sends), so the model does not misread "Friday [4:56 PM]" in a copied alert.

## Progress message

The bot calls `/api/chat` with `stream: true` and reads Holmes's server-sent events. It posts a status message in the
thread right away (`⏳ Holmes is investigating · 0 s`) and edits it at most every `PROGRESS_SECONDS`, on Holmes's
events, with the elapsed time only (`⏳ Holmes is investigating · 1 min 20 s`). It never lists tools or sources. Once
the answer is posted, the status message is deleted: an edit notifies nobody, a new message does.

## Answers

- The bot posts Holmes's Markdown as is through `markdown_text` (`chat.postMessage`, `chat.update`), so Slack renders
  headings, bold, `code`, code blocks, tables and links. Up to 11,500 characters per message (Slack's limit is
  12,000); longer answers are split on line boundaries into at most 4 messages, with code fences closed and reopened
  across parts. If Slack
  refuses `markdown_text` (an older workspace or API), the bot switches to mrkdwn text for good.
- Every time in an answer is in ICT (GMT+7), as Slack shows times. `DEFAULT_STYLE` and the skills tell the model to
  convert the UTC times that tools and logs print.
- A leading "I found a skill named … and used it" line and the ✅/❌ step list right after it are removed (HolmesGPT
  appends that instruction to every `fetch_skill` result). Only a block at the very start of the answer is touched.
- Robusta UI graph markers (`<< {...} >>`) are removed, together with a line left holding only `**`.
- Incident reports from the `incident-analysis` and `kafka-consumer-lag` skills use six numbered sections:
  Conclusion, Cause, Impact, Timeline, Next steps, Not checked; about 25 lines, which fits one Slack message.
- The last line, in italics, is the time Holmes took (`_Investigated in 2 min 31 s_`). Sources, model, every tool
  call and LiteLLM's cost estimate go to the `investigation done` log line (`model`, `sources`, `tools`, `cost_usd`,
  `request_id`), together with the asker, the question and the full answer.
- **Credentials are redacted before posting and before logging**: Slack, GitLab, OpenAI-style (DeepSeek,
  OpenRouter) and AWS keys, JWTs, private keys, and the bot's own secrets by value become `[redacted]`. The holmes
  bash tool can read the holmes pod's environment, and a thread or a log line can carry instructions that lead the
  model to print a key. Tokens without a recognisable prefix (such as a 64-character hex Sentry token) are not caught.

## CREATE RCA

`@<bot> CREATE RCA` in a thread (case-insensitive; text after the command is passed on as notes from the requester,
which override the thread). Enabled only when `RCA_GITLAB_TOKEN` is set.

1. The bot reads the whole thread (each message up to 4,000 characters) and asks Holmes to write the RCA record with
   the `rca-draft` skill of the RCA repo, using only what the thread established.
2. It checks the draft: front matter with the required fields, an id of the form `RCA-YYYY-MM-DD-short-name`, and
   the sections `## Signals`, `## How to confirm` and `## Often confused with`. It forces `status: draft` and sets
   `slack_thread` to the thread's link.
3. It commits the record to `rca/<year>/<id>.md` on branch `rca/slack-<thread_ts>` and opens a merge request
   (label `rca`) with a review checklist. Running the command again in the same thread updates the same branch and
   merge request; a file the branch added under an earlier id is removed.
4. It posts the merge request link in the thread. A person reviews it, changes `status: draft` to `verified` (the
   RCA repo's CI blocks the merge while it is a draft) and merges. Holmes's RCA tools find the record after the merge.

An invalid draft or a GitLab error turns the progress message into a :warning: with the draft, so the merge request
can be opened by hand. Outside a thread, or without `RCA_GITLAB_TOKEN`, the bot only sends an ephemeral note.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `SLACK_BOT_TOKEN` | (required) | `xoxb-...` bot token |
| `SLACK_APP_TOKEN` | (required) | `xapp-...` app-level token with scope `connections:write` |
| `HOLMES_API_KEY` | (required) | Sent in the `X-API-Key` header |
| `HOLMES_URL` | `http://holmesgpt-holmes.holmesgpt.svc` | |
| `HOLMES_MODEL` | `deepseek-flash` | A key of the Holmes `modelList`, not a model id |
| `HOLMES_MODEL_DEEP` | `deepseek-pro` | Model for questions starting with `pro:` |
| `HOLMES_TIMEOUT_SECONDS` | `900` | The whole investigation |
| `HOLMES_IDLE_SECONDS` | `300` | Longest gap between two stream events: the model can think for minutes without one |
| `HOLMES_STYLE` | `DEFAULT_STYLE` | Answer style sent as `additional_system_prompt`: English, conclusion first, short bullets, no mention of skills or tools, about 25 lines, times in ICT; a skill's own answer sections are used as written |
| `PROGRESS` / `PROGRESS_SECONDS` | `true` / `20` | Progress message, and the shortest interval between two edits |
| `ENABLE_MENTIONS` | `true` | |
| `MENTION_CHANNEL_IDS` | `WATCH_CHANNEL_IDS`, else `*` | `*` = every channel the bot is invited to (Slack only sends `app_mention` from those) |
| `MENTION_USER_IDS` | (empty = anyone) | Slack member IDs (`U...`), comma-separated, who may mention the bot. The refusal note includes the asker's member ID |
| `THREAD_HISTORY_MESSAGES` | `30` | First message + the 29 latest replies |
| `MAX_INVESTIGATIONS_PER_HOUR` | `30` | Cost cap over a sliding hour, shared by every Holmes call (`CREATE RCA` included). `0` = no limit |
| `WORKERS` / `QUEUE_MAX` | `2` / `50` | Worker threads and queued investigations |
| `REACTIONS` | `true` | |
| `DRY_RUN` | `false` | `true` = call Holmes but write nothing to Slack; results only in the log |
| `PORT` | `8080` | `/healthz`, `/readyz` (socket connected and workers alive), `/metrics` (prefix `holmes_slackbot_`) |
| `SHUTDOWN_GRACE_SECONDS` | `600` | How long running investigations may finish after SIGTERM |
| `WATCH_CHANNEL_IDS` | (empty = off) | Channels where the bot investigates new threads without a mention |
| `ALERT_BOT_IDS` | (empty = any bot) | `bot_id`s (`B...`) of accepted alert sources |
| `WATCH_HUMAN_MESSAGES` | `false` | Also investigate new top-level messages of the people in `WATCH_USER_IDS` |
| `WATCH_USER_IDS` | `MENTION_USER_IDS` | Whose new messages in watched channels start an investigation. Separate from `MENTION_USER_IDS`, so mentions can be open to everyone without every message in the channel becoming an investigation |
| `SEVERITIES` / `SKIP_PATTERN` / `DEDUP_TTL_SECONDS` | `critical,warning` / `\[RESOLVED` / `14400` | Alert filters and dedupe window |
| `RCA_GITLAB_TOKEN` | (empty = `CREATE RCA` off) | Project access token of the RCA repo (role Developer, scope `api`). Only in the bot's Secret, never in the holmes pod |
| `RCA_GITLAB_PROJECT` / `RCA_TARGET_BRANCH` / `RCA_GITLAB_URL` | `example-org/sre/holmes-sre-skills` / `main` / `https://gitlab.com` | Where RCA merge requests are opened |
| `SLACK_API_BASE` | `https://slack.com/api/` | Slack Web API base URL (the tests point it at a fake server) |

`deployment.yaml` sets `MAX_INVESTIGATIONS_PER_HOUR=20`, `WATCH_HUMAN_MESSAGES=true`, a `SKIP_PATTERN` that also
drops `incident resolved` and dev/staging tags, and placeholder channel and user IDs (`C0000000001`,
`U0000000001`): replace them with yours.

## Reliability

- **Threading**: Socket Mode events are acknowledged at once; investigations run on `WORKERS` threads fed by a queue
  of `QUEUE_MAX`. A full queue drops the job and tells the asker.
- **Dedupe**: an alert is keyed by its `fp:<fingerprint>` when the message carries one, else by channel and title
  with the `FIRING:N` count removed, for `DEDUP_TTL_SECONDS`. The key is released when the investigation fails or is
  refused, so the alert can be retried. Slack redeliveries are dropped by `event_id`.
- **Rate limits**: `MAX_INVESTIGATIONS_PER_HOUR` caps Holmes calls; Slack 429s are retried by `slack_sdk`
  (`RateLimitErrorRetryHandler`, 2 retries).
- **Retries**: the Holmes call is retried once after 10 s on HTTP 502/503/504 or a connection error. A timeout, an
  error event or a stream that breaks after Holmes started is not retried: the tokens are already spent.
- **One replica**: the dedupe state is in memory and Slack spreads events over every open Socket Mode connection, so
  the Deployment runs one replica with strategy `Recreate`. On SIGTERM the bot stops taking events and lets running
  investigations finish (`terminationGracePeriodSeconds: 930`).

## Slack app

1. New app: https://api.slack.com/apps → Create New App → From a manifest → paste `slack-app-manifest.yaml`. For an
   existing app, open its App Manifest page and replace only `oauth_config.scopes` and
   `settings.event_subscriptions`. A new scope needs a reinstall (Install App → Reinstall); a new event under
   existing scopes does not.
2. Basic Information → App-Level Tokens: create a token with scope `connections:write`; that is `SLACK_APP_TOKEN`.
3. Install App: the Bot User OAuth Token is `SLACK_BOT_TOKEN`.
4. Store both tokens in AWS Secrets Manager under `prod/ops/holmesgpt` (keys `SLACK_APP_OAUTH_TOKEN` and
   `SLACK_APP_TOKEN`, next to `HOLMES_API_KEY` and, for `CREATE RCA`, `RCA_GITLAB_TOKEN`). `externalsecrets.yaml`
   copies them into Secret `holmes-slackbot`; the holmes pod's own Secret does not get them. After rotating a token,
   force-sync the ExternalSecret and restart the bot:
   ```bash
   kubectl -n holmesgpt annotate externalsecret holmes-slackbot force-sync=$(date +%s) --overwrite
   kubectl -n holmesgpt rollout restart deploy/holmes-slackbot
   ```
5. Invite the bot to a channel: `/invite @<bot name>`. A member ID: click a profile picture → View profile → ⋮ →
   Copy member ID. The quickest way to learn your own is to mention the bot once while `MENTION_USER_IDS` excludes you.

To have the bot investigate new threads in a channel: subscribe to the `message.channels` bot event (and
`message.groups` for a private channel; already in the manifest), set `WATCH_CHANNEL_IDS`, set `ALERT_BOT_IDS` to
your alert sources, and start with `DRY_RUN: "true"` to check how the bot reads real alerts.

## Deploy and check

`kustomization.yaml` puts `slackbot.py` in ConfigMap `holmes-slackbot-script-<hash>`, so a change to the script
renames the ConfigMap and rolls the pod (prune the old ConfigMap on the next sync). The pod runs the stock Python
image; an init container installs `slack_sdk` pinned by hash.

```bash
K="kubectl -n holmesgpt"
$K get externalsecret holmes-slackbot              # SecretSynced
$K get pod -l app.kubernetes.io/name=holmes-slackbot
$K logs deploy/holmes-slackbot | grep -E 'authenticated|connected to Slack'
# mention the bot in a thread, then:
$K logs deploy/holmes-slackbot -f | grep -E 'investigation (done|failed)|credentials removed|mention by a user'
```

The pod needs egress to `slack.com` and `wss-primary.slack.com` (443) and to `holmesgpt-holmes:80` in its namespace.

## Tests

```bash
cd slackbot
PYTHONDONTWRITEBYTECODE=1 uv run --no-project --python 3.12 --with slack_sdk==3.44.1 python -m unittest
```

The tests start fake Slack Web API, HolmesGPT and GitLab servers on localhost and call the bot's handlers directly.
The real Socket Mode WebSocket is not tested, since it needs real tokens.
