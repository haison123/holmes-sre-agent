# Laptop clients for HolmesGPT

Two ways to ask HolmesGPT on ops-hub besides the Slack bot:

| Script | Use it to | Output |
|---|---|---|
| `holmes-chat` (runs `holmes-chat.py`) | Ask follow-up questions, paste alerts, inspect each tool call | Tool calls appear as they run, the answer renders as Markdown, commands such as `/show` and `/model` |
| `holmes-ask.sh` | Ask one question, or call Holmes from another script | Prints the answer once, rendered with `glow` when it is installed |

Both run the request **inside the holmes pod** with `kubectl exec`, against `localhost:5050/api/chat`, so
`HOLMES_API_KEY` never leaves the cluster. The laptop needs no key, only `exec` permission in namespace `holmesgpt`.

## Requirements

- VPN access: the ops-hub EKS endpoint is private.
- Valid AWS credentials (for example `aws sso login`) and the kube context `ops-hub-eks` (`CONTEXT` in
  `holmes-chat.py`, `CTX` in `holmes-ask.sh`; change them to match your kubeconfig).
- Permission to `kubectl exec` into `deploy/holmesgpt-holmes` (container `holmes`).
- `holmes-chat`: [uv](https://docs.astral.sh/uv/). The wrapper fetches Python 3.12, `rich` 13.9.4 and
  `prompt-toolkit` 3.0.48 on the fly and installs nothing on the machine.
- `holmes-ask.sh`: the system `python3`. `glow` is optional, for nicer Markdown (`brew install glow`).

## Setup

Add aliases that point into your clone. The wrapper resolves its own location, so an alias or a symlink from any
directory works.

```bash
# ~/.zshrc
alias holmes-chat="/path/to/holmes-sre-agent/local-scripts/holmes-chat"
alias holmes="/path/to/holmes-sre-agent/local-scripts/holmes-ask.sh"
```

## holmes-chat

```bash
holmes-chat                                                        # start a session
holmes-chat "which pods in prod-core restarted most in the last 24h?"   # ask the first question right away
holmes-chat -m deepseek-pro                                        # use the pro model for the whole session
```

- **Pasting alerts:** paste a multi-line block (copied from Slack) and press Enter. The whole block is one question.
- **Follow-ups:** the conversation stays in memory until `/clear`, so each question can build on the previous one.
- **While Holmes works:**
  - each tool call prints `⏺ #N tool_name` when it starts;
  - and `⎿ ✓ #N … time · size` when it ends (`✗` = error, `∅` = no data).
- **Footer:** `121s · deepseek-flash · 38 tool calls · context 90k/262k · ≤$0.051`.
  - `context` is how much of the context window was used.
  - `≤$` is LiteLLM's cost estimate; check the model provider's billing for the real cost.
- **Incomplete incident report:** the client warns `The report is missing: …`.
- **Dropped connections:** the relay in the pod also writes the stream to a file. When `kubectl exec` drops (VPN),
  the client reconnects and reads on from where it stopped. Ctrl-C cancels the question in the pod too.

| Command | Effect |
|---|---|
| `/show N` | Full output of tool call N (of the last answer) |
| `/tools` | List the tool calls of the last answer again |
| `/model NAME` | Switch model: `deepseek-flash`, `deepseek-pro`, `or-nemotron`, `or-gemma` |
| `/clear` | Start a new conversation |
| `/save FILE` | Save the conversation as Markdown |
| `/help`, `/exit` | Help, quit (or Ctrl-D) |

## holmes-ask.sh

```bash
holmes "is data-worker lagging on the core Kafka cluster?"
holmes -m deepseek-pro "why did app.example.com return 503 at 10:30 ICT on 2026-01-15?"
holmes -c /tmp/conv.json "which consumer groups read topic shop-order-created?"  # start a conversation
holmes -c /tmp/conv.json "which service produces to it?"                         # follow-up, same file
```

| Option | Effect |
|---|---|
| `-m MODEL` | Model key, default `deepseek-flash` |
| `-c FILE` | Conversation file: read as history if it exists and rewritten after each answer, so the next call can follow up |
| `-q` | Hide the list of tool calls, print only the summary line |
| `-r` | Also print the raw tool output (truncated) under each tool call |

## Models

| Key | When to use it | Benchmark 2026-10-19 (4 incidents) |
|---|---|---|
| `deepseek-flash` | **Default**, for every question | Cause score 92, median 3:30, about $0.13 per question |
| `deepseek-pro` | Hard questions that need long reasoning, or to compare with flash | Score 91, median 5:32, about $0.37 per question |
| `or-nemotron`, `or-gemma` | Free fallbacks through OpenRouter, limited to about 50 requests a day | Not measured |

Details: [doc/benchmark](../doc/benchmark/README.md). The model list lives in `values/models.yaml`.

## Answer style

- Both scripts send `STYLE` as `additional_system_prompt` with every question: answer in English, open with a 1-3
  line conclusion, then evidence as short bullets, then what was not checked and next steps; at most about 40 lines,
  tables narrower than 100 characters. `holmes-ask.sh` asks each bullet to name its source; `holmes-chat` asks for
  no source tags.
- Every time in an answer is in ICT (GMT+7); the model converts the UTC times that tools and logs print.
- `holmes-chat` also sends the weekday, the current ICT date and time, and the 7 days before, so the model can place
  an alert copied as "Friday 4:56 PM".
- Incident reports from the skills use six fixed sections: Conclusion, Cause, Impact, Timeline, Next steps, Not
  checked.
- `holmes-chat` removes a leading "I found a skill named … and used it" line and the ✅/❌ step list after it.
  HolmesGPT tells the model to write it after every skill fetch; the Slack bot removes it too.
- The Slack bot has its own style (`DEFAULT_STYLE` in `../slackbot/slackbot.py`), written for Slack readers.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `error: You must be logged in` or `ExpiredToken` | The AWS session expired: `aws sso login` |
| `kubectl` hangs or times out | VPN is off, or the kube context is wrong |
| `Lost the connection to the pod …; reconnecting, attempt N…` | Flaky VPN. The client reconnects by itself; if it gives up, ask again |
| `The stream ended without an answer` | The holmes pod restarted midway (for example during an ArgoCD sync). Ask again in about a minute |
| The answer starts from the wrong day | Put the date and the ICT time in the question |

## Used by the benchmark

The [benchmark harness](../doc/benchmark/harness/) loads `holmes-chat.py` to send questions the way the Slack bot
sends them and records every event: tools, tokens, cost. If you change `Session` or `_handle` in `holmes-chat.py`,
rerun one benchmark case to make sure the harness still works.
