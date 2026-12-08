# HolmesGPT benchmark

This benchmark measures the quality and speed of Holmes on a fixed set of cases, before and after each change to a tool,
a prompt or the model. The method follows Anthropic's
[Writing effective tools for agents](https://www.anthropic.com/engineering/writing-tools-for-agents): measure, read the
transcripts, fix, then measure again. One run proves little. The same 503 case on the same model (flash) once took
121-178 seconds and 38-56 tool calls.

The per-run answers and transcripts are not published, because they quote production data. This page keeps the
method, the cases, the grading and a summary of each run. The answer keys are in [harness/rubric.py](harness/rubric.py).

## Cases

The case set (v1, 2026-10-19) has four past incidents still inside Prometheus retention and three everyday questions.
Three incident cases were added on 2026-11-05 for the dependency check. The incidents, names and figures shown here
are illustrative: build your own set from incidents of your environment.

| Case | Kind | What is asked | Data available until |
|---|---|---|---|
| I1 | Incident, prod-core | A Sentry alert from `cs-message-worker`: "error using the connection to database", 540 events in about 40 seconds. Is the database at fault? | ~2026-10-29 (core Prometheus keeps 30 days) |
| I2 | Incident, prod-core | An uptime-monitor 503 alert on `app.example.com`, under 3 minutes long, pasted as the bot sees it | ~2026-11-07 |
| I3 | Incident, prod-web | An alert on a burst of HTTP 499s on `web-app` | ~2026-10-21 (web Prometheus keeps 15 days) |
| I4 | Incident, core Kafka | Consumer lag of group `data-worker` on `kong-web-log` rising to ~2 million over a morning | ~2026-11-08 |
| Q1 | Question | The Kafka flow of `shop-order`: which topics it reads and writes, and who reads them next | Live data; key taken at run time |
| Q2 | Question | The top 5 prod Sentry issues of the last 24 hours, and which of them are new | Live data; key taken at run time |
| Q3 | Question | What changed in `cs-order-admin` between 1.4.1 and 1.4.2, and could it raise memory use | GitLab; does not expire |
| I5 | Incident, prod-core | Another 503 alert on `app.example.com`, where errors spread to a second service through a shared dependency. The case that exposed the gap: used to recheck, never to decide | Added 2026-11-05 |
| I6 | Incident, prod-web | A 499 alert whose times are UTC on a 12-hour clock. Negative control: the cause is outside the cluster, so the dependency rule must not fire | Added 2026-11-05 |
| I7 | Incident, prod-core | A sharp rise of log volume in `logs-k8s`. No errors, so the dependency rule must not fire | Added 2026-11-05 |

- Each case is asked exactly as the Slack bot asks it. An alert (I2, I3, I5, I6) is the first message of a thread and
  the question is the bot's `THREAD_QUESTION`. A person's message (I1, I4, I7, Q1-Q3) goes through `mention_prompt`.
  `additional_system_prompt` holds `DEFAULT_STYLE` and the list of the last 7 days, as the bot sends them.
- The keys of I1-I7 come from investigations verified beforehand (I5 and I7 from reviewed RCA records). The keys of
  Q1 and Q2 are taken from the data sources themselves, at the time of the run.
- A case whose Prometheus data has expired is replaced by a newer incident. New real alerts in `#sre-agent-playground`
  are a held-out set: used to check, never to tune tools.

## Grading

- **Root-cause score, 0-100**, on the Traversal scale: 100 exact, 75 right area, 50 useful triage, 25 partial miss,
  0 wrong or misleading. The `scale` field of each rubric entry spells this out for that case.
- **Required points** and **forbidden claims** come from the key. The regexes in the rubric only flag places to read
  (`harness/grade_aid.py`); a person reads and scores every answer.
- The grader is Claude (Claude Code), reading each answer against the key. The model under test never grades its own
  answers.
- **Leak check before every run.** No case data may sit in a prompt: dates, times, node names, RCA ids, forbidden
  claims. Grep the skills (`holmes-sre-skills/skills/*/SKILL.md`) and `values/*.yaml` for them. On 2026-11-05 the
  time and node of I2 turned up in a tool example (there since 2026-10-19), so I2 scores before 0.19.4 may be too
  high. The forbidden claim of I4 (add replicas to `data-worker`) has been an operational fact in the conventions since
  2026-10-18, so I4 cannot measure that point.
- **Leak check after every run.** Read the `leak_suspect` column of `report.py`. A run that called `rca_get` on an id
  that `rca_search` did not print, or read `holmes-sre-skills` or `holmes-sre-agent`, is not blind to the key.
- **Metrics per run** (`harness/report.py`):
  - time, split into model thinking time and tool time;
  - LLM rounds, from the `token_count` events Holmes sends after each model call;
  - tool calls, tool errors, characters of tool output;
  - final context size;
  - prompt tokens and cache hit rate;
  - output tokens and the reasoning part of them;
  - cost estimated by LiteLLM (DeepSeek peak prices);
  - whether `changes` was called in the first turn. Since 2026-10-21 the first turn is the first batch of tool calls
    with a tool other than `fetch_skill`; before that the metric counted the `fetch_skill` turn by mistake.

## Results

Model `deepseek-flash` unless stated. Score: mean root-cause score over the incident cases of that run. Time: median
per run. Cost: mean LiteLLM estimate per run.

| Date | Change measured | Cause score | Median time | Cost |
|---|---|---|---|---|
| 2026-10-19 | Phase 0 baseline, before any tool work, 3 models, 37 runs | flash 92, pro 91, pro-low 69 | flash 3:30, pro 5:32, pro-low 7:02 | flash $0.074, pro $0.214, pro-low $0.204 |
| 2026-10-19 | Wave 1: flash as the default model, Sentry ranking by issue, AWS output limits, bash rules, no "I found a skill" banner (I2, I3, Q1-Q3; 11 runs) | 100 on I2 and I3 (Phase 0: 92) | I2 2:14, I3 2:41 (Phase 0: 2:50, 3:24) | $0.035 |
| 2026-10-19 | Step 2.1: the `platform-prometheus` toolset replaces the built-in Prometheus tools | 94 | 3:05 | $0.061 |
| 2026-10-19/21 | Steps 2.2-2.6 (0.15.0): `node_health`, `workload_health`, `http_errors`, `sentry_issues`/`sentry_issue`, incident skill rewritten around them | 94 | 2:19 | $0.043 |
| 2026-11-05 | Past RCAs (0.19.0-0.19.2): is `rca_search` called, cited right, and never anchoring a wrong cause (4 cases, 1 run each, 3 rounds of fixes) | not scored; `rca_search` in the first turn 2/4, then 3/3 | matching case 181 s, then 80 s | matching case $0.041, then $0.027 |
| 2026-11-05 | Errors spreading through a dependency (0.19.3 + a skill rule): I5, I2, I6, I4, I7, 3 runs each before and after | graded cases 71 -> 81; I5 75 -> 92 | mean 188 -> 220 s | $0.045 -> $0.051 |

Other numbers from the same runs:
- Phase 0: 88-97% of the time was model thinking. flash ran 19.8 rounds of ~10 s each, pro 9.2 rounds of ~36 s.
  `reasoning_effort: low` did not make the pro model think less with tools (26.4k reasoning tokens against 23.6k), and
  one pro-low run passed 20 minutes. flash had 5.5% failed tool calls, mostly Prometheus (wrong labels, `@` syntax).
- Step 2.1: tool errors over the 12 incident runs fell from 34 to 12, Prometheus output per run by 71% (89k to 25.7k
  characters), final context from 129k to 100k tokens.
- Steps 2.2-2.6: tool calls per run 52 -> 32, LLM rounds 18.8 -> 15.0, final context 100k -> 74k tokens. The Sentry
  question took 0:19 with 2-3 tool calls instead of 14. The fixed context per round grew (29.2k -> 31.1k tokens) from
  the five new tool definitions.
- Past RCAs: no case was pulled to a wrong conclusion by an old RCA, and every cited id and link existed. A replayed
  alert without its RCA repeated the mistakes the RCA review had corrected by hand, which is the case for keeping
  reviewed RCAs.
- Dependency rule: kept, because I5 improved and no graded case lost points. It is not proven on another incident
  yet: the graded set has no other case of errors spreading through a dependency.

## Running it

Needs network access to the cluster, AWS SSO (kube context `ops-hub-eks`), `uv`, the client
[`local-scripts/holmes-chat.py`](../../local-scripts/README.md), and `slack_sdk` 3.44.1 in `BENCH_PYTHONPATH`
(`pip install --target DIR slack_sdk==3.44.1`). Requests run inside the holmes pod through `kubectl exec`, so
`HOLMES_API_KEY` never leaves the cluster.

1. `harness/drive.py`: for each incident the three models start together (2 waves), then the remaining flash runs.
   Never more than 3 investigations at once. A subset also works, for example `drive.py I2 Q3`.
2. Grade every answer (`harness/grade_aid.py CASE` prints the answers with the regex hints) and write the scores to
   `harness/scores.json`, keyed by run name (`rc`, `required_ok`, `required_total`, `forbidden_hit`).
3. `harness/report.py > metrics.json`: metrics from `runs/*.json`, joined with `scores.json`.
4. `harness/tables.py metrics.json`: the Markdown tables of a results page.
5. Rerun a few cases on flash only, for example after a small change:
   `RUNS_DIR=runs-p1 harness/drive_flash.py 2 I2 I3 Q2 Q3` (2 runs per case, at most 3 at once). `report.py` also
   counts Prometheus calls, the failed or empty ones (`platform-prometheus` answers "no data: ..." without an error)
   and their output size.
6. Compare a rerun with the baseline: `RUNS_DIR=runs-p1 SCORES=scores-p1.json harness/report.py > m1.json`, then
   `harness/compare.py m0.json m1.json`. `run_one.py` also keeps the raw answer (`raw_answer`), because
   `holmes-chat` strips the "I found a skill" banner.
7. Compare three run sets per case: `harness/compare3.py PHASE0.json AFTER21.json AFTER26.json`. Recompute the older
   sets with the current `report.py` first, since the counting may have changed.

Run files (`runs/`, `runs-*/`) are gitignored. Run on a machine that does not sleep, and keep the network and SSO up
for the whole run:
- `run_one.py` times runs with `time.monotonic()`, which stops while macOS sleeps. Record the time of such a run as
  `null` in `metrics.json`; `tables.py` prints "–" and the median skips it.
- When the client drops, the Holmes server still finishes that run. Watch the holmes pod log and wait for it to end
  before rerunning, to stay at 3 investigations at most. One abandoned run once left a CloudWatch Logs query running
  that held the AWS MCP for about 9 minutes.

Three runs at once make each one a few percent slower than alone: Holmes is a single Python process, and frozen
Elasticsearch indices serve one query at a time. The models of one wave run together, so comparing them stays fair.

## Lessons

- **Measure several runs.** Single runs vary by tens of percent in time and tool calls; compare medians over 3 or
  more runs per case and treat differences of a few points as noise.
- **Rounds cost more than tools.** Most of the time is model thinking, so tools that answer a whole question in one
  call (node, workload, HTTP errors) cut time and cost more than faster queries do.
- **Small, explained tool output.** Trimming output shrinks context and cost; an empty result with a reason ("no data:
  label X has values ...") lets the model fix its query in the next turn instead of guessing.
- **Anchoring.** A past RCA can pull an answer toward an old cause. Cite a precedent only when more than half of its
  confirmation steps match, hide records that start after the incident (`before`), and do not count a run as blind if
  it reached the key some other way.
- **No overfitting.** Write every rule as a general rule that names no case. The case that exposed a gap only rechecks
  the fix; the decision rests on other cases plus a negative control where the rule must not fire.
- **Prompts leak.** Example values in tool descriptions and skills drift toward real incidents. Use neutral examples
  and grep the prompts for case data before each run.
- **Repeat rules where they are used.** A rule that lives only in the general conventions is missed when a skill's
  "next steps" section does not repeat it.
- **Keys for live data.** Take the key of a live-data question at the same time as the run, grouped the way the
  question asks (by issue, not by issue title).
- **Cost estimates run low.** In Phase 0 the LiteLLM estimate was about 40% below what the provider balance showed;
  check the balance when the account is not shared with other workloads.
