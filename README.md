# holmes-sre-agent

> **Architecture (diagrams):** [open the page](https://haison123.github.io/holmes-sre-agent/doc/architecture.html) · [HTML source](doc/architecture.html)
> — deployment topology, request sequence, components, identity chain of each MCP server, security model.

A read-only **AI SRE agent** for multi-cluster Kubernetes on AWS, built on
[HolmesGPT](https://github.com/robusta-dev/holmesgpt). Mention it in an alert thread in Slack, or ask from a terminal:
it investigates across Kubernetes, Prometheus, Elasticsearch, Kafka, Sentry, GitLab and AWS, checks a library of
reviewed RCAs, and answers with a fixed six-part incident report: conclusion, cause, impact, timeline, next steps, and
what it did not check.

This repository holds the deployment (kustomize + Helm values), the custom toolsets (Python), the Slack bot, the CLI
clients and the benchmark harness. Skills and RCA records live in the companion repository
**[holmes-sre-skills](https://github.com/haison123/holmes-sre-skills)**.

> This is a sanitised, personal version of a production pilot. Every name, domain, address and number describes a
> generic reference environment: three prod clusters `prod-core`, `prod-web` and `prod-support`, a hub
> cluster `ops-hub`, and `example.com` domains.

## Highlights

- **One hub, many clusters, no agent in prod.** Holmes runs in a separate hub cluster. Each prod cluster holds a
  read-only ClusterRole and nothing else: no pod, no service account token. The k8s MCP signs short-lived EKS tokens
  with its pod's IAM role, so the kubeconfig in git holds no credentials.
- **Custom toolsets that return answers, not JSON.** Seven Python toolsets replace most built-in ones. They aggregate
  before returning (Prometheus output is ~15% of the raw JSON), explain why a result is empty, and answer common
  questions in one call: `node_health`, `workload_health`, `http_errors`, `changes`, `sentry_issue`.
- **Skills fix the investigation order.** Skills (in the companion repo) make the first two rounds deterministic: past
  RCAs, HTTP errors around the alert, recent changes, Sentry, then workload and node health.
- **Memory through reviewed RCAs.** `rca_search` finds past incidents that look alike, and the agent re-runs their
  "How to confirm" steps on today's data before it calls one a precedent. `@SRE-Agent CREATE RCA` in a Slack thread
  drafts a new record and opens a merge request for human review.
- **Kafka topology without client ids.** A CronJob maps consumer groups to workloads by pod IP; producers are found by
  a code search at the tag that is actually running.
- **Measured.** A benchmark of replayed incidents with known answers grades every change: cause score 94/100, median
  2 min 19 s, $0.06–0.13 per investigation with the default model.

## Architecture

```
Slack user ──@mention──> Slack ──Socket Mode──> holmes-slackbot ──┐
Engineer (VPN) ──holmes-chat / holmes-ask (kubectl exec)──────────┤ POST /api/chat (X-API-Key, SSE)
                                                                  v
                         holmesgpt-holmes (HolmesGPT 0.43 + LiteLLM) ──> LLM API (DeepSeek)
                                 │                 ^
                                 │                 └── skills + rca/ pulled every 5 min (holmes-sre-skills)
            custom toolsets      │      MCP servers (same namespace)
   ┌─────────────────────────────┼──────────────────────────────────────────────┐
   ├─ prom_tools   → Prometheus core / web / support                     │
   ├─ es_tools     → Elasticsearch core / support (incl. frozen tier)           │
   ├─ topology     → ConfigMap from the Kafka scan + GitLab code search         │
   ├─ changes      → kube-state-metrics + GitLab (old → new tag, compare link)  │
   ├─ sentry_tools → Sentry REST API (GET)                                      │
   ├─ edge_tools   → public status pages, HTTPS probes                          │
   ├─ rca_tools    → reviewed RCA records                                       │
   ├─ k8s MCP      → aws-iam-authenticator → EKS API of 3 prod clusters         │
   ├─ AWS MCP      → Pod Identity → read-only IAM role (deny on data reads)     │
   └─ GitLab MCP   → read-only token, 22 allow-listed tools                     │
   └────────────────────────────────────────────────────────────────────────────┘

CronJob topology-scan (twice a day) ──> Kafka core / web / support + Prometheus ──> ConfigMap holmes-topology
```

A typical investigation takes 15–21 LLM rounds and 36–60 tool calls in 2–5 minutes; about 80% of the time is the
LLM thinking, because the tools of one round run in parallel. See [the architecture page](https://haison123.github.io/holmes-sre-agent/doc/architecture.html) for
the deployment topology, the request sequence, each component, the identity chain of each MCP server and the
security model.

## Repository layout

| Path | What it is |
|---|---|
| `kustomization.yaml` | Renders the pinned `robusta/holmes` chart with `values.yaml` + `values/*.yaml`, mounts the tool scripts from ConfigMaps, adds the Slack bot and the topology CronJob |
| `values.yaml` | Scheduling, secrets, env and volumes (every Helm *list* lives here; maps merge across files) |
| `values/models.yaml` | LiteLLM model list (`deepseek-flash` default, `deepseek-pro`, OpenRouter fallbacks) |
| `values/conventions.yaml` | Always-on investigation conventions: time zones, pinning the incident date, PromQL label traps, Kafka metric recipes |
| `values/toolset-*.yaml` | One file per custom toolset: tool definitions and their instructions |
| `values/toolsets-builtin.yaml` | Which built-in toolsets stay on, and the bash allow/deny list |
| `values/mcp-*.yaml` | The three MCP servers: Kubernetes, AWS, GitLab |
| `values/skill-repos.yaml` | Pulls the skills repository every 5 minutes |
| `prom/` `es/` `topology/` `changes/` `sentry/` `edge/` `rca/` | Tool code (Python 3, standard library only; the Kafka scan adds `kafka-python`) and unit tests |
| `slackbot/` | The Slack bot: source, tests, deployment, Slack app manifest ([README](slackbot/README.md)) |
| `local-scripts/` | `holmes-chat` (interactive) and `holmes-ask.sh` (one-shot) clients ([README](local-scripts/README.md)) |
| `k8s-mcp-kubeconfig.yaml` | Kubeconfig of the k8s MCP: three contexts, `aws-iam-authenticator` exec, no credentials |
| `target-cluster-rbac/` | The read-only `holmes-reader` ClusterRole to apply on every *target* cluster |
| `doc/architecture.html` | Architecture with diagrams |
| `doc/benchmark/` | Benchmark method, cases, grading, results and the harness ([README](doc/benchmark/README.md)) |

## Toolsets

| Toolset | Tools | Reads |
|---|---|---|
| `platform-prometheus` | `prom_query`, `prom_series`, `prom_rules`, `node_health`, `workload_health` | Prometheus of each cluster |
| `platform-es-frozen` | `es_count`, `es_search_including_frozen`, `es_stats`, `es_fields`, `http_errors` | Elasticsearch 7.10: container logs, Kong access logs |
| `platform-topology` | `topology_lookup`, `service_kafka_topics`, `find_topic_producers` | Kafka topology scan, GitLab code search |
| `platform-changes` | `changes` | Rollouts (kube-state-metrics), GitOps commits, compare links |
| `platform-sentry` | `sentry_issues`, `sentry_issue`, `sentry_request` | Sentry REST API, GET only |
| `platform-edge` | `provider_status`, `http_probe` | Status pages of cloud and SaaS providers, HTTPS probes |
| `platform-rca` | `rca_search`, `rca_get` | Reviewed RCA records from the skills repo |
| `platform-conventions` | — (instructions only) | — |
| MCP: Kubernetes / AWS / GitLab | 11 / 2 / 22 read tools | EKS API, AWS APIs, GitLab |

Design rules that every custom tool follows:
- Aggregate first, never return raw documents; keep a result well under the 25k-token cap.
- An empty result says why (no data in the window, label not present, index frozen…), so the model changes the
  hypothesis instead of repeating the query.
- Time ranges are explicit parameters (UTC or an offset in, local time out); Elasticsearch always gets a `range`
  filter so the frozen tier can skip shards.
- Scripts are mounted from ConfigMaps without a name hash and read at call time: a tool change needs no restart.

## The answer

Both incident skills end with the same report, sized to fit one Slack message. An example (made-up facts):

```markdown
### 1. Conclusion
**Resolved** at 10:42 ICT 2026-01-15, lasted 12 minutes · confidence **high**
`pay.example.com` returned **502** because `pay-gateways` **2.4.1** crashed reading the new config; it stopped after the rollback to 2.4.0.
Precedent: no similar RCA (checked 12 RCAs)
### 2. Cause
- **Trigger:** `pay-gateways` `2.4.0` → `2.4.1` at 10:30, commit `1a2b3c4d` (argocd-image-updater, 10:29) · compare
- **Root cause:** 2.4.1 reads `Stripe__Timeout` as a number, the prod configmap still says `"30s"` → crash at startup
- **Amplifier:** the readiness probe only checks TCP, so the failing pod kept receiving traffic for 40 s
- **Ruled out:** Stripe failing (0 errors from upstream)
### 3. Impact
- `pay.example.com`: `pay-gateways` **1,240 × 502**, 10:30–10:42, real users
- `api.example.com`: `pay-webhooks` **85 × 502** (same node), 10:33–10:40; Stripe retried later
### 4. Timeline
- 10:30 new ReplicaSet, pod `CrashLoopBackOff`
- 10:31 first 502
- 10:42 rollback to 2.4.0, 502s stop
### 5. Next steps
1. Make `Stripe__Timeout` a number in `pay/pay-gateways` `k8s/prod-core/configmap.yaml`
2. Readiness probe calls `/healthz` instead of TCP (the cluster's GitOps repo, `apps/pay/pay-gateways`)
### 6. Not checked
- Whether transactions were lost or only retried
```

## Ways to ask

| Channel | Behaviour |
|---|---|
| Slack, `@SRE-Agent` in a thread | Reads the whole thread and replies in it. An empty mention under an alert analyses the alert. Prefix `pro:` for the deeper model |
| Slack, new alert thread in the watched channel | Investigated without a mention; the same alert is deduplicated for 4 hours; at most 20 investigations per hour |
| Slack, `@SRE-Agent CREATE RCA` | Drafts an RCA record from the thread and opens (or updates) a draft merge request in the skills repo |
| `holmes-chat` | Interactive terminal chat over `kubectl exec`; streams every tool call; `/show N`, `/model`, `/save` |
| `holmes-ask.sh` | One question, prints the answer when done; used by the benchmark |

## Deploying

This is a reference deployment, not a one-command install: it expects the pieces below and is meant to be adapted.

**Prerequisites**
- A hub EKS cluster (here `ops-hub-eks`) with the EKS Pod Identity agent, External Secrets Operator and, ideally,
  NetworkPolicy enforcement in the CNI.
- VPC peering from the hub to each prod VPC, with security-group rules from the hub's range on 443 (EKS API), 9090
  (Prometheus), 9200 (Elasticsearch) and 9092 (Kafka, for the topology scan only).
- Two IAM roles bound with Pod Identity:
  - `holmesgpt-k8s-mcp-pod-role` (service account `k8s-mcp-sa`) has **no policies**. An EKS access entry on each prod
    cluster maps it to the Kubernetes group `holmes-reader`.
  - `holmesgpt-aws-mcp-pod-role` (service account `aws-api-mcp-sa`) gets AWS read-only plus an explicit Deny on data
    reads (S3 objects, SSM parameters, secret values, EC2 user data).
- [`target-cluster-rbac/`](target-cluster-rbac) applied on every prod cluster.
- One secret in AWS Secrets Manager (`prod/ops/holmesgpt`) with the LLM key(s), `HOLMES_API_KEY`, `SENTRY_API_TOKEN`,
  `GITLAB_API_TOKEN`, the Slack bot and app tokens and, for `CREATE RCA`, `RCA_GITLAB_TOKEN` (see the two
  `externalsecrets.yaml`).

**Adapt** the instance URLs in `values/toolset-*.yaml`, `values/models.yaml` and `topology/sources.json`, the cluster
endpoints in `k8s-mcp-kubeconfig.yaml`, the Slack channel and user IDs in `slackbot/deployment.yaml`, and the skills
repository in `values/skill-repos.yaml`. The `gitlab` section of `topology/sources.json` describes your GitLab layout:
group, registry, GitOps repos (here `example-org/gitops/<cluster>`), infra repos, path prefixes to skip, the app
repos' deploy dir, and how an image tag maps to a git tag (`{tag}`, then `v{tag}`). The `changes` tool takes the
same facts from the env (`GITOPS_GROUP`, `GIT_TAG_SUFFIXES`; see `changes/changes.py`), and the repository map in
the GitLab MCP instructions (`values/mcp-gitlab.yaml`) is an example of them for the model.

**Render and apply** (the original runs it as an ArgoCD application with auto-sync off):

```bash
kustomize build --enable-helm . | kubectl apply -f -
```

**Check:** `kubectl -n holmesgpt get pods`, then ask a first question with
`local-scripts/holmes-ask.sh "which pods restarted in prod-core in the last hour?"`.

## Security model

The agent is read-only by design and each layer enforces it on its own: Kubernetes RBAC without Secrets and
ConfigMaps, an AWS policy with an explicit Deny on data reads, a GitLab token with read scopes and read-only mode, and
fixed read-only tools for the systems that have no authentication (Elasticsearch, Kafka). The bot redacts every secret
value it knows before posting.

Known gaps of the pilot, each with its fix, are listed in [the architecture page](https://haison123.github.io/holmes-sre-agent/doc/architecture.html#security):
NetworkPolicy enforcement in the hub, a dedicated subnet and node group for Holmes, a sandbox for bash, and pinned MCP
images and packages. Logs and metrics in a prompt are processed by the LLM provider, so choosing the provider is a
data-residency decision.

## Benchmark

Every change is measured on replayed incidents with known answers, graded against a rubric of required findings and
forbidden claims. Details, cases and the harness: [`doc/benchmark/`](doc/benchmark/README.md).

| Run | Change | Cause score | Median time |
|---|---|---|---|
| Phase 0 | baseline, 7 cases, 37 runs | flash 92 / pro 91 | 3:30 / 5:32 |
| Wave 2.1 | custom Prometheus tools | 94 | — |
| Wave 2.2–2.6 | ES, changes, node and workload health | 94 | 2:19 |

## Development

The tools are plain Python 3 with the standard library only (the Kafka scan CronJob adds `kafka-python`); the Slack
bot needs `slack_sdk`.

```bash
for d in prom es edge changes sentry rca; do (cd $d && PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -q); done
cd slackbot && PYTHONDONTWRITEBYTECODE=1 uv run --no-project --python 3.12 --with slack_sdk==3.44.1 python -m unittest
```

The same suites run in CI (`.github/workflows/tests.yml`).

How changes are made:
- A tool change ships with its unit tests, and with a benchmark run when it can change answers.
- Prompt and skill fixes are general rules. They never encode one benchmark case's answer (no case-specific
  service, time or forbidden claim), and example values in prompts are neutral.
- A skill that needs a new tool or parameter ships after the tool is live.

## Version history

The pilot went from first deployment to 0.19.4 in 27 days, 23 releases, each measured.

| Version | Date (2026) | Change |
|---|---|---|
| 0.1.0 | Oct 10 | Pilot: three MCP servers, EKS access entries |
| 0.2.0 | Oct 11 | Prometheus and Elasticsearch; bash for reading saved results |
| 0.3.0 | Oct 12 | LLM provider switched to DeepSeek |
| 0.4.0 | Oct 13 | Platform conventions, first skill, Sentry, GitLab MCP |
| 0.5.0 | Oct 16 | Kafka topology: scan CronJob and lookup tools |
| 0.6–0.8 | Oct 18 | Better topology, rewritten Elasticsearch tools, fixed report |
| 0.9.0 | Oct 18–19 | Slack bot |
| 0.10–0.15 | Oct 19 | Benchmark phase 0; one-call tools for Prometheus, node and workload health, HTTP errors, changes |
| 0.16.0 | Oct 21 | Benchmark-driven wave 2 |
| 0.17.x | Oct 23–24 | Edge toolset (status pages, probes); everyone in a channel can mention the bot |
| 0.18.x | Nov 5 | Past-RCA search and `CREATE RCA` |
| 0.19.0–0.19.4 | Nov 5 | All skills moved to their own repository; dependency rule; overfitting clean-up |

## Acknowledgements

Built on [HolmesGPT](https://github.com/robusta-dev/holmesgpt) and its Helm chart (Apache 2.0), the Kubernetes, AWS
and GitLab MCP servers it ships as add-ons, and [LiteLLM](https://github.com/BerriAI/litellm).

## License

[MIT](LICENSE)
