#!/usr/bin/env bash
# Ask HolmesGPT on ops-hub from a laptop.
#
#   holmes-ask.sh [-m model] [-c conversation.json] [-q] [-r] "question"
#
#   -m  model key from modelList: deepseek-flash (default), deepseek-pro, or-nemotron, or-gemma
#   -c  conversation file: read as history if it exists, rewritten after each answer,
#       so the next call with the same file is a follow-up question
#   -q  hide the list of tool calls (summary line only)
#   -r  also print the raw tool output (truncated) under each tool call
#
# The request runs inside the holmes pod against localhost:5050, so HOLMES_API_KEY
# never leaves the cluster. Needs the VPN (private EKS endpoint) and kubectl access
# to ops-hub-eks. Answers render with glow when it is installed
# (brew install glow), otherwise with basic terminal bold/colour.
set -euo pipefail

CTX=ops-hub-eks
MODEL=deepseek-flash
CONV=""
QUIET=0
RAW=0
usage() { sed -n '4,10p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
while getopts "m:c:qrh" o; do
  case $o in
    m) MODEL=$OPTARG ;;
    c) CONV=$OPTARG ;;
    q) QUIET=1 ;;
    r) RAW=1 ;;
    *) usage ;;
  esac
done
shift $((OPTIND - 1))
[[ $# -eq 1 && -n $1 ]] || usage

# Sent as additional_system_prompt on every call, so follow-ups keep the same format.
STYLE='Reply in English unless the user writes their own words in another language; a
pasted alert or log does not count. The answer is read in a terminal: start with a conclusion
of 1-3 lines, then the evidence as short bullets that each name their source (kubeconfig
context, Prometheus instance, Elasticsearch index), then what you did not check, then next
steps if there are any. If a fetched skill defines answer sections, use its headings exactly
as written. Keep it under about 40 lines (an incident report from a skill: about 25), keep
tables narrower than 100 characters, never mention skills or tools by name, and do not restate
the question. Write every time in ICT (GMT+7), converting the UTC times tools and logs print,
and never write a UTC time.'

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

python3 - "$1" "$MODEL" "$CONV" "$STYLE" >"$tmp/req.json" <<'PY'
import json, os, sys
q, model, conv, style = sys.argv[1:5]
req = {"ask": q, "model": model, "additional_system_prompt": style}
if conv and os.path.exists(conv) and os.path.getsize(conv):
    req["conversation_history"] = json.load(open(conv))
json.dump(req, sys.stdout)
PY

REMOTE='
import json, os, sys, urllib.request, urllib.error
req = urllib.request.Request("http://localhost:5050/api/chat", data=sys.stdin.buffer.read(),
    headers={"Content-Type": "application/json", "X-API-Key": os.environ["HOLMES_API_KEY"]})
try:
    sys.stdout.write(urllib.request.urlopen(req, timeout=900).read().decode())
except urllib.error.HTTPError as e:
    sys.stdout.write(json.dumps({"http_error": e.code, "body": e.read().decode()[:3000]}))
'

start=$(date +%s)
kubectl --context "$CTX" -n holmesgpt exec -i deploy/holmesgpt-holmes -c holmes -- \
  python3 -c "$REMOTE" <"$tmp/req.json" >"$tmp/resp.json"
elapsed=$(($(date +%s) - start))

python3 - "$tmp/resp.json" "$CONV" "$QUIET" "$RAW" "$elapsed" "$MODEL" <<'PY'
import collections, json, re, shutil, subprocess, sys
path, conv, quiet, raw, elapsed, model = sys.argv[1:7]
tty = sys.stdout.isatty()
bold = lambda s: f"\033[1m{s}\033[0m" if tty else s
dim = lambda s: f"\033[2m{s}\033[0m" if tty else s

r = json.load(open(path))
if "http_error" in r:
    print(f"HTTP {r['http_error']}: {r['body']}")
    sys.exit(1)

calls = r.get("tool_calls") or []
per_toolset = collections.Counter(tc.get("toolset_name") or "-" for tc in calls)
summary = ", ".join(f"{name} {n}" for name, n in per_toolset.most_common())
cost = ((r.get("metadata") or {}).get("costs") or {}).get("total_cost")
print(dim(f"{elapsed}s · {model} · {len(calls)} tool calls" + (f" ({summary})" if calls else "")
          + (f" · ≤${cost:.3f}" if cost else "")))

def one_line(tc):
    params = (tc.get("result") or {}).get("params") or {}
    shown = " ".join(f"{k}={v}" for k, v in params.items() if v not in (None, "", [], {}))
    if not shown:  # fall back to the first line of the description
        shown = (tc.get("description") or "").splitlines()[0] if tc.get("description") else ""
    return re.sub(r"\s+", " ", shown)[:140]

if quiet != "1":
    for i, tc in enumerate(calls, 1):
        print(dim(f"{i:>3}. {tc.get('toolset_name') or '-'} · ") + f"{tc.get('tool_name')}  " + dim(one_line(tc)))
        if raw == "1":
            data = (tc.get("result") or {}).get("data")
            text = data if isinstance(data, str) else json.dumps(data)
            print(dim("     " + (text or "")[:800].replace("\n", "\n     ")))
print()

analysis = (r.get("analysis") or "").strip()
# Holmes asks the model to embed graphs as << {json} >> for the Robusta UI; point at the tool instead.
ids = [tc.get("tool_call_id") for tc in calls]
def graph(m):
    try:
        n = ids.index(json.loads(m.group(1)).get("tool_call_id")) + 1
        return f"*[chart: tool #{n}]*"
    except ValueError:
        return ""
analysis = re.sub(r"<<\s*(\{.*?\})\s*>>", graph, analysis, flags=re.S)
if tty and shutil.which("glow"):
    subprocess.run(["glow", "-s", "auto", "-w", "110", "-"], input=analysis, text=True)
elif tty:
    for line in analysis.splitlines():
        heading = re.match(r"^#{1,6}\s+(.*)", line)
        if heading:
            line = f"\033[1;4m{heading.group(1)}\033[0m"
        line = re.sub(r"\*\*(.+?)\*\*", "\033[1m\\1\033[0m", line)
        line = re.sub(r"`([^`]+)`", "\033[36m\\1\033[0m", line)
        print(line)
else:
    print(analysis)

if conv:
    json.dump(r.get("conversation_history") or [], open(conv, "w"))
    print(dim(f"\n(conversation saved to {conv}; ask a follow-up with -c {conv})"))
PY
