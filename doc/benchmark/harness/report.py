"""Metrics of every Phase 0 run (runs/*.json) joined with the manual scores (scores.json); prints JSON rows for the doc.
usage: report.py > metrics.json"""
import glob, json, os, statistics, sys
from datetime import datetime, timedelta, timezone
HERE = os.path.dirname(os.path.abspath(__file__))
ICT = timezone(timedelta(hours=7))
def ict(iso):
    return datetime.fromisoformat(iso).astimezone(ICT).strftime("%Y-%m-%d %H:%M:%S")
def metrics(run):
    # Holmes 0.43.0 sends token_count after each LLM reply and again after each tool batch: rounds = (count + 1) // 2
    ev = run["events"]
    rounds, cur, tool_s = [], None, 0.0
    for e in ev:
        if e["event"] == "token_count":
            rounds.append(e)
            if cur:
                tool_s += max(cur) - min(cur)
            cur = None
        elif e["event"] in ("start_tool_calling", "tool_calling_result"):
            cur = (cur or []) + [e["t"]]
    if cur:
        tool_s += max(cur) - min(cur)
    res = [e for e in ev if e["event"] == "tool_calling_result"]
    empty = lambda e: e.get("status") == "no_data" or (e.get("head") or "").startswith("no data")
    prom = [e for e in res if "prometheus" in (e.get("toolset") or "")]
    # The first turn of the investigation: the first batch of tool calls with a tool other than fetch_skill (the skill
    # is fetched in a round of its own, or together with the first checks).
    batches, cur_batch = [], []
    for e in ev:
        if e["event"] == "token_count":
            if cur_batch:
                batches.append(cur_batch)
            cur_batch = []
        elif e["event"] == "start_tool_calling":
            cur_batch.append(e["tool"])
    if cur_batch:
        batches.append(cur_batch)
    first_round_tools = next((b for b in batches if any(t != "fetch_skill" for t in b)), [])
    metas = [e["meta"] for e in ev if e["event"] in ("token_count", "ai_answer_end") and e.get("meta")]
    tok = next((m["tokens"] for m in reversed(metas) if m.get("tokens")), {})
    costs = next((m["costs"] for m in reversed(metas) if m.get("costs")), {})
    return {
        "name": run["name"], "case": run["case"], "arm": run["arm"], "model": run["model"],
        "start_ict": ict(run["started_utc"]), "end_ict": ict(run["ended_utc"]), "seconds": run["seconds"],
        "rounds": (len(rounds) + 1) // 2, "calls": len(res), "errors": sum(1 for e in res if e.get("status") == "error"),
        "no_data": sum(1 for e in res if empty(e)), "prom_calls": len(prom),
        "prom_failed": sum(1 for e in prom if e.get("status") == "error" or empty(e)),
        "prom_chars": sum(e.get("chars", 0) for e in prom),
        "tool_s": round(tool_s, 1), "think_s": round(run["seconds"] - tool_s, 1),
        "tool_chars": sum(e.get("chars", 0) for e in res),
        "context": tok.get("total_tokens"), "ctx_tool": tok.get("tools_tokens"), "ctx_assistant": tok.get("assistant_tokens"),
        "cost": costs.get("total_cost"), "prompt_tokens": costs.get("prompt_tokens"), "cached_tokens": costs.get("cached_tokens"),
        "completion_tokens": costs.get("completion_tokens"), "reasoning_tokens": costs.get("reasoning_tokens"),
        "answer_chars": len(run.get("answer") or ""), "changes_early": "changes" in first_round_tools,
        "tools": sorted({e["tool"] for e in res}),
        "error_detail": [f"{e['tool']}: {e.get('error', '')[:120]}" for e in res if e.get("status") == "error"],
        # Calls that may have read the answer: the agent's own repos (skills, RCAs, benchmark keys) or rca_get, which
        # has no before cutoff. A run with one is not blind; read the call before trusting its score (2026-11-05).
        "leak_suspect": [f"{e['tool']} {json.dumps(e.get('params'), ensure_ascii=False)[:140]}" for e in res
                         if e["tool"] == "rca_get" or any(k in json.dumps(e.get("params") or {}) or k in (e.get("head") or "")
                                                          for k in ("holmes-sre-skills", "holmes-sre-agent", "doc/benchmark"))],
    }
RUNS = os.environ.get("RUNS_DIR", "runs")
SCORES = os.environ.get("SCORES", "scores.json")
rows = [metrics(json.load(open(f))) for f in sorted(glob.glob(os.path.join(HERE, RUNS, "*.json")))]
# Runs the driver killed after 20 minutes leave no JSON: count them from the console log, with no answer.
import re
from cases import ARMS
done = {r["name"] for r in rows}
for f in sorted(glob.glob(os.path.join(HERE, RUNS, "*.console.txt"))):
    name = os.path.basename(f).split(".")[0]
    if name in done:
        continue
    text = open(f, encoding="utf-8").read()
    case, arm = name.split("-")[0], name.split("-")[1][0]
    started = os.path.getctime(f)
    rows.append({"name": name, "case": case, "arm": arm, "model": ARMS[arm], "timeout": True,
                 "start_ict": datetime.fromtimestamp(started, ICT).strftime("%Y-%m-%d %H:%M:%S"),
                 "end_ict": datetime.fromtimestamp(started + 1200, ICT).strftime("%Y-%m-%d %H:%M:%S"),
                 "seconds": 1200.0, "rounds": None, "calls": len(re.findall(r"^⏺ #", text, re.M)),
                 "errors": len(re.findall(r"⎿ ✗", text)), "tool_s": 0.0, "think_s": 1200.0,
                 "tool_chars": 0, "context": None, "ctx_tool": None, "ctx_assistant": None, "cost": None,
                 "prompt_tokens": None, "cached_tokens": None, "completion_tokens": None, "reasoning_tokens": None,
                 "answer_chars": 0, "changes_early": False, "tools": [], "error_detail": ["no answer within 20 minutes"]})
scores = json.load(open(os.path.join(HERE, SCORES))) if os.path.exists(os.path.join(HERE, SCORES)) else {}
for r in rows:
    r.update(scores.get(r["name"], {}))
json.dump(rows, sys.stdout, ensure_ascii=False, indent=1)
