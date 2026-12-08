"""Markdown tables of the Phase 0 benchmark from metrics.json (report.py output). usage: tables.py metrics.json"""
import json, os, statistics, sys
from cases import ARMS, CASES
rows = json.load(open(sys.argv[1]))
EFFORT = {"A": "high (default)", "C": "high (default)", "D": "low"}
def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else 0
def avg(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else 0
def mmss(s): return "–" if s is None else f"{int(s) // 60}:{int(s) % 60:02d}"   # None: a run whose time is not valid
def split(r): return "–" if r["think_s"] is None else "%.0f / %.0f" % (r["think_s"], r["tool_s"])
def fmt_cost(c): return f"${c:.3f}" if isinstance(c, (int, float)) else "–"
def score(r): return r.get("rc")
def kk(r): return "%.0fk" % (r["context"] / 1000) if r.get("context") else "–"
inc = [r for r in rows if r["case"] in ("I1", "I2", "I3", "I4")]   # the Phase 0 incidents
print("### Per model, over the 4 incidents\n")
print("| Model | Effort | Runs | Mean root-cause score | Required points met | Forbidden claims | Median time | Mean LLM rounds | Mean tool calls | Tool errors | Mean final context | Mean cost / run |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|")
for arm, model in ARMS.items():
    rs = [r for r in inc if r["arm"] == arm]
    if not rs:
        continue
    sc = [score(r) for r in rs if score(r) is not None]
    req = sum(len(r.get("required_ok", [])) for r in rs); req_all = sum(r.get("required_total", 0) for r in rs)
    forb = sum(len(r.get("forbidden_hit", [])) for r in rs)
    print(f"| `{model}` | {EFFORT[arm]} | {len(rs)} | {avg(sc):.0f} | {req}/{req_all} | {forb} | {mmss(med([r['seconds'] for r in rs]))} | "
          f"{avg([r['rounds'] for r in rs]):.1f} | {avg([r['calls'] for r in rs]):.1f} | {sum(r['errors'] for r in rs)} | "
          f"{avg([r['context'] or 0 for r in rs]) / 1000:.0f}k | {fmt_cost(avg([r['cost'] or 0 for r in rs]))} |")
print("\n### Per case and model\n")
print("| Case | Model | Score per run | Time per run | LLM rounds | Tool calls | Tool errors | Final context | Mean cost |")
print("|---|---|---|---|---|---|---|---|---|")
for case in CASES:
    for arm, model in ARMS.items():
        rs = sorted((r for r in rows if r["case"] == case and r["arm"] == arm), key=lambda r: r["name"])
        if not rs:
            continue
        print(f"| {case} | `{model}` | {' · '.join(str(score(r)) if score(r) is not None else '?' for r in rs)} | "
              f"{' · '.join(mmss(r['seconds']) for r in rs)} | {' · '.join(str(r['rounds']) if r['rounds'] is not None else '–' for r in rs)} | "
              f"{' · '.join(str(r['calls']) for r in rs)} | {sum(r['errors'] for r in rs)} | "
              f"{' · '.join(kk(r) for r in rs)} | {fmt_cost(avg([r['cost'] or 0 for r in rs]))} |")
print("\n### Every run\n")
print("| Run | Model | Start (ICT) | End (ICT) | Time | Thinking / tool (s) | Rounds | Tool calls | Errors | Tool output (chars) | Final context | Prompt tokens (cached) | Output tokens (reasoning) | Cost | Score |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
for r in sorted(rows, key=lambda r: r["start_ict"]):
    if r.get("timeout"):
        print(f"| {r['name']} | `{r['model']}` | {r['start_ict']} | {r['end_ict'][11:]} | >20:00 (killed) | – | – | {r['calls']}+ | – | – | – | – | – | – | 0 |")
        continue
    pt = f"{(r['prompt_tokens'] or 0) / 1000:.0f}k ({(r['cached_tokens'] or 0) * 100 // max(r['prompt_tokens'] or 1, 1)}%)"
    ct = f"{(r['completion_tokens'] or 0) / 1000:.1f}k ({(r['reasoning_tokens'] or 0) / 1000:.1f}k)"
    print(f"| [{r['name']}]({os.environ.get('LINK_PREFIX', 'answers/') + r['name'] + '.md'}) | `{r['model']}` | {r['start_ict']} | {r['end_ict'][11:]} | "
          f"{mmss(r['seconds'])} | {split(r)} | {r['rounds']} | {r['calls']} | {r['errors']} | {r['tool_chars']:,} | "
          f"{(r['context'] or 0) / 1000:.0f}k | {pt} | {ct} | {fmt_cost(r['cost'])} | {score(r) if score(r) is not None else '?'} |")
