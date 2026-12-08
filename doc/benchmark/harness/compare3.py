"""Phase 0 (flash arm) vs after 2.1 vs after 2.2-2.6, per case and in total (the wave 2 results).
usage: compare3.py PHASE0.json AFTER21.json AFTER26.json (report.py output)"""
import json, statistics, sys
sets = [("Phase 0", [r for r in json.load(open(sys.argv[1])) if r["arm"] == "A"]),
        ("After 2.1", json.load(open(sys.argv[2]))), ("After 2.2-2.6", json.load(open(sys.argv[3])))]
def avg(xs):
    xs = [x for x in xs if x is not None]; return sum(xs) / len(xs) if xs else 0
def mmss(s): return "%d:%02d" % (int(s) // 60, int(s) % 60)
print("| Case | Run set | Runs | Score | Mean time | Mean rounds | Mean tool calls | Tool errors | `changes` in first turn | Mean final context | Mean cost (LiteLLM) |")
print("|---|---|---|---|---|---|---|---|---|---|---|")
for case in ("I1", "I2", "I3", "I4", "Q1", "Q2", "Q3"):
    for label, rows in sets:
        rs = sorted((r for r in rows if r["case"] == case), key=lambda r: r["name"])
        if not rs:
            continue
        print("| %s | %s | %d | %s | %s | %.1f | %.1f | %d | %s | %.0fk | $%.3f |" % (
            case, label, len(rs), " · ".join(str(r.get("rc", "?")) for r in rs), mmss(avg([r["seconds"] for r in rs])),
            avg([r["rounds"] for r in rs]), avg([r["calls"] for r in rs]), sum(r["errors"] for r in rs),
            "%d/%d" % (sum(1 for r in rs if r.get("changes_early")), len(rs)) if case.startswith("I") else "-",
            avg([r["context"] for r in rs]) / 1000, avg([r["cost"] or 0 for r in rs])))
print()
print("| Metric (4 incidents) | " + " | ".join(l for l, _ in sets) + " |")
print("|---|" + "---|" * len(sets))
inc = [(l, [r for r in rows if r["case"] in ("I1", "I2", "I3", "I4")]) for l, rows in sets]
rowsdef = [
    ("Runs", lambda rs: str(len(rs))),
    ("Mean root-cause score", lambda rs: "%.0f" % avg([r.get("rc") for r in rs])),
    ("Median time", lambda rs: mmss(statistics.median([r["seconds"] for r in rs if r["seconds"] is not None]))),
    ("Mean LLM rounds", lambda rs: "%.1f" % avg([r["rounds"] for r in rs])),
    ("Mean tool calls", lambda rs: "%.1f" % avg([r["calls"] for r in rs])),
    ("Tool errors", lambda rs: str(sum(r["errors"] for r in rs))),
    ("Prometheus errors or empty / calls", lambda rs: "%d / %d" % (sum(r.get("prom_failed") or 0 for r in rs), sum(r.get("prom_calls") or 0 for r in rs))),
    ("`changes` in the first turn", lambda rs: "%d/%d" % (sum(1 for r in rs if r.get("changes_early")), len(rs))),
    ("Mean final context", lambda rs: "%.0fk" % (avg([r["context"] for r in rs]) / 1000)),
    ("Mean tool output", lambda rs: "%.0fk" % (avg([r["tool_chars"] for r in rs]) / 1000)),
    ("Mean cost (LiteLLM)", lambda rs: "$%.3f" % avg([r["cost"] or 0 for r in rs])),
]
for name, fn in rowsdef:
    print("| %s | %s |" % (name, " | ".join(fn(rs) for _, rs in inc)))
