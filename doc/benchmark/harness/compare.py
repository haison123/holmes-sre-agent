"""Flash runs of a baseline (runs/) against a rerun (RUNS_DIR, default runs-p1) on the same cases.
usage: LABEL="After 2.1" compare.py base.json rerun.json"""
import glob, json, os, statistics, sys
m0 = [r for r in json.load(open(sys.argv[1])) if r["arm"] == "A"]
m1 = json.load(open(sys.argv[2]))
def answers(dirname):
    """The answer before holmes-chat stripped the fetch_skill banner: Phase 0 saved it as answer (no stripping then);
    later runs keep it as raw_answer on the ai_answer_end event, or not at all (None: not measurable)."""
    out = {}
    for f in glob.glob(f"{dirname}/*.json"):
        r = json.load(open(f))
        if dirname == "runs":
            out[r["name"]] = r.get("answer") or ""
        else:
            out[r["name"]] = next((e.get("raw_answer") for e in r["events"] if e["event"] == "ai_answer_end" and "raw_answer" in e), None)
    return out
a0, a1 = answers("runs"), answers(os.environ.get("RUNS_DIR", "runs-p1"))
cases = sorted({r["case"] for r in m1})
def avg(xs):
    xs = [x for x in xs if x is not None]; return sum(xs) / len(xs) if xs else 0
def med(xs):
    xs = [x for x in xs if x is not None]; return statistics.median(xs) if xs else 0
print("| Case | Run set | Runs | Score | Mean time | Mean rounds | Mean tool calls | Tool errors | Mean Prometheus calls | Prometheus errors or empty | "
      "Mean Prometheus output | Mean final context | \"I found a skill\" line |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
for c in cases:
    for label, rows, ans in (("Phase 0", [r for r in m0 if r["case"] == c], a0),
                             (os.environ.get("LABEL", "After wave 1"), [r for r in m1 if r["case"] == c], a1)):
        sec = avg([r["seconds"] for r in rows])
        scores = " · ".join(str(r.get("rc", "?")) for r in sorted(rows, key=lambda r: r["name"]))
        if all(ans.get(r["name"]) is not None for r in rows):
            banner = "%d/%d" % (sum("I found a skill" in ans[r["name"]] for r in rows), len(rows))
        else:
            banner = "not measured (filtered)"
        print(f"| {c} | {label} | {len(rows)} | {scores} | {int(sec)//60}:{int(sec)%60:02d} | {avg([r['rounds'] for r in rows]):.1f} | "
              f"{avg([r['calls'] for r in rows]):.1f} | {sum(r['errors'] for r in rows)} | "
              f"{avg([r.get('prom_calls') for r in rows]):.1f} | {sum(r.get('prom_failed') or 0 for r in rows)} | "
              f"{avg([r.get('prom_chars') for r in rows])/1000:.1f}k | {avg([r['context'] for r in rows])/1000:.0f}k | {banner} |")
