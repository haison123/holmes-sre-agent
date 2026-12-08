"""Print each answer of a case with the regex hints of the answer key, for manual grading. usage: grade_aid.py CASE"""
import glob, json, os, re, sys
from rubric import RUBRIC
case = sys.argv[1]
key = RUBRIC[case]
print("TRUTH:", key["truth"], "\nSCALE:", key["scale"], "\n")
for f in sorted(glob.glob(os.path.join(os.path.dirname(os.path.abspath(__file__)), os.environ.get("RUNS_DIR", "runs"), f"{case}-*.json"))):
    run = json.load(open(f))
    ans = run.get("answer") or ""
    req = {k: bool(re.search(p, ans, re.I | re.S)) for k, p in key["required"].items()}
    forb = {k: m.group(0)[:80] for k, p in key["forbidden"].items() for m in [re.search(p, ans, re.I | re.S)] if m}
    print("=" * 100)
    print(f"{run['name']} {run['model']} {run['seconds']}s  regex required: {sum(req.values())}/{len(req)} "
          f"{[k for k, v in req.items() if not v]} missing; forbidden hits: {forb}")
    body = ans[ans.find("### 1"):] if "### 1" in ans else ans
    print(body[:3000])
