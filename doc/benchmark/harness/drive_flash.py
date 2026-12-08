"""Flash-only rerun of some Phase 0 cases, at most 3 at once. usage: RUNS_DIR=runs-p1 drive_flash.py N CASE..."""
import os, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
HERE = os.path.dirname(os.path.abspath(__file__))
RUNS = os.environ.get("RUNS_DIR", "runs-p1")
CMD = ["uv", "run", "--quiet", "--no-project", "--python", "3.12", "--with", "rich==13.9.4", "--with",
       "prompt-toolkit==3.0.48", "--with", "pyyaml", "python", os.path.join(HERE, "run_one.py")]
# BENCH_PYTHONPATH: a directory with slack_sdk 3.44.1, which slackbot.py imports (see drive.py).
ENV = dict(os.environ, PYTHONPATH=os.environ.get("BENCH_PYTHONPATH", ""), PYTHONDONTWRITEBYTECODE="1", RUNS_DIR=RUNS)
def run(job):
    name, case = job
    os.makedirs(os.path.join(HERE, RUNS), exist_ok=True)
    with open(os.path.join(HERE, RUNS, name + ".console.txt"), "w") as out:
        p = subprocess.Popen(CMD + [name, "A", case], stdout=out, stderr=subprocess.STDOUT, env=ENV, cwd=HERE)
        try:
            code = p.wait(timeout=1200)
        except subprocess.TimeoutExpired:
            p.kill(); code = "timeout"
    print(time.strftime("%H:%M:%S"), name, "exit", code, flush=True)
n = int(sys.argv[1])
jobs = [(f"{case}-P{i}", case) for i in range(1, n + 1) for case in sys.argv[2:]]
print(time.strftime("%H:%M:%S"), "jobs", [j[0] for j in jobs], flush=True)
with ThreadPoolExecutor(max_workers=3) as pool:
    list(pool.map(run, jobs))
print(time.strftime("%H:%M:%S"), "done", flush=True)
