"""Phase 0 driver: per incident, the three models start together (2 waves), then the remaining flash runs, at most
3 investigations at once. usage: drive.py"""
import os, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
HERE = os.path.dirname(os.path.abspath(__file__))
CMD = ["uv", "run", "--quiet", "--no-project", "--python", "3.12", "--with", "rich==13.9.4", "--with",
       "prompt-toolkit==3.0.48", "--with", "pyyaml", "python", os.path.join(HERE, "run_one.py")]
# BENCH_PYTHONPATH: a directory with slack_sdk 3.44.1 (pip install --target DIR slack_sdk==3.44.1), which slackbot.py imports.
ENV = dict(os.environ, PYTHONPATH=os.environ.get("BENCH_PYTHONPATH", ""), PYTHONDONTWRITEBYTECODE="1")
def run(job):
    name, arm, case = job
    with open(os.path.join(HERE, "runs", name + ".console.txt"), "w") as out:
        p = subprocess.Popen(CMD + [name, arm, case], stdout=out, stderr=subprocess.STDOUT, env=ENV, cwd=HERE)
        try:
            code = p.wait(timeout=1200)
        except subprocess.TimeoutExpired:
            p.kill(); code = "timeout"
    print(time.strftime("%H:%M:%S"), name, "exit", code, flush=True)
waves = []
for case in ("I1", "I2", "I3", "I4"):            # I1 first: its data leaves core around 2026-10-29
    for n in (1, 2):
        waves.append([(f"{case}-{arm}{n}", arm, case) for arm in ("A", "C", "D")])
tail = [(f"{case}-A3", "A", case) for case in ("I1", "I2", "I3", "I4")]
tail += [(f"{case}-A{n}", "A", case) for case in ("Q1", "Q2", "Q3") for n in (1, 2, 3)]
only = set(sys.argv[1:])
for wave in waves:
    wave = [j for j in wave if not only or j[0] in only or j[2] in only]
    if not wave:
        continue
    print(time.strftime("%H:%M:%S"), "wave", [j[0] for j in wave], flush=True)
    with ThreadPoolExecutor(max_workers=3) as pool:
        list(pool.map(run, wave))
tail = [j for j in tail if not only or j[0] in only or j[2] in only]
print(time.strftime("%H:%M:%S"), "tail", [j[0] for j in tail], flush=True)
with ThreadPoolExecutor(max_workers=3) as pool:
    list(pool.map(run, tail))
print(time.strftime("%H:%M:%S"), "done", flush=True)
