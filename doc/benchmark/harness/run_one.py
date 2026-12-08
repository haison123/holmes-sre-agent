"""One eval run, asked exactly as the Slack bot asks it. usage: run_one.py NAME ARM CASE"""
import importlib.util, json, os, sys, time
from datetime import datetime, timedelta, timezone
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", ".."))   # repo root
sys.path.insert(0, HERE)
from cases import ALERTS, ARMS, CASES
def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path); mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod); return mod
sys.path.insert(0, ROOT + "/slackbot")
bot = load("slackbot", ROOT + "/slackbot/slackbot.py")
hc = load("hc", os.path.join(ROOT, "local-scripts", "holmes-chat.py"))
hc.STYLE = "\n".join((bot.DEFAULT_STYLE, bot.day_list()))   # additional_system_prompt, as the bot sends it
name, arm, case_id = sys.argv[1:4]
case, model = CASES[case_id], ARMS[arm]
if case["kind"] == "alert":
    alert = ALERTS[case["alert"]]
    msg = bot.ThreadMessage(alert["ts"], "alert", bot.slack_to_plain(bot.message_text(alert)))
    prompt = bot.mention_prompt(bot.THREAD_QUESTION, alert["ts"], [msg])
else:
    prompt = bot.mention_prompt(case["text"], f"{time.time():.6f}", [])
events, t0 = [], time.monotonic()
started = datetime.now(timezone.utc)
orig = hc.Session._handle
def handle(self, event, data, st):
    rec = {"t": round(time.monotonic() - t0, 2), "event": event}
    if event == "start_tool_calling":
        rec["tool"] = data.get("tool_name")
    elif event == "tool_calling_result":
        result = data.get("result") or {}
        rec.update(tool=data.get("tool_name"), toolset=data.get("toolset_name"), status=result.get("status"),
                   chars=len(json.dumps(result.get("data") if "data" in result else result, ensure_ascii=False)),
                   params=result.get("params"), error=str(result.get("error") or "")[:300],
                   head=str(result.get("data") or "")[:200])   # platform-prometheus says "no data: ..." with exit 0
    elif event in ("token_count", "ai_answer_end"):
        rec["meta"] = data.get("metadata") or {}
        if event == "ai_answer_end":
            rec["raw_answer"] = data.get("analysis") or ""   # before holmes-chat strips the fetch_skill banner
    events.append(rec)
    return orig(self, event, data, st)
hc.Session._handle = handle
s = hc.Session(model)
s.ask(prompt)
ended = datetime.now(timezone.utc)
s.save(os.path.join(HERE, os.environ.get("RUNS_DIR", "runs"), name + ".md"))
answer = s.transcript[-1][1] if s.transcript else ""
json.dump({"name": name, "arm": arm, "model": model, "case": case_id, "started_utc": started.isoformat(timespec="seconds"),
           "ended_utc": ended.isoformat(timespec="seconds"), "seconds": round(time.monotonic() - t0, 1),
           "answer": answer, "events": events}, open(os.path.join(HERE, os.environ.get("RUNS_DIR", "runs"), name + ".json"), "w"),
          ensure_ascii=False, indent=1)
print("ELAPSED %.0f" % (time.monotonic() - t0))
