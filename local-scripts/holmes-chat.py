"""Interactive chat with the HolmesGPT hub on ops-hub, rendered for humans.

Run through the `holmes-chat` wrapper, which supplies `rich` via uv:

    holmes-chat [-m model] ["first question"]

Each question goes to /api/chat with stream=true. The request runs inside the holmes
pod (kubectl exec), so HOLMES_API_KEY never leaves the cluster. Tool calls print as
they start and finish; the answer renders as markdown. The conversation stays in
memory until /clear. A pasted block of several lines (an alert copied from Slack) is
one question: it stays in the input until Enter. The relay in the pod also writes the
stream to a file, so when kubectl exec drops (VPN) the client reconnects and reads on
from where it stopped.

Commands: /show N, /tools, /model NAME, /clear, /save FILE, /help, /exit
"""

import argparse
import json
import re
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

from prompt_toolkit import PromptSession
from prompt_toolkit.formatted_text import FormattedText
from rich.console import Console
from rich.markdown import Markdown
from rich.rule import Rule
from rich.text import Text

CONTEXT = "ops-hub-eks"
DEFAULT_MODEL = "deepseek-flash"   # scored like pro in the benchmark, faster and cheaper; deepseek-pro with -m or /model

# Sent as additional_system_prompt with every question, so follow-ups keep the format.
STYLE = (
    "Reply in English unless the user writes their own words in another language; a pasted alert or "
    "log does not count. The answer is read in a terminal: start with a conclusion of 1-3 lines, then "
    "the evidence as short bullets, without source tags in brackets, \"(inferred)\" marks or tool names, "
    "then what you did not check, then next steps if there are any. If "
    "a fetched skill defines answer sections, use its headings exactly as written. Keep it under about "
    "40 lines (an incident report from a skill: about 25), keep tables narrower than 100 characters, "
    "never mention skills or tools by name, and do not restate the question. Write every time in ICT "
    "(GMT+7), converting the UTC times tools and logs print, and never write a UTC time. When the answer "
    "leans on a past RCA, say so in one line \"Precedent: [id](link)\" with the id and link the tool printed."
)
# Numbered sections the incident-analysis and kafka-consumer-lag skills require;
# "6. Not checked" may be left out when there is nothing to list.
REPORT_SKILLS = {"incident-analysis", "kafka-consumer-lag"}
REPORT_PARTS = ["Conclusion", "Cause", "Impact", "Timeline", "Next steps"]
ICT = timezone(timedelta(hours=7))


# Holmes 0.43.0 ends every fetch_skill result with "you MUST start your response with: I found a skill named ...",
# then a list of steps marked with a check or a cross (skills_fetcher.py). The skills ask the model not to; this
# removes what is left at the very start of the answer (same rule as the Slack bot, slackbot/slackbot.py).
_SKILL_BANNER = re.compile(r"\A\s*I found a skill named\b[^\n]*(?:\n|\Z)")
_SKILL_STEP = re.compile(r"\s*(?:\d+[.)]\s*|[-*•]\s*)?(?:✅|❌|⚠️)")


def strip_skill_banner(text: str) -> str:
    banner = _SKILL_BANNER.match(text)
    if not banner:
        return text
    lines = text[banner.end():].split("\n")
    i, in_steps = 0, False
    while i < len(lines):
        line = lines[i]
        if _SKILL_STEP.match(line):
            in_steps = True
        elif not (line.strip() in ("", "---") or (in_steps and line[:1] in (" ", "\t"))):
            break
        i += 1
    return "\n".join(lines[i:])


def missing_parts(answer: str, tool_calls: list) -> list:
    """The report sections an incident answer left out. It counts as an incident report when one of the
    report skills was fetched or the answer has a Conclusion heading; a heading may be bold or #-marked and numbered."""
    fetched = any(c.get("name") == "fetch_skill" and (c.get("params") or {}).get("skill_id") in REPORT_SKILLS
                  for c in tool_calls)
    def has(part):
        return re.search(r"(?m)^[ \t]*(?:#{1,4}[ \t]*|\*\*)?(?:\d+\.[ \t]*)?" + re.escape(part), answer) is not None
    if not fetched and not has("Conclusion"):
        return []
    return [p for p in REPORT_PARTS if not has(p)]


def day_list() -> str:
    """Holmes gives the model the UTC date without a weekday. A Slack copy dates an alert by weekday
    ("Friday [4:56 PM]"); without the dates of the past week a model can read that as minutes ago, not days."""
    now = datetime.now(ICT)
    days = ", ".join((now - timedelta(days=i)).strftime("%a %Y-%m-%d") for i in range(1, 8))
    return (f"Asked on {now:%A %Y-%m-%d %H:%M} ICT ({now.astimezone(timezone.utc):%H:%M} UTC). "
            f"The 7 days before (ICT): {days}.")

# Runs inside the holmes container: python3 -c REMOTE MODE ID [OFFSET].
# start: reads the request from stdin, relays Holmes' SSE stream to stdout and to /tmp/holmes-chat/ID.sse.
#   If the kubectl exec connection drops, it keeps reading Holmes and writing the file.
# tail: streams the file from OFFSET until the relay's end marker (the client resumes with it).
# cancel: stops a relay, which closes its request; Holmes stops after the current step.
# done: deletes the files of a relay. start also deletes files older than an hour.
REMOTE = r"""
import glob, http.client, json, os, signal, socket, sys, time, urllib.error, urllib.request
DIR = "/tmp/holmes-chat"
END = b"event: relay_end\ndata: {}\n\n"
mode, rid = sys.argv[1], sys.argv[2]
path = os.path.join(DIR, rid + ".sse")
out = sys.stdout.buffer

def send(data):
    global out
    if out is not None:
        try:
            out.write(data)
            out.flush()
        except OSError:
            out = None

def event(kind, msg):
    return ("event: error\ndata: " + json.dumps({"kind": kind, "msg": msg}) + "\n\n").encode()

def started_at(pid):
    try:
        return open("/proc/%s/stat" % pid).read().rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError):
        return None

if mode == "start":
    os.makedirs(DIR, exist_ok=True)
    for old in glob.glob(DIR + "/*"):
        if time.time() - os.path.getmtime(old) > 3600:
            os.remove(old)
    body = sys.stdin.buffer.read()
    open(path + ".pid", "w").write("%d %s" % (os.getpid(), started_at(os.getpid())))
    f = open(path, "ab")
    def emit(data):
        f.write(data)
        f.flush()
        send(data)
    emit((": relay %s\n\n" % socket.gethostname()).encode())
    req = urllib.request.Request("http://localhost:5050/api/chat", data=body, headers={
        "Content-Type": "application/json", "X-API-Key": os.environ["HOLMES_API_KEY"]})
    try:
        with urllib.request.urlopen(req, timeout=900) as resp:
            for line in resp:
                emit(line)
    except urllib.error.HTTPError as e:
        emit(event("http", "HTTP %s: %s" % (e.code, e.read().decode("utf-8", "replace")[:3000])))
    except urllib.error.URLError as e:
        emit(event("unreachable", str(e.reason)))
    except (http.client.HTTPException, OSError) as e:
        emit(event("dropped", "%s: %s" % (type(e).__name__, e)))
    emit(END)
elif mode == "tail":
    if not os.path.exists(path):
        send(event("lost", "no relay %s in this pod" % rid) + END)
        sys.exit(0)
    pid, stamp = (open(path + ".pid").read().split() + ["0", "-"])[:2]
    f = open(path, "rb")
    f.seek(int(sys.argv[3]))
    last, idle = b"", 0.0
    while END not in last:
        chunk = f.read(65536)
        if chunk:
            send(chunk)
            last, idle = (last + chunk)[-len(END):], 0.0
        elif started_at(pid) != stamp or idle > 900:
            send(event("lost", "the relay stopped before the answer (holmes container restarted?)") + END)
            break
        else:
            time.sleep(0.5)
            idle += 0.5
elif mode == "cancel":
    try:
        os.kill(int(open(path + ".pid").read().split()[0]), signal.SIGTERM)
    except (OSError, ValueError, IndexError):
        pass
elif mode == "done":
    for name in (path, path + ".pid"):
        if os.path.exists(name):
            os.remove(name)
"""
RESUME_ATTEMPTS = 5

HELP = """\
/show N        full output of tool call N (from the last answer)
/tools         list the tool calls of the last answer again
/model NAME    switch model (deepseek-flash, deepseek-pro, or-nemotron, or-gemma)
/clear         start a new conversation
/save FILE     save the conversation as markdown
/exit          quit (Ctrl-D also works)
Paste a multi-line alert as it is: the whole block is one question, sent on Enter."""

console = Console(highlight=False)


def make_reader():
    """Read one question. In a terminal, prompt_toolkit turns on bracketed paste, so a pasted
    block keeps its line breaks and Enter sends it whole; with input() every pasted line was
    sent as its own question."""
    if not sys.stdin.isatty():
        return input
    session = PromptSession()
    prompt = FormattedText([("bold ansicyan", "› ")])
    return lambda: session.prompt(prompt)


def error_text(data: dict) -> str:
    msg = data.get("msg") or data.get("description") or data
    if data.get("kind") == "unreachable":
        return f"The Holmes API did not answer ({msg}). The holmes pod may be restarting; try again in about a minute."
    if data.get("kind") == "dropped":
        return f"Holmes closed the connection midway ({msg}). The holmes pod may have just restarted."
    if data.get("kind") == "lost":
        return f"The answer was lost: {msg}. Ask again in about a minute."
    return str(msg)


def params_line(params: dict, width: int = 150) -> str:
    shown = " ".join(f"{k}={v}" for k, v in (params or {}).items() if v not in (None, "", [], {}))
    shown = re.sub(r"\s+", " ", shown)
    return shown if len(shown) <= width else shown[: width - 1] + "…"


def left_headings(md: str) -> str:
    """rich centres #/## headings; render them as bold lines so the answer reads top-down."""
    return re.sub(r"^#{1,6}\s+(.*)$", r"**\1**\n", md, flags=re.M)


def human_size(n: int) -> str:
    return f"{n} B" if n < 1024 else f"{n / 1024:.1f} KB" if n < 1024 * 1024 else f"{n / 1048576:.1f} MB"


class Session:
    def __init__(self, model: str):
        self.model = model
        self.history = None  # conversation_history returned by the server
        self.tool_calls = []  # tool calls of the last answer
        self.transcript = []  # (question, answer, tool lines) for /save

    def _exec(self, target: str, args: list, stdin: bool = False) -> subprocess.Popen:
        cmd = ["kubectl", "--context", CONTEXT, "-n", "holmesgpt", "exec"] + (["-i"] if stdin else []) + [
            target, "-c", "holmes", "--", "python3", "-u", "-c", REMOTE] + args
        return subprocess.Popen(cmd, stdin=subprocess.PIPE if stdin else subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def _consume(self, proc: subprocess.Popen, st: dict) -> None:
        """Handle the SSE events of one exec. st["offset"] moves only at event boundaries, so a resume
        never starts in the middle of an event."""
        event, data, pending = None, [], 0
        for raw in proc.stdout:
            if not raw.endswith(b"\n"):
                break  # cut mid-line: the resume reads this event again
            pending += len(raw)
            line = raw.decode("utf-8", "replace").rstrip("\r\n")
            if line.startswith(": relay "):
                st["pod"] = "pod/" + line.split()[2]
            elif line.startswith("event:"):
                event = line[6:].strip()
            elif line.startswith("data:"):
                data.append(line[5:].lstrip())
            elif line == "":
                st["offset"] += pending
                pending = 0
                if event:
                    try:
                        payload = json.loads("\n".join(data)) if data else {}
                    except json.JSONDecodeError:
                        payload = {"raw": "\n".join(data)}
                    self._handle(event, payload, st)
                event, data = None, []

    def _handle(self, event: str, data: dict, st: dict) -> None:
        if event == "start_tool_calling":
            n = len(self.tool_calls) + 1
            self.tool_calls.append({"id": data.get("id"), "name": data.get("tool_name"), "done": False})
            console.print(Text.assemble(("⏺ ", "cyan"), (f"#{n} {data.get('tool_name')}", "bold")))
        elif event == "tool_calling_result":
            self._tool_finished(data)
        elif event == "ai_message" and data.get("content"):
            console.print(Text(data["content"].strip(), style="italic dim"))
        elif event == "token_count":
            st["tokens"] = (data.get("metadata") or {})
        elif event in ("conversation_history_compaction_start", "conversation_history_compacted"):
            console.print("[dim]  (Holmes is summarizing the conversation to fit the context window)[/dim]")
        elif event == "ai_answer_end":
            st["answer"] = data.get("analysis") or ""
            self.history = data.get("conversation_history") or self.history
        elif event == "error":
            st["errored"] = True
            console.print(f"[red]Error:[/red] {error_text(data)}")
        elif event == "approval_required":
            console.print("[yellow]Holmes asked to approve a command; this API has no approval step, so the "
                          "command was skipped.[/yellow]")
        elif event == "relay_end":
            st["ended"] = True

    def ask(self, question: str) -> None:
        body = {"ask": question, "model": self.model, "stream": True,
                "additional_system_prompt": STYLE + "\n" + day_list()}
        if self.history:
            body["conversation_history"] = self.history
        rid = uuid.uuid4().hex[:16]
        st = {"offset": 0, "pod": None, "ended": False, "answer": None, "tokens": None, "errored": False}
        self.tool_calls = []
        started = time.monotonic()
        proc = None
        try:
            with console.status("[dim]Holmes is investigating…[/dim]", spinner="dots"):
                for attempt in range(RESUME_ATTEMPTS + 1):
                    target = st["pod"] or "deploy/holmesgpt-holmes"
                    if attempt == 0:
                        proc = self._exec(target, ["start", rid], stdin=True)
                        proc.stdin.write(json.dumps(body).encode())
                        proc.stdin.close()
                    else:
                        proc = self._exec(target, ["tail", rid, str(st["offset"])])
                    self._consume(proc, st)
                    proc.wait()
                    if st["ended"]:
                        break
                    err = proc.stderr.read().decode("utf-8", "replace").strip()
                    last = err.splitlines()[-1] if err else f"exit code {proc.returncode}"
                    if st["pod"] is None and (proc.returncode == 137 or "exit code 137" in err):
                        console.print("[red]The holmes pod was killed midway (exit 137); this question is lost.[/red] "
                                      "Usually the liveness probe or running out of memory; the pod restarts by itself in "
                                      f"about a minute. See: kubectl --context {CONTEXT} -n holmesgpt get pod")
                        return
                    # No relay line seen: most likely the exec itself failed (login, VPN, pod), so try once.
                    limit = RESUME_ATTEMPTS if st["pod"] else 1
                    if attempt >= limit:
                        if st["pod"]:
                            console.print(f"[red]Could not reconnect after {limit} attempts:[/red] {last}")
                        else:
                            console.print(f"[red]kubectl exec failed:[/red] {last}")
                        return
                    console.print(f"[yellow]Lost the connection to the pod ({last}); reconnecting, "
                                  f"attempt {attempt + 1}…[/yellow]")
                    time.sleep(3)
        except KeyboardInterrupt:
            if proc:
                proc.kill()
            subprocess.run(["kubectl", "--context", CONTEXT, "-n", "holmesgpt", "exec", st["pod"] or "deploy/holmesgpt-holmes",
                            "-c", "holmes", "--", "python3", "-c", REMOTE, "cancel", rid], capture_output=True, timeout=30)
            console.print("[yellow]Stopped. Holmes drops this question after the current step.[/yellow]")
            return
        self._exec(st["pod"] or "deploy/holmesgpt-holmes", ["done", rid])  # cleanup, not waited for
        answer, tokens = st["answer"], st["tokens"]
        if answer is None:
            if not st["errored"]:
                console.print("[yellow]The stream ended without an answer: the server closed the connection midway "
                              "(pod restart?). Ask again in about a minute.[/yellow]")
            return

        answer = strip_skill_banner(self._replace_graph_markers(answer))
        console.print()
        console.print(Markdown(left_headings(answer)))
        elapsed = time.monotonic() - started
        stats = f"{elapsed:.0f}s · {self.model} · {len(self.tool_calls)} tool calls"
        used = ((tokens or {}).get("tokens") or {}).get("total_tokens")
        if used and (tokens or {}).get("max_tokens"):
            stats += f" · context {used / 1000:.0f}k/{tokens['max_tokens'] / 1000:.0f}k"
        cost = ((tokens or {}).get("costs") or {}).get("total_cost")
        if cost:  # LiteLLM prices DeepSeek at peak rates; off-peak is half
            stats += f" · ≤${cost:.3f}"
        missing = missing_parts(answer, self.tool_calls)
        if missing:
            console.print(f"[yellow]The report is missing: {', '.join(missing)}. Ask a follow-up such as "
                          "\"add the … section\" if needed.[/yellow]")
        footer = stats + (" · /show N for the output" if self.tool_calls else "")
        console.print(Rule(footer, style="dim", align="right"))
        self.transcript.append((question, answer, [self._tool_line(i) for i in range(len(self.tool_calls))], stats))

    def _replace_graph_markers(self, answer: str) -> str:
        """Holmes asks the model to embed graphs as << {json} >> for the Robusta UI; point at /show instead."""
        def repl(m):
            try:
                tool_id = json.loads(m.group(1)).get("tool_call_id")
            except ValueError:
                return ""
            n = next((i + 1 for i, c in enumerate(self.tool_calls) if c.get("id") == tool_id), None)
            return f"*[chart: /show {n}]*" if n else ""
        return re.sub(r"<<\s*(\{.*?\})\s*>>", repl, answer, flags=re.S)

    def _tool_finished(self, data: dict) -> None:
        result = data.get("result") or {}
        call = next((c for c in self.tool_calls if c["id"] == data.get("tool_call_id") and not c["done"]), None)
        if call is None:
            call = {"id": data.get("tool_call_id"), "name": data.get("tool_name")}
            self.tool_calls.append(call)
        n = self.tool_calls.index(call) + 1
        call.update(done=True, toolset=data.get("toolset_name") or "-", params=result.get("params") or {},
                    status=result.get("status"), error=result.get("error"), data=result.get("data") or "",
                    seconds=result.get("elapsed_seconds"))
        status = call["status"]
        mark, style = ("✓", "green") if status == "success" else ("∅", "yellow") if status == "no_data" else ("✗", "red")
        detail = f"{call['seconds']:.1f}s · " if isinstance(call["seconds"], (int, float)) else ""
        detail += human_size(len(call["data"])) if status != "error" else (call["error"] or "error")[:120]
        console.print(Text.assemble(("  ⎿ ", "dim"), (f"{mark} ", style), (f"#{n} ", "dim"),
                                    (f"{call['toolset']} ", "dim"), (params_line(call["params"], max(40, console.width - 45)), "dim"),
                                    ("  " + detail, style if status == "error" else "dim")))

    def _tool_line(self, i: int) -> str:
        c = self.tool_calls[i]
        return f"#{i + 1} {c.get('toolset', '-')}.{c.get('name')} {params_line(c.get('params') or {})}"

    def show(self, arg: str) -> None:
        if not arg.isdigit() or not 1 <= int(arg) <= len(self.tool_calls):
            console.print(f"[yellow]Use /show N with N from 1 to {len(self.tool_calls)}.[/yellow]")
            return
        c = self.tool_calls[int(arg) - 1]
        body = c.get("data") or c.get("error") or ""
        try:
            body = json.dumps(json.loads(body), indent=2, ensure_ascii=False)
        except (TypeError, ValueError):
            pass
        with console.pager(styles=False):
            console.print(self._tool_line(int(arg) - 1))
            console.print(body)

    def save(self, path: str) -> None:
        out = []
        for q, a, tools, stats in self.transcript:
            title, _, rest = q.partition("\n")
            out.append(f"## {title}\n")
            if rest:  # a pasted alert: keep the whole question
                out.append("\n".join("> " + line for line in q.splitlines()) + "\n")
            out.append(f"_{stats}_\n")
            if tools:
                out.append("Tool calls:\n" + "\n".join(f"- `{t}`" for t in tools) + "\n")
            out.append(a + "\n")
        with open(path, "w") as f:
            f.write("\n".join(out))
        console.print(f"[dim]Saved {len(self.transcript)} questions to {path}[/dim]")


def main() -> None:
    parser = argparse.ArgumentParser(description="Interactive chat with the HolmesGPT hub")
    parser.add_argument("-m", "--model", default=DEFAULT_MODEL)
    parser.add_argument("question", nargs="?")
    args = parser.parse_args()

    session = Session(args.model)
    console.print(Rule(f"holmes · {session.model} · prod-core, prod-web, prod-support · /help", style="dim"))
    pending = args.question
    read = make_reader()
    while True:
        if pending is None:
            try:
                pending = read().strip()
            except (EOFError, KeyboardInterrupt):
                console.print()
                return
        line, pending = pending, None
        if not line:
            continue
        if not line.startswith("/"):
            session.ask(line)
            continue
        cmd, _, arg = line.partition(" ")
        arg = arg.strip()
        if cmd in ("/exit", "/quit"):
            return
        elif cmd == "/help":
            console.print(HELP)
        elif cmd == "/show":
            session.show(arg)
        elif cmd == "/tools":
            for i in range(len(session.tool_calls)):
                console.print(session._tool_line(i))
        elif cmd == "/model" and arg:
            session.model = arg
            console.print(f"[dim]Model: {arg}[/dim]")
        elif cmd == "/clear":
            session.history, session.tool_calls = None, []
            console.print("[dim]Started a new conversation.[/dim]")
        elif cmd == "/save" and arg:
            session.save(arg)
        else:
            console.print(HELP)


if __name__ == "__main__":
    main()
