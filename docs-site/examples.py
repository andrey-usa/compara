#!/usr/bin/env python3
"""Run the commands the docs show, and compare what they print.

  python3 docs-site/examples.py --binary target/release/compara [PAGE...]
  python3 docs-site/examples.py --binary target/release/compara --write [PAGE...]
  python3 docs-site/examples.py --binary target/release/compara --reference [docs README.md]

A page takes part when it has a `<!-- run -->` line. It gets an empty folder of
its own, with the repository's examples/ in it. A block whose first line is only
a file's name in a comment (`# old.csv`) is that file, written there without the
line. Every `$ ` line of the page's ```console blocks is run in that folder, in
order, in one shell, and what it prints must be what the page shows under it. A
time (`0.011s`), a size (`20 KB`) and a moment may differ; every count matters.
`…` in an output stands for any text, and a line of its own for any lines.
--write puts what a command prints where the page has a `?` line (`? 12`: its
first 12 lines).

What the docs write as s3:// is served from the folder s3/<bucket>/ of the page
by tests/object_server.py, and https://files.example.com from its folder web/.

In a page, on lines of their own:

  <!-- run: COMMAND -->    run here, and not shown to the reader; it must succeed
  <!-- file: NAME -->      the next block is this file (JSON has no comments)
  <!-- not run -->         the next block is only shown: it needs an account, a
                           service or another system

--reference checks the pages under docs/reference/ against the program: every
command and option of its help, every setting of compara.toml, every field of
the JSON summary and every environment variable it reads for a user.

Python 3.9+, standard library only."""
import argparse
import concurrent.futures
import difflib
import json
import os
import pathlib
import queue
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
WEB = "https://files.example.com"  # as the docs write it
MARK = "--examples-done--"
HEREDOC = re.compile(r"<<-?\s*['\"]?(\w+)['\"]?")
SKIP = "…"  # any text
NAME = re.compile(r"(?:#|//) ((?:[\w@.=-]+/)*[\w@.-]+\.\w+)")
# What two runs of one command may print differently.
VARIES = (
    (re.compile(r"\b\d+(?:\.\d+)?s\b"), r"\d+(?:\.\d+)?s"),
    (re.compile(r"\(\d+(?:\.\d+)? [KMG]?B/s\)"), r"\(\d+(?:\.\d+)? [KMG]?B/s\)"),
    (re.compile(r"\b\d+(?:\.\d+)? [KMG]B\b"), r"\d+(?:\.\d+)? [KMG]B"),
    (re.compile(r"--(?:memory|max-rows) \d+[KMG]?`"), r"--(?:memory|max-rows) \d+[KMG]?`"),  # what an error advises
    # A container has a memory limit, and most machines have none.
    (re.compile(r"\((?:no memory limit is set|this pair fits the limit set)\)"),
     r"\((?:no memory limit is set|this pair fits the limit set)\)"),
    (re.compile(r'"(?:generated)": "[^"]*"'), r'"generated": "[^"]*"'),
    (re.compile(r'"seconds": [\d.]+'), r'"seconds": [\d.]+'),
)
# Read by the program, and nothing a user sets: its tests' and its developers' own.
INSIDE = re.compile(r"COMPARA_(?:TEST_|FUZZ_|PHASES|PRINT_PEAK_RSS|UPLOAD_|STREAM_CHUNK|SORTMERGE_|PARALLEL_INSERT|"
                    r"NARROW_HASH|HASH_SEED|FUSED_JOIN|FETCH_PART|CONTAIN|COLD_FLOOR|BACKTRACE)")


class Server:
    """A local web server for as long as a page's examples run."""

    def __init__(self, args):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.proc = subprocess.Popen([sys.executable] + [a.replace("PORT", str(self.port)) for a in args],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(200):
            with socket.socket() as s:
                if s.connect_ex(("127.0.0.1", self.port)) == 0:
                    return
            time.sleep(0.05)
        self.stop()
        raise RuntimeError(f"{args[0]} didn't start")

    def stop(self):
        self.proc.kill()
        self.proc.wait()


class Shell:
    """One bash for a page: variables and the working directory carry over."""

    def __init__(self, env, cwd):
        self.dir = pathlib.Path(tempfile.mkdtemp(prefix="examples-sh-"))
        self.proc = subprocess.Popen(["bash", "--noprofile", "--norc"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, env=env, cwd=cwd, text=True, encoding="utf-8")
        self.lines = queue.Queue()
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.proc.stdout:
            self.lines.put(line)

    def run(self, command, timeout=60):
        """What the command printed, and its exit code (None: it didn't end)."""
        file = self.dir / "command"
        file.write_text(f"(exit ${{last:-0}})\n{command}\n", encoding="utf-8")  # `echo $?` asks for the command before it
        self.proc.stdin.write(f". {file} </dev/null 2>&1; last=$?; printf '\\n%s %s\\n' {MARK} $last\n")
        self.proc.stdin.flush()
        out, end = [], time.time() + timeout
        while True:
            try:
                line = self.lines.get(timeout=max(0.1, end - time.time()))
            except queue.Empty:
                return "".join(out) + f"(no end after {timeout} s)", None
            if line.startswith(MARK):
                return re.sub(r"\n\Z", "", "".join(out)).rstrip("\n"), int(line.split()[1])
            out.append(line)

    def stop(self):
        self.proc.kill()
        shutil.rmtree(self.dir, ignore_errors=True)


def parse(text):
    """A page as a list of (kind, ...): its lines as they are, and between them what runs.

    ("run", command), ("command", command, shown), ("file", name, text)"""
    out, lines, i, skip, named = [], text.split("\n"), 0, False, None
    while i < len(lines):
        line = lines[i]
        note = re.fullmatch(r"\s*<!-- (run|file): (.*) -->\s*", line)
        fence = re.fullmatch(r"(\s*)(```+)(\w*).*", line)
        out.append(("line", line))
        i += 1
        if note and note.group(1) == "file":
            named = note.group(2)
        elif note:
            out.append(note.groups())
        elif re.fullmatch(r"\s*<!-- not run -->\s*", line):
            skip = True
        elif fence:
            indent, ticks, lang = fence.groups()
            body = []
            while lines[i].strip() != ticks:
                body.append(lines[i])
                i += 1
            if lang == "console" and not skip:
                out += commands(body)
            else:
                out += [("line", x) for x in body]
                plain = [x[len(indent):] for x in body]
                first = NAME.fullmatch(plain[0]) if plain else None
                if (named or first) and not skip:
                    out.append(("file", named or first.group(1), "\n".join(plain if named else plain[1:]).lstrip("\n") + "\n"))
            out.append(("line", lines[i]))
            i += 1
            skip, named = False, None
    return out


def commands(body):
    """A console block: each `$ ` line with what the page shows under it."""
    out, i = [], 0
    while i < len(body):
        if not body[i].startswith("$ "):
            out.append(("line", body[i]))
            i += 1
            continue
        command = [body[i][2:]]
        end = HEREDOC.search(command[0])
        i += 1
        while (end or command[-1].endswith("\\")) and i < len(body):
            command.append(body[i])
            i += 1
            if end and command[-1].strip() == end.group(1):
                break
        shown = []
        while i < len(body) and not body[i].startswith("$ "):
            shown.append(body[i])
            i += 1
        out.append(("command", "\n".join(command), shown))
    return out


def pattern(shown):
    """What the page shows, as a pattern: `…` is any text, and what VARIES any of its kind."""
    out = []
    for line in shown:
        if line.strip() == SKIP:
            out.append(r"(?:.*(?:\n|\Z))*?")
            continue
        parts = []
        for piece in line.rstrip().split(SKIP):
            at, built = 0, ""
            found = sorted(((m, any_) for rx, any_ in VARIES for m in rx.finditer(piece)), key=lambda x: x[0].start())
            for m, any_ in found:
                if m.start() >= at:
                    built += re.escape(piece[at:m.start()]) + any_
                    at = m.end()
            parts.append(built + re.escape(piece[at:]))
        out.append(".*".join(parts) + r"[ \t]*(?:\n|\Z)")
    return re.compile("".join(out))


class Page:
    """The folder, the servers and the shell one page's examples run in."""

    def __init__(self, binary, needs):
        self.tmp = pathlib.Path(tempfile.mkdtemp(prefix="examples-"))
        (self.tmp / "bin").mkdir()
        (self.tmp / "bin" / "compara").symlink_to(binary)
        (self.tmp / "bin" / "compara-gen-data").symlink_to(binary.with_name("compara-gen-data"))  # built beside it
        self.work = self.tmp / "work"
        shutil.copytree(ROOT / "examples", self.work / "examples")
        (self.work / "examples/report.html").unlink(missing_ok=True)
        env = {k: v for k, v in os.environ.items()
               if not re.match(r"(?:COMPARA|AWS|AZURE|GOOGLE|GCS|GITHUB)_|(?:HTTPS?|NO|ALL)_PROXY$", k, re.I)}
        env.update(PATH=f"{self.tmp / 'bin'}:{env['PATH']}", HOME=str(self.tmp), PS1="", COMPARA_PROGRESS="0")
        self.servers, self.web = [], WEB
        if "s3://" in needs:
            (self.tmp / "s3").mkdir()
            (self.work / "s3").symlink_to(self.tmp / "s3")
            store = self.serve(self.tmp / "s3")
            env.update(AWS_ENDPOINT_URL=store, AWS_ACCESS_KEY_ID="key", AWS_SECRET_ACCESS_KEY="secret", AWS_REGION="us-east-1",
                       AWS_ALLOW_HTTP="true")
        if WEB in needs:
            (self.tmp / "web").mkdir()
            (self.work / "web").symlink_to(self.tmp / "web")
            self.web = self.serve(self.tmp / "web")
        self.shell = Shell(env, self.work)

    def serve(self, folder):
        self.servers.append(Server([str(ROOT / "tests/object_server.py"), "--root", str(folder), "--port", "PORT"]))
        return f"http://127.0.0.1:{self.servers[-1].port}"

    def there(self, text):
        return text.replace(WEB, self.web)

    def back(self, text):
        return text.replace(self.web, WEB).replace(str(self.work), "/home/you/project").replace(str(self.tmp), "/home/you")

    def stop(self):
        self.shell.stop()
        for server in self.servers:
            server.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)


def run_page(file, binary, write):
    text = file.read_text(encoding="utf-8")
    if "<!-- run -->" not in text:
        return None
    parsed = parse(text)
    here = Page(binary, "\n".join(x[1] for x in parsed if x[0] in ("command", "run")))
    out, problems, count = [], [], 0
    try:
        for kind, what, *rest in parsed:
            if kind == "line":
                out.append(what)
            elif kind == "file":
                (here.work / what).parent.mkdir(parents=True, exist_ok=True)
                (here.work / what).write_text(here.there(rest[0]), encoding="utf-8")
            elif kind == "run":
                printed, code = here.shell.run(here.there(what))
                if code != 0:
                    problems.append(f"{what}\n" + "\n".join("      " + x for x in here.back(printed).split("\n")))
            elif kind == "command":
                shown = rest[0]
                out += ("$ " + what).split("\n")
                printed, _ = here.shell.run(here.there(what))
                got = here.back(printed).split("\n") if printed else []
                count += 1
                ask = re.fullmatch(r"\?(?: (\d+))?", "\n".join(shown).strip())
                if ask and write:
                    keep = int(ask.group(1) or len(got))
                    out += got[:keep] + [SKIP] * (len(got) > keep)
                    continue
                out += shown
                if ask:
                    problems.append(f"$ {what}\n      has no output yet: --write puts it in")
                elif not pattern(shown).fullmatch("\n".join(got)):
                    diff = difflib.unified_diff(shown, got, "the page", "printed", lineterm="", n=1)
                    problems.append(f"$ {what}\n" + "\n".join("      " + d for d in list(diff)[:40]))
    finally:
        here.stop()
    if write and "\n".join(out) != text:
        file.write_text("\n".join(out), encoding="utf-8")
    return count, problems


def reference(binary):
    """The reference pages against the program: its help, its settings, its summary and its variables."""
    text = "\n".join(f.read_text(encoding="utf-8") for f in sorted((DOCS / "reference").glob("*.md")))
    problems = []

    def there(word, what):
        if not re.search(r"(?<![\w-])" + re.escape(word) + r"(?![\w-])", text):
            problems.append(f"{what}: `{word}` is on no page under docs/reference/")

    usage = subprocess.run([str(binary), "--help"], capture_output=True, text=True, check=True).stdout
    for name in re.findall(r"^  ([a-z]+)", usage.split("commands:")[1].split("\n\n")[0], re.M):
        there(f"compara {name}", "compara --help")
    for flag in sorted(set(re.findall(r"^ +(?:-\w, )?(--[a-z][a-z-]*)", usage, re.M))):
        there(flag, "compara --help")
    keys = re.search(r"(?s)const KEYS.*?\];", (ROOT / "src/profiles.rs").read_text(encoding="utf-8"))
    for key in re.findall(r'"(\w+)"', keys.group(0)) if keys else []:
        there(key, "compara.toml")
    if not keys:
        problems.append("compara.toml: src/profiles.rs has no list of fields where this looks for it")

    def fields(schema):
        for name, inner in (schema.get("properties") or {}).items():
            yield name
            yield from fields(inner)
            yield from fields(inner.get("items") or {})
    for name in fields(json.loads((DOCS / "contract.schema.json").read_text(encoding="utf-8"))):
        there(name, "the JSON summary")
    source = "\n".join(f.read_text(encoding="utf-8") for f in (ROOT / "src").rglob("*.rs"))
    for name in sorted(set(re.findall(r'"(COMPARA_[A-Z_]+)"', source))):
        if not INSIDE.match(name):
            there(name, "an environment variable")
    return problems


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--binary", required=True, help="the compara to run")
    ap.add_argument("--write", action="store_true", help="put what a command prints where the page has `?`")
    ap.add_argument("--reference", action="store_true", help="check the reference against the program; with no page named, only that")
    ap.add_argument("--jobs", type=int, default=4, help="pages run at once (default 4)")
    ap.add_argument("pages", nargs="*", help="pages, or folders of them (default: docs)")
    a = ap.parse_args()
    binary = pathlib.Path(a.binary).resolve()
    bad = 0
    if a.reference:
        problems = reference(binary)
        for p in problems:
            print(f"reference: {p}")
        print(f"reference: {len(problems)} missing" if problems else "reference: every command, option, setting, field and variable is there")
        bad += len(problems)
        if not a.pages:
            sys.exit(1 if bad else 0)
    named = [pathlib.Path(p).resolve() for p in a.pages] or [DOCS]
    pages = [page for p in named for page in (sorted(p.rglob("*.md")) if p.is_dir() else [p])]
    for page in pages:
        if not page.is_file():
            ap.error(f"there is no page {page}; name it from here, like docs/guides/ci.md")
    with concurrent.futures.ThreadPoolExecutor(a.jobs) as pool:
        results = list(pool.map(lambda page: run_page(page, binary, a.write), pages))
    total = 0
    for page, ran in zip(pages, results):
        if not ran:
            continue
        count, problems = ran
        bad += len(problems)
        total += count
        name = page.relative_to(ROOT) if ROOT in page.parents else page
        print(f"{name}: {count} command{'s' * (count != 1)}, " + (f"{len(problems)} not as shown" if problems else "all as shown"))
        for p in problems:
            print("  " + p)
    if not total:  # a run that found nothing has checked nothing
        ap.error("no page there has an example")
    print(f"{len(pages)} pages: {total} commands run, " + (f"{bad} not as shown" if bad else "all as shown"))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
