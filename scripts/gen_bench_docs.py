#!/usr/bin/env python3
"""Write compara's benchmark docs from one bench-contenders run.

    gen_bench_docs.py RUN_ID | results.json [--readme README.md]
                      [--page docs/benchmarks.md] [--losses docs/losses.md]
                      [--runs docs/benchmark-runs.csv]

RUN_ID: the run's `bench json i/N` notices are joined back into its
results through the checks API (no token, no artifact download). A path
reads a file scripts/bench_contenders.py --json wrote instead.

Writes README.md's `## Benchmarks` (one table), the page of results (a table
for each measure, how it was measured, the versions), the table of the losses
page (what others did better) and every single run as a CSV file. No number in
them is typed by hand: rerun this on a newer run to update them all.
"""
import csv
import json
import os
import re
import sys
import urllib.request

REPO = "andrey-usa/compara"
SITE = "https://andrey-usa.github.io/compara/"
NAMES = {"compara": "compara", "duckdb": "DuckDB", "polars": "Polars", "qsv": "qsv", "clickhouse": "ClickHouse"}
WRITERS = {"compara-gen-data": "compara-gen-data", "polars": "Polars", "duckdb": "DuckDB"}
FORMATS = {"csv": "CSV", "parquet": "Parquet", "ndjson": "NDJSON"}
TIE = 0.02  # closer than 2% is a tie, not a loss: about what one run varies by


def fetch(run):
    api = f"https://api.github.com/repos/{REPO}"

    def get(url):
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "gen_bench_docs"})) as r:
            return json.load(r)

    parts, total = {}, 0
    for job in get(f"{api}/actions/runs/{run}/jobs?per_page=100")["jobs"]:
        for n in get(f"{api}/check-runs/{job['id']}/annotations?per_page=100"):
            m = re.fullmatch(r"bench json (\d+)/(\d+)", n.get("title") or "")
            if m:
                parts[int(m.group(1))] = n["message"].strip()
                total = int(m.group(2))
    if not total or sorted(parts) != list(range(1, total + 1)):
        sys.exit(f"run {run}: no complete `bench json` notices ({sorted(parts)} of {total})")
    doc = json.loads("".join(parts[i] for i in range(1, total + 1)))
    doc["run_id"] = doc.get("run_id") or str(run)
    return doc


def median_run(runs):
    """The median run (the lower middle one when their number is even), so every
    figure beside the median wall is from one real run."""
    walls = sorted(r["wall_s"] for r in runs)
    mid = walls[(len(walls) - 1) // 2]
    run = next(r for r in runs if r["wall_s"] == mid)
    return {**run, "wall_s": mid, "wall_min_s": walls[0], "wall_max_s": walls[-1], "n": len(runs)}


def summary(runs):
    """bench_contenders.py's summary of a tool's runs in one cache state: the median
    run's figures (the lower middle one when their number is even), with the
    fastest and slowest wall and how many runs."""
    walls = sorted(r["wall_s"] for r in runs)
    mid = walls[(len(walls) - 1) // 2]
    run = next(r for r in runs if r["wall_s"] == mid)
    return {"wall_s": mid, "wall_min_s": walls[0], "wall_max_s": walls[-1], "n": len(runs),
            **{k: run.get(k) for k in ("cpu_s", "peak_rss_mb", "peak_private_mb", "major_faults", "resident")}}


def expand(doc):
    """Notices carry each run as a row of `run_fields` and no summaries (to fit
    GitHub's notices): the runs are read back into records and each state's
    summary worked out again, as bench_contenders.py wrote it."""
    fields = doc.pop("run_fields", None)
    if not fields:
        return doc
    for inp in doc["inputs"]:
        for n, r in inp["tools"].items():
            if r.get("failed"):
                continue
            runs = [dict(zip(fields, x)) for x in r["runs"]]
            by = {st: summary([x for x in runs if x["cache"] == st]) for st in doc["cache"]}
            inp["tools"][n] = {**by[doc["cache"][0]], "cache": by, **r, "runs": runs}
    return doc


def normalise(doc):
    """Results from before the runs had a stated cache state (and before the
    harness reported medians) are read the same way: each tool's median of its
    runs, under the state "unstated", which the docs then say."""
    if doc.get("cache"):
        return doc
    doc["cache"] = ["unstated"]
    for inp in doc["inputs"]:
        for n, r in inp["tools"].items():
            if not r.get("failed"):
                m = median_run(r["runs"])
                r.update({k: m[k] for k in ("wall_s", "cpu_s", "peak_rss_mb", "wall_min_s", "wall_max_s", "n")})
                r["peak_private_mb"] = m.get("peak_private_mb")
                r["cache"] = {"unstated": dict(r)}
    return doc


def size(rows):
    """"10m", or 10000000, as words."""
    n = rows if not isinstance(rows, str) else (
        float(rows.lower().rstrip("km")) * (1e6 if rows.lower().endswith("m") else 1e3 if rows.lower().endswith("k") else 1))
    words = {1: "One", 2: "Two", 5: "Five", 10: "Ten", 20: "Twenty", 50: "Fifty", 100: "A hundred"}
    million = n / 1e6
    return f"{words[int(million)]} million rows" if million in words else f"{int(n):,} rows"


def gb(n):
    return f"{n / 1e9:.1f} GB" if n >= 1e8 else f"{n / 1e6:.0f} MB"


def memory(mb):
    return f"{mb / 1000:.1f} GB" if mb >= 950 else f"{mb / 1000:.2f} GB"


def pair(inp):
    """An input as a column's head: its format, who wrote it, its bytes on both sides."""
    fmt = FORMATS.get(inp["format"], inp["format"])
    if inp["format"] == "parquet" and inp.get("writer"):
        fmt += f" by {WRITERS.get(inp['writer'], inp['writer'])}"
    return f"{fmt}, " + gb(inp["bytes"]).replace(" ", "\u00a0")  # the number stays with its unit


def layout(inp):
    """What a Parquet file of the pair holds, as the run read it from file A."""
    f = inp["file"]
    typed = sorted({t.lower().replace("(18,2)", "") for t in f["types"].values() if t != "VARCHAR"})
    groups = f"{f['row_groups']} row group{'s' if f['row_groups'] != 1 else ''}"
    return (f"| {WRITERS.get(inp['writer'], inp['writer'])} | {gb(inp['bytes'])} | "
            f"{', '.join(c.lower() for c in f['compression'])} | {groups} | "
            + (f"{', '.join(typed)} and text" if typed else "text only") + " |")


def table(inputs, names, titles, get, show):
    """One measure: a row for each tool, a column for each pair of files."""
    here = [n for n in names if any(n in inp["tools"] for inp in inputs)]
    rows = ["<!-- bars -->", "| Tool | " + " | ".join(map(pair, inputs)) + " |", "|---|" + "---:|" * len(inputs)]
    for n in here:
        cells = []
        for inp in inputs:
            r = inp["tools"].get(n)
            value = None if r is None or r.get("failed") else get(r)
            cells.append("–" if r is None else r["failed"] if r.get("failed") else "–" if value is None else show(value))
        rows.append(f"| {titles[n]} | " + " | ".join(cells) + " |")
    return rows


def best_other(inp, get):
    """The best of the other tools on a pair: (figure, tool)."""
    found = [(get(r), n) for n, r in inp["tools"].items() if n != "compara" and not r.get("failed") and get(r) is not None]
    return min(found) if found else None


MEASURES = (  # what is compared, how it reads, and how a figure is shown
    ("wall_s", "Time", lambda x: f"{x:.2f} s"),
    ("cpu_s", "Processor time", lambda x: f"{x:.1f} s"),
    ("peak_rss_mb", "Peak memory", memory),
    ("peak_private_mb", "Peak memory of its own", memory),
)


def lost(inputs, states):
    """Each measure on which another tool beat compara by more than a tie: (measure, pair, tool, theirs, ours)."""
    out = []
    for inp in inputs:
        where = f"{size(inp['rows'])}, {pair(inp)}" + (", repeated keys" if inp.get("keys") == "repeated" else "")
        looks = [(name, lambda r, k=key: r.get(k), show) for key, name, show in MEASURES]
        looks += [(f"Time, {st}", lambda r, s=st: r.get("cache", {}).get(s, {}).get("wall_s"), MEASURES[0][2])
                  for st in states[1:]]
        for name, get, show in looks:
            ours = get(inp["tools"]["compara"])
            for n, r in inp["tools"].items():
                if n == "compara" or r.get("failed") or ours is None or get(r) is None:
                    continue
                if get(r) < ours * (1 - TIE):
                    out.append((name, where, NAMES[n], show(get(r)), show(ours)))
    return out


def write_runs(path, inputs):
    """Every single run, one a line: what the tables' medians are taken from."""
    with open(path, "w", newline="", encoding="utf-8") as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(["rows", "format", "writer", "keys", "bytes", "tool", "cache", "wall_s", "cpu_s", "peak_rss_mb",
                      "peak_private_mb", "major_faults", "stopped_by"])
        for inp in inputs:
            about = [inp["rows"], inp["format"], inp.get("writer", ""), inp.get("keys", ""), inp["bytes"]]
            for n, r in inp["tools"].items():
                for x in [r] if r.get("failed") else r["runs"]:
                    out.writerow(about + [n, "" if r.get("failed") else x.get("cache", "")]
                                 + [x.get(k, "") for k in ("wall_s", "cpu_s", "peak_rss_mb", "peak_private_mb", "major_faults")]
                                 + [r.get("failed") or ""])


def replace_between(path, first, last, text):
    """Puts `text` between two lines of a file, which stay."""
    was = open(path, encoding="utf-8").read()
    i = was.index(first) + len(first)
    open(path, "w", encoding="utf-8").write(was[:i] + text + was[was.index(last, i):])


def main():
    args = sys.argv[1:]
    opts = {}
    for flag in ("--readme", "--page", "--losses", "--runs"):
        if flag in args:
            i = args.index(flag)
            opts[flag] = args[i + 1]
            del args[i:i + 2]
    if not args:
        sys.exit(__doc__)
    src = args[0]
    doc = normalise(expand(json.load(open(src)) if os.path.exists(src) else fetch(src)))
    states, run = doc["cache"], doc.get("run_id")
    if not run:
        sys.exit("these results name no run: the docs cite one for every number")
    url = f"https://github.com/{REPO}/actions/runs/{run}"
    v, env, inputs, date = doc["versions"], doc["env"], doc["inputs"], doc["generated_utc"][:10]
    names = [n for n in NAMES if any(n in inp["tools"] for inp in inputs)]

    def title(n):  # a tool and its version: 26.3.82.2 is 26.3.82 to a reader
        m = re.search(r"\d+(?:\.\d+){1,2}", v.get(n) or "")
        return f"{NAMES[n]} {m.group(0)}" if m else NAMES[n]

    titles = {n: title(n) for n in names}
    seconds = MEASURES[0][2]
    by_rows = doc.get("repeated_by") == "rows"
    once = [inp for inp in inputs if inp.get("keys") != "repeated"]
    repeated = [inp for inp in inputs if inp.get("keys") == "repeated"]
    sizes = sorted({size(i["rows"]): i["bytes"] for i in once}.items(), key=lambda x: -x[1])
    most = max(once, key=lambda i: i["bytes"])
    big = [i for i in once if i["rows"] == most["rows"]]
    small = [i for i in once if i["rows"] != most["rows"]]
    counts = most["tools"]["compara"]["counts"]

    def wall(r):
        return r.get("wall_s")

    def cold(r):
        return r.get("cache", {}).get("cold", {}).get("wall_s")

    ours, (theirs, who) = wall(most["tools"]["compara"]), best_other(most, wall)
    rows = size(most["rows"]).lower()
    if ours < theirs * (1 - TIE):
        lead = f"{size(most['rows'])} of CSV on each side, compared in {seconds(ours)}. The next tool takes {seconds(theirs)}."
    else:
        lead = f"{size(most['rows'])} of CSV on each side take compara {seconds(ours)}, and {NAMES[who]} {seconds(theirs)}."
    cores = f"{env['cores']} processor cores and {env['memory_gb']} GB of memory"
    page = ["# Results", "", lead, "",
            f"Every tool got the same files and the same key, and had to find the same differences. A machine with {cores} "
            f"ran them all, in [one benchmark run]({url}) on {date}.", "",
            f"## {size(most['rows'])}", ""]
    page += table(big, names, titles, wall, seconds)
    page += ["", "Programs lay out a Parquet file in different ways, so there are files of three: "
             "`compara-gen-data`, Polars and DuckDB. The sizes are of both files together. qsv reads CSV only.", ""]
    if "cold" in states:
        least = next((i.get("disk_read_s") for i in big if i is most), None)
        page += ["## From the disk", "",
                 "In the table above the files were in memory already, as after a first read. Here they come from the disk"
                 + (f", and reading the two CSV files takes {seconds(least)} by itself" if least else "") + ":", ""]
        page += table(big, names, titles, cold, seconds) + [""]
    if small:
        page += [f"## {size(small[0]['rows'])}", ""] + table(small, names, titles, wall, seconds) + [""]
    if repeated:
        most_repeated = max(repeated, key=lambda i: i["bytes"])["rows"]
        shown = [i for i in repeated if i["rows"] == most_repeated]
        where = "(guides/choose-the-key.md#what-a-repeated-key-does):"
        page += ["## When keys repeat", "",
                 "In real exports a key can appear twice. Here 1 key in 10,000 repeats, in " + size(most_repeated).lower()
                 + (f", and each tool has to compare [all rows of such a key]{where}" if by_rows else
                    ", and each tool compares the first row of each key. The other tools have to be told so, which costs "
                    f"them time. compara did so up to 0.12.0, and now [compares all rows of such a key]{where}"), ""]
        page += table(shown, names, titles, wall, seconds) + [""]
        if any(r.get("failed") for i in shown for r in i["tools"].values()):
            page += [f"Out of memory: the tool needed more than the machine's {env['memory_gb']} GB, and was stopped.", ""]
    page += ["## Processor time", "", f"The work of all cores together, for {rows}:", ""]
    page += table(big, names, titles, lambda r: r.get("cpu_s"), MEASURES[1][2])
    page += ["", "## Memory", "", f"The most memory a tool held at any moment, for {rows}:", ""]
    page += table(big, names, titles, lambda r: r.get("peak_rss_mb"), memory)
    page += ["", "compara doesn't copy the files. It maps them, so their pages count here, and the system can take them back "
             "when memory gets short. What each tool held for itself:", ""]
    page += table(big, names, titles, lambda r: r.get("peak_private_mb"), memory)
    page += ["", "[Where others do better](losses.md) lists each figure on which another tool was ahead.", "",
             "## How it was measured", "",
             f"- Each figure is the middle one of {doc['runs']} runs. [Every single run](https://github.com/{REPO}/blob/main/"
             "docs/benchmark-runs.csv) is in a file you can open.",
             "- The tools take turns, in a different order each round, so a slow minute on the machine falls on all of them.",
             "- Before each run the files are read into memory, or dropped from it for the runs from the disk.",
             "- compara, qsv and ClickHouse are timed as whole programs. DuckDB and Polars run in Python, and their time "
             "starts when Python is ready.",
             "- The run fails if two tools count differently. For the largest pair all found "
             + ", ".join(f"{n:,} {k}" for k, n in counts.items()) + " rows.",
             f"- The tables have {doc['columns']} columns, the key is {' and '.join(f'`{k}`' for k in doc['key'])}, and "
             f"`{doc['ignore']}` is left out.", "",
             "## What each tool ran", "",
             "Values count as text in CSV, and by value in Parquet. Each tool ran its plainest query that gives the right "
             "answer:", "",
             "- DuckDB: a full outer join over `read_csv` with `all_varchar`, or over `read_parquet`.",
             "- Polars: a full join over `scan_csv` without type inference, or over `scan_parquet`. Its streaming engine was "
             "not faster."]
    if "qsv" in names:
        page += [f"- qsv: `qsv diff -k {','.join(doc['key'])}`. It can't leave a column out, so that column was cut from "
                 "its files before, and the cutting isn't counted."]
    if "clickhouse" in names:
        page += ["- ClickHouse: `clickhouse local` with a full outer join over `file`"
                 + (", and `max_bytes_ratio_before_external_join = 0`. Without that it moves the join to the disk at half "
                    "the memory, which is slower." if doc.get("clickhouse_spill") == "off" else ".")]
    if repeated:
        page += ["- Where keys repeat, DuckDB and Polars counted the rows of the repeated keys and joined the rest. qsv got "
                 "files with the rows of each key numbered, which isn't counted. ClickHouse didn't run there."
                 if by_rows else
                 "- Where keys repeat, DuckDB used `row_number()`, Polars `unique(keep=\"first\")`, and qsv got files that "
                 "`qsv extdedup` had cleaned before. ClickHouse didn't run there."]
    wrote = [i for i in big if i.get("file")]
    if wrote:
        page += ["", "## The files", "",
                 "`compara-gen-data` made the rows, and Polars and DuckDB wrote them as Parquet with their own defaults:", "",
                 "| Written by | Both files | Compression | Parts | Columns |", "|---|---|---|---|---|"]
        page += [layout(i) for i in wrote]
    page += ["", "## Versions and machine", "",
             f"- {v['compara']}, built from the run's commit" + (f" with {v['compara rustc'].split(' (')[0]}" if v.get("compara rustc") else ""),
             f"- DuckDB {v.get('duckdb')} and Polars {v.get('polars')}, on Python {v.get('python')}"]
    if "qsv" in names or "clickhouse" in names:
        page += ["- " + " and ".join(titles[n] for n in ("qsv", "clickhouse") if n in names) + ", as their projects release them"]
    page += [f"- {env['cpu']}, {env.get('runner') or 'ubuntu-latest'} on GitHub", "",
             "## Run it yourself", "",
             "From a checkout of the repository, on Linux:", "",
             "```sh", "cargo build --release", "pip install duckdb polars",
             "python3 scripts/bench_contenders.py --compara target/release/compara \\",
             "  --gen target/release/compara-gen-data --rows 1m,10m --json results.json",
             "python3 scripts/gen_bench_docs.py results.json --page results.md", "```", ""]
    if "--page" in opts:
        open(opts["--page"], "w", encoding="utf-8").write("\n".join(page))
    if "--runs" in opts:
        write_runs(opts["--runs"], inputs)
    losses = lost(inputs, states)
    if "--losses" in opts:
        found = [f"From [one run]({url}) on {date}. Less than 2% apart is a tie, and isn't listed.", ""]
        found += (["| What | On | Other tool | compara |", "|---|---|---|---|"]
                  + [f"| {name} | {where} | {n} {a} | {b} |" for name, where, n, a, b in losses]
                  if losses else ["In that run no other tool was ahead on any measure."])
        replace_between(opts["--losses"], "<!-- written by scripts/gen_bench_docs.py -->\n\n", "\n<!-- end -->",
                        "\n".join(found) + "\n")
    if "--readme" in opts:
        part = ["", f"{size(most['rows'])} on each side, on a machine with {env['cores']} processor cores. Every tool found the "
                f"same differences ([the run]({url}), {date}):", ""]
        part += table(big, names, titles, wall, seconds)[1:]
        part += ["", f"The files were in memory already. From the disk, compara takes {seconds(cold(most['tools']['compara']))} for "
                 f"the CSV pair, and {NAMES[best_other(most, cold)[1]]} {seconds(best_other(most, cold)[0])}." if "cold" in states else "",
                 f"[All results]({SITE}benchmarks/results.html) have the memory, the processor time and the method, and "
                 f"[this page]({SITE}benchmarks/losses.html) says where others do better.", ""]
        replace_between(opts["--readme"], "## Benchmarks\n", "\n## ", "\n".join(part))
    print(f"benchmark docs from run {run}: {len(inputs)} inputs, {len(names)} tools, {len(losses)} losses")


if __name__ == "__main__":
    main()
