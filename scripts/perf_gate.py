#!/usr/bin/env python3
"""perf_gate: hold a change to the work a comparison takes, not to a timer.

    perf_gate.py --head BIN [--base BIN] --small A B --large A B
                 [--json A B [--json-spaced A B]]
                 [--parquet A B] [--parquet-plain A B]
                 [--report A B]... [--export A B]... [--export-memory SIZE]
                 [--output-args ARGS]
                 [--engines sortmerge,turbo] [--counter auto|perf|cachegrind]
                 [--max-ratio 5.5] [--max-growth 0.05] [--max-spaced 1.1]
                 [--require] -- COMPARE OPTIONS (keys, ignores)

For each engine it counts the instructions of `compara compare` (icount.py)
on two fixed pairs of files, the large one four times the rows of the small:

  scaling  large / small must stay under --max-ratio. Four times the rows is
           about 4.0-4.2 times the instructions for a linear or n log n
           engine, 16 for a quadratic one. This catches a cost that grows
           with the file whatever the machine.
  growth   with --base, the head's count at each size must stay within
           --max-growth (5%) of the base binary's on the same files, counted
           the same way. This catches a constant slowdown, such as an extra
           pass, which the ratio does not see.

With --json, an NDJSON pair is counted too, by turbo (the engine that reads
JSON), and held to the same growth bound. --json-spaced gives the same rows
as Python's json.dumps writes them by default, with `, ` and `: ` between
tokens; it is held to the growth bound and to one more:

  spaced   the spaced pair must cost under --max-spaced times the compact
           one, both counted on the head. The spaces are a few bytes a
           member, so they cost little when a spaced row is read as a
           compact one is (about 1.04x); a reader that tells members by
           their bytes only when they are written compactly costs about
           twice. The bound is that 1.04 and the growth bound's 5% on top.
           It holds whatever the base: against a base that read spaced rows
           at twice the cost, growth alone would let most of that back in.

With --parquet, a Parquet pair written with dictionary pages (compara-gen-data's
default) is counted by turbo, which decodes the pages itself, and by auto, which
takes the columnar reader for two Parquet files; --parquet-plain gives the same
rows written with plain pages (--dict-limit 1). Each is held to the growth
bound. A plain page is decoded value by value where a dictionary page is
decoded once per distinct value, so a cost a reader adds per value shows on
the plain pair at several times its share of the dictionary pair, and the
CSV and NDJSON rows, read by other code, need not show it at all.

The counts above write nothing: the report and the export are code of
their own, run after the comparison, and cost more than it does. --report
counts a pair with `-o FILE` (an HTML report at the default --max-rows) and
--export with `--export-dir DIR`, each by turbo and by auto, and each held
to the growth bound; give each once per format (a CSV pair and a Parquet
pair, say). They are compared with --output-args in place of the compare
options, so that an ignored column can be left out and every row of
compara-gen-data's pair differs (its updated_at): every row then goes into
the report, whose sections are cut at --max-rows on the large pair, and into
the export. --export-memory SIZE also counts the first --export pair by
turbo under `--memory SIZE --threads 4`: a stated budget small enough to
share one allocator arena between the threads, where the export writes in
smaller blocks. The threads are fixed so that the budget's plan is the same
on every machine. Its count varies by a few tenths of a percent, as
sortmerge's does.

turbo's counts repeat to about 0.01% between runs (threads and the
per-process hash keys included), so its bounds hold on a busy shared
runner. sortmerge's counts vary by a few tenths of a percent: its batch
spill and merge depend on the run, not only on the bytes, so its bounds
are looser than the count alone suggests. The hash keys are fixed
(COMPARA_HASH_SEED) all the same, and sortmerge's batch is made small
(COMPARA_SORTMERGE_BATCH_BYTES, 4 MiB) so that both sizes take its spill
and merge path: at its default batch the small file is sorted in memory
and the large one spilled, a step in cost per row that is not a
regression.

Prints a Markdown table (for $GITHUB_STEP_SUMMARY), headed by the rustc that
built each binary (buildinfo.py): a new compiler moves the counts with no
change to the code, so a count is compared only with one from the same
compiler, and a head and base from two compilers are named as such. Exits
1 on a bound broken; with no counter on the machine prints SKIPPED and exits
0, or 1 with --require.
"""
import argparse
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from buildinfo import rustc_of  # noqa: E402

FIXED = {"COMPARA_HASH_SEED": "1", "COMPARA_SORTMERGE_BATCH_BYTES": str(4 << 20)}


def count(counter, binary, files, args, env):
    cmd = [sys.executable, os.path.join(HERE, "icount.py"), "--json", "--counter", counter, "--"]
    cmd += [binary, "compare", *files, *args]
    p = subprocess.run(cmd, capture_output=True, text=True, env={**os.environ, **FIXED, **env})
    if p.returncode == 77:
        return None
    # compare exits 1 when the files differ, which these do.
    if p.returncode not in (0, 1):
        sys.exit(f"perf_gate: {' '.join(cmd)} exited {p.returncode}\n{p.stderr[-1000:]}")
    return json.loads(p.stdout.strip().splitlines()[-1])


def count_output(counter, binary, files, args, env, output):
    """count() of a compare that writes a report (`-o`) or an export, into a
    directory of its own that is removed after."""
    scratch = tempfile.mkdtemp(prefix="perf-gate-")
    try:
        where = ["-o", os.path.join(scratch, "report.html")] if output == "report" else \
            ["--export-dir", os.path.join(scratch, "export")]
        return count(counter, binary, files, [*args, *where], env)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--head", required=True, help="the compara binary under test")
    ap.add_argument("--base", help="the binary it is compared with")
    ap.add_argument("--small", nargs=2, required=True, metavar=("A", "B"))
    ap.add_argument("--large", nargs=2, required=True, metavar=("A", "B"))
    ap.add_argument("--json", nargs=2, metavar=("A", "B"), help="an NDJSON pair, counted by turbo")
    ap.add_argument("--json-spaced", nargs=2, metavar=("A", "B"),
                    help="the --json rows as json.dumps writes them by default")
    ap.add_argument("--parquet", nargs=2, metavar=("A", "B"),
                    help="a Parquet pair with dictionary pages, counted by turbo and by auto")
    ap.add_argument("--parquet-plain", nargs=2, metavar=("A", "B"),
                    help="the --parquet rows written with plain pages")
    ap.add_argument("--report", nargs=2, action="append", default=[], metavar=("A", "B"),
                    help="a pair counted with -o FILE by turbo and by auto; once per format")
    ap.add_argument("--export", nargs=2, action="append", default=[], metavar=("A", "B"),
                    help="a pair counted with --export-dir DIR by turbo and by auto; once per format")
    ap.add_argument("--export-memory", metavar="SIZE",
                    help="also count the first --export pair by turbo under --memory SIZE --threads 4")
    ap.add_argument("--output-args", metavar="ARGS",
                    help="the compare options of --report and --export, as one string "
                         "(default: the compare options)")
    ap.add_argument("--engines", default="sortmerge,turbo")
    ap.add_argument("--counter", default="auto", choices=["auto", "perf", "cachegrind"])
    ap.add_argument("--max-ratio", type=float, default=5.5)
    ap.add_argument("--max-growth", type=float, default=0.05)
    ap.add_argument("--max-spaced", type=float, default=1.1)
    ap.add_argument("--require", action="store_true", help="fail when there is no counter")
    ap.add_argument("--env", action="append", default=[], help="NAME=value for the head only")
    ap.add_argument("compare_args", nargs="*")
    a = ap.parse_args()
    if a.json_spaced and not a.json:
        ap.error("--json-spaced is held to the --json pair: give both")
    if a.export_memory and not a.export:
        ap.error("--export-memory counts the first --export pair: give one")
    head_env = dict(e.split("=", 1) for e in a.env)

    counter = a.counter
    rows, bad = [], []
    for eng in a.engines.split(","):
        extra = [*a.compare_args, "--engine", eng]
        small = count(counter, a.head, a.small, extra, head_env)
        if small is None:
            print(f"SKIPPED: no instruction counter on this machine ({counter})")
            return 1 if a.require else 0
        # The first count settles which counter `auto` means for the rest.
        counter = small["counter"]
        large = count(counter, a.head, a.large, extra, head_env)
        h = (small["instructions"], large["instructions"])
        ratio = h[1] / h[0]
        line = [eng, f"{h[0]:,}", f"{h[1]:,}", f"{ratio:.2f}x"]
        if ratio > a.max_ratio:
            bad.append(f"{eng}: four times the rows cost {ratio:.2f}x the instructions (bound {a.max_ratio}x)")
        if a.base:
            b = [count(counter, a.base, files, extra, {})["instructions"] for files in (a.small, a.large)]
            growth = [h[0] / b[0] - 1, h[1] / b[1] - 1]
            line += [f"{b[0]:,}", f"{b[1]:,}", f"{growth[0]:+.2%}", f"{growth[1]:+.2%}"]
            for size, g in zip(("small", "large"), growth):
                if g > a.max_growth:
                    bad.append(f"{eng}, {size}: {g:+.2%} instructions against the base (bound +{a.max_growth:.0%})")
        rows.append(line)

    json_rows = []
    if a.json:
        extra = [*a.compare_args, "--engine", "turbo"]
        pairs = [("compact", a.json)] + ([("spaced", a.json_spaced)] if a.json_spaced else [])
        hj = {p: count(counter, a.head, files, extra, head_env)["instructions"] for p, files in pairs}
        bj = {p: count(counter, a.base, files, extra, {})["instructions"] for p, files in pairs} if a.base else {}
        for p, _ in pairs:
            line = [p, f"{hj[p]:,}", f"{hj[p] / hj['compact']:.2f}x"]
            if a.base:
                g = hj[p] / bj[p] - 1
                line += [f"{bj[p]:,}", f"{bj[p] / bj['compact']:.2f}x", f"{g:+.2%}"]
                if g > a.max_growth:
                    bad.append(f"NDJSON {p}: {g:+.2%} instructions against the base (bound +{a.max_growth:.0%})")
            json_rows.append(line)
        if "spaced" in hj and hj["spaced"] / hj["compact"] > a.max_spaced:
            bad.append(f"NDJSON spaced: {hj['spaced'] / hj['compact']:.2f}x the instructions of the same rows "
                       f"written compactly (bound {a.max_spaced:.2f}x)")

    parquet_rows = []
    pages = [("dictionary", a.parquet), ("plain", a.parquet_plain)]
    for kind, files in [(k, f) for k, f in pages if f]:
        for eng in ("turbo", "auto"):
            extra = [*a.compare_args, "--engine", eng]
            h = count(counter, a.head, files, extra, head_env)["instructions"]
            line = [kind, eng, f"{h:,}"]
            if a.base:
                b = count(counter, a.base, files, extra, {})["instructions"]
                g = h / b - 1
                line += [f"{b:,}", f"{g:+.2%}"]
                if g > a.max_growth:
                    bad.append(f"Parquet {kind} pages, {eng}: {g:+.2%} instructions against the base "
                               f"(bound +{a.max_growth:.0%})")
            parquet_rows.append(line)

    output_rows = []
    out_args = shlex.split(a.output_args) if a.output_args is not None else a.compare_args
    cases = [(out, files, eng, []) for out, pairs in (("report", a.report), ("export", a.export))
             for files in pairs for eng in ("turbo", "auto")]
    if a.export_memory:
        cases.append(("export", a.export[0], "turbo", ["--memory", a.export_memory, "--threads", "4"]))
    for out, files, eng, more in cases:
        extra = [*out_args, "--engine", eng, *more]
        kind = out + (f" --memory {a.export_memory}" if more else "")
        fmt = {".csv": "CSV", ".parquet": "Parquet", ".ndjson": "NDJSON"}.get(
            os.path.splitext(files[0])[1].lower(), os.path.basename(files[0]))
        h = count_output(counter, a.head, files, extra, head_env, out)["instructions"]
        line = [kind, fmt, eng, f"{h:,}"]
        if a.base:
            b = count_output(counter, a.base, files, extra, {}, out)["instructions"]
            g = h / b - 1
            line += [f"{b:,}", f"{g:+.2%}"]
            if g > a.max_growth:
                bad.append(f"{kind}, {fmt}, {eng}: {g:+.2%} instructions against the base "
                           f"(bound +{a.max_growth:.0%})")
        output_rows.append(line)

    cols = ["engine", "small", "large", "ratio"]
    if a.base:
        cols += ["base small", "base large", "change small", "change large"]
    built = {"head": rustc_of(a.head) or "unknown"}
    if a.base:
        built["base"] = rustc_of(a.base) or "unknown"
    print("Built by: " + "; ".join(f"{k} {v}" for k, v in built.items()) + "\n")
    if a.base and built["head"] != built["base"]:
        print("NOTE: the head and the base were built by different compilers; "
              "the change columns measure the compiler as well as the code.\n")
    print(f"Instructions of `compare` ({counter}):\n")
    print("| " + " | ".join(cols) + " |")
    print("|" + "---|" * len(cols))
    for r in rows:
        print("| " + " | ".join(r) + " |")
    print()
    if json_rows:
        cols = ["NDJSON, turbo", "head", "/ compact"]
        if a.base:
            cols += ["base", "base / compact", "change"]
        print("| " + " | ".join(cols) + " |")
        print("|" + "---|" * len(cols))
        for r in json_rows:
            print("| " + " | ".join(r) + " |")
        print()
    if parquet_rows:
        cols = ["Parquet pages", "engine", "head"]
        if a.base:
            cols += ["base", "change"]
        print("| " + " | ".join(cols) + " |")
        print("|" + "---|" * len(cols))
        for r in parquet_rows:
            print("| " + " | ".join(r) + " |")
        print()
    if output_rows:
        cols = ["Writing", "pair", "engine", "head"]
        if a.base:
            cols += ["base", "change"]
        print("| " + " | ".join(cols) + " |")
        print("|" + "---|" * len(cols))
        for r in output_rows:
            print("| " + " | ".join(r) + " |")
        print()
    for b in bad:
        print(f"FAIL: {b}")
    print("perf gate: " + ("FAILED" if bad else "ok"))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
