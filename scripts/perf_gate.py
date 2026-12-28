#!/usr/bin/env python3
"""perf_gate: hold a change to the work a comparison takes, not to a timer.

    perf_gate.py --head BIN [--base BIN] --small A B --large A B
                 [--json A B [--json-spaced A B]]
                 [--parquet A B] [--parquet-plain A B]
                 [--repeated A B]... [--normalised-args ARGS]
                 [--wide FEW_A FEW_B MANY_A MANY_B]...
                 [--report A B]... [--export A B]... [--export-memory SIZE]
                 [--output-args ARGS]
                 [--parts DIR_A DIR_B]... [--parts-args ARGS]
                 [--engines sortmerge,turbo] [--counter auto|perf|cachegrind]
                 [--max-ratio 5.5] [--max-growth 0.05] [--max-spaced 1.1]
                 [--costs FILE --base-costs FILE]
                 [--jobs N] [--require] -- COMPARE OPTIONS (keys, ignores)

For each engine it counts the instructions of `compara compare` (icount.py)
on two fixed pairs of files, the large one four times the rows of the small:

  scaling  large / small must stay under --max-ratio. Four times the rows is
           about 4.0-4.2 times the instructions for a linear or n log n
           engine, 16 for a quadratic one. This catches a cost that grows
           with the file whatever the machine.
  growth   with --base, the head's count at each size must stay within the
           row's bound (2 to 2.5%, see SPREAD) of the base binary's on the same files,
           counted the same way. This catches a constant slowdown, such as an
           extra pass, which the ratio does not see.
  arena    with --base, the instructions the C library runs in its arenas may
           grow by 0.1% of the row's count (ARENA_BOUND), on every row here.
           Under a heap limit near what a run needs, a container's say, the
           threads share one arena and wait for each other at its lock. A
           block taken there by one row in 64 is 0.2% more instructions and
           4% more time on a 10M-row CSV pair, by one row in 16 is 2.2% and
           52%: the growth bound alone would let most of that through. Only
           cachegrind tells these instructions apart.

With --json, an NDJSON pair is counted too, by turbo (the engine that reads
JSON), and held to its growth bound. --json-spaced gives the same rows
as Python's json.dumps writes them by default, with `, ` and `: ` between
tokens; it is held to the growth bound and to one more:

  spaced   the spaced pair must cost under --max-spaced times the compact
           one, both counted on the head. The spaces are a few bytes a
           member, so they cost little when a spaced row is read as a
           compact one is (about 1.04x); a reader that tells members by
           their bytes only when they are written compactly costs about
           twice. The bound is that 1.04 and about 5% on top.
           It holds whatever the base: against a base that read spaced rows
           at twice the cost, growth alone would let most of that back in.

With --parquet, a Parquet pair written with dictionary pages (compara-gen-data's
default) is counted by turbo, which decodes the pages itself, and by auto, which
takes the columnar reader for two Parquet files; --parquet-plain gives the same
rows written with plain pages (--dict-limit 1). Each is held to its growth
bound. A plain page is decoded value by value where a dictionary page is
decoded once per distinct value, so a cost a reader adds per value shows on
the plain pair at several times its share of the dictionary pair, and the
CSV and NDJSON rows, read by other code, need not show it at all.

--repeated gives a pair in which many keys have more than one row (one in ten,
from compara-gen-data's --repeat-keys), counted by auto; give it once per
format. The rows of such a key are compared as a group, in code that the few
repeated keys of the other pairs hardly reach.

--wide gives two pairs of few rows, the second with four times the columns of
the first (compara-gen-data's --columns); give it once per format. A Parquet
one is counted by turbo and by auto, an NDJSON one by turbo, all at one
thread, as the rows are for what a column costs. Each is held to its growth
bound, and large / small to --max-ratio as above. The other pairs have 20
columns, in which a search through every name for each name is lost: 0.10.0
made one, and takes 8 to 14 times the instructions for four times the columns.
Write the pairs with --unique-keys: a repeated key has every column read once
more, which in few rows is most of the count, and --repeated is there for it.

With --normalised-args, the --large pair is counted by sortmerge and by turbo,
the --json pair by turbo and the --parquet pair by auto, each with these
options after the compare options: `--trim --ignore-case --tolerance 0.001`,
say. A value is then compared by what the options leave of it, in code the
other rows never run: up to 0.11.1 each value was made a string for it, and
such a compare cost 2 to 42 times the plain one with every other row in bounds.

The counts above write nothing: the report and the export are code of
their own, run after the comparison, and cost more than it does. --report
counts a pair with `-o FILE` (an HTML report at the default --max-rows) and
--export with `--export-dir DIR`, each by turbo and by auto, and each held
to its growth bound; give each once per format (a CSV pair and a Parquet
pair, say). They are compared with --output-args in place of the compare
options, so that an ignored column can be left out and every row of
compara-gen-data's pair differs (its updated_at): every row then goes into
the report, whose sections are cut at --max-rows on the large pair, and into
the export. --export-memory SIZE also counts the first --export pair by
turbo under `--memory SIZE --threads 4`: a stated budget small enough to
share one allocator arena between the threads, where the export writes in
smaller blocks. The threads are fixed so that the budget's plan is the same
on every machine. --export-apart counts a pair with few keys in both files by
turbo: its export is the added and removed rows, held in lists and put in key
order, where the pair's above are nearly all changed rows, which are not.

--parts gives two directories of many small files, each read as one table,
counted by auto; give it once per format. What a file costs whatever its
size -- a buffer cleared for it, a decoder made for it, a look through the
environment -- is lost in the rows of the files above, and is most of the
run on these. They are compared with --parts-args in place of the compare
options, so that the key can take in the directories' partition column. The
calls a file costs the kernel are not counted.

A count repeats to 0.5% or better, on a busy machine too, that of the small
Parquet files to 0.7% and that of the budgeted export to 0.8% (SPREAD below,
row by row). Each row's bound is its own spread and 1.5% of room.
The spreads are cachegrind's: under --counter perf, whose spread is not
measured, and for a row not listed, --max-growth holds. What would move a
count from run to run is fixed for the run (FIXED): the hash keys, and the
size from which the C library maps a buffer. The caller's environment is
left out but for what a run needs (KEPT). So a count is the same beside
others as alone, and they run side by side, one a CPU (--jobs). sortmerge's
batch is made small (COMPARA_SORTMERGE_BATCH_BYTES, 4 MiB) so that both sizes
take its spill and merge path: at its default batch the small file is sorted
in memory and the large one spilled, a step in cost per row that is not a
regression.

Reading a failure: `FAIL: report CSV turbo: +4.26% instructions against the
base (bound +2.0%)` names the row and what the head's count grew by, which a
second run repeats to the row's spread. Run the row's compare on both
binaries under `valgrind --tool=cachegrind --cachegrind-out-file=FILE`, then
cg_diff the two files and cg_annotate the result: a release build names its
functions. The
base of a push to next is the latest release, so the growth is every change's
since then, not the last commit's alone; --base takes any other build.
`FAIL: turbo large arena: +0.22%` is a block taken for each row or every few:
one over 1 KB, one of a list that grows, a zeroed one, or one freed on another
thread. Use one again, or size the list first; callgrind names the callers of
_int_malloc and _int_realloc.

A cost taken on purpose is let through by a line in scripts/perf_costs.txt,
added by the change that brings it: the row, as the FAIL line names it, the
growth and the reason. The bound stays as it is, on top of that growth. --costs reads the head's copy of
the file and --base-costs the base's: only the lines the base does not have
count, since a base that has the line has paid the cost already. So a line
counts until the release that ships it is the base, and then no more.

Prints a Markdown table (for $GITHUB_STEP_SUMMARY), headed by the rustc that
built each binary (buildinfo.py): a new compiler moves the counts with no
change to the code, so a count is compared only with one from the same
compiler, and a head and base from two compilers are named as such. Exits
1 on a bound broken; with no counter on the machine prints SKIPPED and exits
0, or 1 with --require.
"""
import argparse
import collections
import json
import math
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from buildinfo import rustc_of  # noqa: E402
from icount import choose  # noqa: E402

# Each row's spread: the widest range, (max - min) / min, of one binary's
# counts under cachegrind on ci.yml's files (2026-12-23, compara 0.10.0 and
# four trees after it, 10 to 24 counts each on 4 cores, idle and at a load of
# up to 22; then 40 more of each, side by side at a load of 8 to 19, where they
# ranged wider). A row's bound is its spread and ROOM, rounded up to half a
# percent. Measure a row again when what it runs changes, and a new row before
# it is listed here.
SPREAD = {
    "sortmerge small": 0.0046,
    "sortmerge large": 0.0040,
    "turbo small": 0.0001,
    "turbo large": 0.0001,
    "NDJSON compact": 0.0008,
    "NDJSON spaced": 0.0008,
    "Parquet dictionary pages turbo": 0.0002,
    "Parquet dictionary pages auto": 0.0001,
    "Parquet plain pages turbo": 0.0006,
    "Parquet plain pages auto": 0.0001,
    # 15 counts of one tree (2026-12-26), 8 of them at a load of 12.
    "normalised CSV sortmerge": 0.0001,
    "normalised CSV turbo": 0.0001,
    "normalised NDJSON turbo": 0.0005,
    "normalised Parquet auto": 0.0001,
    "report CSV turbo": 0.0016,
    "report CSV auto": 0.0016,
    "report Parquet turbo": 0.0016,
    "report Parquet auto": 0.0024,
    "export CSV turbo": 0.0024,
    "export CSV auto": 0.0026,
    "export Parquet turbo": 0.0025,
    "export Parquet auto": 0.0004,
    # One heap for every thread, by the budget: a buffer that grows below the
    # mapped size is copied or not as the threads' order leaves it.
    "export --memory CSV turbo": 0.0079,
    # 40 counts of each of two trees (2026-12-24), at a load of 9 to 24.
    "export apart CSV turbo": 0.0006,
    "parts gzip CSV": 0.0015,
    "parts Parquet": 0.0067,
    # 22 counts of one tree (2026-12-27), 10 of them ten at once on 4 cores.
    "repeated CSV": 0.0004,
    "repeated Parquet": 0.0004,
    # 72 counts of two trees (2026-12-28), 48 of them ten at once on 4 cores.
    # turbo reads the two files side by side, at one thread too, and which of
    # their lists grow where they lie turns on the order.
    "wide Parquet turbo small": 0.0013,
    "wide Parquet turbo large": 0.0001,
    "wide Parquet auto small": 0.0001,
    "wide Parquet auto large": 0.0001,
    "wide NDJSON turbo small": 0.0050,
    "wide NDJSON turbo large": 0.0057,
}
# A release's worth of small costs, as the base of a push to next is the
# latest release: at 0.10.0 the report rows stood 0.95% over 0.9.1, while a
# change that made a cut section 3.8% dearer has to fail.
ROOM = 0.015

# What a row may take more from the C library's arenas, as a share of its whole
# count. The counts of one binary range over 0.007% of it at most (6 of each,
# 2026-12-26, compara 0.11.1 on 4 cores); those of the tables of small files,
# most of whose work is done once a file, over 0.12% and 0.29% (30 of each, 12
# of them at a load of 12), and those of NDJSON of many columns, whose lists
# are made once a column, over 0.26%.
ARENA_BOUND = 0.001
ARENA_BOUNDS = {"parts gzip CSV": 0.003, "parts Parquet": 0.005,
                "wide NDJSON turbo small": 0.004, "wide NDJSON turbo large": 0.004}


def arena(row):
    """The name of a row's arena count, in a FAIL line and in perf_costs.txt."""
    return f"{row} arena"


def arena_bound(row):
    return ARENA_BOUNDS.get(row, ARENA_BOUND)


FIXED = {"COMPARA_HASH_SEED": "1", "COMPARA_SORTMERGE_BATCH_BYTES": str(4 << 20),
         "GLIBC_TUNABLES": "glibc.malloc.mmap_threshold=131072"}
# The last: the C library extends a growing buffer in place or copies it, as
# the order the threads ran in left its arenas, and copies more the busier the
# machine: 1.2% more instructions on turbo's plain Parquet pages, every one of
# them memcpy. By default the size from which a buffer is a mapping of its own
# rises with use; held at its first value, the kernel moves such a buffer's
# pages instead. The counts leave out those copies, then: a list no longer
# sized before it is filled shows in time and memory, and little here.


# A look for a variable walks the whole environment, and a build that looks
# once a page counts the machine's own variables: v0.10.0 on `parts Parquet`
# is 399 million instructions in an empty environment, 431 million on a CI
# runner and 694 million under a shell of 12 KB of variables, which hides a
# cost of the head's or makes up a gain.
KEPT = ("PATH", "HOME", "TMPDIR", "LD_LIBRARY_PATH")


def environment(env):
    return {**{k: os.environ[k] for k in KEPT if k in os.environ}, **FIXED, **env}


def count(counter, binary, files, args, env):
    """The instructions of a compare, and those of them run in the C library's
    arenas (None where the counter does not tell)."""
    cmd = [sys.executable, os.path.join(HERE, "icount.py"), "--json", "--counter", counter, "--"]
    cmd += [binary, "compare", *files, *args]
    p = subprocess.run(cmd, capture_output=True, text=True, env=environment(env))
    # compare exits 1 when the files differ, which these do.
    if p.returncode not in (0, 1):
        sys.exit(f"perf_gate: {' '.join(cmd)} exited {p.returncode}\n{p.stderr[-1000:]}")
    counted = json.loads(p.stdout.strip().splitlines()[-1])
    if counter == "cachegrind" and not counted["arena"]:
        sys.exit("perf_gate: cachegrind shows no instruction in _int_malloc: install the C library's symbols (libc6-dbg)")
    return counted["instructions"], counted["arena"]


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


def count_all(counter, builds, asked, jobs):
    """Each row's counts, one for each of the builds, `jobs` of them at once."""
    pool = ThreadPoolExecutor(jobs)

    def begin(files, args, output, binary, env):
        if output:
            return pool.submit(count_output, counter, binary, files, args, env, output)
        return pool.submit(count, counter, binary, files, args, env)
    try:
        running = {row: [begin(*what, *build) for build in builds] for row, what in asked.items()}
        return {row: [n.result() for n in both] for row, both in running.items()}
    finally:
        # A count that failed ends the gate, and with it those not begun.
        pool.shutdown(cancel_futures=True)


def parts_format(directory):
    """What a directory of --parts holds, by the ending of its first file."""
    names = {".csv": "CSV", ".csv.gz": "gzip CSV", ".parquet": "Parquet"}
    for _, dirs, files in os.walk(directory):
        dirs.sort()
        for f in sorted(files):
            return names.get(f[f.index("."):] if "." in f else "", f)
    sys.exit(f"perf_gate: --parts {directory}: no file in it")


def read_costs(path, rows=None):
    """The costs listed in a perf_costs.txt, as {(row, growth): how many}; with
    `rows`, a line of any other row is refused."""
    costs = collections.Counter()
    with open(path, encoding="utf-8") as f:
        for n, line in enumerate(f, 1):
            if not line.strip() or line.startswith("#"):
                continue
            row, _, rest = (part.strip() for part in line.partition("|"))
            growth, _, reason = (part.strip() for part in rest.partition("|"))
            if rows is not None and row not in rows and row not in map(arena, rows):
                sys.exit(f"perf_gate: {path}, line {n}: no row {row!r}; the rows are: {', '.join(rows)}, "
                         "and each of them with ` arena` after it")
            if not re.fullmatch(r"\d{1,3}(\.\d+)?%", growth) or float(growth[:-1]) == 0:
                sys.exit(f"perf_gate: {path}, line {n}: the growth is {growth!r}; write it as 1.5%")
            if not reason:
                sys.exit(f"perf_gate: {path}, line {n}: no reason; write the line as ROW | 1.5% | why it is worth it")
            costs[row, float(growth[:-1]) / 100] += 1
    return costs


def costs_taken(head, base):
    """What each row may grow by beside its bound: the costs the head's list
    has and the base's does not. A line is matched by its row and growth, so
    a reason reworded later is not a new cost."""
    costs, paid = read_costs(head, SPREAD), collections.Counter()
    if os.path.exists(base):
        # Its rows are the ones its own gate had: a name since changed is no error.
        paid = read_costs(base)
    elif costs:
        print(f"NOTE: no {base}: the base lists no costs, so every one in {head} counts.\n")
    taken = collections.Counter()
    for (row, growth), times in (costs - paid).items():
        taken[row] += growth * times
    return taken


class Growth:
    """Each row's count held to the base's, and the rows that broke their bound."""

    def __init__(self, default, taken):
        self.default, self.taken = default, taken
        self.bad = []

    def bound(self, row, counter):
        # The spreads are cachegrind's: another counter's are not measured.
        if counter != "cachegrind" or row not in SPREAD:
            return self.default
        return math.ceil((SPREAD[row] + ROOM) * 200) / 200

    def cells(self, row, head, base, counter):
        """The row's change and bound, for the table."""
        bound, taken, grew = self.bound(row, counter), self.taken[row], head / base - 1
        allowed = f"+{bound:.1%}" + (f" and +{taken:.1%} taken" if taken else "")
        if grew > bound + taken:
            self.bad.append(f"{row}: {grew:+.2%} instructions against the base (bound {allowed})")
        return f"{grew:+.2%}", allowed

    def arena(self, row, head, base, whole):
        """The growth of the row's arena count, as a share of the base's `whole` count."""
        name, grew = arena(row), (head - base) / whole
        bound, taken = arena_bound(row), self.taken[name]
        if grew > bound + taken:
            allowed = f"+{bound:.1%}" + (f" and +{taken:.1%} taken" if taken else "")
            self.bad.append(f"{name}: {grew:+.2%} of the row's instructions, in the C library's arenas "
                            f"({base:,} to {head:,}; bound {allowed})")
        return grew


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
    ap.add_argument("--repeated", nargs=2, action="append", default=[], metavar=("A", "B"),
                    help="a pair with many repeated keys, counted by auto; once per format")
    ap.add_argument("--wide", nargs=4, action="append", default=[], metavar=("FEW_A", "FEW_B", "MANY_A", "MANY_B"),
                    help="two pairs of many columns, the second of four times as many; once per format")
    ap.add_argument("--normalised-args", metavar="ARGS",
                    help="options that normalise a value, as one string: count the pairs above under them too")
    ap.add_argument("--report", nargs=2, action="append", default=[], metavar=("A", "B"),
                    help="a pair counted with -o FILE by turbo and by auto; once per format")
    ap.add_argument("--export", nargs=2, action="append", default=[], metavar=("A", "B"),
                    help="a pair counted with --export-dir DIR by turbo and by auto; once per format")
    ap.add_argument("--export-memory", metavar="SIZE",
                    help="also count the first --export pair by turbo under --memory SIZE --threads 4")
    ap.add_argument("--export-apart", nargs=2, metavar=("A", "B"),
                    help="a CSV pair with few keys in both files, exported by turbo")
    ap.add_argument("--output-args", metavar="ARGS",
                    help="the compare options of --report and --export, as one string "
                         "(default: the compare options)")
    ap.add_argument("--parts", nargs=2, action="append", default=[], metavar=("DIR_A", "DIR_B"),
                    help="two directories of small files, counted by auto; once per format")
    ap.add_argument("--parts-args", metavar="ARGS",
                    help="the compare options of --parts, as one string (default: the compare options)")
    ap.add_argument("--engines", default="sortmerge,turbo")
    ap.add_argument("--counter", default="auto", choices=["auto", "perf", "cachegrind"])
    ap.add_argument("--max-ratio", type=float, default=5.5)
    ap.add_argument("--max-growth", type=float, default=0.05,
                    help="the bound of a row that has none in SPREAD, and of every row under --counter perf")
    ap.add_argument("--max-spaced", type=float, default=1.1)
    ap.add_argument("--costs", metavar="FILE", help="the head's scripts/perf_costs.txt")
    ap.add_argument("--base-costs", metavar="FILE",
                    help="the base's; a base from before there was one has none, and a path to no file says so")
    ap.add_argument("--jobs", type=int, default=os.cpu_count(), help="how many counts run at once (default: one a CPU)")
    ap.add_argument("--require", action="store_true", help="fail when there is no counter")
    ap.add_argument("--env", action="append", default=[], help="NAME=value for the head only")
    ap.add_argument("compare_args", nargs="*")
    a = ap.parse_args()
    if a.json_spaced and not a.json:
        ap.error("--json-spaced is held to the --json pair: give both")
    if a.export_memory and not a.export:
        ap.error("--export-memory counts the first --export pair: give one")
    if bool(a.costs) != bool(a.base_costs):
        ap.error("--costs and --base-costs go together: a cost the base has paid is not allowed again")
    growth = Growth(a.max_growth, costs_taken(a.costs, a.base_costs) if a.costs else collections.Counter())
    head_env = dict(e.split("=", 1) for e in a.env)

    counter = choose(a.counter)
    if counter is None:
        print(f"SKIPPED: no instruction counter on this machine ({a.counter})")
        return 1 if a.require else 0
    asked = {}

    def ask(row, files, options, output=None):
        """Lists a row to be counted."""
        if row in asked:
            ap.error(f"two pairs for one row, {row}: give one")
        asked[row] = (files, options, output)
        return row

    engines = a.engines.split(",")
    for eng in engines:
        for size, files in (("small", a.small), ("large", a.large)):
            ask(f"{eng} {size}", files, [*a.compare_args, "--engine", eng])
    spacings = [(p, files) for p, files in (("compact", a.json), ("spaced", a.json_spaced)) if files]
    for p, files in spacings:
        ask(f"NDJSON {p}", files, [*a.compare_args, "--engine", "turbo"])
    # Each line of the tables below: its first cells, and its row.
    parquet, outputs, parts = [], [], []
    for kind, files in (("dictionary", a.parquet), ("plain", a.parquet_plain)):
        for eng in ("turbo", "auto") if files else ():
            row = ask(f"Parquet {kind} pages {eng}", files, [*a.compare_args, "--engine", eng])
            parquet.append(([kind, eng], row))
    normalised = []
    if a.normalised_args:
        more = shlex.split(a.normalised_args)
        pairs = [("CSV", a.large, engines), ("NDJSON", a.json, ["turbo"]), ("Parquet", a.parquet, ["auto"])]
        for fmt, files, eng in ((fmt, files, eng) for fmt, files, by in pairs if files for eng in by):
            row = ask(f"normalised {fmt} {eng}", files, [*a.compare_args, *more, "--engine", eng])
            normalised.append(([fmt, eng], row))
    formats = {".csv": "CSV", ".parquet": "Parquet", ".ndjson": "NDJSON"}

    def format_of(path):
        return formats.get(os.path.splitext(path)[1].lower(), os.path.basename(path))

    repeated = []
    for files in a.repeated:
        fmt = format_of(files[0])
        repeated.append(([fmt], ask(f"repeated {fmt}", files, [*a.compare_args, "--engine", "auto"])))
    wide = []
    for files in a.wide:
        fmt = format_of(files[0])
        for eng in ("turbo", "auto") if fmt == "Parquet" else ("turbo",):
            name = f"wide {fmt} {eng}"
            for size, pair in (("small", files[:2]), ("large", files[2:])):
                ask(f"{name} {size}", pair, [*a.compare_args, "--engine", eng, "--threads", "1"])
            wide.append(([fmt, eng], name))
    out_args = shlex.split(a.output_args) if a.output_args is not None else a.compare_args
    cases = [(out, files, eng, []) for out, pairs in (("report", a.report), ("export", a.export))
             for files in pairs for eng in ("turbo", "auto")]
    if a.export_memory:
        cases.append(("export", a.export[0], "turbo", ["--memory", a.export_memory, "--threads", "4"]))
    for out, files, eng, more in cases:
        fmt = format_of(files[0])
        row = ask(f"{out}{' --memory' if more else ''} {fmt} {eng}", files, [*out_args, "--engine", eng, *more], out)
        outputs.append(([out + (f" --memory {a.export_memory}" if more else ""), fmt, eng], row))
    if a.export_apart:
        row = ask("export apart CSV turbo", a.export_apart, [*out_args, "--engine", "turbo"], "export")
        outputs.append((["export, few keys in both", "CSV", "turbo"], row))
    parts_args = shlex.split(a.parts_args) if a.parts_args is not None else a.compare_args
    for dirs in a.parts:
        fmt = parts_format(dirs[0])
        parts.append(([fmt], ask(f"parts {fmt}", dirs, [*parts_args, "--engine", "auto"])))
    builds = [(a.head, head_env)] + ([(a.base, {})] if a.base else [])
    counted = count_all(counter, builds, asked, a.jobs)
    counts = {row: [n for n, _ in both] for row, both in counted.items()}
    arenas = {row: [n for _, n in both] for row, both in counted.items()}

    bad = growth.bad

    def scaled(first, name, what):
        """A table's line of a small and a large pair, the ratio between them held to its bound."""
        small, large = counts[f"{name} small"], counts[f"{name} large"]
        ratio = large[0] / small[0]
        line = [*first, f"{small[0]:,}", f"{large[0]:,}", f"{ratio:.2f}x"]
        if ratio > a.max_ratio:
            bad.append(f"{name}: four times the {what} cost {ratio:.2f}x the instructions (bound {a.max_ratio}x)")
        if a.base:
            held = [growth.cells(f"{name} small", *small, counter), growth.cells(f"{name} large", *large, counter)]
            line += [f"{small[1]:,}", f"{large[1]:,}", held[0][0], held[1][0], held[0][1], held[1][1]]
        return line

    rows = [scaled([eng], eng, "rows") for eng in engines]
    wide_rows = [scaled(first, name, "columns") for first, name in wide]

    json_rows = []
    for p, _ in spacings:
        line = [p]
        for n, compact in zip(counts[f"NDJSON {p}"], counts["NDJSON compact"]):
            line += [f"{n:,}", f"{n / compact:.2f}x"]
        if a.base:
            line += growth.cells(f"NDJSON {p}", *counts[f"NDJSON {p}"], counter)
        json_rows.append(line)
    if a.json_spaced:
        spaced = counts["NDJSON spaced"][0] / counts["NDJSON compact"][0]
        if spaced > a.max_spaced:
            bad.append(f"NDJSON spaced: {spaced:.2f}x the instructions of the same rows "
                       f"written compactly (bound {a.max_spaced:.2f}x)")

    def lines(table):
        return [[*first, *(f"{n:,}" for n in counts[row]),
                 *(growth.cells(row, *counts[row], counter) if a.base else [])] for first, row in table]

    parquet_rows, output_rows, parts_rows = lines(parquet), lines(outputs), lines(parts)
    normalised_rows, repeated_rows = lines(normalised), lines(repeated)

    sizes = ["small", "large", "ratio"]
    if a.base:
        sizes += ["base small", "base large", "change small", "change large", "bound small", "bound large"]
    built = {"head": rustc_of(a.head) or "unknown"}
    if a.base:
        built["base"] = rustc_of(a.base) or "unknown"
    print("Built by: " + "; ".join(f"{k} {v}" for k, v in built.items()) + "\n")
    if a.base and built["head"] != built["base"]:
        print("NOTE: the head and the base were built by different compilers; "
              "the change columns measure the compiler as well as the code.\n")
    print(f"Instructions of `compare` ({counter}):\n")
    for cols, table in ((["engine"], rows), (["Four times the columns", "engine"], wide_rows)):
        if table:
            print("| " + " | ".join(cols + sizes) + " |")
            print("|" + "---|" * len(cols + sizes))
            for r in table:
                print("| " + " | ".join(r) + " |")
            print()
    if json_rows:
        cols = ["NDJSON, turbo", "head", "/ compact"]
        if a.base:
            cols += ["base", "base / compact", "change", "bound"]
        print("| " + " | ".join(cols) + " |")
        print("|" + "---|" * len(cols))
        for r in json_rows:
            print("| " + " | ".join(r) + " |")
        print()
    if parquet_rows:
        cols = ["Parquet pages", "engine", "head"]
        if a.base:
            cols += ["base", "change", "bound"]
        print("| " + " | ".join(cols) + " |")
        print("|" + "---|" * len(cols))
        for r in parquet_rows:
            print("| " + " | ".join(r) + " |")
        print()
    if repeated_rows:
        cols = ["Many repeated keys, auto", "head"]
        if a.base:
            cols += ["base", "change", "bound"]
        print("| " + " | ".join(cols) + " |")
        print("|" + "---|" * len(cols))
        for r in repeated_rows:
            print("| " + " | ".join(r) + " |")
        print()
    if normalised_rows:
        cols = [f"With {a.normalised_args}", "engine", "head"]
        if a.base:
            cols += ["base", "change", "bound"]
        print("| " + " | ".join(cols) + " |")
        print("|" + "---|" * len(cols))
        for r in normalised_rows:
            print("| " + " | ".join(r) + " |")
        print()
    if output_rows:
        cols = ["Writing", "pair", "engine", "head"]
        if a.base:
            cols += ["base", "change", "bound"]
        print("| " + " | ".join(cols) + " |")
        print("|" + "---|" * len(cols))
        for r in output_rows:
            print("| " + " | ".join(r) + " |")
        print()
    if parts_rows:
        cols = ["Small files, auto", "head"]
        if a.base:
            cols += ["base", "change", "bound"]
        print("| " + " | ".join(cols) + " |")
        print("|" + "---|" * len(cols))
        for r in parts_rows:
            print("| " + " | ".join(r) + " |")
        print()
    if a.base and counter == "cachegrind":
        grown = {row: growth.arena(row, *arenas[row], counts[row][1]) for row in asked}
        most = max(grown, key=lambda row: grown[row] / arena_bound(row))
        print(f"In the C library's arenas, the row nearest its bound: {most}, {grown[most]:+.3%} of its instructions "
              f"(bound +{arena_bound(most):.1%}).\n")
    for b in bad:
        print(f"FAIL: {b}")
    if bad:
        print("How to read a failure, find its cause, or let a cost taken on purpose through: "
              "scripts/perf_gate.py --help")
    print("perf gate: " + ("FAILED" if bad else "ok"))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
