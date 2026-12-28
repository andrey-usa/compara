#!/usr/bin/env python3
"""need_fit: does the memory estimate still cover what runs hold, and what would its constants be today?

    need_fit.py --compara BIN --gen-data BIN [--dir DIR] [--rounds 3] [--only NAME,..] [--quick]

`compara` estimates what a comparison needs before it starts
(`memory::estimated_need`), from the inputs' rows, columns and bytes and the
constants of `memory::need`. The constants are the most each of these was seen
to take, half as much again. An engine that holds more than it did leaves the
estimate too low, and nothing else says so.

This makes the pairs, runs each at 1, 4, 16 and 64 threads with no output, a
report, an export and both, by the default engine, CSV by `native` too and
Parquet by `turbo`, which decodes it, and prints:

  cover   the estimate over the highest `VmData` of the run, the lowest first.
          The build says its estimate itself (COMPARA_PHASES under a heap
          limit no run comes near), so this holds the code and not a copy of
          it. The aim is 1.5 or more; under 1 a run is told it fits where it
          does not.
  fit     the constants fitted to half as much again as these peaks, rounded
          up, beside those in src/memory.rs: the least envelope, a linear
          program solved here, over the FIXED and THREAD that are there.
  table   the runs the estimate is nearest to, of each engine, kind and output:
          `MEASURED` in src/memory.rs, whose test holds the estimate to them.
          Paste it there with the constants.

The pairs: gen-data's CSV, newline-delimited JSON and Parquet (plain and zstd)
of 100 to 1M rows; and made from them half of B's rows gone, every row
changed, no key in common, a note 256 bytes, 1 KB and 4 KB longer, three
columns, and the keys alone; 20 columns of one digit, columns of numbers, dates
and times, and a key of three long columns, every row changed or no key in
common; three columns of short text; and few rows of 1,000, 10,000 and 100,000
columns. Three are `hard`: one key in every row, rows of which the first few
hold all the text, and a dictionary of a million values. They are to be covered
once, not half as much again.
The peaks are kept in DIR/peaks.tsv, and one that is there is not measured
again: delete the file when an engine holds other things than it did. The
estimates are asked of the build every time, which takes a minute or two, so
a change of the constants alone is seen soon.

A peak is the median of the rounds: the kernel counts a mapping twice while it
moves it, so one high sample proves nothing. Linux only. Needs pyarrow
(scripts/check_parquet.txt), which makes the changed pairs.
"""

import argparse
import json
import os
import re
import resource
import shutil
import statistics
import subprocess
import sys
import tempfile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv
import pyarrow.parquet as pq

MB = 1 << 20
KEYS = "account_id,txn_id"
THREADS = (1, 4, 16, 64)
OUTPUTS = ("none", "report", "export", "both")
MARGIN = 1.5
# As in src/memory.rs: the rows a report may show, `--max-rows` of each section.
MAX_ROWS, SECTIONS = 50_000, 4


# --- the pairs ---------------------------------------------------------------


def write(table, path):
    """`table` as `path` says: .csv, .ndjson, .parquet, .zstd.parquet, or
    .coded.parquet: zstd, and every value in a dictionary however large."""
    if path.endswith(".ndjson"):
        names = table.schema.names
        with open(path, "w", encoding="utf-8") as f:
            for row in zip(*(c.to_pylist() for c in table.columns)):
                f.write(json.dumps(dict(zip(names, row)), separators=(",", ":")) + "\n")
    elif path.endswith(".csv"):
        options = pyarrow.csv.WriteOptions(quoting_style="needed")
        pyarrow.csv.write_csv(table, path, options)
    else:
        codec = "zstd" if path.endswith((".zstd.parquet", ".coded.parquet")) else "none"
        most = 1 << 30 if path.endswith(".coded.parquet") else None
        pq.write_table(table, path, compression=codec, dictionary_pagesize_limit=most)


def note(table, more):
    """`table` with `more` bytes on every row's last text column, no two alike."""
    texts = [f.name for f in table.schema if pa.types.is_string(f.type) and f.name not in KEYS]
    at = table.schema.get_field_index(texts[-1])
    old = table.column(at).to_pylist()
    longer = [(text or "") + f"{i:08d}" * (more // 8) for i, text in enumerate(old)]
    return table.set_column(at, texts[-1], pa.array(longer, pa.string()))


def apart(table):
    """`table` with keys that no other file has."""
    at = table.schema.get_field_index(KEYS.split(",")[0])
    keys = table.column(at).combine_chunks().cast(pa.string())
    return table.set_column(at, table.schema.names[at], pc.binary_join_element_wise("x", keys, ""))


def digits(rows):
    """A pair of 20 columns of one digit, the last another in every row."""

    def side(last):
        cells = [pa.array(map(str, range(rows)))]
        cells += [pa.array(str((r * (c + 3)) % 10) for r in range(rows)) for c in range(19)]
        cells += [pa.array([last] * rows)]
        return pa.table(cells, names=["k"] + [f"c{c}" for c in range(20)])

    return side("1"), side("2")


def typed(rows):
    """A pair of numbers, dates, times and decimals, all of which are longer as
    text than as they are stored, one column another in every row."""

    def side(more):
        ids = pa.array(range(rows), pa.int64())
        cells = {"k": ids}
        for c in range(3):
            some = pc.add(pc.multiply(ids, 7919 + c), 10**9 * (c + 1))
            cells[f"date{c}"] = pc.cast(
                pc.cast(pa.array((r * (c + 7)) % 40_000 for r in range(rows)), pa.int32()), pa.date32()
            )
            cells[f"time{c}"] = pc.cast(pc.multiply(some, 1_000_003), pa.timestamp("us"))
            cells[f"decimal{c}"] = pc.cast(some, pa.decimal128(38, 10))
            cells[f"double{c}"] = pc.divide(pc.cast(some, pa.float64()), 7.0)
        cells["last"] = pc.add(ids, more)
        return pa.table(cells)

    return side(1), side(2)


def long_keys(rows, more):
    """A pair whose key is three columns of 40 bytes, every row changed; the keys
    of B begin with `more`."""

    def side(begin, last):
        ids = range(rows)
        keys = [pa.array(f"{begin}{c}-{r * 48271 % 2147483647:036d}" for r in ids) for c in range(3)]
        return pa.table([*keys, pa.array([last] * rows)], names=["k", "k2", "k3", "v"])

    return side("", "a"), side(more, "b")


def words(rows):
    """A pair of three columns of short text, the last another in one row in 100."""

    def side(every):
        ids = range(rows)
        cells = [pa.array(f"k{r:07d}" for r in ids)]
        cells += [pa.array(f"{r * 7919 % 999_983:06d}" for r in ids)]
        cells += [pa.array(f"{(r * 7919 + (r % 100 < every)) % 999_983:06d}" for r in ids)]
        return pa.table(cells, names=["k", "v", "w"])

    return side(0), side(1)


# The shapes that no fit of ordinary ones covers by half as much again. The
# estimate has to be over what they take, no more.


def one_key(rows):
    """A pair in which every row has the one key, B's in another order."""

    def side(step):
        order = [r * step % rows for r in range(rows)]
        text = pa.array(f"some text of a row {r:07d}" for r in order)
        return pa.table([pa.array([0] * rows), pa.array(order), text], names=["k", "n", "t"])

    return side(1), side(7919)


def uneven(rows, wide, columns):
    """A pair whose first `wide` rows hold 100 bytes a column and whose others
    hold none, no key of B's in A: neither its first nor its last bytes say how
    many rows it has."""

    def side(begin):
        keys = pa.array(f"{begin}{r * 48271 % rows}" for r in range(rows))
        cells = pa.array(["m" * 100] * wide + [""] * (rows - wide))
        return pa.table([keys] + [cells] * columns, names=["k"] + [f"c{c}" for c in range(columns)])

    return side(""), side("x")


def wide(columns, rows):
    """A pair of `columns` columns of short text, a row in three with a change."""

    def side(last):
        cells = [[str(r) for r in range(rows)]]
        cells += [[str((7 * r + c) % 10_000) for r in range(rows)] for c in range(columns - 2)]
        cells += [[last if r % 3 == 0 else "v" for r in range(rows)]]
        return pa.table(cells, names=["k"] + [f"c{c}" for c in range(columns - 1)])

    return side("a"), side("b")


def make_pairs(gen_data, folder, quick):
    """The pairs, made where they are not there yet: name -> (A, B, key)."""

    def generated(rows, fmt, codec="none", seed=7):
        stem = f"{rows}-{codec}-{seed}"
        paths = [f"{folder}/{stem}_{side}.{fmt}" for side in "ab"]
        if not all(map(os.path.exists, paths)):
            command = [gen_data, "--rows", str(rows), "--format", fmt, "--compression", codec]
            command += ["--seed", str(seed), "--prefix", stem, "--out-dir", folder]
            subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return paths

    pairs = {}
    sizes = [100, 50_000, 200_000] + ([] if quick else [1_000_000])
    for rows in sizes:
        for name, fmt, codec in [
            ("csv", "csv", "none"),
            ("ndjson", "ndjson", "none"),
            ("parquet", "parquet", "none"),
            ("zstd", "parquet", "zstd"),
        ]:
            pairs[f"{name}-{rows}"] = (*generated(rows, fmt, codec), KEYS)

    def made(name, key, tables, formats=("csv", "parquet", "zstd.parquet")):
        """A pair in each format from `tables()`, called where one is missing."""
        both = None
        for ext in formats:
            paths = [f"{folder}/{name}_{side}.{ext}" for side in "ab"]
            if not all(map(os.path.exists, paths)):
                both = both or tables()
                for table, path in zip(both, paths):
                    write(table, path)
            pairs[f"{ext.split('.')[0]}-{name}"] = (*paths, key)

    def base(rows, seed=7):
        return [pq.read_table(p) for p in generated(rows, "parquet", seed=seed)]

    def halved():
        a, b = base(200_000)
        return a, b.slice(0, b.num_rows // 2)

    made("half", KEYS, halved)
    made("changed", KEYS, lambda: (base(200_000)[0], base(200_000, seed=9)[1]))
    made("apart", KEYS, lambda: (base(200_000)[0], apart(base(200_000)[1])))
    for more, rows in [(256, 50_000), (1024, 50_000), (4096, 20_000)] + [(256, 200_000)][quick:]:
        made(f"note{more}-{rows}", KEYS, lambda: [note(t, more) for t in base(rows)])
        made(
            f"note{more}-{rows}-apart",
            KEYS,
            lambda: (note(base(rows)[0], more), apart(note(base(rows)[1], more))),
        )
    many = sizes[-1]
    three = KEYS.split(",") + ["amount"]
    made(f"narrow-{many}", KEYS, lambda: [t.select(three) for t in base(many)])
    made(f"keys-{many}", KEYS, lambda: [t.select(three[:2]) for t in base(many)])
    integers = pa.table({"k": pa.array(range(many), pa.int64())})
    made(f"integers-{many}", "k", lambda: [integers, integers])
    made("digits", "k", lambda: digits(200_000), ("csv", "ndjson", "parquet"))
    made("typed", "k", lambda: typed(200_000), ("csv", "parquet"))
    for name, more in [("long-keys", ""), ("long-keys-apart", "x")]:
        made(name, "k,k2,k3", lambda: long_keys(200_000, more))
    made(f"words-{many}", "k", lambda: words(many), ("csv", "parquet"))
    made(f"hard-words-{many}", "k", lambda: words(many), ("coded.parquet",))
    made(f"hard-one-key-{many}", "k", lambda: one_key(many), ("csv", "parquet"))
    made("hard-uneven", "k", lambda: uneven(200_000, 5_000, 20), ("csv",))
    for columns, rows in [(1_000, 2_000), (10_000, 200), (100_000, 16)]:
        made(f"wide-{columns}", "k", lambda: wide(columns, rows), ("csv", "ndjson", "parquet"))
    return pairs


def figures(path):
    """The rows, columns and bytes the estimate goes by: a text file's size, and
    what a Parquet file's pages expand to."""
    if path.endswith(".parquet"):
        meta = pq.read_metadata(path)
        groups = [meta.row_group(i) for i in range(meta.num_row_groups)]
        chunks = [g.column(c) for g in groups for c in range(g.num_columns)]
        return meta.num_rows, meta.num_columns, sum(c.total_uncompressed_size for c in chunks)
    with open(path, "rb") as f:
        first = f.readline()
        rows = sum(block.count(b"\n") for block in iter(lambda: f.read(1 << 20), b""))
    if path.endswith(".ndjson"):
        return rows + 1, first.count(b'":'), os.path.getsize(path)
    return rows, first.count(b",") + 1, os.path.getsize(path)


# --- the runs ----------------------------------------------------------------


def command(args, pair, engine, threads, output, out):
    a, b, key = pair
    run = [args.compara, "compare", a, b, "-k", key, "--engine", engine]
    run += ["--threads", str(threads), "--max-rows", str(MAX_ROWS), "--exit-zero"]
    if output in ("report", "both"):
        run += ["-o", f"{out}/report.html"]
    if output in ("export", "both"):
        run += ["--export-dir", f"{out}/export"]
    return run


ENV = {k: v for k, v in os.environ.items() if not k.startswith(("COMPARA_", "MALLOC_"))}
ENV["COMPARA_CONTAIN"] = "0"


def peak(run):
    """The highest `VmData` of a run with no limit, in bytes, sampled as fast as
    it can be read."""
    child = subprocess.Popen(run, env=ENV, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    most = 0
    with open(f"/proc/{child.pid}/status", "rb", buffering=0) as status:
        while child.poll() is None:
            # Nothing of a process that has ended and is not waited for yet.
            found = re.search(rb"VmData:\s+(\d+)", os.pread(status.fileno(), 4096, 0))
            most = max(most, int(found[1]) << 10 if found else 0)
    said = child.stderr.read().decode("utf-8", "replace")
    child.stderr.close()
    if child.returncode:
        sys.exit(f"exit {child.returncode}: {' '.join(run)}\n{said}")
    return most


def estimate(run):
    """What the build says the run is estimated to need, in bytes: the first
    thing it says, and the run is stopped then."""

    def limit():
        resource.setrlimit(resource.RLIMIT_DATA, (1 << 50, resource.RLIM_INFINITY))

    env = ENV | {"COMPARA_PHASES": "1"}
    pipes = {"stdout": subprocess.DEVNULL, "stderr": subprocess.PIPE}
    said = []
    with subprocess.Popen(run, env=env, text=True, preexec_fn=limit, **pipes) as child:
        for line in child.stderr:
            said.append(line)
            if found := re.search(r"the (\d+) MB this run is estimated to need", line):
                child.kill()
                return int(found[1]) * MB
    sys.exit(f"no estimate from: {' '.join(run)}\n{''.join(said)}")


def measure(args, pairs):
    """Every run, the peaks of DIR/peaks.tsv read back."""
    kept = f"{args.dir}/peaks.tsv"
    known = {}
    if os.path.exists(kept):
        for line in open(kept):
            *what, held = line.rstrip("\n").split("\t")
            known[tuple(what)] = int(held)
    runs = []
    with open(kept, "a") as keep, tempfile.TemporaryDirectory(dir=args.dir) as out:
        for name, pair in pairs.items():
            sides = [figures(p) for p in pair[:2]]
            others = {k: ["turbo"] for k in ("parquet", "zstd", "coded")} | {"csv": ["native"]}
            engines = ["auto", *others.get(name.split("-")[0], [])]
            for engine in engines:
                for threads in THREADS:
                    for output in OUTPUTS:
                        what = (name, engine, str(threads), output)
                        run = command(args, pair, engine, threads, output, out)
                        if what not in known:
                            held = []
                            for _ in range(args.rounds):
                                shutil.rmtree(f"{out}/export", ignore_errors=True)
                                held.append(peak(run))
                            shutil.rmtree(f"{out}/export", ignore_errors=True)
                            known[what] = int(statistics.median(held))
                            print(*what, known[what], sep="\t", file=keep, flush=True)
                        runs.append(
                            {
                                "what": " ".join(what),
                                "parquet": pair[0].endswith(".parquet"),
                                "native": engine == "native",
                                "turbo": engine == "turbo",
                                "margin": 1.0 if "-hard-" in name else MARGIN,
                                "threads": threads,
                                "report": output in ("report", "both"),
                                "export": output in ("export", "both"),
                                "rows": sides[0][0] + sides[1][0],
                                "columns": max(sides[0][1], sides[1][1]),
                                "names": sides[0][1] + sides[1][1],
                                "bytes": sides[0][2] + sides[1][2],
                                "peak": known[what],
                                "need": estimate(run),
                                "sides": [sides[0][0], sides[1][0]],
                                "output": output,
                            }
                        )
            print(f"{name}: measured", file=sys.stderr, flush=True)
    return runs


# --- the fit -----------------------------------------------------------------


def envelope(rows, peaks):
    """The p >= 0 of least weighted sum with row . p >= peak for every row: the
    dual, max peak . u with rows^T u <= weight, by the simplex method with
    Bland's rule, where p is what the slacks cost."""
    count = len(rows[0])
    scale = [max(r[j] for r in rows) or 1 for j in range(count)]
    rows = [[v / s for v, s in zip(r, scale)] for r in rows]
    top = max(peaks) or 1
    weight = [sum(r[j] for r in rows) or 1 for j in range(count)]
    m = len(rows)
    table = [
        [r[j] for r in rows] + [float(i == j) for i in range(count)] + [weight[j]]
        for j in range(count)
    ]
    cost = [-p / top for p in peaks] + [0.0] * (count + 1)
    basis = list(range(m, m + count))
    while (enter := next((j for j in range(m + count) if cost[j] < -1e-12), None)) is not None:
        ways = [(t[-1] / t[enter], basis[i], i) for i, t in enumerate(table) if t[enter] > 1e-12]
        leave = min(ways)[2]
        by = table[leave][enter]
        table[leave] = pivot = [v / by for v in table[leave]]
        for i, t in enumerate(table):
            if i != leave and t[enter]:
                table[i] = [v - t[enter] * w for v, w in zip(t, pivot)]
        cost = [v - cost[enter] * w for v, w in zip(cost, pivot)]
        basis[leave] = enter
    return [cost[m + j] * top / scale[j] for j in range(count)]


def shown(run):
    """The rows a report may show, and their share of the inputs' bytes."""
    rows = min(run["rows"], SECTIONS * MAX_ROWS)
    return rows, run["bytes"] * rows / run["rows"]


def terms(run):
    """`need_of`'s terms for a run, past the program's and the threads'."""
    rows, bytes_ = shown(run)
    kind = "PARQUET" if run["parquet"] else "TEXT"
    cells = run["rows"] * run["columns"]
    found = {
        f"{kind}_REPORT_CELL": run["report"] * rows * run["columns"],
        f"{kind}_REPORT_BYTES_16": run["report"] * bytes_ / 16,
        f"{kind}_EXPORT_CELL": run["export"] * cells,
        f"{kind}_EXPORT_BYTES_16": run["export"] * run["bytes"] / 16,
    }
    if run["turbo"]:
        return found | {"TURBO_CELL": cells, "TURBO_BYTES_16": run["bytes"] / 16}
    found |= {f"{kind}_ROW": run["rows"], f"{kind}_COLUMN": run["names"]}
    if run["parquet"]:
        found |= {"PARQUET_CELL": cells, "PARQUET_BYTES_16": run["bytes"] / 16}
    return found


def fit(runs, cores, now):
    """name -> the constant. FIXED and THREAD are held at what they are `now`:
    the budgets that a refusal names count them too."""
    fitted = {}

    def past(run, *more):
        """What the peak and its margin are past the held two and `more`."""
        held = now["FIXED"] + now["THREAD"] * max(run["threads"], cores)
        return max(0, run["peak"] * run["margin"] - held - sum(more))

    for parquet in (False, True):
        some = [r for r in runs if r["parquet"] == parquet and not r["native"] and not r["turbo"]]
        if some:
            values = [list(terms(r).values()) for r in some]
            fitted |= zip(terms(some[0]), envelope(values, [past(r) for r in some]))

    # `turbo` on Parquet: what it holds past the outputs' terms.
    turbo = [r for r in runs if r["turbo"]]
    if turbo and "PARQUET_ROW" in fitted:
        own = [n for n in terms(turbo[0]) if n.startswith("TURBO_")]
        rest = [n for n in terms(turbo[0]) if n not in own]
        left = [past(r, sum(fitted[n] * terms(r)[n] for n in rest)) for r in turbo]
        fitted |= zip(own, envelope([[terms(r)[n] for n in own] for r in turbo], left))

    # `native`: what it holds past the text terms, and then the report's copies
    # past that, where the report's own terms do not cover them.
    native = [r for r in runs if r["native"]]
    if native and "TEXT_ROW" in fitted:

        def text(run, names):
            return sum(fitted[f"TEXT_{n}"] * terms(run)[f"TEXT_{n}"] for n in names)

        bare = [r for r in native if not r["report"]]
        left = [past(r, text(r, ("ROW", "COLUMN"))) for r in bare]
        held = envelope([[r["rows"], r["bytes"] / 16] for r in bare], left)
        fitted["NATIVE_ROW"], fitted["NATIVE_BYTES_16"] = held
        copying = []
        for run in native:
            both = past(run, text(run, ("ROW", "COLUMN")))
            left = both - held[0] * run["rows"] - held[1] * run["bytes"] / 16
            if both > text(run, ("REPORT_CELL", "REPORT_BYTES_16")) and run["report"] and left > 0:
                rows, bytes_ = shown(run)
                copying.append(([rows, bytes_ / 16], left))
        if copying:
            copies = envelope([c[0] for c in copying], [c[1] for c in copying])
            fitted["NATIVE_COPY_ROW"], fitted["NATIVE_COPY_BYTES_16"] = copies
    return fitted


def table(runs):
    """The three pairs of least cover for each engine, kind and output, as the
    test in src/memory.rs reads them."""
    lines, seen = [], {}
    for r in sorted(runs, key=lambda r: r["need"] / r["peak"] / r["margin"]):
        name, engine, threads, output = r["what"].split()
        of = seen.setdefault((engine, r["parquet"], output), set())
        if name in of or len(of) == 3:
            continue
        of.add(name)
        figures = [*r["sides"], r["columns"], r["bytes"], f"{r['peak'] / MB:.1f}"]
        lines.append(" ".join(map(str, (name, engine, threads, output, *figures))))
    return sorted(lines, key=lambda line: line.split()[1::-1])


def constants():
    """The constants of `memory::need`, as src/memory.rs has them."""
    source = os.path.join(os.path.dirname(__file__), "..", "src", "memory.rs")
    text = open(source, encoding="utf-8").read()
    found = re.findall(r"pub const ([A-Z_0-9]+): u64 = (\d+)(?: << (\d+))?;", text)
    return {name: int(value) << int(shift or 0) for name, value, shift in found}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--compara", required=True, help="the build to measure, optimised")
    ap.add_argument("--gen-data", required=True, help="compara-gen-data")
    ap.add_argument("--dir", default="data/need-fit", help="where the pairs and runs are kept")
    ap.add_argument("--rounds", type=int, default=3, help="runs a peak is the median of")
    ap.add_argument("--only", help="the pairs whose names have one of these, a comma between")
    ap.add_argument("--quick", action="store_true", help="no pair of 1M rows")
    args = ap.parse_args()
    args.compara, args.gen_data = map(os.path.abspath, (args.compara, args.gen_data))
    os.makedirs(args.dir, exist_ok=True)

    pairs = make_pairs(args.gen_data, args.dir, args.quick)
    if args.only:
        pairs = {n: p for n, p in pairs.items() if any(o in n for o in args.only.split(","))}
    runs = measure(args, pairs)

    print("cover: the estimate over the peak, the lowest of each kind first")
    kinds = {
        "text": lambda r: not r["parquet"] and not r["native"],
        "parquet": lambda r: r["parquet"] and not r["turbo"],
        "parquet by turbo": lambda r: r["turbo"],
        "text by native": lambda r: r["native"],
    }
    for kind, of in kinds.items():
        some = sorted(filter(of, runs), key=lambda r: r["need"] / r["peak"] / r["margin"])
        low = [r for r in some if r["need"] < r["margin"] * r["peak"]]
        print(f"  {kind}: {len(some)} runs, {len(low)} under their margin ({MARGIN}, a hard pair 1)")
        for r in some[:8]:
            what = f"{r['need'] / r['peak']:6.2f}  {r['need'] / MB:7.0f} of {r['peak'] / MB:7.1f} MB"
            print(f"  {what}  {r['what']}")

    print("\nfit: the constants these runs give, and those in src/memory.rs")
    now = constants()
    for name, value in sorted(fit(runs, os.cpu_count() or 1, now).items()):
        print(f"  {name:24} {int(-(-value // 1)):>6} {now.get(name, 0):>6}")
    print("\ntable: pair engine threads output rows-of-A rows-of-B columns bytes peak-in-MB")
    print(*table(runs), sep="\n")
    return 0 if all(r["need"] >= r["peak"] for r in runs) else 1


if __name__ == "__main__":
    sys.exit(main())
