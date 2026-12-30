#!/usr/bin/env python3
"""Checks how compara compares the rows of a repeated key, against a model.

Each case is a pair of small files, most of whose keys repeat, compared under
random options by every engine that reads the format. The model pairs a key's
rows by trying every pairing, so it shares nothing with compara's own way. It
is asked for the counts, the columns' tallies, the pair of rows shown for a
key that differs, in an export or in a report cut short, and the exit code.

  scripts/check_groups.py target/release/compara --cases 400
  scripts/check_groups.py target/release/compara --seed N --cases 1 --keep DIR
"""

import argparse
import concurrent.futures
import csv
import datetime
import functools
import json
import os
import pathlib
import random
import re
import subprocess
import sys
import tempfile

VALUES = ["", "a", "A", " a", "b", "0", "1", "1.0", "1.5", "2", "2.5", "3", "x y"]
# Values that a Parquet column of its own type prints as they stand here.
WHOLE = ["", "0", "1", "2", "3"]
HALVES = ["", "0.5", "1.5", "2.5"]
DAYS = ["", "2026-09-01", "2026-09-02", "1969-12-31"]
TIMES = ["", "2026-09-01T10:00:00", "2026-09-01T10:30:00", "2026-09-02T10:00:00"]
# Values that a CSV file has to quote, and longer ones than a word.
AWKWARD = ["", "a,b", 'say "a"', "two\nlines", "two\r\nlines", '"', "é", "É", "a longer value, all of it"]
COLUMNS = ["p", "q", "r"]


def make(rng, path_a, path_b, delimiter, fold):
    """The two files, and what they hold: a key, then the compared cells."""
    few = rng.sample(VALUES, rng.randint(2, 6))
    if rng.random() < 0.4:
        few = [v for v in VALUES if v[:1].isdigit()]
    if rng.random() < 0.6:
        few = rng.choice([WHOLE, HALVES, DAYS, TIMES, AWKWARD])
    width = rng.randint(1, len(COLUMNS))
    cell = lambda: rng.choice(few)
    a, b = [], []
    for key in range(rng.randint(1, 40)):
        n = rng.choice([1, 1, 2, 2, 3, 4, 5, 6])
        rows = [[f"k{key}"] + [cell() for _ in range(width)] for _ in range(n)]
        other = [list(r) for r in rows]
        fate = rng.random()
        if fate < 0.5:
            rng.shuffle(other)
        if fate < 0.35 or 0.5 <= fate < 0.7:
            for r in other:
                if rng.random() < 0.3:
                    r[rng.randint(1, width)] = cell()
        if rng.random() < 0.25:
            other = other[: rng.randint(0, len(other))]
        if rng.random() < 0.15:
            other.append([f"k{key}"] + [cell() for _ in range(width)])
        a += rows
        b += other
    # An NDJSON file without a row has no columns either.
    b = b or a[:1]
    # Between a key's rows lie others'; and the two files differ in order.
    if rng.random() < 0.7:
        rng.shuffle(a)
    if rng.random() < 0.7:
        rng.shuffle(b)
    names = ["id"] + COLUMNS[:width]
    # The key as one column or as two, that other columns may come between, and
    # a column that differs in every row and is left out.
    keys = rng.choice([["id"], ["id"], ["id", "line"]])
    noise = rng.random() < 0.3
    order = [*keys, *names[1:]] + ["noise"] * noise
    if noise or rng.random() < 0.5:
        rng.shuffle(order)
    # The rows shown have A's columns, in A's order.
    compared = [n for n in order if n in names[1:]]
    a, b = ([[r[0]] + [r[names.index(n)] for n in compared] for r in rows] for rows in (a, b))
    names = ["id"] + compared
    # Text, or the type that these values have, in either Parquet file.
    typed = [p.suffix == ".parquet" and rng.random() < 0.8 for p in (path_a, path_b)]
    typed = [t and any(few is own for own in (WHOLE, HALVES, DAYS, TIMES)) for t in typed]
    # Against a type a text is read by its value, however that is spelt.
    respelt = typed[0] != typed[1] and few is not DAYS and not fold and rng.random() < 0.5
    header = {"p": 'p "1"\nand more'} if rng.random() < 0.1 else {}
    # Now and then one file has a column that the other has not, most often last.
    alone = rng.choice([path_a, path_b]) if rng.random() < 0.3 else None
    for path, rows, own in ((path_a, a, typed[0]), (path_b, b, typed[1])):
        cells = []
        for at, row in enumerate(rows):
            cell = dict(zip(names, row)) | {"noise": f"{path.stem}{at}"}
            if respelt and not own:
                cell |= {n: spelt(rng, cell[n]) for n in compared}
            if len(keys) == 2:
                cell |= {"id": row[0][:-1], "line": row[0][-1]}
            cells.append(cell)
        if path is path_b and rng.random() < 0.3:
            order = rng.sample(order, len(order))
        held = list(order)
        if path is alone:
            held.insert(rng.choice([len(held), len(held), rng.randint(0, len(held))]), "alone")
            cells = [cell | {"alone": rng.choice(["", "x", "y"])} for cell in cells]
        rows = [[cell[n] for n in held] for cell in cells]
        types = [few if own and n in compared else None for n in held]
        write(rng, path, [header.get(n, n) for n in held], types, rows, delimiter)
    return keys, noise, respelt, names, a, b


def spelt(rng, v):
    """`v`, a number or a time, as another program might write it."""
    if ":" in v:
        return rng.choice([v, v + "Z", v[:-3], v.replace("T", " ")])
    return rng.choice([v, v + "0" if "." in v else v + ".0", v + "e0"]) if v else v


def plain(v):
    """A value that [`spelt`] wrote, as it was."""
    if v and ":" in v:
        return (v.rstrip("Z").replace(" ", "T") + ":00")[:19]
    return v and f"{float(v):g}"


def write(rng, path, names, types, rows, delimiter):
    # Now and then the file is a folder of parts, which are read by their names.
    if path.suffix != ".parquet" and len(rows) > 3 and rng.random() < 0.15:
        path.mkdir(exist_ok=True)
        cut = rng.randint(1, len(rows) - 1)
        for n, part in enumerate((rows[:cut], rows[cut:])):
            write_one(rng, path / f"part-{n}{path.suffix}", names, types, part, delimiter)
    else:
        write_one(rng, path, names, types, rows, delimiter)


def write_one(rng, path, names, types, rows, delimiter):
    if path.suffix == ".csv":
        # The same value may be quoted in one file and bare in the other.
        quoting = rng.choice([csv.QUOTE_MINIMAL, csv.QUOTE_MINIMAL, csv.QUOTE_ALL])
        ending = rng.choice(["\n", "\n", "\r\n"])
        with open(path, "w", newline="") as f:
            out = csv.writer(f, delimiter=delimiter, lineterminator=ending, quoting=quoting)
            out.writerow(names)
            out.writerows(rows)
    elif path.suffix == ".ndjson":
        # A number may stand bare or as a string, and é be spelt with a `\\u`.
        bare, ascii = rng.random() < 0.5, rng.random() < 0.5
        spaces = rng.choice([None, (",", ":")])

        def value(v):
            number = bare and re.fullmatch(r"\d+(\.\d+)?", v)
            return (float(v) if "." in v else int(v)) if number else v or None

        with open(path, "w", encoding="utf-8") as f:
            for n, r in enumerate(rows):
                row = {name: value(v) for name, v in zip(names, r)}
                if n and rng.random() < 0.3:
                    # A field that is not there is an empty one.
                    row = {name: v for name, v in row.items() if v is not None}
                f.write(json.dumps(row, ensure_ascii=ascii, separators=spaces) + "\n")
    else:
        import pyarrow
        import pyarrow.parquet

        def column(i):
            cells = [r[i] or None for r in rows]
            if types[i] is None:
                return pyarrow.array(cells, pyarrow.string())
            of_text = {
                id(WHOLE): (int, pyarrow.int64()),
                id(HALVES): (float, pyarrow.float64()),
                id(DAYS): (datetime.date.fromisoformat, pyarrow.date32()),
                id(TIMES): (datetime.datetime.fromisoformat, pyarrow.timestamp(rng.choice(["ms", "us"]))),
            }
            read, kind = of_text[id(types[i])]
            return pyarrow.array([c and read(c) for c in cells], kind)

        table = pyarrow.table({n: column(i) for i, n in enumerate(names)})
        pyarrow.parquet.write_table(
            table,
            path,
            use_dictionary=rng.choice([True, False, False, names[1:2]]),
            compression=rng.choice(["none", "snappy", "zstd"]),
            row_group_size=rng.choice([None, None, 7]),
        )


def model(names, a, b, trim, fold, tolerance):
    """What compara should say, and each key's rows."""

    def read(v):
        v = v.strip() if trim else v
        return v.lower() if fold else v

    def number(v):
        try:
            return float(v) if v.strip()[:1].isdigit() else None
        except ValueError:
            return None

    @functools.lru_cache(None)
    def same_cell(x, y):
        if tolerance and number(x) is not None and number(y) is not None:
            return abs(number(x) - number(y)) <= tolerance
        return x == y

    def same(x, y):
        return all(map(same_cell, x, y))

    def pairs_off(xs, ys):
        """Whether every row of `xs` can have a row of `ys` to itself."""
        if not xs:
            return True
        return any(
            same(xs[0], y) and pairs_off(xs[1:], ys[:j] + ys[j + 1 :])
            for j, y in enumerate(ys)
        )

    def grouped(rows):
        out = {}
        for key, *cells in rows:
            out.setdefault(key, []).append(tuple(map(read, cells)))
        return out

    ga, gb = grouped(a), grouped(b)
    changed, repeated, shown = 0, 0, {}
    for key in ga.keys() & gb.keys():
        xs, ys = ga[key], gb[key]
        if len(xs) == len(ys) and pairs_off(xs, ys):
            continue
        changed += 1
        repeated += len(xs) > 1 or len(ys) > 1
        # Without a tolerance the rows left are told by counting.
        def left(own, other):
            for i, row in enumerate(own):
                if own[:i].count(row) >= other.count(row):
                    return row
            return own[0]

        shown[key] = (left(xs, ys), left(ys, xs)) if not tolerance else (xs, ys)
    counts = {
        "a_rows": len(a),
        "b_rows": len(b),
        "a_keys": len(ga),
        "b_keys": len(gb),
        "matched": len(ga.keys() & gb.keys()),
        "changed": changed,
        "changed_dup_keys": repeated,
        "added": len(gb.keys() - ga.keys()),
        "removed": len(ga.keys() - gb.keys()),
        "a_dup_keys": sum(len(r) > 1 for r in ga.values()),
        "b_dup_keys": sum(len(r) > 1 for r in gb.values()),
    }
    return counts, shown, same, same_cell


def case(binary, seed, keep):
    rng = random.Random(seed)
    with tempfile.TemporaryDirectory() as scratch:
        at = pathlib.Path(keep or scratch)
        at.mkdir(parents=True, exist_ok=True)
        kinds = [".csv", ".csv", ".ndjson"] + ([".parquet"] * 2 if PARQUET else [])
        # Two files of one kind have the most ways of their own.
        kind = rng.choice(kinds)
        a, b = at / f"a{kind}", at / f"b{kind if rng.random() < 0.4 else rng.choice(kinds)}"
        trim, fold = rng.random() < 0.25, rng.random() < 0.25
        delimiter = rng.choice([",", ",", ",", ";"])
        keys, noise, respelt, names, rows_a, rows_b = make(rng, a, b, delimiter, fold)
        value = plain if respelt else lambda v: v
        tolerance = rng.choice([0, 0, 0, 0.5, 1])
        options = ["--trim"] * trim + ["--ignore-case"] * fold
        options += ["--tolerance", str(tolerance)] * bool(tolerance)
        options += ["-i", "noise"] * noise
        options += ["--delimiter", delimiter] * (delimiter != "," and ".csv" in (a.suffix, b.suffix))
        counts, shown, same, same_cell = model(names, rows_a, rows_b, trim, fold, tolerance)

        text = {a.suffix, b.suffix} == {".csv"}
        ways = [("auto", {}), ("turbo", {}), ("turbo", {"COMPARA_FUSED_JOIN": "1"})]
        ways += [("native", {}), ("sortmerge", {})] if text else []
        # An export lists every pair whole; a report the least keys, and of
        # each the cells that differ. They leave the columns by other ways, as
        # a stated budget does.
        most = rng.choice([None, 1, 3, 50])
        budget = ["--memory", "64M"] * (rng.random() < 0.4)
        first = None
        for engine, env in ways:
            # The fused join reads A as text.
            if env and (a.suffix == ".parquet" or trim or fold or tolerance):
                continue
            out = at / f"out-{engine}{len(env)}"
            command = [binary, "compare", a, b, "-k", ",".join(keys), "--engine", engine, *options, *budget]
            command += ["--json", at / "counts.json"]
            if most is None:
                command += ["--export-dir", out]
            else:
                command += ["-o", f"{out}.html", "--no-compress", "--max-rows", str(most)]
            run = subprocess.run(command, env={**os.environ, **env}, capture_output=True, text=True)
            said = f"seed {seed}, {engine} {env or ''} {' '.join(options + budget)} --max-rows {most} {a.name} {b.name}: "
            if run.returncode != (1 if counts["changed"] + counts["added"] + counts["removed"] else 0):
                return f"{said}exit {run.returncode}\n{run.stderr}"
            got = json.loads((at / "counts.json").read_text())
            for name, want in counts.items():
                if got["counts"][name] != want:
                    return f"{said}{name} is {got['counts'][name]}, not {want}"

            def tallied(changed):
                """What is wrong in the columns' tallies, by the pairs shown."""
                for i, column in enumerate(got["columns"]):
                    cells = [(x[i], y[i]) for x, y in changed.values()]
                    want = [
                        sum(not same_cell(x, y) for x, y in cells),
                        sum(not same_cell(x, y) and not y for x, y in cells),
                        sum(not same_cell(x, y) and not x for x, y in cells),
                    ]
                    if [column[n] for n in ("changed", "blanked", "filled")] != want:
                        return f"{said}{column} should be {want}"
                return None

            if most is not None:
                page = pathlib.Path(f"{out}.html").read_text()
                rows = json.loads(re.search(r'id="payload"[^>]*>(.*?)</script>', page, re.S)[1])
                rows = {"".join(key): [[i, value(p), value(q)] for i, p, q in cells] for *key, cells in rows["changed"]["rows"]}
                least = sorted(shown, key=lambda key: (key[:-1], key[-1]) if len(keys) > 1 else key)[:most]
                if list(rows) != least:
                    return f"{said}changed {list(rows)}, not {least}"
                if not tolerance:
                    for key, cells in rows.items():
                        x, y = shown[key]
                        want = [[i, p or None, q or None] for i, (p, q) in enumerate(zip(x, y)) if p != q]
                        if cells != want:
                            return f"{said}{key} is shown as {cells}, not {want}"
                    if wrong := tallied(shown):
                        return wrong
                first = first or (engine, rows)
                if rows != first[1]:
                    return f"{said}shows other rows than {first[0]}"
                continue
            with open(out / "changed.csv", newline="") as f:
                n = len(keys)
                lines = list(csv.reader(f))[1:]
                changed = {"".join(r[:n]): [tuple(map(value, r[n + k :: 2])) for k in (0, 1)] for r in lines}
            if changed.keys() != shown.keys():
                return f"{said}changed {sorted(changed)}, not {sorted(shown)}"
            for key, (x, y) in changed.items():
                xs, ys = shown[key]
                if not tolerance and (x, y) != tuple(map(tuple, (xs, ys))):
                    return f"{said}{key} is shown as {x} {y}, not {xs} {ys}"
                if tolerance and not (x in xs and y in ys and (len(xs) != len(ys) or not same(x, y))):
                    return f"{said}{key} is shown as {x} {y}, of {xs} {ys}"
            if wrong := tallied(changed):
                return wrong
            first = first or (engine, changed)
            if changed != first[1]:
                return f"{said}shows other rows than {first[0]}"
    return None


try:
    import pyarrow  # noqa: F401

    PARQUET = True
except ImportError:
    PARQUET = False


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("binary")
    ap.add_argument("--cases", type=int, default=400)
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--keep", help="write the case's files here and leave them")
    args = ap.parse_args()
    seed = args.seed if args.seed is not None else random.SystemRandom().randrange(1 << 40)
    binary = os.path.abspath(args.binary)
    with concurrent.futures.ThreadPoolExecutor(os.cpu_count()) as pool:
        wrong = [w for w in pool.map(lambda n: case(binary, seed + n, args.keep), range(args.cases)) if w]
    print(f"{args.cases} cases from seed {seed}, {len(wrong)} wrong" + ("" if PARQUET else " (no pyarrow: no Parquet)"))
    for w in wrong[:10]:
        print(w)
    sys.exit(bool(wrong))


if __name__ == "__main__":
    main()
