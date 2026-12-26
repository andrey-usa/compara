#!/usr/bin/env python3
"""check_parquet: random Parquet files, compared by compara and by its rules written out a second time.

    check_parquet.py --compara BIN [--cases 6000] [--seed 1] [--jobs N] [--keep DIR]

Each case is a side of one to four Parquet files, where each file has the
columns in an order of its own and may store one in a type of its own, against
a second side: a CSV or JSON file, a directory of CSV files, or Parquet files
again. compara compares them twice, with options and an engine drawn by chance,
and every number and row it gives is held to what `expected` works out from the
values written: the counts, the columns' numbers, and each cell of changed.csv,
added.csv and removed.csv.

The rules are those of docs/concepts/equal.md. They are written here from that
page and not from the engines, in other terms (`Fraction`, a regular
expression), so that a mistake would have to be made twice to pass.

A run of every case also fails when a kind of column that compara reads (READ)
was not met both equal and changed: a type dropped from KINDS, or one added to
the reader and not here, is a failure and not a gap nobody sees.

The same seed gives the same cases, and case N of seed S is case 0 of S+N. A
failure prints the command that runs it alone and keeps its files.

Needs pyarrow, which writes the files. It has no way to write a decimal as a
BYTE_ARRAY, or the types ENUM and BSON, so none of those is met here.
"""

import argparse
import collections
import csv
import datetime
import json
import math
import multiprocessing
import os
import random
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import uuid
from decimal import Decimal
from fractions import Fraction

import pyarrow as pa
import pyarrow.parquet as pq

READER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "engine", "turbo", "parquet.rs")

# What compara reads: for each way its reader writes a value as text (`enum
# Render`), the columns that take it, as `held_as` names them from a footer.
READ = {
    "Text": ["BYTE_ARRAY STRING", "BYTE_ARRAY JSON", "BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY"],
    "Bool": ["BOOLEAN"],
    "Int": ["INT32", "INT32 INT signed", "INT32 INT unsigned", "INT64", "INT64 INT unsigned"],
    "Float": ["FLOAT", "FIXED_LEN_BYTE_ARRAY FLOAT16"],
    "Double": ["DOUBLE"],
    "Decimal": ["INT32 DECIMAL", "INT64 DECIMAL", "FIXED_LEN_BYTE_ARRAY DECIMAL", "FIXED_LEN_BYTE_ARRAY DECIMAL wide"],
    "Date": ["INT32 DATE"],
    "Time": ["INT32 TIME milliseconds", "INT64 TIME microseconds", "INT64 TIME nanoseconds"],
    "Timestamp": ["INT96"]
    + [f"INT64 TIMESTAMP {u}{z}" for u in ("milliseconds", "microseconds", "nanoseconds") for z in ("", " UTC")],
    "Uuid": ["FIXED_LEN_BYTE_ARRAY UUID"],
}
# The encodings it reads, by the physical type, and the dictionary for each.
ENCODINGS = {
    "BOOLEAN": ["PLAIN", "RLE"],
    "INT32": ["PLAIN", "DELTA_BINARY_PACKED"],
    "INT64": ["PLAIN", "DELTA_BINARY_PACKED"],
    "INT96": ["PLAIN"],
    "FLOAT": ["PLAIN"],
    "DOUBLE": ["PLAIN"],
    "BYTE_ARRAY": ["PLAIN", "DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY"],
    "FIXED_LEN_BYTE_ARRAY": ["PLAIN", "DELTA_BYTE_ARRAY"],
}

# ---------------------------------------------------------------------------
# The rules: when two cells are equal
# ---------------------------------------------------------------------------

NUMBER = re.compile(r"[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d{1,9})?", re.ASCII)
INSTANT = re.compile(
    r"(?=.)(?P<date>\d{4}-\d\d-\d\d)?(?:(?(date)[ Tt])(?P<time>\d\d:\d\d)(?:(?P<seconds>:\d\d)(?:\.(?P<fraction>\d*))?)?)?(?:[Zz]|\+00:00)?",
    re.ASCII,
)


def number(text):
    """The exact value of a number's text, or None."""
    return Fraction(text) if NUMBER.fullmatch(text) else None


def instant(text):
    """A date, a time or both, whichever way it is written, or None. A time
    without seconds has none."""
    m = INSTANT.fullmatch(text)
    if not m or not (m["date"] or m["time"]):
        return None
    clock = m["time"] and m["time"] + (m["seconds"] or ":00")
    return m["date"], clock, (m["fraction"] or "").rstrip("0")


def as_read(text, options):
    """A cell under --trim and --ignore-case; nothing left of it is no value."""
    if text is None:
        return None
    text = text.strip() if options.trim else text
    return (text.lower() if options.ignore_case else text) or None


def differ(rule_a, a, rule_b, b, options):
    """Whether two cells, as `as_read` gives them, count as changed. A rule is
    what the cell's own file says of it: a number, an instant or text."""
    if a is None or b is None:
        return a is not b
    value = number if "number" in (rule_a, rule_b) else instant if "instant" in (rule_a, rule_b) else None
    if value and not (value is number and options.tolerance):
        x, y = value(a), value(b)
        if x is not None and y is not None:
            return x != y
    if options.tolerance and NUMBER.fullmatch(a.strip()) and NUMBER.fullmatch(b.strip()):
        x, y = float(a), float(b)
        if math.isfinite(x) and math.isfinite(y):
            return abs(x - y) > options.tolerance
    return a != b


# ---------------------------------------------------------------------------
# The kinds of column, and the values they hold
# ---------------------------------------------------------------------------

# A kind of column: the arrow type to write it as, the rule its cells compare
# by, and `store`, which takes a text and gives the value that stores it in
# this type and the text compara shows for that, or None where the type cannot
# hold it. Files that store one value in several types come from one text.
Kind = collections.namedtuple("Kind", "type rule store")

# What cells are made of. Every kind takes what it can hold of this list, so
# two files of unlike types often hold the same value.
TEXTS = """0 00 -0 1 01 +1 1.0 1e0 7 07 12 100 0.5 .5 1.5 1.50 -1 -2.5 12.5 1250 -1250 99999 1e10 1.5e22 1e-10 0.000001 -1.5e-7
    127 128 255 256 -128 -129 32767 32768 65535 -32768 2147483647 2147483648 4294967295 -2147483648
    9007199254740992 9007199254740993 9223372036854775807 9223372036854775808 18446744073709551615 -9223372036854775808
    12345678901234567890.12 12345678901234567890.13 39294.4375 -264467581048383.375 1.7e308 5e-324 NaN Infinity -Infinity nan
    2026-01-02 2026-01-03 1969-12-31 0001-01-01 9999-12-31 03:04:05 03:04:05.5 23:59:59.999999999 03:04
    2026-01-02T00:00:00 2026-01-02T00:00:00Z 2026-01-02T03:04:05 2026-01-02T03:04:05Z 2026-01-02T03:04:05.678
    2026-01-02T03:04:05.678901 2026-01-02T03:04:05.678901234Z 1969-12-31T23:59:59.999 1677-10-01T00:00:00
    0001-01-01T00:00:00 9999-12-31T00:00:00 9999-12-31T23:59:59.999999
    true false True TRUE a A é É 日本 {} [1,2] 0000000000001234 0000000001250.00 ABCDEFGHIJKLMNOP
    41424344-4546-4748-494a-4b4c4d4e4f50 41424344-4546-4748-494A-4B4C4D4E4F50 00000000-0000-0000-0000-000000000001""".split()
TEXTS += '2026-01-02 03:04:05|2026-01-02 03:04|2026-01-02 00:00:00.000| a|a | |x y|x,"y"|two\nlines|'.split("|")
TEXTS += ["9" * 38, "-" + "9" * 38, "1" + "0" * 38, "9" * 56 + "." + "9" * 20, "-" + "9" * 56 + "." + "9" * 19 + "8"]


def whole(low, high):
    def store(text):
        n = number(text)
        return (int(n), str(int(n))) if n is not None and n.denominator == 1 and low <= n <= high else None

    return store


def decimal(precision, scale):
    def store(text):
        n = number(text)
        units = None if n is None else n * 10**scale
        if units is None or units.denominator != 1 or abs(units) >= 10**precision:
            return None
        digits = str(abs(int(units))).zfill(scale + 1)
        cut = len(digits) - scale
        shown = ("-" if units < 0 else "") + digits[:cut] + ("." + digits[cut:] if scale else "")
        return Decimal(shown), shown

    return store


def floating(code, shown_as=None):
    """A float of the size `struct` calls `code`: the nearest one it has, shown
    in the fewest digits that read back as it, the even one of two as near.
    A half is shown by the digits of the single it is equal to."""

    def fits(value, code=shown_as or code):
        return struct.unpack(code, struct.pack(code, value))[0]

    def store(text):
        if text in ("NaN", "Infinity", "-Infinity"):
            return float(text), text
        if number(text) is None:
            return None
        try:
            value = fits(float(text), code)
        except OverflowError:
            return None
        if not value:
            return value, "0"
        written = next(t for n in range(17) if fits(float(t := f"{abs(value):.{n}e}")) == abs(value))
        digits, exponent = written.replace(".", "").split("e")
        # The point comes after so many digits: written out from -5 to 21.
        point = int(exponent) + 1
        if -6 < point <= 0:
            shown = "0." + "0" * -point + digits
        elif 0 < point <= 21:
            shown = digits[:point].ljust(point, "0") + ("." + digits[point:] if point < len(digits) else "")
        else:
            shown = digits[0] + ("." + digits[1:] if digits[1:] else "") + f"e{point - 1:+}"
        return value, "-" * (value < 0) + shown

    return store


def moment(places, date, time_of_day, utc=False):
    """An instant to `places` decimal places of a second, as units since 1970
    or since midnight; a date alone as days."""

    def store(text):
        parts = instant(text)
        if not parts or bool(parts[0]) != date or bool(parts[1]) != time_of_day or len(parts[2]) > places:
            return None
        day, clock, fraction = parts
        days = (datetime.date.fromisoformat(day) - datetime.date(1970, 1, 1)).days if date else 0
        if not time_of_day:
            return days, day
        hours, minutes, seconds = map(int, clock.split(":"))
        units = ((days * 24 + hours) * 60 + minutes) * 60 + seconds
        units = units * 10**places + int(fraction.ljust(places, "0") or 0)
        if not -(2**63) <= units < 2**63:
            return None
        shown = (day + "T" if date else "") + clock + ("." + fraction if fraction else "") + ("Z" if utc else "")
        return units, shown

    return store


def words(length=None):
    return lambda text: (text, text or None) if length in (None, len(text.encode())) else None


def json_text(text):
    try:
        json.loads(text)
    except ValueError:
        return None
    return text, text


def truth(text):
    return (text == "true", text) if text in ("true", "false") else None


def uuid_of(text):
    groups = re.fullmatch(r"[\da-fA-F]{8}(-[\da-fA-F]{4}){3}-[\da-fA-F]{12}", text, re.ASCII)
    return groups and (uuid.UUID(text).bytes, text.lower())


KINDS = [
    Kind(pa.string(), "text", words()),
    Kind(pa.binary(), "text", words()),
    Kind(pa.large_string(), "text", words()),
    Kind(pa.json_(), "text", json_text),
    Kind(pa.bool_(), "text", truth),
    Kind(pa.uuid(), "text", uuid_of),
    # No file says so, but every value of this one is missing.
    Kind(pa.null(), "text", lambda text: (None, None)),
    Kind(pa.float16(), "number", floating("e", "f")),
    Kind(pa.float32(), "number", floating("f")),
    Kind(pa.float64(), "number", floating("d")),
    Kind(pa.date32(), "instant", moment(0, True, False)),
    Kind(pa.time32("ms"), "instant", moment(3, False, True)),
    Kind(pa.time64("us"), "instant", moment(6, False, True)),
    Kind(pa.time64("ns"), "instant", moment(9, False, True)),
]
KINDS += [Kind(pa.binary(n), "text", words(n)) for n in (1, 2, 3, 10, 16)]
KINDS += [Kind(getattr(pa, f"int{b}")(), "number", whole(-(2 ** (b - 1)), 2 ** (b - 1) - 1)) for b in (8, 16, 32, 64)]
KINDS += [Kind(getattr(pa, f"uint{b}")(), "number", whole(0, 2**b - 1)) for b in (8, 16, 32, 64)]
KINDS += [
    Kind((pa.decimal128 if p <= 38 else pa.decimal256)(p, s), "number", decimal(p, s))
    for p, s in ((2, 1), (4, 0), (9, 2), (18, 3), (16, 0), (23, 2), (38, 0), (38, 10), (39, 0), (76, 20))
]
KINDS += [
    Kind(pa.timestamp(unit, zone), "instant", moment(places, True, True, bool(zone)))
    for unit, places in (("ms", 3), ("us", 6), ("ns", 9))
    for zone in (None, "UTC")
]


# ---------------------------------------------------------------------------
# The files
# ---------------------------------------------------------------------------

# A cell as its file has it: the rule it compares by, the text it shows (None
# for no value), and what the footer says of its column.
Cell = collections.namedtuple("Cell", "rule text held")


def held_as(column):
    """What a footer says of a column, in as many words as set how it reads."""
    logical = column.logical_type
    says = {"NONE": "", "UNKNOWN": " missing"}.get(logical.type, " " + logical.type)
    if logical.type in ("INT", "TIME", "TIMESTAMP"):
        said = json.loads(logical.to_json())
        if logical.type == "INT":
            says += " signed" if said["isSigned"] else " unsigned"
        else:
            says += " " + said["timeUnit"] + (" UTC" if said["isAdjustedToUTC"] else "")
    if logical.type == "DECIMAL" and column.length > 16:
        says += " wide"
    return column.physical_type + says


def array(stored, kind):
    if isinstance(kind.type, (pa.TimestampType, pa.Time32Type, pa.Time64Type)):
        return pa.array(stored, pa.int32() if kind.type.bit_width == 32 else pa.int64()).cast(kind.type)
    return pa.array(stored, kind.type)


def write_parquet(rng, path, names, kinds, rows, int96):
    """Writes rows of stored values, laid out by chance; gives what the footer
    says of each column, and the encodings met."""
    arrays = [array([row[i] for row in rows], kind) for i, kind in enumerate(kinds)]
    fields = [
        pa.field(name, kind.type, nullable=pa.types.is_null(kind.type) or bool(a.null_count) or rng.random() < 0.5)
        for name, kind, a in zip(names, kinds, arrays)
    ]
    options = {
        "store_decimal_as_integer": rng.random() < 0.5,
        "use_deprecated_int96_timestamps": int96,
        "data_page_version": rng.choice(["1.0", "2.0"]),
        "compression": rng.choice(["none", "snappy", "zstd", "gzip", "lz4"]),
        "row_group_size": rng.choice([1, 2, 3, 5, 1000]),
        # Pages of a few rows: a page is ended once it is past its size.
        "data_page_size": rng.choice([1, 1 << 20]),
        "write_batch_size": rng.choice([1, 3, 1024]),
    }
    table = pa.Table.from_arrays(arrays, schema=pa.schema(fields))
    # A delta encoding is asked for by the physical type, which the writer
    # settles: a table of no rows says it.
    sink = pa.BufferOutputStream()
    pq.write_table(table.slice(0, 0), sink, **options)
    schema = pq.ParquetFile(sink.getvalue()).schema
    dictionary = [name for name in names if rng.random() < 0.4]
    options["use_dictionary"] = [
        n for i, n in enumerate(names) if n in dictionary and schema.column(i).physical_type != "BOOLEAN"
    ]
    options["column_encoding"] = {
        name: rng.choice(ENCODINGS[schema.column(i).physical_type])
        for i, name in enumerate(names)
        if name not in options["use_dictionary"]
    }
    pq.write_table(table, path, **options)
    encoded = {
        (schema.column(i).physical_type, options["column_encoding"].get(n, "dictionary")) for i, n in enumerate(names)
    }
    return [held_as(schema.column(i)) for i in range(len(names))], encoded if rows else set()


def in_utc(kind):
    return isinstance(kind.type, pa.TimestampType) and kind.type.tz is not None


def shown(kind, text):
    stored = kind.store(text)
    return stored and stored[1]


def parquet_side(rng, folder, keys, names, kinds, like):
    """A directory of Parquet files with these keys. `kinds` is each column's
    kind in every file, or None for each file to have its own. `like` has the
    other side's rows, whose values are stored again where a kind can."""
    os.mkdir(folder)
    cuts = sorted(rng.randint(0, len(keys)) for _ in range(rng.randint(0, 3)))
    side, encoded = {}, set()
    for part, (start, end) in enumerate(zip([0, *cuts], [*cuts, len(keys)])):
        mine = keys[start:end]
        own = kinds or [rng.choice(KINDS) for _ in names]
        # Every timestamp of the file, or none: and an INT96 has no zone.
        int96 = rng.random() < 0.3 and not any(map(in_utc, own))
        # A key goes by its text, so a file may store it as any type that
        # shows each one as it is.
        fit = [k for k in KINDS if not (int96 and in_utc(k)) and all(shown(k, key) == key for key in mine)]
        key_kind = rng.choice(fit) if mine else KINDS[0]
        missing = [rng.choice([0, 0, 0.1, 0.5]) for _ in names]
        rows, cells = [], []
        for key in mine:
            row = []
            for i, kind in enumerate(own):
                there = like[key][i].text if key in like and rng.random() < 0.7 else None
                again = there is not None and kind.store(there)
                row.append((None, None) if rng.random() < missing[i] else again or rng.choice(HOLDS[id(kind)]))
            rows.append([key_kind.store(key)[0], *(stored for stored, _ in row)])
            cells.append([text for _, text in row])
        # A file has the columns in an order of its own; they go by their names.
        order = rng.sample(range(len(names) + 1), len(names) + 1)
        mixed = [[row[i] for i in order] for row in (["id", *names], [key_kind, *own], *rows)]
        held, met = write_parquet(rng, f"{folder}/{part}.parquet", mixed[0], mixed[1], mixed[2:], int96)
        held = [held[order.index(i)] for i in range(len(order))]
        encoded |= met
        for key, texts in zip(mine, cells):
            side[key] = [Cell(kind.rule, text, h) for kind, text, h in zip(own, texts, held[1:])]
    return side, encoded


# What of TEXTS each kind can hold.
HOLDS = {id(kind): [stored for text in TEXTS if (stored := kind.store(text))] for kind in KINDS}


def another(rng, text):
    """What another file may have where this one shows `text`: the same, the
    same value written another way, or another value."""
    chance = rng.random()
    if text is None:
        return None if chance < 0.7 else rng.choice(TEXTS)
    if chance < 0.35:
        return text
    if chance < 0.45:
        return rng.choice([None, *TEXTS])
    ways = [text.lower(), text.upper(), text.strip(), text + " ", " " + text, text[1:], text[:-1]]
    if number(text) is not None:
        sign, digits = ("-", text[1:]) if text[0] == "-" else ("", text.lstrip("+"))
        ways += [sign + "0" + digits, sign + (digits.lstrip("0") or "0"), text + ("0" if "." in text else ".0")]
        if "e" not in text.lower():
            ways += [text + "e0", text + "E+0", f"{Decimal(text) * 10:f}e-1", f"{Decimal(text) + Decimal('0.0005'):f}"]
        ways.append(f"{float(text)!r}")
    if instant(text):
        bare = re.sub(r"[Zz]$", "", text)
        ways += [text.replace("T", " "), bare, bare + "Z", bare + "+00:00", bare + "+01:00", bare + "0"]
        ways += [bare + ".000", bare + " 00:00:00", re.sub(r":\d\d(\.\d+)?$", "", bare)]
    return rng.choice(ways)


# What JSON writes with no quotes: as it stands, that is a cell's text.
JSON_BARE = re.compile(r"-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?|true|false", re.ASCII)


def text_side(rng, folder, keys, names, like, form):
    """The other side as a CSV or JSON file, or a directory of CSV files."""
    side = {}
    for key in keys:
        texts = [another(rng, cell.text) for cell in like[key]] if key in like else [rng.choice(TEXTS) for _ in names]
        side[key] = [Cell("text", text or None, None) for text in texts]
    header = ["id", *names]
    order = rng.sample(range(len(header)), len(header))
    rows = [[key, *(cell.text for cell in side[key])] for key in keys]
    if form == "json":
        with open(folder + ".ndjson", "w", encoding="utf-8") as f:
            for row in rows:
                members = []
                for i in order:
                    value = json.dumps(row[i], ensure_ascii=rng.random() < 0.5)
                    if i and row[i] and JSON_BARE.fullmatch(row[i]) and rng.random() < 0.5:
                        value = row[i]
                    # A name may be left out where it has no value, but a name
                    # that no row has is no column.
                    if row[i] is not None or row is rows[0] or rng.random() < 0.5:
                        members.append(f"{json.dumps(header[i])}:{value}")
                f.write("{" + ",".join(members) + "}\n")
        return side, folder + ".ndjson"
    middle = len(rows) // 2
    parts = [rows] if form == "csv" else [rows[:middle], rows[middle:]]
    paths = [folder + ".csv"] if form == "csv" else [f"{folder}/{n}.csv" for n in range(2)]
    if form != "csv":
        os.mkdir(folder)
    quoting = rng.choice([csv.QUOTE_MINIMAL, csv.QUOTE_ALL])
    for path, part in zip(paths, parts):
        with open(path, "w", encoding="utf-8", newline="") as f:
            out = csv.writer(f, lineterminator="\n", quoting=quoting)
            out.writerow([header[i] for i in order])
            out.writerows([["" if row[i] is None else row[i] for i in order] for row in part])
    return side, paths[0] if form == "csv" else folder


# ---------------------------------------------------------------------------
# A case
# ---------------------------------------------------------------------------

KEYS = [
    lambda n: f"k{n:03}",
    lambda n: f"{n + 100}",
    lambda n: f"{n + 10}.50",
    lambda n: f"{datetime.date(2026, 1, 1) + datetime.timedelta(n)}",
    lambda n: f"2026-01-02T03:{n:02}:05",
    lambda n: f"2026-01-02T03:04:{n:02}.5Z",
    lambda n: str(uuid.UUID(int=n << 60 | n)),
]


def expected(a, b, names, options):
    """What compara has to say of two sides, each its rows by their keys."""
    a = {as_read(key, options): [c._replace(text=as_read(c.text, options)) for c in row] for key, row in a.items()}
    b = {as_read(key, options): [c._replace(text=as_read(c.text, options)) for c in row] for key, row in b.items()}
    said = {name: {"changed": 0, "blanked": 0, "filled": 0} for name in names}
    changed, met = [], collections.Counter()
    for key in sorted(a.keys() & b.keys()):
        row, some = {"id": key}, False
        for name, x, y in zip(names, a[key], b[key]):
            row[f"{name} (A)"], row[f"{name} (B)"] = x.text or "", y.text or ""
            differs = differ(x.rule, x.text, y.rule, y.text, options)
            some |= differs
            said[name]["changed"] += differs
            said[name]["blanked"] += differs and y.text is None
            said[name]["filled"] += differs and x.text is None
            for cell in (x, y):
                if x.text is not None and y.text is not None and cell.held:
                    met[cell.held, "changed" if differs else "equal"] += 1
        if some:
            changed.append(row)
    alone = [
        [{"id": key, **{n: c.text or "" for n, c in zip(names, side[key])}} for key in sorted(side.keys() - other.keys())]
        for side, other in ((b, a), (a, b))
    ]
    counts = {"a_rows": len(a), "b_rows": len(b), "matched": len(a.keys() & b.keys()), "changed": len(changed)}
    counts |= {"added": len(alone[0]), "removed": len(alone[1])}
    return {"counts": counts, "columns": said, "changed.csv": changed, "added.csv": alone[0], "removed.csv": alone[1]}, met


def run(compara, folder, a, b, options):
    """compara's answer in the shape of `expected`'s, the command, and what it
    said if it gave none."""
    out = f"{folder}/out"
    shutil.rmtree(out, ignore_errors=True)
    command = [compara, "compare", a, b, "-k", "id", "--engine", options.engine, "--threads", str(options.threads)]
    command += ["--trim"] * options.trim + ["--ignore-case"] * options.ignore_case
    command += ["--tolerance", str(options.tolerance)] * bool(options.tolerance) + ["--memory", "64M"] * options.memory
    command += ["--export-dir", out, "--json", f"{folder}/answer.json"]
    done = subprocess.run(command, capture_output=True, text=True, errors="replace", timeout=60)
    if done.returncode not in (0, 1):
        return None, command, f"exit {done.returncode}: {done.stderr.strip()[-400:]}"
    with open(f"{folder}/answer.json", encoding="utf-8") as f:
        said = json.load(f)
    got = {"counts": {k: said["counts"][k] for k in ("a_rows", "b_rows", "matched", "changed", "added", "removed")}}
    got["columns"] = {c["name"]: {k: c[k] for k in ("changed", "blanked", "filled")} for c in said["columns"]}
    for name in ("changed.csv", "added.csv", "removed.csv"):
        with open(f"{out}/{name}", encoding="utf-8", newline="") as f:
            got[name] = list(csv.DictReader(f))
    if done.returncode != int(any(got["counts"][k] for k in ("changed", "added", "removed"))):
        return None, command, f"exit {done.returncode} for {got['counts']}"
    return got, command, None


def unlike(want, got):
    """The first few places where two answers are not the same."""
    lines = [
        f"{part}: expected {want[part]}, compara says {got[part]}"
        for part in ("counts", "columns")
        if want[part] != got[part]
    ]
    for name in ("changed.csv", "added.csv", "removed.csv"):
        ours, theirs = ({row["id"]: row for row in rows} for rows in (want[name], got[name]))
        for key in sorted(ours.keys() | theirs.keys()):
            x, y = ours.get(key), theirs.get(key)
            if x and y:
                x, y = ({k: row.get(k) for k in x if x[k] != y.get(k)} for row in (x, y))
            if x != y:
                lines.append(f"{name}, {key}: expected {x}, compara has {y}")
        if want[name] != got[name] and ours == theirs:
            lines.append(f"{name}: the same rows, not in the order of their keys")
    return lines[:8]


def case(work):
    """One case: what went wrong (None for nothing), and what it covered."""
    compara, seed, keep = work
    rng = random.Random(seed)
    folder = tempfile.mkdtemp(prefix=f"case-{seed}-", dir=keep)
    names = [f"c{i}" for i in range(rng.randint(1, 5))]
    key = rng.choice(KEYS)
    keys = [key(n) for n in rng.sample(range(40), rng.randint(0, 30))]
    others = [k for k in keys if rng.random() < 0.9] + [key(40 + n) for n in range(rng.randint(0, 3))]
    rng.shuffle(others)
    # Every file alike, as most tables are: two such sides take the columnar
    # path, which files of unlike types never do.
    kinds = [rng.choice(KINDS) for _ in names] if rng.random() < 0.4 else None
    p, encoded = parquet_side(rng, f"{folder}/p", keys, names, kinds, {})
    form = rng.choice(["csv", "json", "csv parts", "parquet", "parquet"])
    if form == "parquet":
        q, more = parquet_side(rng, f"{folder}/q", others, names, kinds, p)
        encoded |= more
        q_path = f"{folder}/q"
    else:
        # A file of no rows says no columns in JSON.
        others = others or [key(40)]
        q, q_path = text_side(rng, f"{folder}/q", others, names, p, form)
    wrong, met = None, collections.Counter()
    for engine in ("auto", "turbo"):
        options = argparse.Namespace(
            engine=engine,
            threads=rng.choice([1, 2, 4]),
            trim=rng.random() < 0.3,
            ignore_case=rng.random() < 0.3,
            tolerance=rng.choice([0, 0, 0, 0.001, 2]),
            memory=rng.random() < 0.2,
        )
        sides = [(p, f"{folder}/p"), (q, q_path)]
        rng.shuffle(sides)
        (a, a_path), (b, b_path) = sides
        want, seen = expected(a, b, names, options)
        got, command, why = run(compara, folder, a_path, b_path, options)
        if got != want:
            wrong = (seed, " ".join(command), [why] if why else unlike(want, got))
            break
        met += seen
    if not wrong:
        shutil.rmtree(folder)
    return wrong, met, encoded


def not_met(met, encoded):
    """The kinds and encodings compara reads that no case covered."""
    with open(READER, encoding="utf-8") as f:
        render = re.search(r"^enum Render \{\n(.*?)^\}", f.read(), re.M | re.S)
    variants = re.findall(r"^    (\w+)[,{ ]", render[1], re.M) if render else []
    out = [
        f"`Render::{v}` of src/engine/turbo/parquet.rs: add it to READ, and what writes it to KINDS"
        for v in variants
        if v not in READ
    ]
    if not variants or set(READ) - set(variants):
        out.append(
            f"`enum Render` of src/engine/turbo/parquet.rs has {variants or 'no variant found'}, READ has {list(READ)}"
        )
    out += [
        f"a column of {held}, {how}"
        for kinds in READ.values()
        for held in kinds
        for how in ("equal", "changed")
        if not met[held, how]
    ]
    pairs = [(t, e) for t, encodings in ENCODINGS.items() for e in [*encodings, *["dictionary"] * (t != "BOOLEAN")]]
    return out + [f"{t} pages encoded as {e}" for t, e in pairs if (t, e) not in encoded]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--compara", required=True, help="the program to check")
    parser.add_argument("--cases", type=int, default=6000)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--jobs", type=int, default=os.cpu_count())
    parser.add_argument("--keep", help="where to leave the files of a case that fails (default: a new temporary directory)")
    args = parser.parse_args()
    keep = os.path.abspath(args.keep or tempfile.mkdtemp(prefix="check-parquet-"))
    os.makedirs(keep, exist_ok=True)
    start = time.monotonic()
    failed, met, encoded, done = [], collections.Counter(), set(), 0
    work = [(os.path.abspath(args.compara), args.seed + n, keep) for n in range(args.cases)]
    with multiprocessing.Pool(args.jobs) as pool:
        for wrong, seen, how in pool.imap_unordered(case, work, chunksize=8):
            done += 1
            met += seen
            encoded |= how
            if wrong:
                failed.append(wrong)
                if len(failed) == 5:
                    break
    for seed, command, lines in failed:
        print(f"case {seed}: {command}", *(f"  {line}" for line in lines), sep="\n")
        print(f"  again: python3 scripts/check_parquet.py --compara {args.compara} --seed {seed} --cases 1 --keep {keep}")
    # Fewer cases than these leave a kind out by chance.
    left_out = not_met(met, encoded) if done >= 2000 else []
    for line in left_out:
        print(f"no case had {line}")
    print(
        f"{done} cases from seed {args.seed}, {sum(met.values())} cells of Parquet files against another: "
        f"{len(failed)} wrong or refused, {len(left_out)} kinds left out, {time.monotonic() - start:.0f} s"
    )
    if (failed or left_out) and os.environ.get("GITHUB_ACTIONS"):
        seed, first = args.seed, f"no case had {(left_out or [''])[0]}"
        if failed:
            seed, first = failed[0][0], f"case {failed[0][0]}: {' '.join(failed[0][2][0].split())}"
        again = f"python3 scripts/check_parquet.py --compara target/release/compara --seed {seed}"
        print(f"::error title=check_parquet::{first}. Run it: {again}")
    sys.exit(1 if failed or left_out else 0)


if __name__ == "__main__":
    main()
