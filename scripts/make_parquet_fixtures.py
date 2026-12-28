#!/usr/bin/env python3
"""Writes the small files the format readers' tests are held to.

compara's Parquet reader decodes its own pages, so the tests
have to cover what a page can actually be: plain and dictionary encodings, the
version-2 delta encodings, five compression codecs, several row groups, nulls,
and the typed columns that have to be rendered as text before they can be
compared. Those are all *writer* choices, which is why these are written by
pyarrow rather than by this project -- a reader tested only against files its own
writer produced tests nothing.

The same 300-row table is written as CSV, TSV and newline-delimited JSON too, so a
test can assert the thing that actually matters: the comparison returns the same
counts whichever format each side arrives in.

The output is committed, because the tests must run without pyarrow installed.
Regenerate with:

    pip install pyarrow
    python3 scripts/make_parquet_fixtures.py tests/fixtures/formats
"""
import csv
import datetime as dt
import decimal
import json
import os
import random
import struct
import sys
import uuid

ROWS = 300


def sides():
    """Two versions of one table, with a known drift between them.

    B changes one column in every fourth row, blanks one value, drops a row, adds
    a row and repeats a key, so the counts a test asserts are not all zero and
    each of them is reached by a different path through the engine.
    """
    a = {
        "id": [f"K-{i:04d}" for i in range(ROWS)],
        "status": [["open", "closed", "pending", "settled"][i % 4] for i in range(ROWS)],
        "amount": [f"{i * 3}.{i % 100:02d}" for i in range(ROWS)],
        "note": ["" if i % 7 == 0 else f"line {i}" for i in range(ROWS)],
        "maybe": [None if i % 5 == 0 else f"v{i % 11}" for i in range(ROWS)],
    }
    b = {k: list(v) for k, v in a.items()}
    for i in range(ROWS):
        if i % 4 == 0:
            b["status"][i] = "reversed"
        if i % 50 == 0:
            b["amount"][i] = ""
    # A row only in B, then a key repeated within B.
    for column, extra in (("id", "K-9000"), ("status", "open"), ("amount", "1.00"),
                          ("note", "added"), ("maybe", "v1")):
        b[column].append(extra)
    for column in b:
        b[column].append(b[column][0])
    # A row only in A.
    for column in a:
        a[column].append("K-9999" if column == "id" else "only-in-a")
    return a, b


def word_sides():
    """Two versions of a table of word-sized columns.

    B changes some value in every column on its own rows, nulls some and fills
    others (a null against a 0 among them), writes -0.0 where A has 0.0 and NaN
    where A has NaN (both the same value as text), and has one row A lacks,
    lacks one A has, and repeats a key.
    """
    rows = 400
    nan, inf = float("nan"), float("inf")
    base = dt.datetime(2026, 1, 1)
    a = {
        "id": [10_000_000_000 + i for i in range(rows)],
        "name": [None if i % 37 == 0 else f"n{i % 50}" for i in range(rows)],
        "flag": [None if i % 23 == 0 else i % 3 == 0 for i in range(rows)],
        "small": [(i * 7919) % 2001 - 1000 for i in range(rows)],
        "level": [i % 5 for i in range(rows)],
        "count": [None if i % 11 == 0 else i * 1_000_003 - 2**40 for i in range(rows)],
        "wide": [(i * 2_654_435_761) % 2**32 for i in range(rows)],
        "ratio": [[0.0, nan, inf, -inf, None][i] if i < 5 else (i - 200) / 8 for i in range(rows)],
        "single": [[0.0, nan][i] if i < 2 else (i % 40) / 4 for i in range(rows)],
        "day": [dt.date(1969, 12, 1) + dt.timedelta(days=i * 13) for i in range(rows)],
        "at_ms": [base + dt.timedelta(milliseconds=i * 1_001) for i in range(rows)],
        "at_us": [None if i % 17 == 0 else base + dt.timedelta(microseconds=i * 999_999)
                  for i in range(rows)],
        "at_ns": [base + dt.timedelta(seconds=i * 61) for i in range(rows)],
        "clock": [dt.time(i % 24, i % 60, i % 60, (i * 1000) % 1_000_000) for i in range(rows)],
        "money": [None if i % 19 == 0 else decimal.Decimal(i * 1001 - 200_000) / 100
                  for i in range(rows)],
    }
    b = {k: list(v) for k, v in a.items()}
    b["ratio"][0], b["single"][0] = -0.0, -0.0  # the same value as 0.0
    b["ratio"][1], b["single"][1] = nan, nan     # NaN reads as NaN either way
    changes = {
        "name": lambda i, v: None if i % 41 == 0 else v,
        "flag": lambda i, v: (not v) if v is not None and i % 29 == 0 else v,
        "small": lambda i, v: v + 1 if i % 31 == 0 else v,
        # A null against a zero, both ways round: equal words, unequal cells.
        "level": lambda i, v: None if i % 89 == 0 else (v + 1) % 5 if i % 43 == 0 else v,
        "count": lambda i, v: 0 if v is None and i % 22 == 0 else v,
        "wide": lambda i, v: (v + 2**31) % 2**32 if i % 47 == 0 else v,
        "ratio": lambda i, v: v + 0.25 if i > 4 and i % 13 == 0 else v,
        "single": lambda i, v: v + 0.5 if i > 1 and i % 53 == 0 else v,
        "day": lambda i, v: v + dt.timedelta(days=1) if i % 59 == 0 else v,
        "at_ms": lambda i, v: v + dt.timedelta(milliseconds=1) if i % 61 == 0 else v,
        "at_us": lambda i, v: None if i % 67 == 0 else v,
        "at_ns": lambda i, v: v + dt.timedelta(microseconds=1) if i % 71 == 0 else v,
        "clock": lambda i, v: dt.time(v.hour, v.minute, v.second) if i % 73 == 0 else v,
        "money": lambda i, v: v + decimal.Decimal("0.01") if v is not None and i % 79 == 0 else v,
    }
    for column, change in changes.items():
        b[column] = [change(i, v) for i, v in enumerate(b[column])]
    # A row only in B, a key B repeats, and a row only in A.
    for column in b:
        b[column].append(99_999_999_999 if column == "id" else b[column][7])
        b[column].append(b[column][3])
        del b[column][5]
    return a, b


def uuid_sides():
    """A pair keyed by a UUID, with a UUID of few values and nulls beside it.

    A UUID is stored as 16 bytes, and some here are bytes that would read as
    something else if they were taken for text: spaces, which --trim takes
    away, letters that differ only in case, and numbers a small --tolerance
    apart. B changes `ref` between those in some rows, drops a row, adds one
    and repeats a key.
    """
    as_text = [b" " * 16, b"ABCDEFGHIJKLMNOP", b"abcdefghijklmnop", b"0000000000000.10",
               b"0000000000000.20", b"  padded  value ", b"padded  value   "]
    ids = as_text + [bytes(16), b"\xff" * 16, bytes(15) + b"\x01"]
    ids += [((i * 0x9E3779B97F4A7C15F39CC0605CEDC835) % 2**128).to_bytes(16, "big")
            for i in range(1, 111)]
    a = {
        "id": ids,
        "ref": [None if i % 11 == 0 else as_text[i % 7] for i in range(len(ids))],
        "n": list(range(len(ids))),
    }
    b = {k: list(v) for k, v in a.items()}
    for i in range(0, len(ids), 3):
        b["ref"][i] = None if i % 9 == 0 else as_text[(i + 1) % 7]
    for column, extra in (("id", b"added in B only."), ("ref", as_text[0]), ("n", 500)):
        b[column] += [extra, b[column][3]]
        del b[column][5]
    return a, b


def long_sides():
    """A pair of decimals of more bytes than a word has, both signs of them,
    and of fixed-length bytes, each with nulls, and one of each to key by.

    The bytes are text that --trim and --ignore-case change, and the decimals
    drift by what a small --tolerance lets pass and by more. B drops a row, adds
    one and repeats a key.
    """
    dec = decimal.Decimal
    as_text = [b"abcdefghij0123456789", b"ABCDEFGHIJ0123456789", b"  abcdefghij01234567",
               b"abcdefghij01234567  ", b" " * 20, b"\xff\x00" * 10]
    rows = range(120)
    sign = lambda i: -1 if i % 2 else 1
    a = {
        "id": list(rows),
        "nine": [None if i % 13 == 0 else sign(i) * dec(10**17 + i * 7919).scaleb(-2) for i in rows],
        "sixteen": [None if i % 11 == 0 else sign(i) * dec(i % 9 * 10**(i % 38)).scaleb(-6)
                    for i in rows],
        "whole": [sign(i) * dec(10**37 + i % 5) for i in rows],
        "wide": [None if i % 17 == 0 else sign(i) * dec(10**(i % 76) + i).scaleb(-10) for i in rows],
        "hash": [None if i % 7 == 0 else as_text[i % 6] for i in rows],
        "code": [bytes([i]) + b"-of-twenty-bytes-abc"[1:] for i in rows],
        "key": [sign(i) * dec(i * 10**20 + i).scaleb(-6) for i in rows],
    }
    b = {k: list(v) for k, v in a.items()}
    for i in range(0, 120, 4):
        for name, by in (("nine", "0.25"), ("sixteen", "0.000001"), ("whole", "1"), ("wide", "0.5")):
            by = dec(by) * (1 if i % 8 else 3)
            b[name][i] = None if i % 20 == 0 else by if b[name][i] is None else b[name][i] + by
        b["hash"][i] = as_text[(i + 1) % 6]
    for column in b:
        b[column].append({"id": 999, "code": b"added in B only.1234",
                          "key": dec("-0.000001")}.get(column, b[column][7]))
        b[column].append(b[column][3])
        del b[column][5]
    return a, b


def shortest(value, text=None):
    """A float as the ports render it: the shortest digits that read back the
    same, laid out the way JavaScript's number-to-string does it.

    The rule has to be stated somewhere, because "the shortest round trip" does
    not say whether 1e-10 is written out in full. Every port implements this one,
    so a float column compares equal across all of them. `text` is a spelling
    to take the digits from in place of Python's own.
    """
    if value != value or value in (float("inf"), float("-inf")):
        return {float("inf"): "Infinity", float("-inf"): "-Infinity"}.get(value, "NaN")
    if value == 0:
        return "0"
    text = text.lstrip("-") if text else repr(abs(value))
    if "e" in text:
        digits, exponent = text.split("e")
        exponent = int(exponent)
    else:
        digits, exponent = text, 0
    digits = digits.replace(".", "").rstrip("0") or "0"
    point = (text.split("e")[0].find(".") if "." in text else len(text.split("e")[0]))
    n = point + exponent
    k = len(digits)
    sign = "-" if value < 0 else ""
    if k <= n <= 21:
        return sign + digits + "0" * (n - k)
    if 0 < n <= 21:
        return sign + digits[:n] + "." + digits[n:]
    if -6 < n <= 0:
        return sign + "0." + "0" * -n + digits
    tail = digits[0] + ("." + digits[1:] if k > 1 else "")
    return f"{sign}{tail}e{'+' if n > 0 else '-'}{abs(n - 1)}"


def write_csv(path, table, delimiter=","):
    with open(path, "w", newline="") as fh:
        out = csv.writer(fh, delimiter=delimiter, lineterminator="\n")
        out.writerow(table.keys())
        for row in zip(*table.values()):
            out.writerow(["" if v is None else v for v in row])


def write_ndjson(path, table):
    names = list(table)
    with open(path, "w") as fh:
        for row in zip(*table.values()):
            fh.write(json.dumps(dict(zip(names, row))) + "\n")


def main(argv):
    import pyarrow as pa
    import pyarrow.parquet as pq

    out_dir = argv[0] if argv else "tests/fixtures/formats"
    os.makedirs(out_dir, exist_ok=True)
    a, b = sides()
    written = []

    def record(path):
        written.append(path)
        return path

    write_csv(record(os.path.join(out_dir, "a.csv")), a)
    write_csv(record(os.path.join(out_dir, "b.csv")), b)
    write_csv(record(os.path.join(out_dir, "a.tsv")), a, delimiter="\t")
    write_csv(record(os.path.join(out_dir, "b.tsv")), b, delimiter="\t")
    write_ndjson(record(os.path.join(out_dir, "a.ndjson")), a)
    write_ndjson(record(os.path.join(out_dir, "b.ndjson")), b)

    table_a, table_b = pa.table(a), pa.table(b)

    def write(name, table, data_page_version="1.0", **kwargs):
        # Said, not left to pyarrow: its default was 1.0 and is 2.0 since 27.
        pq.write_table(table, record(os.path.join(out_dir, name)),
                       data_page_version=data_page_version, **kwargs)

    # One file per writer decision the reader has to survive.
    write("a_dict_snappy.parquet", table_a, compression="snappy", use_dictionary=True)
    write("b_dict_snappy.parquet", table_b, compression="snappy", use_dictionary=True)
    write("a_plain_none.parquet", table_a, compression="none", use_dictionary=False)
    write("a_dict_gzip.parquet", table_a, compression="gzip", use_dictionary=True)
    write("a_plain_zstd.parquet", table_a, compression="zstd", use_dictionary=False)
    write("a_plain_lz4.parquet", table_a, compression="lz4", use_dictionary=False)
    # Version 2 pages with the delta encodings, which are a different decoder.
    write("a_delta_v2.parquet", table_a, compression="none", use_dictionary=False,
          version="2.6", data_page_version="2.0",
          column_encoding={"id": "DELTA_BYTE_ARRAY", "status": "DELTA_LENGTH_BYTE_ARRAY",
                           "amount": "DELTA_BYTE_ARRAY", "note": "DELTA_LENGTH_BYTE_ARRAY",
                           "maybe": "DELTA_BYTE_ARRAY"})
    # Version 2 pages as pyarrow writes them by default since 27: dictionary
    # pages and snappy, a page left uncompressed where that saves nothing. And
    # plain values under zstd, and under snappy where most pages save too little
    # to be compressed, several row groups of each.
    write("a_dict_v2.parquet", table_a, compression="snappy", use_dictionary=True,
          data_page_version="2.0")
    write("a_plain_v2.parquet", table_a, compression="zstd", use_dictionary=False,
          data_page_version="2.0", row_group_size=64)
    write("a_mostly_raw_v2.parquet", table_a, compression="snappy", use_dictionary=False,
          data_page_version="2.0", row_group_size=64, min_compression_savings=0.6)
    # The same two encodings on version-1 pages, one per file, every text column
    # in it: a reader may stop at the first column it declines, so each encoding
    # has a file of its own.
    for name, table, encoding in (("a_dlba_v1.parquet", table_a, "DELTA_LENGTH_BYTE_ARRAY"),
                                  ("b_dba_v1.parquet", table_b, "DELTA_BYTE_ARRAY")):
        write(name, table, compression="none", use_dictionary=False, data_page_version="1.0",
              column_encoding={column: encoding for column in table.column_names})
    # Several row groups, so a dictionary has to be carried per column chunk.
    write("a_dict_row_groups.parquet", table_a, compression="snappy",
          use_dictionary=True, row_group_size=64)

    # Text columns with no value in a whole file, or in a row group of it: their
    # pages say they are dictionary encoded, and their dictionaries are empty.
    def sparse(changed):
        rows = range(90)
        return pa.table({
            "id": [f"K-{i:04d}" for i in rows],
            "never": pa.array(["now" if changed and i == 4 else None for i in rows], pa.string()),
            "late": pa.array([None if i < 30 else f"v{i % 3}" for i in rows], pa.string()),
            "early": pa.array([f"v{(i + (changed and i % 10 == 7)) % 3}" if i < 30 else None
                               for i in rows], pa.string()),
        })

    for name, changed in (("sparse_a.parquet", False), ("sparse_b.parquet", True)):
        write(name, sparse(changed), compression="snappy", use_dictionary=True,
              data_page_version="1.0", row_group_size=30)
    write("sparse_a_v2.parquet", sparse(False), compression="snappy", use_dictionary=True,
          data_page_version="2.0", row_group_size=30)

    # One small table to be damaged (tests/damaged.rs): pages and footers of a
    # few dozen bytes, stored as they are, with nothing in them that no reader
    # looks at -- no statistics, no Arrow schema.
    def one_in(k, values):
        return [None if i % k == 1 else v for i, v in enumerate(values)]

    rows = range(48)
    tiny = pa.table({
        "id": [f"r{i:02}" for i in rows],
        "label": one_in(5, [("red", "green", "blue", "grey", "white")[i * i % 7 % 5] for i in rows]),
        "qty": pa.array(one_in(7, [(7, 40, 1000, -3, 12, 99)[i * i % 11 % 6] for i in rows]),
                        pa.int32()),
        "price": one_in(6, [(0.5, 1.25, -2.0, 8.75)[i * i % 13 % 4] for i in rows]),
        "flag": one_in(9, [i * i % 5 == 1 for i in rows]),
    })
    for version in ("1.0", "2.0"):
        for how, dictionary in (("dict", ["label", "qty", "price"]), ("plain", False)):
            write(f"tiny_{how}_v{version[0]}.parquet", tiny, compression="none",
                  use_dictionary=dictionary, data_page_version=version,
                  write_statistics=False, store_schema=False)

    # The typed columns: every one of these has to become the text a CSV of the
    # same data would hold. `typed.csv` is that text, written from the same
    # values by this script, so a test compares the reader's rendering against a
    # stated expectation rather than against another copy of itself.
    typed = {
        "id": [f"K-{i:04d}" for i in range(8)],
        "count": [0, 1, -1, 42, 1000, -1000, 2**31 - 1, -(2**31)],
        "big": [0, 1, -1, 2**40, -(2**40), 7, 8, 9],
        "ratio": [0.0, 0.5, -0.25, 1.5, 3.0, 1e10, 1e-10, 2.25],
        "flag": [True, False, True, True, False, False, True, False],
        "day": [dt.date(1970, 1, 1), dt.date(2024, 1, 1), dt.date(2024, 2, 29),
                dt.date(1969, 12, 31), dt.date(2000, 3, 1), dt.date(1999, 12, 31),
                dt.date(2038, 1, 19), dt.date(2026, 9, 7)],
        "at": [dt.datetime(2024, 1, 1, 0, 0, 0), dt.datetime(2024, 1, 1, 12, 34, 56),
               dt.datetime(1970, 1, 1, 0, 0, 0), dt.datetime(2026, 9, 7, 22, 15, 0),
               dt.datetime(1999, 12, 31, 23, 59, 59), dt.datetime(2000, 1, 1, 0, 0, 1),
               dt.datetime(2024, 6, 30, 6, 30, 30), dt.datetime(2024, 12, 25, 18, 45, 15)],
        "money": [0, 1, -1, 12345, -12345, 999999, 100, -100],
    }
    write("typed.parquet", pa.table({
        "id": pa.array(typed["id"]),
        "count": pa.array(typed["count"], pa.int32()),
        "big": pa.array(typed["big"], pa.int64()),
        "ratio": pa.array(typed["ratio"], pa.float64()),
        "flag": pa.array(typed["flag"]),
        "day": pa.array(typed["day"]),
        "at": pa.array(typed["at"], pa.timestamp("us")),
        "money": pa.array(typed["money"], pa.decimal128(12, 2)),
    }), compression="snappy")

    def as_text(name, value):
        """The text the reader is required to render this value as."""
        if name == "flag":
            return "true" if value else "false"
        if name == "day":
            return value.isoformat()
        if name == "at":
            # Microsecond timestamps, with a zero fraction dropped.
            return value.isoformat().replace("+00:00", "")
        if name == "money":
            # pyarrow reads a Python int for a decimal(12, 2) column as that many
            # whole units, so 12345 is stored as 12345.00 rather than as 123.45.
            return f"{value}.00"
        if name == "ratio":
            return shortest(value)
        return str(value)

    write_csv(record(os.path.join(out_dir, "typed.csv")),
              {name: [as_text(name, v) for v in values] for name, values in typed.items()})

    # Decimals of more than 38 digits, which a file holds in more than 16 bytes
    # each, beside the text they are.
    with decimal.localcontext() as whole:
        whole.prec = 76
        digits = "1234567890" * 8
        values = [decimal.Decimal(f"{sign}{digits[:n]}.{digits[n:n + 10]}")
                  for n in (1, 27, 28, 29, 40, 66) for sign in ("", "-")]
        values += [decimal.Decimal("0E-10"), None]
    # And unsigned numbers on both sides of 2^63, where the sign bit is set.
    wide = {"id": [f"r{i}" for i in range(len(values))], "wide": values,
            "unsigned": [2**63 + (i - 7) * 2**60 for i in range(len(values))]}
    table = pa.table({"id": wide["id"], "wide": pa.array(values, pa.decimal256(76, 10)),
                      "unsigned": pa.array(wide["unsigned"], pa.uint64())})
    write("wide.parquet", table)
    write("wide_delta.parquet", table, compression="none", use_dictionary=False,
          column_encoding={"id": "DELTA_BYTE_ARRAY", "wide": "DELTA_BYTE_ARRAY",
                           "unsigned": "DELTA_BINARY_PACKED"})
    write_csv(record(os.path.join(out_dir, "wide.csv")),
              {name: ["" if v is None else f"{v:f}" if name == "wide" else v for v in values]
               for name, values in wide.items()})

    # UUIDs, on dictionary and on plain pages, several row groups of each, and
    # delta-encoded; and as the text DuckDB, Polars and pyarrow write.
    ids = pa.schema([("id", pa.uuid()), ("ref", pa.uuid()), ("n", pa.int32())])
    for side, columns in zip("ab", uuid_sides()):
        columns = {name: [uuid.UUID(bytes=v) if isinstance(v, bytes) else v for v in values]
                   for name, values in columns.items()}
        table = pa.table(columns, schema=ids)
        write(f"uuid_{side}.parquet", table, compression="snappy", row_group_size=40)
        write(f"uuid_{side}_plain.parquet", table, compression="none", use_dictionary=False,
              data_page_version="2.0", row_group_size=40)
        write_csv(record(os.path.join(out_dir, f"uuid_{side}.csv")), columns)
        if side == "a":
            write("uuid_a_delta.parquet", table, compression="none", use_dictionary=False,
                  column_encoding={"id": "DELTA_BYTE_ARRAY", "ref": "DELTA_BYTE_ARRAY",
                                   "n": "DELTA_BINARY_PACKED"})

    # Decimals longer than a word and bytes of a fixed length, on dictionary and
    # on plain pages; the second holds the bytes at the length each has.
    with decimal.localcontext() as whole:
        whole.prec = 76
        for side, columns in zip("ab", long_sides()):
            for name, plain in ((f"long_{side}.parquet", False),
                                (f"long_{side}_plain.parquet", True)):
                bytes_of = pa.binary() if plain else pa.binary(20)
                schema = pa.schema([
                    ("id", pa.int64()), ("nine", pa.decimal128(20, 2)),
                    ("sixteen", pa.decimal128(38, 6)), ("whole", pa.decimal128(38, 0)),
                    ("wide", pa.decimal256(76, 10)), ("hash", bytes_of),
                    ("code", bytes_of), ("key", pa.decimal128(38, 6))])
                write(name, pa.table(columns, schema=schema), row_group_size=40,
                      compression="none" if plain else "snappy", use_dictionary=not plain,
                      data_page_version="2.0" if plain else "1.0")
            if side == "b":
                # The same numbers at another scale, in as many bytes.
                write("long_b_scale.parquet", pa.table(
                    {name: columns[name] for name in ("id", "nine")},
                    schema=pa.schema([("id", pa.int64()), ("nine", pa.decimal128(20, 3))])))

    # Half-precision floats beside the 32-bit floats of the same values, as
    # which they are written: the least and the largest, both zeros, no number.
    halves = [0.0, -0.0, 1.5, -0.1, 1 / 3, 65504.0, -65504.0, 2.0**-24, 1023 * 2.0**-24, 2.0**-14,
              1e-3, 2049.0, float("nan"), float("inf"), float("-inf"), None]
    halves = [None if v is None else struct.unpack("<e", struct.pack("<e", v))[0] for v in halves]

    def spelled(values, kind):
        """The text of floats of a type, by the digits pyarrow writes."""
        texts = pa.array(values, kind).cast(pa.string()).to_pylist()
        return [None if v is None else shortest(v, t) for v, t in zip(values, texts)]

    table = pa.table({"id": [f"h{i}" for i in range(len(halves))],
                      "half": pa.array(halves, pa.float16()),
                      "single": pa.array(halves, pa.float32())})
    write("half.parquet", table)
    write("half_delta.parquet", table, compression="none", use_dictionary=False,
          column_encoding={"id": "DELTA_BYTE_ARRAY", "half": "DELTA_BYTE_ARRAY"})
    write_csv(record(os.path.join(out_dir, "half.csv")),
              {"id": table["id"].to_pylist(),
               "half": spelled(halves, pa.float32()),
               "single": spelled(halves, pa.float32())})

    # Floats halfway between their two shortest spellings: the exact number has
    # one digit more than they do. Every writer takes the even one of the two.
    def ties(kind, bits, count=60):
        some = random.Random(bits)
        values = [some.choice((1, -1)) * (some.getrandbits(bits) | 1) * 2.0**-some.randint(2, 30)
                  for _ in range(20000)]
        digits = lambda text: len(text.lower().split("e")[0].replace(".", "").strip("-0"))
        both = zip(values, spelled(values, kind))
        return [v for v, t in both if digits(f"{decimal.Decimal(v):f}") == digits(t) + 1][:count]

    halfway = {"single": ties(pa.float32(), 24), "double": ties(pa.float64(), 53)}
    names = [f"t{i}" for i in range(60)]
    write("ties.parquet", pa.table({"id": names, "single": pa.array(halfway["single"], pa.float32()),
                                    "double": pa.array(halfway["double"], pa.float64())}))
    write_csv(record(os.path.join(out_dir, "ties.csv")),
              {"id": names, "single": spelled(halfway["single"], pa.float32()),
               "double": spelled(halfway["double"], pa.float64())})

    # Two files of one table that store its columns in the same physical types
    # and mean other things by them: a unit, a zone, a scale, a date, a sign, an
    # identifier, a number. Only `id`, text in one and bytes in the other, and
    # `name` read alike. `half` and `total` are numbers in one and bytes that
    # look like one in the other: those are text, which `7` for `07` changes.
    # Beside them the text of both, the first one's rows first.
    dec, utc = decimal.Decimal, dt.timezone.utc
    kinds = {
        "id": ((pa.string(), lambda i: f"a{i}"), (pa.binary(), lambda i: f"b{i}".encode())),
        "name": ((pa.string(), lambda i: f"first {i}"), (pa.string(), lambda i: f"second {i}")),
        "at": ((pa.timestamp("ms"), lambda i: dt.datetime(2026, 1, 2, 3, 4, i, 678000)),
               (pa.timestamp("us"), lambda i: dt.datetime(2026, 1, 2, 3, 4, i, 678901))),
        "moment": ((pa.timestamp("us"), lambda i: dt.datetime(2026, 1, 2, 3, 4, i)),
                   (pa.timestamp("us", tz="UTC"), lambda i: dt.datetime(2026, 1, 2, 3, 4, i, 0, utc))),
        "price": ((pa.decimal128(9, 2), lambda i: dec("123.45") + i),
                  (pa.decimal128(9, 3), lambda i: dec("123.450") + i)),
        "cost": ((pa.decimal128(30, 2), lambda i: dec("-123.45") - i),
                 (pa.decimal128(30, 5), lambda i: dec("-123.45000") - i)),
        "clock": ((pa.time64("us"), lambda i: dt.time(1, 2, 3 + i)),
                  (pa.time64("ns"), lambda i: dt.time(1, 2, 3 + i, 500))),
        "day": ((pa.int32(), lambda i: 20000 + i), (pa.date32(), lambda i: dt.date(2024, 10, 4 + i))),
        "count": ((pa.int64(), lambda i: -1 - i), (pa.uint64(), lambda i: 2**64 - 1 - i)),
        "code": ((pa.binary(16), lambda i: f"ABCDEFGHIJKLMNO{i}".encode()),
                 (pa.uuid(), lambda i: uuid.UUID(bytes=f"ABCDEFGHIJKLMNO{i}".encode()))),
        "half": ((pa.binary(2), lambda i: f"0{i}".encode()), (pa.float16(), lambda i: 1.5 + i)),
        "total": ((pa.decimal128(38, 2), lambda i: dec("123.45") + i),
                  (pa.binary(16), lambda i: f"000000000000123{i}".encode())),
        "seen": ((pa.timestamp("us"), lambda i: dt.datetime(2026, 1, 2, 3, 4, i)),
                 (pa.int64(), lambda i: 1 + i)),
    }

    def said(value):
        """A value's text, a time's with no more of a fraction than it has."""
        if isinstance(value, bytes):
            return value.decode()
        if isinstance(value, (dt.datetime, dt.time)):
            text = value.replace(tzinfo=None).isoformat()
            return (text.rstrip("0") if "." in text else text) + ("Z" if value.tzinfo else "")
        return shortest(value) if isinstance(value, float) else str(value)

    # And the second one again, its `total` the same numbers in other digits.
    text = {name: [] for name in kinds}
    for file, which in ((1, 0), (2, 1), (3, 1)):
        columns = {name: (both[which][0], [both[which][1](i) for i in range(4)])
                   for name, both in kinds.items()}
        if file == 3:
            columns["total"] = (pa.binary(16), [f"0000000000123{i}.0".encode() for i in range(4)])
        write(f"kinds_{file}.parquet",
              pa.table({name: pa.array(values, kind) for name, (kind, values) in columns.items()}),
              row_group_size=3, use_dictionary=which == 0, store_decimal_as_integer=True)
        for name, (_, values) in columns.items():
            text[name] += [said(v) for v in values] if file < 3 else []
    write_csv(record(os.path.join(out_dir, "kinds.csv")), text)

    # Three files of one table that store its columns in other physical types:
    # wider numbers, whole ones that became floats with their first null, a
    # column with no value yet, a time as INT96, text. `i`, `there` and `name`
    # are of one type in all three, required in one file and nullable in the
    # next. Beside them the text of all, file by file.
    code = lambda i: uuid.UUID(bytes=f"ABCDEFGHIJKLMNO{i}".encode())
    moment = lambda i: dt.datetime(2026, 1, 2, 3, 4, 5 + i)
    stores = {
        "id": ((pa.string(), lambda i: f"1{i}"), (pa.int64(), lambda i: 20 + i),
               (pa.decimal128(4, 0), lambda i: dec(30 + i))),
        "i": ((pa.string(), str), (pa.string(), str), (pa.string(), str)),
        "there": ((pa.int64(), lambda i: i), (pa.int64(), lambda i: None if i == 1 else 7),
                  (pa.int64(), lambda i: None if i == 2 else i)),
        "name": ((pa.string(), lambda i: None if i == 3 else f"first {i}"),
                 (pa.string(), lambda i: f"second {i}"),
                 (pa.string(), lambda i: None if i < 2 else f"third {i}")),
        "whole": ((pa.int32(), lambda i: 7 + i), (pa.int64(), lambda i: 2**40 + i),
                  (pa.float64(), lambda i: i + 0.5 if i else None)),
        "ratio": ((pa.float32(), lambda i: i + 0.5), (pa.float64(), lambda i: i + 0.1),
                  (pa.string(), lambda i: f"00{i}.5")),
        "money": ((pa.decimal128(9, 2), lambda i: dec("123.45") + i),
                  (pa.decimal128(18, 2), lambda i: dec("-123.45") - i),
                  (pa.decimal128(38, 2), lambda i: dec("0.05") + i)),
        "empty": ((pa.null(), lambda i: None), (pa.string(), lambda i: f"x{i}"),
                  (pa.int64(), lambda i: i)),
        "when": ((pa.timestamp("ns"), moment), (pa.timestamp("us", tz="UTC"),
                                                lambda i: moment(i).replace(tzinfo=utc)),
                 (pa.string(), lambda i: f"2026-01-02 03:04:0{i}")),
        "flag": ((pa.bool_(), lambda i: i % 2 == 0), (pa.string(), lambda i: "tf"[i % 2]),
                 (pa.int32(), lambda i: i % 2)),
        "code": ((pa.uuid(), code), (pa.string(), lambda i: str(code(i))),
                 (pa.binary(4), lambda i: f"abc{i}".encode())),
    }
    required = [("id", "i", "there"), ("i", "name"), ("id",)]
    text = {name: [] for name in stores}
    for file in range(3):
        columns = {name: (each[file][0], [each[file][1](i) for i in range(4)])
                   for name, each in stores.items()}
        schema = pa.schema([pa.field(name, kind, name not in required[file])
                            for name, (kind, _) in columns.items()])
        arrays = [pa.array(values, kind) for kind, values in columns.values()]
        table = pa.Table.from_arrays(arrays, schema=schema)
        for name, columns_in_order in (("", table), ("_turned", table.select(schema.names[::-1]))):
            write(f"stores_{file + 1}{name}.parquet", columns_in_order,
                  row_group_size=3, use_dictionary=file < 2, store_decimal_as_integer=True,
                  compression="none" if file else "snappy", use_deprecated_int96_timestamps=file == 0,
                  data_page_version="2.0" if file == 1 else "1.0")
        for name, (_, values) in columns.items():
            text[name] += [None if v is None else str(v).lower() if v in (True, False)
                           and stores[name][file][0] == pa.bool_() else said(v) for v in values]
    write_csv(record(os.path.join(out_dir, "stores.csv")), text)

    # A pair stored as words: every word-sized type the columnar path keeps as
    # one integer per row, with nulls, both zeros, NaN and infinities, and drift
    # between the sides, so a test can hold its answer to the row-by-row one.
    wa, wb = word_sides()
    schema = pa.schema([
        ("id", pa.int64()), ("name", pa.string()), ("flag", pa.bool_()),
        ("small", pa.int32()), ("level", pa.int32()), ("count", pa.int64()),
        ("wide", pa.uint32()), ("ratio", pa.float64()), ("single", pa.float32()),
        ("day", pa.date32()), ("at_ms", pa.timestamp("ms")),
        ("at_us", pa.timestamp("us", tz="UTC")), ("at_ns", pa.timestamp("ns")),
        ("clock", pa.time64("us")), ("money", pa.decimal128(12, 2)),
    ])
    words_a, words_b = pa.table(wa, schema=schema), pa.table(wb, schema=schema)
    # Dictionary pages and snappy, as DuckDB and pyarrow write by default; and
    # plain uncompressed pages, with the decimals stored as integers, as DuckDB
    # writes a DECIMAL of up to eighteen digits.
    write("words_a.parquet", words_a, compression="snappy", row_group_size=150)
    write("words_b.parquet", words_b, compression="snappy", row_group_size=150)
    write("words_a_plain.parquet", words_a, compression="none", use_dictionary=False,
          store_decimal_as_integer=True)
    write("words_b_plain.parquet", words_b, compression="none", use_dictionary=False,
          store_decimal_as_integer=True)
    # And zstd with dictionary pages, which is what polars writes by default.
    write("words_a_zstd.parquet", words_a, compression="zstd", row_group_size=150)
    write("words_b_zstd.parquet", words_b, compression="zstd", row_group_size=150)
    # Version-2 pages, dictionary and plain: `flag` is stored as runs in them.
    for side, table in (("a", words_a), ("b", words_b)):
        write(f"words_{side}_v2.parquet", table, compression="snappy", row_group_size=150,
              data_page_version="2.0")
        write(f"words_{side}_plain_v2.parquet", table, compression="none", use_dictionary=False,
              store_decimal_as_integer=True, data_page_version="2.0")
    # And the delta encodings, version-2 pages: `wide` wraps at 32 bits from one
    # row to the next, and `money` is fixed-length values, not text.
    write("words_a_delta_v2.parquet", words_a, compression="none", use_dictionary=False,
          data_page_version="2.0", row_group_size=150,
          column_encoding={"name": "DELTA_BYTE_ARRAY", "money": "DELTA_BYTE_ARRAY",
                           **{c: "DELTA_BINARY_PACKED" for c in (
                               "id", "small", "level", "count", "wide", "day",
                               "at_ms", "at_us", "at_ns", "clock")}})
    # The same B with one column stored wider, which the columnar path does not
    # compare word for word with A's.
    write("words_b_wider.parquet", words_b.cast(schema.set(3, pa.field("small", pa.int64()))),
          compression="snappy")

    for path in written:
        print(f"{path}  {os.path.getsize(path):,} bytes")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
