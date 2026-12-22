#!/usr/bin/env python3
"""Writes `nulls_*.parquet` and `nulls.csv`: one table, some of whose pages
hold nulls alone and some a single value, by arrow-rs.

It stores not one byte for the values of a page of nulls, whatever its
encoding, where a delta encoding otherwise opens with a header; and a page of
one value under a delta encoding is that header alone, as every writer has it.
A reader that looks for more says the page is cut short; pyarrow reads these
files. `nulls_delta.parquet` is what
arrow-rs writes when asked for version 2 without dictionaries: a delta encoding
in every column, and booleans as runs. In `nulls_plain.parquet` only the two
columns with no value at all have a delta encoding, and the rest are plain.

The output is committed, because the tests must run without the writer.
Regenerate with:

    pip install pyarrow arro3-io==0.9.1
    python3 scripts/make_null_page_fixtures.py tests/fixtures/formats
"""
import csv
import datetime as dt
import os
import sys

import arro3.io
import pyarrow as pa

# Three row groups of thirty rows, and one of a single row.
ROWS, GROUP = 91, 30
OUT = sys.argv[1]


def some(value, groups):
    """`value(i)` in the row groups given, nothing in the others."""
    return [value(i) if i // GROUP in groups else None for i in range(ROWS)]


day = dt.date(2026, 1, 1)
table = pa.table({
    "id": [f"K-{i:04d}" for i in range(ROWS)],
    "never": pa.array(some(str, ()), pa.string()),
    "late": pa.array(some(lambda i: f"v{i % 3}", (1, 2, 3)), pa.string()),
    "middle": pa.array(some(lambda i: f"note {i}", (1, 3)), pa.string()),
    "none": pa.array(some(int, ()), pa.int64()),
    "qty": pa.array(some(lambda i: i * 7919 % 101, (0, 2, 3)), pa.int64()),
    "day": pa.array(some(lambda i: day + dt.timedelta(days=i), (2,)), pa.date32()),
    "flag": pa.array(some(lambda i: i % 3 == 0, (0,)), pa.bool_()),
})

with open(os.path.join(OUT, "nulls.csv"), "w", newline="") as f:
    out = csv.writer(f, lineterminator="\n")
    out.writerow(table.column_names)
    for row in table.to_pylist():
        out.writerow("" if v is None else str(v).lower() if v is True or v is False else v
                     for v in row.values())


def write(name, **options):
    path = os.path.join(OUT, name)
    arro3.io.write_parquet(table, path, compression="snappy", dictionary_enabled=False,
                           writer_version="parquet_2_0", max_row_group_size=GROUP,
                           skip_arrow_metadata=True, **options)
    print(f"{path}  {os.path.getsize(path):,} bytes")


write("nulls_delta.parquet", column_encoding={"middle": "delta_length_byte_array"})
write("nulls_plain.parquet", encoding="plain",
      column_encoding={"never": "delta_byte_array", "none": "delta_binary_packed"})
