#!/usr/bin/env python3
"""Writes `long_text_a.parquet` and `long_text_b.parquet`: 400 rows whose
nullable text column has 50,000 bytes a row, 20 MB that zstd keeps in a few
KB, and whose last column differs in one row of a hundred.

And `long_bytes_a.parquet` and `long_bytes_b.parquet`: 1,000 rows whose byte
array is not annotated as text and is none, 2,048 bytes a row, other ones in
each file.

The output is committed, because the tests must run without the writer.
Regenerate with:

    pip install pyarrow
    python3 scripts/make_long_text_fixtures.py tests/fixtures/budget
"""
import hashlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq

ROWS = range(400)
for last in "ab":
    table = pa.table({
        "id": [str(i) for i in ROWS],
        "t": [f"{i:05} fox " * 5_000 for i in ROWS],
        "v": [last if i % 100 == 3 else "v" for i in ROWS],
    })
    path = f"{sys.argv[1]}/long_text_{last}.parquet"
    pq.write_table(table, path, compression="zstd", use_dictionary=False)
    table = pa.table({
        "id": [str(i) for i in range(1_000)],
        "h": [hashlib.sha256(f"{last}{i % 40}".encode()).digest() * 64 for i in range(1_000)],
    })
    path = f"{sys.argv[1]}/long_bytes_{last}.parquet"
    pq.write_table(table, path, compression="zstd", use_dictionary=False)
