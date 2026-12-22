#!/usr/bin/env python3
"""Writes `cut_*.parquet` and `cut.csv`: one table by the writers that end a
page's last bit-packed group after its last value, and with no such group.

The format packs values in whole groups of eight, so a reader may expect the
bytes of all eight. These two writers left out those past the last value, and
their files are ordinary ones: a reader must read them. fastparquet does it to
the indices of a categorical column of more than 128 categories (fixed in
2026.9.0), Polars 0.19 to every dictionary column, in version-2 pages.

The output is committed, because the tests must run without either installed.
The two need environments of their own, so the script writes what it finds:

    pip install fastparquet==2026.5.0
    python3 scripts/make_cut_group_fixtures.py tests/fixtures/formats
    pip install polars==0.19.19
    python3 scripts/make_cut_group_fixtures.py tests/fixtures/formats
"""
import os
import sys

ROWS = 139
OUT = sys.argv[1]

ids = list(range(ROWS))
names = [None if i % 16 == 4 else f"name {i * i % 13}" for i in ids]
qtys = [i * 7 % 11 * 100 for i in ids]

with open(os.path.join(OUT, "cut.csv"), "w", newline="") as f:
    f.write("id,name,qty\n")
    for i, name, qty in zip(ids, names, qtys):
        f.write(f"{i},{name or ''},{qty}\n")

try:
    import fastparquet
    import pandas as pd

    frame = pd.DataFrame(
        {
            "id": ids,
            "name": pd.Categorical(names, categories=[f"name {i}" for i in range(130)]),
            "qty": pd.Categorical(qtys, categories=[i * 100 for i in range(130)]),
        }
    )
    fastparquet.write(os.path.join(OUT, "cut_fastparquet.parquet"), frame, compression="SNAPPY")
    print("fastparquet", fastparquet.__version__)

    # The same columns as plain values, which have no groups to cut.
    whole = frame.assign(name=frame["name"].astype(object), qty=qtys)
    fastparquet.write(os.path.join(OUT, "cut_whole.parquet"), whole, compression="SNAPPY")
except ImportError:
    pass

try:
    import polars as pl

    frame = pl.DataFrame({"id": ids, "name": names, "qty": qtys})
    frame.write_parquet(os.path.join(OUT, "cut_polars.parquet"), compression="snappy")
    print("polars", pl.__version__)
except ImportError:
    pass
