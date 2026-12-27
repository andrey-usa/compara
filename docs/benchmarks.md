# Results

Ten million rows of CSV on each side, compared in 0.97 s. The next tool takes 9.95 s.

Every tool got the same files and the same key, and had to find the same differences. A machine with 4 processor cores and 15 GB of memory ran them all, in [one benchmark run](https://github.com/andrey-usa/compara/actions/runs/50859480077) on 2026-12-21.

## Ten million rows

<!-- bars -->
| Tool | CSV, 3.7 GB | Parquet by compara-gen-data, 1.6 GB | Parquet by Polars, 0.6 GB | Parquet by DuckDB, 1.0 GB |
|---|---:|---:|---:|---:|
| compara 0.10.0 | 0.97 s | 1.17 s | 2.50 s | 1.67 s |
| DuckDB 2.0.1 | 9.95 s | 4.86 s | 4.71 s | 3.87 s |
| Polars 2.2.0 | 12.23 s | 4.70 s | 5.05 s | 4.67 s |
| qsv 30.0.0 | 10.84 s | – | – | – |
| ClickHouse 26.3.82 | 15.77 s | 8.34 s | 8.16 s | 7.22 s |

Programs lay out a Parquet file in different ways, so there are files of three: `compara-gen-data`, Polars and DuckDB. The sizes are of both files together. qsv reads CSV only.

## From the disk

In the table above the files were in memory already, as after a first read. Here they come from the disk, and reading the two CSV files takes 8.64 s by itself:

<!-- bars -->
| Tool | CSV, 3.7 GB | Parquet by compara-gen-data, 1.6 GB | Parquet by Polars, 0.6 GB | Parquet by DuckDB, 1.0 GB |
|---|---:|---:|---:|---:|
| compara 0.10.0 | 8.80 s | 4.04 s | 3.18 s | 2.77 s |
| DuckDB 2.0.1 | 10.28 s | 6.02 s | 4.75 s | 3.92 s |
| Polars 2.2.0 | 15.66 s | 7.74 s | 5.28 s | 5.63 s |
| qsv 30.0.0 | 11.39 s | – | – | – |
| ClickHouse 26.3.82 | 16.18 s | 8.65 s | 8.36 s | 7.47 s |

## One million rows

<!-- bars -->
| Tool | CSV, 0.4 GB | Parquet by compara-gen-data, 0.2 GB | Parquet by Polars, 61 MB | Parquet by DuckDB, 97 MB |
|---|---:|---:|---:|---:|
| compara 0.10.0 | 0.12 s | 0.14 s | 0.25 s | 0.20 s |
| DuckDB 2.0.1 | 1.28 s | 1.16 s | 0.54 s | 0.47 s |
| Polars 2.2.0 | 0.79 s | 0.45 s | 0.47 s | 0.42 s |
| qsv 30.0.0 | 0.96 s | – | – | – |
| ClickHouse 26.3.82 | 1.81 s | 1.10 s | 1.05 s | 0.98 s |

## When keys repeat

In real exports a key can appear twice. Here 1 key in 10,000 repeats, in ten million rows, and each tool compares the first row of each key. The other tools have to be told so, which costs them time. compara did so up to 0.12.0, and now [compares all rows of such a key](guides/choose-the-key.md#what-a-repeated-key-does):

<!-- bars -->
| Tool | CSV, 3.7 GB | Parquet by compara-gen-data, 1.6 GB |
|---|---:|---:|
| compara 0.10.0 | 0.98 s | 1.16 s |
| DuckDB 2.0.1 | 24.81 s | 9.49 s |
| Polars 2.2.0 | out of memory | out of memory |
| qsv 30.0.0 | 11.13 s | – |

Out of memory: the tool needed more than the machine's 15 GB, and was stopped.

## Processor time

The work of all cores together, for ten million rows:

<!-- bars -->
| Tool | CSV, 3.7 GB | Parquet by compara-gen-data, 1.6 GB | Parquet by Polars, 0.6 GB | Parquet by DuckDB, 1.0 GB |
|---|---:|---:|---:|---:|
| compara 0.10.0 | 3.2 s | 3.8 s | 8.7 s | 5.6 s |
| DuckDB 2.0.1 | 37.0 s | 17.3 s | 18.2 s | 15.1 s |
| Polars 2.2.0 | 43.9 s | 17.8 s | 18.8 s | 17.3 s |
| qsv 30.0.0 | 26.1 s | – | – | – |
| ClickHouse 26.3.82 | 48.3 s | 24.7 s | 23.7 s | 21.6 s |

## Memory

The most memory a tool held at any moment, for ten million rows:

<!-- bars -->
| Tool | CSV, 3.7 GB | Parquet by compara-gen-data, 1.6 GB | Parquet by Polars, 0.6 GB | Parquet by DuckDB, 1.0 GB |
|---|---:|---:|---:|---:|
| compara 0.10.0 | 4.0 GB | 2.8 GB | 3.1 GB | 3.6 GB |
| DuckDB 2.0.1 | 4.2 GB | 5.0 GB | 3.6 GB | 3.4 GB |
| Polars 2.2.0 | 10.3 GB | 7.4 GB | 7.6 GB | 7.8 GB |
| qsv 30.0.0 | 1.5 GB | – | – | – |
| ClickHouse 26.3.82 | 7.8 GB | 7.1 GB | 5.6 GB | 5.9 GB |

compara doesn't copy the files. It maps them, so their pages count here, and the system can take them back when memory gets short. What each tool held for itself:

<!-- bars -->
| Tool | CSV, 3.7 GB | Parquet by compara-gen-data, 1.6 GB | Parquet by Polars, 0.6 GB | Parquet by DuckDB, 1.0 GB |
|---|---:|---:|---:|---:|
| compara 0.10.0 | 0.45 GB | 1.3 GB | 2.5 GB | 2.7 GB |
| DuckDB 2.0.1 | 4.1 GB | 4.9 GB | 3.5 GB | 3.4 GB |
| Polars 2.2.0 | 10.3 GB | 7.3 GB | 7.5 GB | 7.8 GB |
| qsv 30.0.0 | 1.5 GB | – | – | – |
| ClickHouse 26.3.82 | 6.0 GB | 6.3 GB | 5.2 GB | 5.3 GB |

[Where others do better](losses.md) lists each figure on which another tool was ahead.

## How it was measured

- Each figure is the middle one of 5 runs. [Every single run](https://github.com/andrey-usa/compara/blob/main/docs/benchmark-runs.csv) is in a file you can open.
- The tools take turns, in a different order each round, so a slow minute on the machine falls on all of them.
- Before each run the files are read into memory, or dropped from it for the runs from the disk.
- compara, qsv and ClickHouse are timed as whole programs. DuckDB and Polars run in Python, and their time starts when Python is ready.
- The run fails if two tools count differently. For the largest pair all found 9,390,680 unchanged, 599,320 changed, 10,000 added, 10,000 removed rows.
- The tables have 20 columns, the key is `account_id` and `txn_id`, and `updated_at` is left out.

## What each tool ran

Values count as text in CSV, and by value in Parquet. Each tool ran its plainest query that gives the right answer:

- DuckDB: a full outer join over `read_csv` with `all_varchar`, or over `read_parquet`.
- Polars: a full join over `scan_csv` without type inference, or over `scan_parquet`. Its streaming engine was not faster.
- qsv: `qsv diff -k account_id,txn_id`. It can't leave a column out, so that column was cut from its files before, and the cutting isn't counted.
- ClickHouse: `clickhouse local` with a full outer join over `file`.
- Where keys repeat, DuckDB used `row_number()`, Polars `unique(keep="first")`, and qsv got files that `qsv extdedup` had cleaned before. ClickHouse didn't run there.

## The files

`compara-gen-data` made the rows, and Polars and DuckDB wrote them as Parquet with their own defaults:

| Written by | Both files | Compression | Parts | Columns |
|---|---|---|---|---|
| compara-gen-data | 1.6 GB | uncompressed | 10 row groups | text only |
| Polars | 0.6 GB | zstd | 114 row groups | bigint, double and text |
| DuckDB | 1.0 GB | snappy | 81 row groups | bigint, date, double, timestamp and text |

## Versions and machine

- compara 0.10.0, built from the run's commit with rustc 1.100.1
- DuckDB 2.0.1 and Polars 2.2.0, on Python 3.13.18
- qsv 30.0.0 and ClickHouse 26.3.82, as their projects release them
- AMD EPYC 7763 64-Core Processor, ubuntu-24.04, image 20261129.29.1 on GitHub

## Run it yourself

From a checkout of the repository, on Linux:

```sh
cargo build --release
pip install duckdb polars
python3 scripts/bench_contenders.py --compara target/release/compara \
  --gen target/release/compara-gen-data --rows 1m,10m --json results.json
python3 scripts/gen_bench_docs.py results.json --page results.md
```
