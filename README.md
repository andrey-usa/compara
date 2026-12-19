# compara

[![CI](https://github.com/andrey-usa/compara/actions/workflows/ci.yml/badge.svg)](https://github.com/andrey-usa/compara/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/compara.svg)](https://crates.io/crates/compara)
[![PyPI](https://img.shields.io/pypi/v/compara.svg)](https://pypi.org/project/compara/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Documentation](https://img.shields.io/badge/documentation-site-blue.svg)](https://andrey-usa.github.io/compara/)

Extremely fast table comparison: two tables on a composite key, with counts,
per-column statistics and a self-contained HTML report. One tool for every
recurring comparison: a nightly export against yesterday's, a CSV against the
Parquet a warehouse emits, a migration's source against its target.

> Faster software for a better planet — less energy, less compute, more time for life.

- Reads **CSV, TSV, JSON (newline-delimited or one array of objects) and
  Parquet**, and the two sides need not be in the same format.
- Ten million rows × 20 columns of CSV in under a second on GitHub's
  4-core runner with the files cached, where the fastest of DuckDB,
  Polars, qsv and ClickHouse takes 6.7 s; on Parquet as Polars or DuckDB
  write it, 1.7–1.8 times as fast as the fastest of them (1.5–2.0 s vs
  2.8–3.3 s); from a cold disk, little more than the time to read the
  files, as with DuckDB (CSV 7.2 s, DuckDB 7.1 s, the read alone 6.8 s)
  ([benchmarks](https://andrey-usa.github.io/compara/benchmarks/results.html)).
- Reads and writes **object storage and the web** directly (`s3://`,
  `gs://`, `az://`, `https://`), with each cloud's own credentials, and
  fetches only the Parquet columns it compares
  ([object storage](https://andrey-usa.github.io/compara/guides/cloud.html)).
- One static binary, and a distroless container image; the report is a
  single HTML file with nothing to host.
- Exit codes made for pipelines: `0` identical, `1` differences, `2` error,
  `3` duplicate keys (with `--fail-on-dups`).

- **No engine to pick.** `--engine` is optional and best left out: every
  engine gives the same answer, the default runs the fastest (`turbo`), and
  it moves a pair to the disk-based `sortmerge` by itself when memory is
  short ([engines](https://andrey-usa.github.io/compara/concepts/engines.html)).

## Install

Prebuilt binaries for Linux (x86_64, aarch64), macOS (arm64, x86_64) and
Windows (x64) are on the [releases page](https://github.com/andrey-usa/compara/releases),
and the same binaries through package managers:

| Channel | Command |
|---|---|
| Cargo | `cargo install --locked compara` |
| pip / uv | `pip install compara` · `uv tool install compara` |
| Homebrew | `brew install andrey-usa/tap/compara` |
| Scoop | `scoop bucket add andrey-usa https://github.com/andrey-usa/scoop-bucket` then `scoop install compara` |
| Docker | `docker run --rm -v "$PWD:/data" ghcr.io/andrey-usa/compara compare a.csv b.csv -k id` |

## Quick start

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at
A 800 rows | B 799 rows | matched 787 (changed 102) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.011s
note: column only in B, not compared: carrier
$ echo $?
1
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at -o report.html
A 800 rows | B 799 rows | matched 787 (changed 102) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.001s
Report: report.html (20 KB)
note: column only in B, not compared: carrier
```

Two monthly order exports from the repository's `examples/`, keyed on
`(order_id, line_no)`, with `updated_at` left out. Exit code 1 says they
differ; the report holds the counts, per-column statistics and the changed,
added, removed and duplicate rows. The note names a column only one of the
files has: it is not compared, and it does not change the exit code. More: [Everyday comparisons](https://andrey-usa.github.io/compara/start/tutorial.html),
and every option of `compare`: [compare options](https://andrey-usa.github.io/compara/reference/options.html).

## For AI agents

- **Skill:** `compara skill` prints the guide an agent reads to use this
  version of compara.
- **Machine-readable result:** `--json summary.json` (or `--json -` for
  standard output) writes the counts and per-column statistics, in the shape
  [docs/contract.schema.json](https://github.com/andrey-usa/compara/blob/main/docs/contract.schema.json)
  gives.
- **Exit codes:** `0` identical, `1` differences, `2` error, `3` duplicate
  keys with `--fail-on-dups`; `--exit-zero` for a job whose output is the report.
- **Read-only by default:** `compare` without `-o`, `--json` or
  `--export-dir` writes nothing; `--summary` makes that a promise and refuses
  any flag that would write.
- **Docs as markdown:** [llms.txt](https://andrey-usa.github.io/compara/llms.txt) lists every page of the
  docs site, each one also served as `.md`.

The loop an agent runs: `compara columns` on each file to choose the key,
`compare --summary` for the counts, then `--json -` for the columns that
changed and `--export-dir` for the rows.

## Benchmarks

Two tables of 20 columns compared on a composite key (`-k account_id,txn_id -i updated_at`), every tool's unchanged, changed, added and removed counts checked identical, on GitHub's `ubuntu-24.04, image 20261122.23.1` (Intel(R) Xeon(R) 6975P-C, 4 cores, 15 GB), [bench-contenders run 46510343218](https://github.com/andrey-usa/compara/actions/runs/46510343218), 2026-11-30, on pairs with no key twice in a file:

| input, both files | compara 0.9.0 | DuckDB 2.0.1 | Polars 2.2.0 | qsv 30.0.0 | ClickHouse 26.3.76.2 |
|---|---|---|---|---|---|
| 10M rows, CSV, 3,679 MB | **0.88 s (0.86-0.97)** · cold 7.16 s (6.83-7.27) · 2.9 s · 4,030 MB (511 private) | 6.65 s (6.63-6.74) · cold 7.14 s (6.95-7.22) · 25.4 s · 4,148 MB (4,086 private) | 9.01 s (7.50-10.26) · cold 12.27 s (11.33-13.60) · 33.5 s · 9,781 MB (9,706 private) | 7.80 s (7.62-7.88) · cold 8.15 s (7.72-8.41) · 20.5 s · 1,042 MB (1,012 private) | 9.82 s (9.73-9.93) · cold 10.15 s (9.94-10.20) · 32.3 s · 8,025 MB (6,130 private) |
| 10M rows, Parquet by compara-gen-data, 1,609 MB | **1.06 s (1.06-1.11)** · cold 2.18 s (2.07-2.55) · 3.5 s · 2,639 MB (1,263 private) | 3.43 s (3.43-3.48) · cold 4.16 s (3.74-4.28) · 12.3 s · 4,894 MB (4,835 private) | 4.02 s (3.96-4.09) · cold 5.72 s (5.31-6.00) · 15.5 s · 8,047 MB (7,981 private) | not run | 6.06 s (5.97-6.14) · cold 6.26 s (6.20-6.29) · 19.4 s · 7,771 MB (6,863 private) |
| 10M rows, Parquet by Polars, 609 MB | **1.95 s (1.89-2.00)** · cold 2.03 s (2.00-2.07) · 6.7 s · 3,032 MB (2,572 private) | 3.30 s (3.28-3.33) · cold 3.36 s (3.34-3.37) · 13.0 s · 3,610 MB (3,556 private) | 4.08 s (4.07-4.24) · cold 4.30 s (4.25-4.46) · 15.8 s · 7,911 MB (7,851 private) | not run | 5.79 s (5.71-5.82) · cold 5.86 s (5.79-6.00) · 17.9 s · 5,783 MB (5,335 private) |
| 10M rows, Parquet by DuckDB, 964 MB | **1.53 s (1.49-1.58)** · cold 1.75 s (1.71-1.90) · 5.2 s · 3,472 MB (2,651 private) | 2.82 s (2.80-2.83) · cold 2.92 s (2.91-2.93) · 11.2 s · 3,427 MB (3,373 private) | 3.99 s (3.95-4.01) · cold 4.18 s (4.14-4.19) · 15.3 s · 8,236 MB (8,188 private) | not run | 5.24 s (5.16-5.32) · cold 5.42 s (5.36-5.48) · 16.7 s · 6,061 MB (5,446 private) |

Smaller pairs, every run and the method: [Benchmarks](https://andrey-usa.github.io/compara/benchmarks/results.html).

Where a file repeats 0.01% of its keys, each compared by its first row as compara does, DuckDB, Polars and qsv have to be told to keep the first row, which costs them time: [that table](https://andrey-usa.github.io/compara/benchmarks/results.html).

Each cell: wall time from a warm page cache, median of 5 runs (fastest-slowest in brackets) · CPU time (user and system) · peak memory (RSS, and in brackets the private part of it), of the median run; fastest median in bold. Every run starts from a stated page cache: warm (its inputs read to the end just before) is the first figure, cold (its inputs dropped from the page cache, so read from the disk) the second. DuckDB and Polars run from Python, and their time starts at their first read, after the interpreter's start and the import; qsv and ClickHouse are binaries timed as a whole process, like compara. qsv reads CSV only and is given the files with the ignored column already taken out (and, where keys repeat, each key's first row only), untimed (the page says how). ClickHouse (clickhouse-local) runs on the pairs with unique keys. The tools run in a different order each round. A tool the runner's kernel stopped for lack of memory says so.

Where another tool did better in this run (by more than 2%): peak memory on 1M rows, CSV, 368 MB: qsv 142 MB, compara 411 MB; peak memory on 1M rows, CSV, repeated keys, 368 MB: qsv 145 MB, compara 411 MB; peak memory on 10M rows, CSV, 3,679 MB: qsv 1,042 MB, compara 4,030 MB; peak memory on 10M rows, CSV, repeated keys, 3,679 MB: qsv 1,025 MB, compara 4,030 MB.

The method, every run and object storage: [Benchmarks](https://andrey-usa.github.io/compara/benchmarks/results.html).

## Documentation

<!-- Written by docs-site/build.py from docs-site/site.toml: edit that, then run it with --write. -->

The docs site, https://andrey-usa.github.io/compara/, has the same parts for every tool:

- **Start:** [Install](https://andrey-usa.github.io/compara/start/install.html) · [Quick start](https://andrey-usa.github.io/compara/start/quick-start.html) · [Everyday comparisons](https://andrey-usa.github.io/compara/start/tutorial.html)
- **Guides:** [Compare tables in object storage and on the web](https://andrey-usa.github.io/compara/guides/cloud.html) · [Run compara in a container, in CI or in Kubernetes](https://andrey-usa.github.io/compara/guides/containers.html) · [Name a recurring comparison](https://andrey-usa.github.io/compara/guides/profiles.html)
- **Concepts:** [Engines and formats](https://andrey-usa.github.io/compara/concepts/engines.html)
- **Reference:** [compare options](https://andrey-usa.github.io/compara/reference/options.html) · [The JSON summary](https://andrey-usa.github.io/compara/reference/json-summary.html) · [compara --help](https://andrey-usa.github.io/compara/reference/help.html)
- **Agents:** [For AI agents](https://andrey-usa.github.io/compara/agents/overview.html) · [Skill](https://andrey-usa.github.io/compara/agents/skill.html)
- **Benchmarks:** [Results](https://andrey-usa.github.io/compara/benchmarks/results.html) · [Where compara is not ahead](https://andrey-usa.github.io/compara/benchmarks/losses.html)
- **Project:** [Changelog](https://andrey-usa.github.io/compara/project/changelog.html) · [Contributing](https://andrey-usa.github.io/compara/project/contributing.html) · [Security](https://andrey-usa.github.io/compara/project/security.html)

For agents: [llms.txt](https://andrey-usa.github.io/compara/llms.txt) lists every page as markdown, and [llms-full.txt](https://andrey-usa.github.io/compara/llms-full.txt) is the whole site in one file.

## Contributing

Building, testing and the performance gate: [CONTRIBUTING.md](https://github.com/andrey-usa/compara/blob/main/CONTRIBUTING.md).

## License

MIT: [LICENSE](https://github.com/andrey-usa/compara/blob/main/LICENSE).
