<h1 align="center"><picture><source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/andrey-usa/compara/main/docs-site/home/landing/wordmark-dark.svg"><img alt="compara" src="https://raw.githubusercontent.com/andrey-usa/compara/main/docs-site/home/landing/wordmark.svg" width="330"></picture></h1>

**Compare two tables, and see what changed.** compara finds the rows of one file in the other by a key. It tells you which rows changed, which are new and which are gone.

<!-- run -->
<!-- run: printf 'id,name,price\n1,Desk lamp,39.00\n2,Blue mug,14.00\n3,Wool blanket,62.00\n' > old.csv; printf 'id,name,price\n1,Desk lamp,39.00\n2,Blue mug,12.50\n4,Red kettle,48.00\n' > new.csv -->
```console
$ compara compare old.csv new.csv -k id
A 3 rows | B 3 rows | matched 2 (changed 1) | added 1 | removed 1 | duplicate keys A 0, B 0 | engine turbo, 0.001s
```

- **Fast.** Ten million rows of CSV on each side take 0.97 s. The next tool in our [benchmark](https://andrey-usa.github.io/compara/benchmarks/results.html) takes 9.95 s.
- **A report to look at.** [One HTML file](https://andrey-usa.github.io/compara/guides/see-the-rows.html) shows every changed value next to the old one.
- **CSV, TSV, JSON and Parquet.** The two files [can be of different kinds](https://andrey-usa.github.io/compara/guides/mixed-formats.html).
- **In the cloud too.** It reads and writes [S3, Google Cloud and Azure](https://andrey-usa.github.io/compara/guides/object-storage.html), and loads only the Parquet columns it needs.
- **Made for scripts.** The [exit code](https://andrey-usa.github.io/compara/guides/scripts.html) says whether the tables differ, and a JSON summary counts the changes in each column.
- **One native binary.** No Python, no database, no account, no telemetry. MIT license.

> Faster software for a better planet — less energy, less compute, more time for life.

[![CI](https://github.com/andrey-usa/compara/actions/workflows/ci.yml/badge.svg)](https://github.com/andrey-usa/compara/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/compara.svg)](https://crates.io/crates/compara)
[![PyPI](https://img.shields.io/pypi/v/compara.svg)](https://pypi.org/project/compara/)
[![npm](https://img.shields.io/npm/v/compara.svg)](https://www.npmjs.com/package/compara)

## Install

| Channel | Command |
|---|---|
| pip / uv | `pip install compara` · `uv tool install compara` |
| npm | `npm install -g compara` · `npx compara` |
| Homebrew | `brew install andrey-usa/tap/compara` |
| Scoop | `scoop bucket add andrey-usa https://github.com/andrey-usa/scoop-bucket` then `scoop install compara` |
| Cargo | `cargo install --locked compara` |
| Docker | `docker run --rm -v "$PWD:/data" ghcr.io/andrey-usa/compara compare old.csv new.csv -k id` |
| By hand | Download the archive for your system from the [latest release](https://github.com/andrey-usa/compara/releases/latest) |

There are builds for Linux (glibc 2.28 or newer), macOS and Windows. Cargo builds it from source.

## Quick start

The [examples folder](https://github.com/andrey-usa/compara/tree/main/examples) has the orders of two months. An order can have several lines, so the key is two columns. `-i` leaves out a column that is always new:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.003s
note: column only in B, not compared: carrier
$ echo $?
1
```

104 rows changed, 10 are new and 12 are gone. Two of the 104 are keys that one file has more often than the other. The exit code `1` says that the tables differ. To see the changes, ask for a report and open it in your browser:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at -o report.html
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.002s
Report: report.html (20 KB)
note: column only in B, not compared: carrier
```

[Your first comparison](https://andrey-usa.github.io/compara/start/tutorial.html) goes through all of this step by step.

## For AI agents

`compara skill` prints a [short guide](https://andrey-usa.github.io/compara/agents/skill.html) for agents that run shell commands, such as Claude Code, Codex and Gemini CLI. With `--json -` the result is made for programs, and without an option that names a file compara writes nothing.

An agent can read these docs as markdown: [llms.txt](https://andrey-usa.github.io/compara/llms.txt) lists every page.

## Benchmarks

Ten million rows on each side, on a machine with 4 processor cores. Every tool found the same differences ([the run](https://github.com/andrey-usa/compara/actions/runs/50859480077), 2026-12-21):

| Tool | CSV, 3.7 GB | Parquet by compara-gen-data, 1.6 GB | Parquet by Polars, 0.6 GB | Parquet by DuckDB, 1.0 GB |
|---|---:|---:|---:|---:|
| compara 0.10.0 | 0.97 s | 1.17 s | 2.50 s | 1.67 s |
| DuckDB 2.0.1 | 9.95 s | 4.86 s | 4.71 s | 3.87 s |
| Polars 2.2.0 | 12.23 s | 4.70 s | 5.05 s | 4.67 s |
| qsv 30.0.0 | 10.84 s | – | – | – |
| ClickHouse 26.3.82 | 15.77 s | 8.34 s | 8.16 s | 7.22 s |

The files were in memory already. From the disk, compara takes 8.80 s for the CSV pair, and DuckDB 10.28 s.
[All results](https://andrey-usa.github.io/compara/benchmarks/results.html) have the memory, the processor time and the method, and [this page](https://andrey-usa.github.io/compara/benchmarks/losses.html) says where others do better.

## Documentation

<!-- Written by docs-site/build.py from docs-site/site.toml: edit that, then run it with --write. -->

All of it is at [andrey-usa.github.io/compara](https://andrey-usa.github.io/compara/):

- [Start](https://andrey-usa.github.io/compara/#start): install it, and make your first comparison.
- [Guides](https://andrey-usa.github.io/compara/#guides): one for each task, such as choosing the key, reading from the cloud or running in CI.
- [Concepts](https://andrey-usa.github.io/compara/#concepts): how a comparison works, what counts as equal, and what it needs in memory.
- [Reference](https://andrey-usa.github.io/compara/#reference): every option, format, address, variable and exit code.
- [Agents](https://andrey-usa.github.io/compara/#agents): give your AI agent a guide to compara.
- [Benchmarks](https://andrey-usa.github.io/compara/#benchmarks): time and memory beside DuckDB, Polars, qsv and ClickHouse.
- [Project](https://andrey-usa.github.io/compara/#project): what changed, how to build and test it, and how to report a security problem.

## Contributing

Bug reports and pull requests are welcome. [CONTRIBUTING.md](https://github.com/andrey-usa/compara/blob/main/CONTRIBUTING.md) shows how to build compara and run its tests.

## License

MIT, see [LICENSE](https://github.com/andrey-usa/compara/blob/main/LICENSE).
