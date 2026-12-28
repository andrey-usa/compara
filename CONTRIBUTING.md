# Contributing to compara

Bug reports and pull requests are welcome. For anything larger than a fix, open an issue first, so that we can agree on the way.

## Build and test

```sh
cargo build --release
cargo test --release --features promise-delay
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
```

`rustup` installs the right compiler by itself, the one that `rust-toolchain.toml` names. The first build takes a few minutes.

The tests compare every engine with the others, on every input format, cell by cell. If a change makes two engines differ, or a CSV file and its Parquet copy, a test fails.

Parquet files have a check of their own. It writes random ones, in every type that compara reads, and compares each answer with its own reading of the rules:

```sh
pip install pyarrow
python3 scripts/check_parquet.py --compara target/release/compara
```

## Test data

`compara-gen-data` writes two tables of 20 columns that differ in known ways. The same options always give the same bytes:

```sh
cargo run --release --bin compara-gen-data -- --rows 1m --out-dir data
compara compare data/1m_a.csv data/1m_b.csv -k account_id,txn_id -i updated_at
```

| Difference | Share of the rows |
|---|---:|
| `status` changed | 3.0% |
| `amount` changed | 1.5% |
| `balance` changed | 1.5% |
| `value_date` became empty | 0.3% |
| Only in the second file | 0.1% |
| Only in the first file | 0.1% |
| Repeated keys | 0.01% |

`updated_at` differs in every row, so leave it out. `--format` writes JSON or Parquet.

The small files in `tests/fixtures/` come from other programs, because a reader has to be tested on files that others wrote. `tests/fixtures/README.md` says what each is for.

## The docs

The pages are the markdown files in `docs/`, and `docs-site/site.toml` lists them. You need [mdBook](https://rust-lang.github.io/mdBook/) to build the site:

```sh
python3 docs-site/build.py --binary target/release/compara --write
python3 docs-site/examples.py --binary target/release/compara --reference docs README.md
```

The first command also updates `llms.txt` and the README's list. It tells you where a text is hard to read, such as a paragraph that's too long. The second one runs every command that the docs show, and compares what it prints.

## Performance

CI counts the processor instructions of a comparison before and after your change. It fails when a count grows by more than about 2%, or when the work grows faster than the number of rows or columns.

A line with `FAIL` names the case and its growth. To see which function grew, run that case under `valgrind --tool=cachegrind` with both programs, and compare them with `cg_diff`.

If a change is worth its cost, add a line to `scripts/perf_costs.txt`: the case, the growth and the reason. `scripts/perf_gate.py --help` explains the rest.

To measure time and memory on your own machine:

```sh
cargo run --release --features bench --bin compara-bench -- --rows 1m --engine turbo --out-dir bench
```

Compare only numbers from the same machine and the same hour.

## A new compiler

Another compiler changes the instruction counts without any change to our code. So a new version of Rust gets a pull request of its own. CI then builds the same code with the old and the new one, and shows what the compiler alone changed. Put that table in the changelog.

`rust-version` in `Cargo.toml` is something else: the oldest Rust that can build compara.

## Look inside a run

| Variable | What it prints |
|---|---|
| `COMPARA_PHASES=1` | How long each step took |
| `COMPARA_PRINT_PEAK_RSS=1` | The most memory it held, on Linux |
| `COMPARA_BACKTRACE=1` | Where in the code it stopped, after a crash |

## Where things are

| Path | What it holds |
|---|---|
| `src/main.rs` | The command line and the exit codes |
| `src/engine.rs` | `compare()`, and the choice of an engine |
| `src/engine/turbo.rs`, `src/engine/turbo/` | The fast engine: threads, the index, and the readers for CSV, JSON and Parquet |
| `src/engine/pqdiff.rs` | Two Parquet files, column by column |
| `src/engine/sortmerge.rs` | Sorting on disk |
| `src/engine/native.rs` | The plain engine, to compare the others with |
| `src/source/` | Files, folders, compressed files, the cloud and the web |
| `src/contract.rs` | The result, the same for every engine |
| `src/report.rs`, `src/report.html` | The report |
| `src/bin/` | `compara-gen-data` and `compara-bench` |

## Releases

1. Set `version` in `Cargo.toml`, write the changelog's entry, and write `packaging/release-notes.md`, the short notes that the release's page begins with, all on `main`. `python3 packaging/release_notes.py` checks them.
2. Run the `release` workflow with that version. It builds every target, makes the tag and the GitHub release, and publishes to each registry that is switched on.

These variables of the repository switch a registry on:

| Variable | Publishes to |
|---|---|
| `PUBLISH_CRATES=true` | crates.io |
| `PUBLISH_PYPI=true` | PyPI |
| `PUBLISH_NPM=true` | npm |
| `HOMEBREW_TAP=owner/homebrew-tap` | A Homebrew tap. It needs the secret `TAP_TOKEN` |
| `SCOOP_BUCKET=owner/scoop-bucket` | A Scoop bucket, with the same secret |

crates.io, PyPI and npm need a trusted publisher for the workflow `release.yml`, and PyPI also the environment `release`. If you run the workflow again for the same version, it publishes only where that version is missing.
