---
name: compara
description: Compare two tables (CSV, TSV, JSON, Parquet; local, s3://, gs://, az:// or https://) on a composite key with compara, and get the counts of unchanged, changed, added and removed rows, which columns changed, and the rows themselves. Use to check an export against the one before it, a migration's target against its source, or a CSV against the Parquet a warehouse wrote, instead of writing a join in SQL or pandas.
---

# compara

One native binary. It reads both tables, joins them on the key you name and
says what differs, in about a second for ten million rows.

## The loop

1. Find the key: `compara columns a.csv` prints the column names (on Parquet
   it reads only the footer); `compara head a.csv -n 5` shows the first rows.
2. Count: `compara compare a.csv b.csv -k id` prints one line of counts and
   writes nothing. Exit code `0`: identical; `1`: they differ; `2`: an
   error (its message says what to change); `3`: duplicate keys, with
   `--fail-on-dups`; `4`: a column in one file only, with
   `--fail-on-columns`.
3. See which columns changed: `--json -` prints the summary as JSON on
   standard output (counts on standard error). `columns[].changed` counts the
   rows each column changed in; `counts` has `unchanged`, `changed`,
   `added`, `removed` and the duplicate keys of each side.
4. See the rows: `--export-dir out/` writes the changed, added and removed
   rows as CSVs, uncapped; `-o report.html` writes a report a person can open.

```sh
compara compare a.csv b.csv -k account_id,txn_id -i updated_at --json -
```

## Options that change the answer

| option | use it when |
|---|---|
| `-k a,b` | the key is several columns: always name all of them |
| `-i col,col` | a column always differs (load time, run id) |
| `-c col,col` | only some columns matter |
| `--tolerance 0.005` | numbers may differ by rounding; without it `1.0` and `1` differ in CSV |
| `--trim`, `--ignore-case` | whitespace or case should not count; under `--trim` a cell of only spaces equals an empty or missing one |
| `--delimiter ';'` | the separator is not found from the header (`'\t'` for a tab) |
| `--encoding latin1` | both files are in that encoding; if only one is, convert it to UTF-8 with `iconv` first |
| `--allow-extra-fields` | only when the user knows that rows with more fields than the header carry nothing that matters: the extra ones are not compared |

A CSV row with more fields than its header is refused, exit 2, with its line:
most often a value holds the separator and is not in quotes. Say so and have
the file repaired; don't add the option to get past it. Rows with fewer fields
are read, the missing ones as empty: a note counts them, and the JSON has
`meta.a_short_rows` and `meta.b_short_rows`.

A column only one file has is not compared and does not change the exit
code: a note on standard error names it, and the JSON lists such columns as
`meta.only_in_a` and `meta.only_in_b`. With `--fail-on-columns` the exit code
is `4` then, whether rows differ or not. Values compare as text in CSV and
JSON; a Parquet column that holds numbers or dates compares by value.

The rows of a key that a file has more than once are compared as a group, in
any order: the key counts once in `changed` where a row has no equal one in the
other file, and in `changed_dup_keys` as well. A report shows the first such
row of each file; if no cell differs there, one file has more rows with the key.
Many duplicate keys mean that the key lacks a column: add it.

## Engines: leave it to auto

Don't pass `--engine`, and don't run a pair a second time under another
engine to compare: every engine gives the same answer, and the default
(`auto`, which runs `turbo`) is the fastest. `auto` moves a CSV or TSV pair
to `sortmerge` by itself, with a note on standard error, only when `turbo`'s
indexes don't fit the heap limit (a container's or `ulimit -d`) or `turbo`
declines the file (lines ending in a carriage return alone, a column name
over 8 MB). `--memory` alone never moves a pair: a budget too small for
`turbo` is refused with one that does. Name `--engine sortmerge` only to skip
that first attempt when you know the indexes won't fit, or to compare under
a budget `turbo` refuses.

## Safe by default

`compare` writes only what `-o`, `--json` or `--export-dir` name;
`--summary` refuses those, for a run that must only read. `--exit-zero`
exits `0` even when the tables differ, for a job whose output is the report.

## Files that are not local

Any file argument can be a URL: `s3://bucket/key.parquet`, `gs://`, `az://`,
`https://`. Credentials come from each cloud's own environment variables or
profiles; with none, a public bucket is read unsigned. A directory, a quoted
glob or a prefix is its files read as one table; `s3://lake/orders@v41` is
version 41 of a Delta table.

## When something fails

Read the error: it names the file, the column or the option, and what to do
(a key column missing from one side lists the columns it has). `compara env`
prints the CPUs, the memory limit and the temporary directory it sees.
