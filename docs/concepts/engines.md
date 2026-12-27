# Engines

compara has three ways to compare, called engines. They all give the same answer, and it picks the right one for you.

| Engine | How it works | When it runs |
|---|---|---|
| `turbo` | Keeps an index of the keys in memory | Nearly always. It's the fastest |
| `sortmerge` | Sorts both files on disk | For CSV files, when the index doesn't fit the memory limit |
| `native` | Plain code, for our tests to compare the others with | Only if you name it |

The line of counts ends with the engine that ran. Two Parquet files show `engine parquet`, which is `turbo`'s way for such a pair.

## Leave the choice to compara

Naming an engine doesn't make a comparison faster or more exact. compara tells you so:

<!-- run -->
```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at --engine sortmerge
note: every engine gives the same answer, and the default (turbo) is the fastest: leave --engine out here (no memory limit is set); sortmerge is only for a pair whose index does not fit the memory limit
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine sortmerge, 0.007s
note: column only in B, not compared: carrier
```

There is one good reason to write `--engine sortmerge`: you want to stay under a small `--memory`, and `turbo` says that it needs more.

## When compara changes to sortmerge

- The index doesn't fit the memory limit of the container, or the one that `ulimit -d` sets.
- The lines of the file end in a way that `turbo` doesn't read: a carriage return alone, as old Mac programs wrote it.
- A column has a name longer than 8 MB.

A note says so each time. `sortmerge` and `native` read CSV and TSV only, so JSON and Parquet files always run with `turbo`.

## How we know that they agree

The tests compare every engine with the others, on the same rows as CSV, JSON and Parquet, cell by cell. A change that makes two of them differ fails.
