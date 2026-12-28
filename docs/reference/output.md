# Output and exit codes

`compara compare` prints one line of counts:

<!-- run -->
```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.001s
note: column only in B, not compared: carrier
```

| Part | What it says |
|---|---|
| `A 800 rows`, `B 799 rows` | How many rows the first and the second file have |
| `matched 787` | Keys that are in both files |
| `(changed 104, 2 of them repeated keys)` | Of these, the ones with a difference, and how many of them a file has more than once |
| `added 10` | Keys only in `B` |
| `removed 12` | Keys only in `A` |
| `duplicate keys A 1, B 1` | Keys that appear more than once in a file. [Their rows are compared as a group](../guides/choose-the-key.md#what-a-repeated-key-does) |
| `engine turbo, 0.011s` | [How](../concepts/engines.md) it was compared, and how long that took |

## Exit codes

| Code | Meaning |
|---|---|
| `0` | The tables are the same |
| `1` | They differ |
| `2` | An error |
| `3` | A file has duplicate keys, only with `--fail-on-dups` |
| `4` | A file has a column that the other doesn't, only with `--fail-on-columns` |

With `--exit-zero`, `1` becomes `0`. `3` and `4` stay, and where both apply it's `3`.

A column that only one file has doesn't change the exit code without `--fail-on-columns`. A note names it.

## What goes where

| Standard output | Standard error |
|---|---|
| The counts, and the path of the report | Notes and errors |
| The JSON summary, with `--json -` | The counts, with `--json -` |
| The report, with `-o -` | How far a download is |

So `2>/dev/null` hides the notes, and the counts stay.

## Errors

An error is one line. It names the file, the column or the option, and says what you can do:

```console
$ compara compare old.csv new.csv
error: --key (or a profile with key) is required
$ compara compare examples/orders_2026-08.csv missing.csv -k order_id
error: file not found: missing.csv
```
