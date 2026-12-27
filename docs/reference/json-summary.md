# The JSON summary

`--json summary.json` writes the result for programs, and `--json -` prints it:

<!-- run -->
```csv
# old.csv
id,name,price
1,Desk lamp,39.00
2,Blue mug,14.00
3,Wool blanket,62.00
```

```csv
# new.csv
id,name,price
1,Desk lamp,39.00
2,Blue mug,12.50
4,Red kettle,48.00
```

```console
$ compara compare old.csv new.csv -k id --json - 2>/dev/null | jq '{counts, columns}'
{
  "counts": {
    "a_dup_keys": 0,
    "a_dup_rows": 0,
    "a_keys": 3,
    "a_rows": 3,
    "added": 1,
    "b_dup_keys": 0,
    "b_dup_rows": 0,
    "b_keys": 3,
    "b_rows": 3,
    "changed": 1,
    "changed_dup_keys": 0,
    "matched": 2,
    "removed": 1,
    "unchanged": 1
  },
  "columns": [
    {
      "blanked": 0,
      "changed": 0,
      "filled": 0,
      "name": "name"
    },
    {
      "blanked": 0,
      "changed": 1,
      "filled": 0,
      "name": "price"
    }
  ]
}
```

## counts

| Field | What it counts |
|---|---|
| `a_rows`, `b_rows` | The rows of each file |
| `a_keys`, `b_keys` | The different keys of each file |
| `matched` | Keys that are in both files |
| `unchanged`, `changed` | The matched keys without and with a difference |
| `changed_dup_keys` | The changed keys that a file has more than once. [Their rows are compared as a group](../guides/choose-the-key.md#what-a-repeated-key-does) |
| `added`, `removed` | Keys only in the second file, and only in the first |
| `a_dup_keys`, `b_dup_keys` | Keys that appear more than once in a file |
| `a_dup_rows`, `b_dup_rows` | The rows that have those keys |

## columns

One entry for each compared column:

| Field | What it holds |
|---|---|
| `name` | The column |
| `changed` | In how many rows it differs |
| `blanked` | How many of these became empty |
| `filled` | How many of these were empty before |

## meta

How the comparison was made: the files in `a` and `b`, the `key`, the columns it `compared`, the `options`, the `engine`, the time it was `generated` and how many `seconds` it took. `only_in_a` and `only_in_b` list the columns that only one file has.

`a_short_rows` and `b_short_rows` count the CSV rows with fewer values than the header has columns. `a_long_rows` and `b_long_rows` count those with more, which are read [only with `--allow-extra-fields`](formats.md#rows-longer-or-shorter-than-the-header).

`counts` and `columns` are the same for the same files, whatever engine or machine made them. `meta` isn't.

The shape is also there [as a JSON Schema](https://github.com/andrey-usa/compara/blob/main/docs/contract.schema.json).
