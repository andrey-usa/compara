# What counts as equal

A CSV file holds text and nothing else. So two values are equal when they are written the same way.

| In A | In B | Equal? |
|---|---|---|
| `14.00` | `14.00` | Yes |
| `14.00` | `14.0` | Only with `--tolerance` |
| `Blue mug` | `blue mug` | Only with `--ignore-case` |
| `Blue mug` | `Blue mug` and a space | Only with `--trim` |
| `2026-09-01` | `01.09.2026` | No |

## Numbers

With `--tolerance 0.01`, two numbers are equal when they are at most 0.01 apart. For numbers that are written differently but otherwise the same, a tiny tolerance is enough:

<!-- run -->
```csv
# a.csv
id,price
1,14.00
2,1e3
```

```csv
# b.csv
id,price
1,14.0
2,1000
```

```console
$ compara compare a.csv b.csv -k id
A 2 rows | B 2 rows | matched 2 (changed 2) | added 0 | removed 0 | duplicate keys A 0, B 0 | engine turbo, 0.004s
$ compara compare a.csv b.csv -k id --tolerance 0.000001
A 2 rows | B 2 rows | matched 2 (changed 0) | added 0 | removed 0 | duplicate keys A 0, B 0 | engine turbo, 0.000s
```

A tolerance of `0` is the same as none.

## Empty and missing

An empty value in CSV, `null` in JSON and Parquet, and a name that isn't in a JSON object are all the same: there is no value. A value of spaces isn't empty, unless you use `--trim`.

## Parquet

The columns of a Parquet file have types. Its numbers, dates and times compare by value, also with the text of a CSV or JSON file. [Compare files of different kinds](../guides/mixed-formats.md) has examples.

A key is the exception: it matches by its text, whatever the type. [Choose the key](../guides/choose-the-key.md#when-no-key-matches) shows the text of each type.

When both files are Parquet, a column of whole numbers in one can be a column of decimals in the other.

## JSON

Numbers in JSON compare as they are written, like in CSV: `1.0` and `1` differ. Between texts it makes no difference how a character is written, `é` or `\u00e9`.

A list or an object inside a row counts as one value. Its spaces don't matter, the order of its names does. To compare such parts one by one, make columns of them first, for example with `jq`.
