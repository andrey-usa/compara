# Compare files of different kinds

Did all the rows arrive? Here a CSV export is checked against the Parquet file that a warehouse wrote from it.

<!-- run -->
```console
$ compara compare examples/orders_2026-09.csv examples/orders_2026-09.parquet -k order_id,line_no -i updated_at
A 799 rows | B 799 rows | matched 797 (changed 0) | added 0 | removed 0 | duplicate keys A 1, B 1 | engine turbo, 0.002s
```

Nothing changed, nothing is missing. CSV, TSV, JSON and Parquet can stand on either side. compara looks into the file to see what it is, so its name doesn't matter.

## Numbers and dates

A Parquet file knows which columns are numbers and dates. These compare by value, not by the way they are written:

| In Parquet | The same in CSV | A difference |
|---|---|---|
| The number 31.4 | `31.40`, `3.14e1` | `31,4` |
| The number 1000 | `1000`, `1000.0` | `1,000` |
| The date 2026-09-01 | `2026-09-01` | `01.09.2026` |
| The time 10:00 on that day | `2026-09-01 10:00:00`, `2026-09-01T10:00:00Z` | `2026-09-01 10:00` |
| The value true | `true` | `TRUE`, `1` |

A key matches by its text, not by its value. [When no key matches](choose-the-key.md#when-no-key-matches) shows the text of each type.

Between two CSV files there are no such types: there `31.4` and `31.40` differ, unless you set a [tolerance](small-differences.md).

This is why `updated_at` is left out above. The CSV file has its times without seconds.

## JSON

Both common shapes work: one object on each line, or one array of objects.

```json
{"id": 1, "name": "Desk lamp", "price": 39.0}
{"id": 2, "name": "Blue mug", "price": 12.5}
```

The names in the objects are the columns. [Input formats](../reference/formats.md) says how each kind of file is read.

## Compressed files

Files compressed with gzip or zstd are read as they are, such as `orders.csv.gz`.
