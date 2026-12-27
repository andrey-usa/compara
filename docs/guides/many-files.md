# Compare a table made of many files

Spark, Hive and most warehouses write a table as a folder of files. Name the folder, and compara reads its files as one table.

<!-- run -->
```csv
# orders/date=2026-10-01/part-0.csv
order_id,item,qty
1,lamp,1
2,mug,4
```

```csv
# orders/date=2026-10-02/part-0.csv
order_id,item,qty
1,clock,1
2,mug,2
```

```csv
# export.csv
date,order_id,item,qty
2026-10-01,1,lamp,1
2026-10-01,2,mug,4
2026-10-02,1,clock,2
2026-10-02,2,mug,2
```

```console
$ compara compare orders/ export.csv -k date,order_id
A orders/: 2 CSV files read as one (125 B, partitioned by date) in 0.0s
A 4 rows | B 4 rows | matched 4 (changed 1) | added 0 | removed 0 | duplicate keys A 0, B 0 | engine turbo, 0.009s
```

The date is only in the folders' names. compara makes a column of it, so you can use it in the key.

## Pick some of the files

`*` stands for any part of a name, and `**` for any number of folders. Put the pattern in quotes, so that your shell leaves it alone:

```console
$ compara compare 'orders/date=2026-10-*/*.csv' export.csv -k date,order_id
A orders/date=2026-10-*/*.csv: 2 CSV files read as one (125 B, partitioned by date) in 0.0s
A 4 rows | B 4 rows | matched 4 (changed 1) | added 0 | removed 0 | duplicate keys A 0, B 0 | engine turbo, 0.001s
```

In the cloud it works the same way: `s3://lake/orders/`, or `'s3://lake/orders/date=2026-10-*/*.parquet'`.

## What the files must have in common

All files of one side need the same columns. CSV files need them in the same order too, with or without quotes around the names, and Parquet files in any. If one has others, the error names it. Files whose names begin with `.` or `_`, such as `_SUCCESS`, are left out.

Parquet files can store a column in different ways: as whole numbers in one file and with a fraction in the next, as times in milliseconds and in microseconds, as text, or with no value at all. compara reads each file by its own types, so no value is rounded.

In a key, `62.50` and `62.500` are two values.
