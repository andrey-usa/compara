# Choose the key

The key is what makes a row unique, such as an order number. compara uses it to find the same row in both files.

## Look at the columns

<!-- run -->
```console
$ compara head examples/orders_2026-08.csv -n 4
order_id  line_no  sku     qty  unit_price  status    ship_date   region  updated_at
--------  -------  ------  ---  ----------  --------  ----------  ------  ----------------
SO-00001  1        SKU109  13   197.03      open      2026-08-27  APAC    2026-08-31 10:00
SO-00001  2        SKU106  12   176.92      invoiced  2026-08-07  EMEA    2026-08-31 10:00
SO-00002  1        SKU127  14   25.61       open      2026-08-18  NA      2026-08-31 10:00
SO-00003  1        SKU136  4    284.50      invoiced  2026-08-21  APAC    2026-08-31 10:00
```

These are order lines, and one order can have several. So the key takes two columns, `order_id` and `line_no`:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.003s
note: column only in B, not compared: carrier
```

Both files are in the [examples folder](https://github.com/andrey-usa/compara/tree/main/examples) of the repository, if you want to try this yourself.

For a file with many columns, `compara columns FILE` prints only their names.

## Check that it's unique

The line of counts ends with the check: `duplicate keys`. With `order_id` alone the number is high, so that key is too short:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id -i updated_at
A 800 rows | B 799 rows | matched 399 (changed 100, 85 of them repeated keys) | added 10 | removed 1 | duplicate keys A 268, B 262 | engine turbo, 0.001s
note: column only in B, not compared: carrier
```

## What a repeated key does

The rows of a repeated key are compared as a group. In any order, each row of one file needs an equal row in the other. If one has none, the key counts as changed, once, and the counts say how many of the changed keys are repeated ones.

```csv
# before.csv
id,part,qty
7,wheel,4
7,axle,2
8,seat,1
```

```csv
# after.csv
id,part,qty
7,axle,3
7,wheel,4
8,seat,1
```

```console
$ compara compare before.csv after.csv -k id
A 3 rows | B 3 rows | matched 2 (changed 1, 1 of them a repeated key) | added 0 | removed 0 | duplicate keys A 1, B 1 | engine turbo, 0.001s
```

A report shows the first row of each file that has no equal one: here the two axles. With many rows under one key, that may not be the pair you mean. So give compara every column of the key, as `-k id,part` here.

With a [tolerance](small-differences.md#numbers), tens of thousands of almost equal rows under one key can be too many to pair. Then compara stops with an error that names the key.

## Stop when it isn't

In a script nobody reads the counts. `--fail-on-dups` turns duplicate keys into an exit code of their own, `3`:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at --fail-on-dups
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.000s
note: column only in B, not compared: carrier
exit 3 (--fail-on-dups): duplicate keys, A 1, B 1
```

To see which keys these are, open the report's "Duplicate keys" tab: [See what changed](see-the-rows.md) shows how to get one.

## When no key matches

Keys match by their text. That holds for a Parquet file too, although its other columns compare [by value](mixed-formats.md#numbers-and-dates). So a time in the key can be the same time in both files and still not match:

```console
$ compara compare examples/orders_2026-09.csv examples/orders_2026-09.parquet -k order_id,line_no,updated_at
A 799 rows | B 799 rows | matched 0 (changed 0) | added 797 | removed 797 | duplicate keys A 1, B 1 | engine turbo, 0.002s
note: no key of A is in B. Keys match by their text: `compara head FILE` shows how a file has them
```

`head` shows both texts, `2026-09-01 10:00` and `2026-09-01T10:00:00`:

```console
$ compara head examples/orders_2026-09.csv -n 1
order_id  line_no  sku     qty  unit_price  status   ship_date   region  updated_at        carrier
--------  -------  ------  ---  ----------  -------  ----------  ------  ----------------  -------
SO-00001  1        SKU109  13   197.03      shipped  2026-08-27  APAC    2026-09-01 10:00  UPS
$ compara head examples/orders_2026-09.parquet -n 1
order_id  line_no  sku     qty  unit_price  status   ship_date   region  updated_at           carrier
--------  -------  ------  ---  ----------  -------  ----------  ------  -------------------  -------
SO-00001  1        SKU109  13   197.03      shipped  2026-08-27  APAC    2026-09-01T10:00:00  UPS
```

Write the other file's keys the way the Parquet file has them:

| In Parquet | Its text in a key |
|---|---|
| A date | `2026-09-01` |
| A time without a time zone | `2026-09-01T10:00:00`, and `2026-09-01T10:00:00.25` with a fraction |
| A time with a time zone | `2026-09-01T10:00:00Z`, always in UTC |
| A decimal with two places | `31.40`, `1000.00` |
| A floating-point number | `31.4`, `1000` |
| A whole number | `1000` |

## When the name is wrong

compara lists the columns that are there:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order
error: key column "order" not in A (its columns: order_id, line_no, sku, qty, unit_price, status, ship_date, region, updated_at)
```
