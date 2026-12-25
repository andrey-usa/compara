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
A 800 rows | B 799 rows | matched 787 (changed 102) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.003s
note: column only in B, not compared: carrier
```

Both files are in the [examples folder](https://github.com/andrey-usa/compara/tree/main/examples) of the repository, if you want to try this yourself.

For a file with many columns, `compara columns FILE` prints only their names.

## Check that it's unique

The line of counts ends with the check: `duplicate keys`. With `order_id` alone the number is high, so that key is too short:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id -i updated_at
A 800 rows | B 799 rows | matched 399 (changed 62) | added 10 | removed 1 | duplicate keys A 268, B 262 | engine turbo, 0.001s
note: column only in B, not compared: carrier
```

> [!WARNING]
> When a key appears more than once in a file, only its first row is compared. A change in the other rows isn't found.

## Stop when it isn't

In a script nobody reads the counts. `--fail-on-dups` turns duplicate keys into an exit code of their own, `3`:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at --fail-on-dups
A 800 rows | B 799 rows | matched 787 (changed 102) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.000s
note: column only in B, not compared: carrier
exit 3 (--fail-on-dups): duplicate keys, A 1, B 1
```

To see which keys these are, open the report's "Duplicate keys" tab: [See what changed](see-the-rows.md) shows how to get one.

## When the name is wrong

compara lists the columns that are there:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order
error: key column "order" not in A (its columns: order_id, line_no, sku, qty, unit_price, status, ship_date, region, updated_at)
```
