# Ignore differences that don't matter

Exports often have a column that's new each time, such as the time they were made. Then every single row counts as changed.

<!-- run -->
```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no
A 800 rows | B 799 rows | matched 787 (changed 787, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.002s
note: column only in B, not compared: carrier
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.000s
note: column only in B, not compared: carrier
```

`-i` leaves that column out. 104 real changes remain.

## Pick an option

| What differs | Option |
|---|---|
| A column that's always new | `-i updated_at` |
| Anything but a few columns | `-c status,qty` |
| `62.0` and `62.00`, or a rounding | `--tolerance 0.001` |
| Spaces around a value | `--trim` |
| `EMEA` and `emea` | `--ignore-case` |

You can use several of them together.

## Numbers

`--tolerance` is the largest difference that still counts as equal. The two order files differ in 15 prices, such as `78.21` and `78.213`. If a cent doesn't matter, those are equal:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -c unit_price
A 800 rows | B 799 rows | matched 787 (changed 17, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.003s
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -c unit_price --tolerance 0.01
A 800 rows | B 799 rows | matched 787 (changed 2, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.003s
```

Two changes are left, and they aren't prices: each is a key that one file has more often than the other. [What a repeated key does](choose-the-key.md#what-a-repeated-key-does) has more.

`--tolerance` works on values that are numbers in both files. All others are compared as before.

## Spaces and case

`--trim` and `--ignore-case` also apply to the key. With them, `so-00001` finds `SO-00001`.

## Empty values

An empty value and a missing one are the same, in every format. Nothing has to be set for that.

## A column that only one file has

compara can't compare it, and says so. The exit code stays as it is:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.004s
note: column only in B, not compared: carrier
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at,carrier
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.001s
```

Name the column after `-i`, and the note is gone.

In a script nobody reads the note. `--fail-on-columns` gives such a column an exit code of its own, `4`:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at --fail-on-columns
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.004s
note: column only in B, not compared: carrier
exit 4 (--fail-on-columns): the files don't have the same columns
$ echo $?
4
```
