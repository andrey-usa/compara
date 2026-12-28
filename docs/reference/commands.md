# Other commands

## compara columns

Prints the names of a file's columns, one on each line:

<!-- run -->
```console
$ compara columns examples/orders_2026-08.csv
order_id
line_no
sku
qty
unit_price
status
ship_date
region
updated_at
csv: 9 columns (row count needs a full read)
```

The names go to standard output and the last line to standard error, so you can use them in a script. From a Parquet file it reads only the last part and from a CSV only the start, also in the cloud.

## compara head

Prints the first rows of a file. It stops there, so it's quick for a large one too, also in the cloud:

```console
$ compara head examples/orders_2026-08.parquet -n 3
order_id  line_no  sku     qty  unit_price  status    ship_date   region  updated_at
--------  -------  ------  ---  ----------  --------  ----------  ------  -------------------
SO-00001  1        SKU109  13   197.03      open      2026-08-27  APAC    2026-08-31T10:00:00
SO-00001  2        SKU106  12   176.92      invoiced  2026-08-07  EMEA    2026-08-31T10:00:00
SO-00002  1        SKU127  14   25.61       open      2026-08-18  NA      2026-08-31T10:00:00
```

| Option | What it does |
|---|---|
| `-n`, `--rows N` | How many rows. The default is 10 |
| `--csv` | Print them as CSV |

`columns` and `head` take `--delimiter` as well, and an [address](addresses.md) in place of a file.

## compara env

Prints what compara sees of the machine: processors, memory, limits, the temporary folder, and which cloud credentials it finds. Look here first when it behaves differently on a server. [Memory and disk](../concepts/memory.md#see-what-compara-sees) shows an example.

## compara skill

Prints the [guide for AI agents](../agents/skill.md) that belongs to this version.

## compara version

Prints the version. `--version` does the same.
