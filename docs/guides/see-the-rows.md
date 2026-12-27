# See what changed

The first answer is a line of counts. From there you can open a report, write every row to a CSV file, or count the changes in each column.

## In a report

<!-- run -->
```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at -o report.html
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.002s
Report: report.html (20 KB)
note: column only in B, not compared: carrier
```

Open the file in your browser:

<picture><source media="(prefers-color-scheme:dark)" srcset="../img/report-dark.png"><img src="../img/report.png" width="1100" alt="A report: a bar with 683 unchanged, 104 changed, 12 removed and 10 added rows, and below it a table where each changed value stands next to the old one"></picture>

You can filter the rows, look at one column's changes only, and save what you see as CSV. The report is a single file that loads nothing from the internet, so you can send it to someone.

It holds up to 50,000 rows of each kind. `--max-rows` sets another limit. The counts at the top are always complete.

## As CSV, every row

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at --export-dir diff
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.003s
note: column only in B, not compared: carrier
$ head -3 diff/changed.csv
order_id,line_no,sku (A),sku (B),qty (A),qty (B),unit_price (A),unit_price (B),status (A),status (B),ship_date (A),ship_date (B),region (A),region (B)
SO-00001,1,SKU109,SKU109,13,13,197.03,197.03,open,shipped,2026-08-27,2026-08-27,APAC,APAC
SO-00002,1,SKU127,SKU127,14,14,25.61,25.61,open,shipped,2026-08-18,2026-08-18,NA,NA
```

| File | Rows |
|---|---|
| `changed.csv` | In both files, with a difference. Each column is there twice: `(A)` and `(B)` |
| `added.csv` | Only in the second file |
| `removed.csv` | Only in the first file |

These files have no limit.

A [repeated key](choose-the-key.md#what-a-repeated-key-does) has one line in `changed.csv`. If both sides of that line are the same, one file has more rows with this key than the other.

## For each column

`--json -` prints a summary for programs. [jq](https://jqlang.org) picks out a part of it:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at --json - 2>/dev/null | jq -c '.columns[] | select(.changed > 0)'
{"blanked":0,"changed":24,"filled":0,"name":"qty"}
{"blanked":0,"changed":15,"filled":0,"name":"unit_price"}
{"blanked":0,"changed":60,"filled":0,"name":"status"}
{"blanked":8,"changed":8,"filled":0,"name":"ship_date"}
```

`blanked` counts the values that became empty, and `filled` those that were empty before. [The JSON summary](../reference/json-summary.md) explains each field.
