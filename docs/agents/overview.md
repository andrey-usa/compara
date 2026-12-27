# For AI agents

To check data, an agent often writes a join in SQL or pandas, runs it, and then reads pages of output. With compara it's one command, and the answer is one line.

Give your agent [the skill](skill.md), a short guide. Then ask in your own words:

> Compare last month's orders with this month's, using compara. Which columns changed, and in how many rows?

## How an agent works with it

It looks at a file to choose the key, and counts:

<!-- run -->
```console
$ compara head examples/orders_2026-08.csv -n 2
order_id  line_no  sku     qty  unit_price  status    ship_date   region  updated_at
--------  -------  ------  ---  ----------  --------  ----------  ------  ----------------
SO-00001  1        SKU109  13   197.03      open      2026-08-27  APAC    2026-08-31 10:00
SO-00001  2        SKU106  12   176.92      invoiced  2026-08-07  EMEA    2026-08-31 10:00
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no
A 800 rows | B 799 rows | matched 787 (changed 787, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.001s
note: column only in B, not compared: carrier
```

Every row changed? That's a hint that one column is always new. The agent leaves `updated_at` out, and asks for the count of each column:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at --json - 2>/dev/null | jq -c '.columns[] | select(.changed > 0) | [.name, .changed]'
["qty",24]
["unit_price",15]
["status",60]
["ship_date",8]
```

Then it looks at some of the rows:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -c status --export-dir diff
A 800 rows | B 799 rows | matched 787 (changed 62, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.009s
$ head -3 diff/changed.csv
order_id,line_no,status (A),status (B)
SO-00001,1,open,shipped
SO-00002,1,open,shipped
```

## Why that suits an agent

- The answer is as short for ten million rows as it is for ten.
- An error says what to do next. A wrong key, for example, gets the list of columns.
- compara writes no file unless it's told to. With `--summary` it can't.
- The exit code already is the result: `0` for the same, `1` for different.

## These docs for an agent

[llms.txt](https://andrey-usa.github.io/compara/llms.txt) lists every page as markdown, and [llms-full.txt](https://andrey-usa.github.io/compara/llms-full.txt) has them all in one file.
