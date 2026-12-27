# Compare a file from the web or a pipe

A link works like a file name:

<!-- run -->
<!-- run: cp examples/orders_2026-08.csv web/orders.csv -->
```console
$ compara compare https://files.example.com/orders.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at
A https://files.example.com/orders.csv: downloaded 53.1 KB of 53.1 KB in 0.0s (7.8 MB/s)
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.001s
note: column only in B, not compared: carrier
```

Put a link with a signature in quotes, because of its `&` and `?`:

<!-- not run -->
```sh
compara compare "https://files.example.com/orders.csv?expires=1767225600&signature=…" new.csv -k id
```

## From another program

`-` stands for what another program prints. This export has two title lines above the names of the columns, and `tail` takes them off:

<!-- run: printf 'Orders\nAugust 2026\n' | cat - examples/orders_2026-08.csv > august.csv -->
```console
$ tail -n +3 august.csv | compara compare - examples/orders_2026-09.csv -k order_id,line_no -i updated_at
A -: read 53.1 KB from standard input in 0.0s
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.001s
note: column only in B, not compared: carrier
```

This way you can check a table in a database against a file:

<!-- not run -->
```sh
psql shop -c "COPY orders TO STDOUT WITH CSV HEADER" |
  compara compare - orders.csv -k order_id,line_no
```

Only one of the two sides can be `-`.
