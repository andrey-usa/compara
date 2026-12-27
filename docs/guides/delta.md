# Compare two versions of a Delta table

A Delta table remembers its earlier versions. `@v0` after its address names one:

<!-- run -->
<!-- run: mkdir -p lake/orders/_delta_log && cp examples/orders_2026-08.parquet lake/orders/part-0.parquet && cp examples/orders_2026-09.parquet lake/orders/part-1.parquet && printf '%s\n' '{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}' '{"metaData":{"id":"1","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{}}}' '{"add":{"path":"part-0.parquet","partitionValues":{},"size":'$(wc -c < lake/orders/part-0.parquet)',"modificationTime":1,"dataChange":true}}' > lake/orders/_delta_log/00000000000000000000.json && printf '%s\n' '{"remove":{"path":"part-0.parquet","deletionTimestamp":2,"dataChange":true}}' '{"add":{"path":"part-1.parquet","partitionValues":{},"size":'$(wc -c < lake/orders/part-1.parquet)',"modificationTime":2,"dataChange":true}}' > lake/orders/_delta_log/00000000000000000001.json -->
```console
$ compara compare lake/orders@v0 lake/orders -k order_id,line_no -i updated_at
A lake/orders@v0: 1 Parquet files read as one (11.9 KB), Delta version 0 in 0.0s
B lake/orders: 1 Parquet files read as one (12.3 KB), Delta version 1 in 0.0s
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine parquet, 0.001s
note: column only in B, not compared: carrier
```

Without a version you get the latest. So this answers what the last write changed.

In the cloud it's the same: `s3://lake/orders@v41`.

## What it can't read

- Tables with deletion vectors or column mapping. compara stops with an error, because it would read them wrong.
- Iceberg tables.
