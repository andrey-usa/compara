# Where others do better

In our benchmark no other tool was faster than compara. Some needed less memory:

<!-- written by scripts/gen_bench_docs.py -->

From [one run](https://github.com/andrey-usa/compara/actions/runs/50859480077) on 2026-12-21. Less than 2% apart is a tie, and isn't listed.

| What | On | Other tool | compara |
|---|---|---|---|
| Peak memory | One million rows, CSV, 0.4 GB | qsv 0.29 GB | 0.41 GB |
| Peak memory | One million rows, CSV, 0.4 GB, repeated keys | qsv 0.29 GB | 0.41 GB |
| Peak memory | Ten million rows, CSV, 3.7 GB | qsv 1.5 GB | 4.0 GB |
| Peak memory | Ten million rows, Parquet by DuckDB, 1.0 GB | DuckDB 3.4 GB | 3.6 GB |
| Peak memory | Ten million rows, CSV, 3.7 GB, repeated keys | qsv 2.1 GB | 4.0 GB |

<!-- end -->

This is the most memory a tool held at any moment. For compara it includes the pages of the input files, which the system can take back when it needs the room. [Memory](benchmarks.md#memory) has both numbers.

## Choose another tool if you need

| What | Who has it | compara |
|---|---|---|
| Sums, groups and other questions about your data | DuckDB, Polars and ClickHouse, which are made for them | Only finds differences |
| A table inside a database | DuckDB and ClickHouse read PostgreSQL and MySQL directly | Files only. You can [pipe a table in](guides/web-and-pipes.md) |
| Excel, Avro or Iceberg | DuckDB, with its extensions | CSV, TSV, JSON, Parquet and Delta |
| Work inside Python | DuckDB and Polars are Python libraries | A program that you call |
| The least memory for CSV | qsv | More, see above |
