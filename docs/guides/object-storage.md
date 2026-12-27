# Compare files in the cloud

Give an address where you would give a file name.

<!-- run -->
<!-- run: mkdir -p s3/lake/orders && cp examples/orders_2026-08.parquet s3/lake/orders/august.parquet && cp examples/orders_2026-09.parquet s3/lake/orders/september.parquet -->
```console
$ compara compare s3://lake/orders/august.parquet s3://lake/orders/september.parquet -k order_id,line_no -i updated_at
A s3://lake/orders/august.parquet: downloaded 10.8 KB of 10.8 KB, 8 of 9 columns in 0.0s (1.0 MB/s)
B s3://lake/orders/september.parquet: downloaded 11.1 KB of 11.1 KB, 9 of 10 columns in 0.0s (881.2 KB/s)
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine parquet, 0.008s
note: column only in B, not compared: carrier
```

One side can also be a local file, or in another cloud.

## Addresses and sign-in

| Where the file is | Address | Sign in on your computer |
|---|---|---|
| Amazon S3 | `s3://bucket/file.parquet` | `aws configure` or `aws sso login` |
| Google Cloud Storage | `gs://bucket/file.parquet` | `gcloud auth application-default login` |
| Azure Blob Storage | `az://container/file.parquet` | `az login`, and `AZURE_STORAGE_ACCOUNT_NAME` set |

A server inside the cloud needs no sign-in: compara uses the role the machine has. A public bucket needs none at all.

For MinIO, Ceph or another store that speaks S3, set `AWS_ENDPOINT_URL` to its address. [Addresses and credentials](../reference/addresses.md) has the full list.

## Read less

Of a Parquet file compara fetches only the columns it compares. This table has 20. Name the one you care about, and half of the file stays where it is:

<!-- run: compara-gen-data --rows 50k --format parquet --prefix accounts --out-dir s3/lake > /dev/null -->
```console
$ compara compare s3://lake/accounts_a.parquet s3://lake/accounts_b.parquet -k account_id,txn_id -c status
A s3://lake/accounts_a.parquet: downloaded 2.8 MB of 5.7 MB, 3 of 20 columns in 0.0s (56.9 MB/s)
B s3://lake/accounts_b.parquet: downloaded 2.8 MB of 5.7 MB, 3 of 20 columns in 0.0s (157.8 MB/s)
A 50,005 rows | B 50,003 rows | matched 49,950 (changed 1,481, 6 of them repeated keys) | added 50 | removed 50 | duplicate keys A 5, B 3 | engine parquet, 0.014s
```

CSV and JSON files are always read whole.

## Write the results there

`-o`, `--json` and `--export-dir` take an address too:

```console
$ compara compare s3://lake/orders/august.parquet s3://lake/orders/september.parquet -k order_id,line_no -i updated_at --json s3://lake/reports/summary.json --export-dir s3://lake/reports/diff/
A s3://lake/orders/august.parquet: downloaded 10.8 KB of 10.8 KB, 8 of 9 columns in 0.0s (3.1 MB/s)
B s3://lake/orders/september.parquet: downloaded 11.1 KB of 11.1 KB, 9 of 10 columns in 0.0s (3.0 MB/s)
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine parquet, 0.003s
note: column only in B, not compared: carrier
```
