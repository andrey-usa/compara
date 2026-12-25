# Addresses and credentials

Everywhere you can name a file, you can use one of these.

| Address | What it is |
|---|---|
| `orders.csv` | A file |
| `orders/` | A folder. Its files are read as one table |
| `'orders/date=2026-10-*/*.csv'` | The files that match. `**` stands for any number of folders |
| `lake/orders@v41` | A version of a Delta table |
| `-` | Standard input |
| `https://…`, `http://…` | A file on the web |
| `s3://bucket/…` | Amazon S3, and stores that speak its language |
| `gs://bucket/…` | Google Cloud Storage |
| `az://container/…` | Azure Blob Storage. Also `abfs://`, `abfss://`, `azure://` and `adl://` |

Folders, patterns and versions work in the cloud too: `s3://lake/orders@v41`. The two sides can be in different places:

<!-- run -->
<!-- run: mkdir -p s3/lake && cp examples/orders_2026-08.parquet s3/lake/orders.parquet -->
```console
$ compara compare s3://lake/orders.parquet examples/orders_2026-08.csv -k order_id,line_no -i updated_at
A s3://lake/orders.parquet: downloaded 10.8 KB of 10.8 KB, 8 of 9 columns in 0.0s (1.8 MB/s)
A 800 rows | B 800 rows | matched 799 (changed 0) | added 0 | removed 0 | duplicate keys A 1, B 1 | engine turbo, 0.001s
```

## Amazon S3

compara looks in this order, like Amazon's own tools:

1. `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for keys that expire, `AWS_SESSION_TOKEN`
2. A profile in `~/.aws`, also one with single sign-on or a role. `AWS_PROFILE` picks one
3. The role of the pod, the container or the machine

It finds the bucket's region by itself, unless `AWS_REGION` names one. For MinIO, Ceph and other stores, `AWS_ENDPOINT_URL` is their address.

## Google Cloud Storage

1. The file that `GOOGLE_APPLICATION_CREDENTIALS` names
2. What `gcloud auth application-default login` saved
3. The service account of the machine or the pod

## Azure Blob Storage

`AZURE_STORAGE_ACCOUNT_NAME` names the account. To sign in, compara takes the first of these that is there:

- the account's key in `AZURE_STORAGE_ACCOUNT_KEY`
- a shared access signature in `AZURE_STORAGE_SAS_KEY`
- an application in `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET` and `AZURE_TENANT_ID`
- the identity of the machine or the pod
- what `az login` saved

## Without credentials

A public bucket is read without any, and a note says so. For a private one, the error says what to set.

## The web

An `https://` address is fetched as it is, so a link with a signature works. compara follows up to ten redirects. It doesn't read link-local addresses such as `169.254.169.254`, where cloud machines keep their credentials.

## While it loads

- The connection may break. If the server can send a file in parts, compara asks again for the one that is missing.
- The file may be overwritten meanwhile. compara notices, and stops with an error.
- The disk may be too small. compara stops with an error, and removes what it loaded. `TMPDIR` names another folder.

[Environment variables](environment.md) has settings for slow servers and large files.
