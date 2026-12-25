# Compare tables in object storage and on the web

Any file argument can be a URL, and so can `-o`, `--json` and
`--export-dir`:

```sh
compara compare s3://lake/orders/2026-09.parquet s3://lake/orders/2026-10.parquet -k order_id \
  --json s3://reports/orders/summary.json --export-dir s3://reports/orders/diff/
compara compare gs://bucket/export.csv.gz az://container/warehouse.parquet -k id
compara compare s3://lake/orders/run=41/ 's3://lake/orders/run=42/date=2026-10-*/*.parquet' -k order_id
compara compare "https://bucket.s3.amazonaws.com/a.csv?X-Amz-Signature=..." b.csv -k id
aws s3 cp s3://bucket/a.ndjson - | compara compare - b.ndjson -k id --json -
```

| Scheme | Credentials, as that cloud's own tools find them |
|---|---|
| `s3://`, `s3a://` | `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`, a `~/.aws` profile (`AWS_PROFILE`) -- static keys, or SSO, an assumed role or a `credential_process`, resolved the way the AWS CLI resolves them -- web identity (EKS), the ECS task role, instance metadata. `AWS_ENDPOINT_URL` for MinIO, R2, Ceph and the like. The bucket's region is looked up when none is set. |
| `gs://` | `GOOGLE_APPLICATION_CREDENTIALS`, application default credentials (`gcloud auth application-default login`), the metadata server (GKE, Cloud Run). |
| `az://`, `abfs(s)://`, `azure://`, `adl://` | `AZURE_STORAGE_ACCOUNT_NAME` with a key (`AZURE_STORAGE_ACCOUNT_KEY`), a SAS token (`AZURE_STORAGE_SAS_KEY`), a service principal, managed or workload identity, or an `az login` when there is nothing else. |
| `http://`, `https://` | none: the URL is fetched as given, so a presigned S3 URL or an Azure SAS URL works as it is. A refused one that names a bucket or a storage account is retried signed. |

- **No credentials, no setup**: with none to be found, a public bucket
  (open data on S3 or GCS) is read unsigned, and the note on stderr says so;
  a private one fails with what to set.
- **Parquet is read as far as the comparison reads it**: the footer, then
  only the column chunks of the key and compared columns. `--compare` on two
  columns of a 200-column table fetches those two; `compara columns` fetches
  the last 64 KB.
- **Everything else is read in parallel ranges** (8 MB, sixteen at a time,
  `COMPARA_FETCH_CONCURRENCY`) into a temporary file in `TMPDIR`. Gzip and
  zstd files, local or remote, are read as what they hold; one that expands
  past 1 GB to more than 1000 times its size, by itself or as one of a
  table's files, is refused as a decompression bomb
  (`COMPARA_MAX_EXPANSION=<times>`, 0 for no limit).
- **Link-local addresses are not read**: an `http(s)://` table at
  169.254.0.0/16, fe80::/10 or fd00:ec2::254 (where cloud machines get
  their credentials), by address, by name or by a redirect, is refused;
  `COMPARA_ALLOW_LINK_LOCAL=1` allows it. Redirects stop after 10.
- **A table of many files is one side**: a directory, a quoted glob, or an
  object storage prefix is its files read as one table, in path order:
  Spark and Hive output (`date=2026-10-01/part-00000.snappy.parquet`), a
  warehouse unload (`unload/0000_part_00.csv.gz`). CSV parts must share a
  header and Parquet parts the names, the order and the storage types of their
  columns, and the error names the part that does not. A timestamp's unit or a
  decimal's scale may differ from part to part: each is read by its own. From
  object storage the parts are fetched together, sixteen ranges in
  flight across all of them, and Parquet parts only as far as the comparison
  reads them. Hive partitions are columns: under `orders/`, the parts of
  `date=2026-10-01/region=eu/` carry `date` and `region` (as text), so
  `-k date,order_id` keys a table whose ids repeat from day to day, and a
  partitioned table compares with a flat export that has those columns. A
  part whose rows hold such a column too takes the directory's value in
  every row, as DuckDB and Polars read the table.
  Names starting with `.` or `_` (`_SUCCESS`, `.crc`) are passed over.
- **A Delta table is read at a version**: `s3://lake/orders/` is its latest
  version, `s3://lake/orders@v41` the forty-first: the files its log
  (`_delta_log/`, checkpoint and commits) says make that version, and no
  others, so two versions compare like two tables:
  `compara compare s3://lake/orders@v41 s3://lake/orders -k order_id`.
  Deletion vectors and column mapping are refused rather than read wrong; an
  Iceberg table is refused.
- **Every range is read from one version of the object** (`If-Match` on its
  ETag, and each answer's ETag and size checked, for servers that ignore
  `If-Match`): an object overwritten mid-read is an error, not a file
  stitched from two versions. Throttled and dropped ranges are retried, and
  so is a request whose server sends nothing for 30 s
  (`COMPARA_READ_TIMEOUT`); a slow one that keeps sending is waited for. A
  server that sends nothing on any request for twice that is an error.
- **A download has a size cap**: what `TMPDIR`'s disk had free when the
  first download in flight started, what the run itself has written there not
  counted, less 1 GB or 5% of the disk (whichever
  is more, at most half of what is free), shared by the downloads in flight
  together (A and B, the parts of a prefix); and for each download
  `COMPARA_MAX_DOWNLOAD` (`512M`, `8G`, as `--memory` takes) where that is
  lower. The same on Linux, macOS and Windows. A body over it is refused (exit 2) by its
  Content-Length before a byte is written, or, from a server that sends no
  length, as it passes the cap, so an endless one stops before the disk
  fills; the error names the URL, the size reached, the cap, `TMPDIR` and
  `COMPARA_MAX_DOWNLOAD`. A full `TMPDIR` is said as that.
- **Every input shares `TMPDIR`'s room**: a download, a spooled standard
  input, a decompressed copy and a table's files joined, partition values and
  all, are counted together as they are written, A's and B's. They may take
  what the disk had free when the first was made, what a download keeps free
  included; one that would pass it is refused (exit 2) before the write, with
  the file, the room and `TMPDIR` named, and nothing is left there.
- **Outputs go up** in one request, or as a multipart upload for a large
  export. `--json -` prints the summary on stdout and the counts on stderr.
  A plain `http(s)://` PUT is sent from the file as the server takes it; a
  server that stops taking it, or never answers, is an error after 30 s
  (`COMPARA_READ_TIMEOUT`) and the time what it may still be reading would
  take at 16 KB/s: a server taking it at 16 KB/s or more is waited for,
  and the error names that floor.
