# Memory and disk

compara takes what it needs, up to the limit of the machine or the container. What that is depends on the files.

| Files | What is in memory |
|---|---|
| CSV, TSV, JSON | An index of the keys. The files themselves stay on disk, and the system reads the parts that are needed |
| Two Parquet files | The key columns, and a few of the other columns at a time |
| A Parquet file and a CSV file | The compared columns of the Parquet file, and an index |

A report or an export also keeps the rows it will show. If nearly every row changed, that can be the largest part.

## A limit you set

`--memory 2G` sets a limit, and so does the variable `COMPARA_MEMORY`. A comparison that needs more stops with an error, and the error says how much would do. Here it's the report that is too large:

<!-- run -->
<!-- run: seq 20000 | awk 'BEGIN{print "id,note"} {printf "%d,%300d\n",$1,1}' > old.csv && seq 20000 | awk 'BEGIN{print "id,note"} {printf "%d,%300d\n",$1,2}' > new.csv -->
```console
$ compara compare old.csv new.csv -k id -o report.html --memory 12M
error: the report's rows need 22.1 MB here beside the 7.2 MB the run needs without them, more than the 12.0 MB budget: give `--memory 30M` or more, or `--max-rows 3826` or fewer
```

The same files with the same options and limit always give the same result, on every system.

With two Parquet files the limit also decides how many columns are read at once. More memory is faster there.

## In a container

compara sees the container's limit and stays a little below it. It uses as many threads as the container may use processors. When memory runs out you get an error, or for CSV files a comparison that [sorts on disk](engines.md#when-compara-changes-to-sortmerge). The system doesn't have to stop the container.

## Temporary files

These go to the folder that `TMPDIR` names, or else to the system's own:

- CSV and JSON files from the cloud or the web. Of Parquet files only the needed parts are loaded, into memory.
- The contents of compressed files.
- What comes from standard input.
- The sorted parts of `sortmerge`.

They can only be read by you, and compara deletes them at the end. It checks the room before it writes, and stops with an error in place of filling the disk.

## See what compara sees

`compara env` prints the processors, the memory, the limit and the temporary folder:

<!-- not run -->
```console
$ compara env
compara 0.10.0
cloud inputs: s3://, gs://, az://, http(s):// (credentials from the environment)
cpus: 4
memory: 13673 MB limit, 13673 MB available
container memory limit: 13673 MB
heap limit: 12819 MB (from the container's; out of memory is refused, not killed)
…
temp dir: /tmp (writable, 38.1 GB free)
```
