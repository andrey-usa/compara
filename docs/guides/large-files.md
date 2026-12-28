# Compare files larger than memory

You don't have to do anything. compara doesn't load a CSV file into memory, it only keeps an index of the keys there. For two files with ten million rows each, 3.7 GB together, that was [0.45 GB](../benchmarks.md#memory).

In a container even the index may not fit the memory limit. compara then sorts the files on disk, and a note says so. That takes a few times as long, and the answer is the same.

## Set a limit yourself

On a machine that others use too, `--memory` says how much compara may take. If that isn't enough, compara stops before it reads the files, and names what it needs:

<!-- run -->
```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no --memory 2M
error: comparing these files with the turbo engine needs about 6 MB here (both files' key indexes, and the program and its threads), more than the 2.0 MB budget: give `--memory 6M` or more; where many keys repeat it may be refused again, once they are read
```

For CSV files you can also add `--engine sortmerge`. It sorts on disk from the start, and works with much less.

## Two large Parquet files

Parquet files are packed, so they need more memory than their size suggests. compara then reads fewer columns at once. If one column at a time is still too much, compare fewer columns with `-c`, or split the table by a [partition](many-files.md).

## Room on the disk

Some work needs a temporary file: sorting, files from the cloud, and compressed files. They go to the system's temporary folder. Set `TMPDIR` to use a larger disk:

<!-- not run -->
```sh
TMPDIR=/data/tmp compara compare s3://lake/old.csv.gz s3://lake/new.csv.gz -k id
```

`compara env` prints the memory, the processors and the temporary folder that compara sees. [Memory and disk](../concepts/memory.md) explains the rest.
