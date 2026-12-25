# On object storage

Ten million rows on each side, read from an S3 server on the same machine:

<!-- bars -->
| Tables on S3 | compara | DuckDB 2.0.0 |
|---|---:|---:|
| Parquet, all columns | 9.5 s | 25.3 s |
| Parquet, one compared column | 6.7 s | 10.3 s |
| Parquet, 9 files under a prefix | 3.5 s | 20.8 s |
| CSV, 1.7 GB on each side | 21.5 s | 60.2 s |

The most memory each of them held:

<!-- bars -->
| Tables on S3 | compara | DuckDB 2.0.0 |
|---|---:|---:|
| Parquet, all columns | 2.7 GB | 9.7 GB |
| Parquet, one compared column | 2.0 GB | 3.9 GB |
| Parquet, 9 files under a prefix | 3.8 GB | 9.1 GB |
| CSV, 1.7 GB on each side | 4.1 GB | 13.8 GB |

## How it was measured

- Each figure is the best of three runs, from [this run](https://github.com/andrey-usa/compara-polyglot-experiments/actions/runs/39793328982).
- The machine has 4 processor cores. The S3 server is SeaweedFS.
- Both tools found the same differences.
- The server sends one file at about 90 MB/s. That is most of compara's time for single files. Nine files at once come at 340 MB/s.
