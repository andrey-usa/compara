-- One small table in each page compression, for a side made of files that
-- differ in it, written by DuckDB (`duckdb :memory: <
-- scripts/make_mixed_codec_fixtures.sql`, run in tests/fixtures/formats).
-- `label` and `qty` repeat, so they are stored as a dictionary; `note` and
-- `price` do not, so they are plain. Every column but `id` and `flag` has
-- nulls. `mix_b` is the same rows with some changed.
CREATE TABLE t AS
SELECT
  i AS id,
  CASE WHEN i % 13 = 0 THEN NULL ELSE 'label ' || (i % 5) END AS label,
  CASE WHEN i % 11 = 0 THEN NULL ELSE 'note ' || (i * 7919) END AS note,
  CASE WHEN i % 7 = 0 THEN NULL ELSE i % 6 END::INTEGER AS qty,
  CASE WHEN i % 9 = 0 THEN NULL ELSE i * 1.25 END::DOUBLE AS price,
  (i % 3 = 0) AS flag
FROM range(200) r(i);
COPY t TO 'mix_none.parquet' (FORMAT parquet, COMPRESSION uncompressed);
COPY t TO 'mix_snappy.parquet' (FORMAT parquet, COMPRESSION snappy);
COPY t TO 'mix_gzip.parquet' (FORMAT parquet, COMPRESSION gzip);
COPY t TO 'mix_zstd.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (
  SELECT
    id,
    CASE WHEN id % 10 = 0 THEN 'other' ELSE label END AS label,
    CASE WHEN id % 17 = 0 THEN 'new ' || id ELSE note END AS note,
    CASE WHEN id % 19 = 0 THEN 0 ELSE qty END::INTEGER AS qty,
    CASE WHEN id % 23 = 0 THEN NULL ELSE price END AS price,
    CASE WHEN id % 29 = 0 THEN NOT flag ELSE flag END AS flag
  FROM t
) TO 'mix_b.parquet' (FORMAT parquet, COMPRESSION snappy);
