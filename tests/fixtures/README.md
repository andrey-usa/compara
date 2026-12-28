# Awkward input

One pair of files holding every shape that has broken an engine in this project, or plausibly
could. Both wrong answers this tool has shipped needed neither an unusual option nor a malformed
file. One wanted a key in the last eight bytes of the file, the other a key outside ASCII, so the
generated benchmark data, which is uniform and pure ASCII, could never have found either.

| Row | What it is there for |
|---|---|
| `CAFÉ` / `café` | a non-ASCII key differing only in case |
| `  padded  ` / `padded` | whitespace around a key, which only `--trim` may ignore |
| `K` (U+212A) / `k` | a case fold that crosses the ASCII boundary and changes the byte length |
| `"has,comma"` | a quoted key holding the delimiter |
| `"a""b"` | a quoted key holding a doubled quote, the one value that is not a slice of the file |
| `"two\nlines"` | a quoted key holding a newline, which row splitting must not treat as a row end |
| `dup` twice | a duplicate key |
| `blank` | an empty value |
| `gone` / `extra` | a key on one side only |
| `z` | a short key in the last row, so it lands within eight bytes of the end of the file |

What the tests assert is not a particular answer but that the implementations cannot disagree about
one. Under the default options `CAFÉ` and `café` are different keys; under `--ignore-case` they are
the same. Either is a defensible answer. Two implementations giving different ones is not.

`tests/sortmerge.rs` runs it through every engine under each combination of `--trim` and
`--ignore-case`.

# Formats

`formats/` holds one small table written twelve ways, and the point of it is the same as above: what
the tests assert is not a particular answer but that the readers cannot disagree about one. The
comparison has to return identical counts and identical per-column stats whether a side arrives as
CSV, as newline-delimited JSON, or as any of the Parquet encodings a writer might choose.

| File | The writer decision it covers |
|---|---|
| `a.csv`, `b.csv` | the reference answer everything else is held to |
| `a.ndjson`, `b.ndjson` | the same rows as one JSON object per line |
| `a_dict_snappy.parquet` | dictionary encoding, snappy — what DuckDB and pyarrow write by default |
| `a_plain_none.parquet` | no dictionary, no compression: the plain byte-array path |
| `a_dict_gzip.parquet` | gzip pages |
| `a_plain_zstd.parquet` | zstd pages |
| `a_plain_lz4.parquet` | LZ4 pages, whose block format the readers decode themselves |
| `a_delta_v2.parquet` | version-2 data pages with the DELTA_BYTE_ARRAY family, a different decoder |
| `a_dict_v2.parquet` | version-2 data pages with dictionary encoding and snappy, a page left uncompressed where that saves nothing — what pyarrow writes by default since 27 |
| `a_plain_v2.parquet`, `a_mostly_raw_v2.parquet` | version-2 pages of plain values in five row groups: zstd in one; in the other snappy, with compressed and uncompressed pages in one column |
| `a_dlba_v1.parquet`, `b_dba_v1.parquet` | version-1 data pages, every column DELTA_LENGTH_BYTE_ARRAY in one and DELTA_BYTE_ARRAY in the other: the columnar path declines them and the row reader answers |
| `a_dict_row_groups.parquet` | five row groups, so a dictionary has to be carried per column chunk |
| `sparse_a.parquet`, `sparse_b.parquet` | text columns with no value in the whole file, or in some of its three row groups, on version-1 dictionary pages: their dictionaries are empty |
| `sparse_a_v2.parquet` | `sparse_a.parquet`'s table on version-2 pages |
| `nulls_delta.parquet`, `nulls_plain.parquet`, `nulls.csv` | one table with pages of nulls alone, by arrow-rs, which stores nothing at all for their values, and pages of one value, which a delta encoding keeps in its header: delta encodings in every column in one, and in the other only in the two columns that are empty throughout; and as text (`scripts/make_null_page_fixtures.py`) |
| `tiny_dict_v1.parquet`, `tiny_dict_v2.parquet`, `tiny_plain_v1.parquet`, `tiny_plain_v2.parquet` | one table of 48 rows, uncompressed and with no statistics, dictionary and plain pages of both versions: files of a few dozen bytes a page, for `tests/damaged.rs` to change a byte of |
| `typed.parquet` + `typed.csv` | every non-string type, against the text it is required to render as |
| `wide.parquet`, `wide_delta.parquet` + `wide.csv` | decimals of more than 38 digits, which take more than 16 bytes each, and unsigned numbers either side of 2^63, on dictionary pages and delta-encoded, against their text |
| `uuid_a.parquet`, `uuid_b.parquet`, `uuid_a_plain.parquet`, `uuid_b_plain.parquet`, `uuid_a_delta.parquet` + `uuid_a.csv`, `uuid_b.csv` | a pair keyed by a UUID, on dictionary, plain and delta-encoded pages, against its text; some of the UUIDs are bytes that `--trim`, `--ignore-case` or `--tolerance` would change if they were taken for text |
| `long_a.parquet`, `long_b.parquet`, `long_a_plain.parquet`, `long_b_plain.parquet`, `long_b_scale.parquet` | a pair of decimals of 9, 16 and 32 bytes and of 20-byte values, on dictionary and on plain pages, the second with those values at any length: the columnar path compares them as they are stored and must give the row-by-row answer. The last has one of the decimals at another scale, which it does not compare |
| `half.parquet`, `half_delta.parquet` + `half.csv` | half-precision floats beside 32-bit floats of the same values, against the text both have |
| `ties.parquet` + `ties.csv` | floats of both sizes that lie halfway between their two shortest spellings, against the even one, in the digits pyarrow writes |
| `kinds_1.parquet`, `kinds_2.parquet` + `kinds.csv` | two files of one table that store its columns in the same physical types and mean other things by them (a unit, a zone, a scale, a date, a sign, a UUID, a FLOAT16, a decimal against digits, a timestamp against whole numbers), against the text of both, the first one's rows first |
| `kinds_3.parquet` | `kinds_2.parquet` with the digits of `total` written another way, as text another value and as a number the same |
| `stores_1.parquet` to `stores_3.parquet` + `stores.csv` | three files of one table that store its columns in other physical types (a wider number, a float for a whole one with nulls, no value yet, INT96, text), or in one type, required in one and nullable in the next, against the text of all three, file by file |
| `stores_1_turned.parquet` to `stores_3_turned.parquet` | the same three files, each with its columns in the opposite order |
| `words_a.parquet`, `words_b.parquet` | a pair of numbers, dates, times and booleans, with nulls, both zeros, NaN and infinities, on dictionary pages: the columnar path compares these a word per value and must give the row-by-row answer |
| `words_a_plain.parquet`, `words_b_plain.parquet` | the same pair on plain uncompressed pages, with the decimals stored as integers, as DuckDB writes them |
| `words_a_v2.parquet`, `words_b_v2.parquet`, `words_a_plain_v2.parquet`, `words_b_plain_v2.parquet` | the same pair on version-2 pages, dictionary and plain, where pyarrow stores booleans as runs |
| `words_a_delta_v2.parquet` | A on version-2 pages of the delta encodings: 32-bit numbers whose deltas wrap at 32 bits, and decimals as fixed-length values |
| `words_b_wider.parquet` | B with one column stored as INT64, which the columnar path does not compare word for word with A's INT32 |
| `rg_snappy.parquet`, `rg_zstd.parquet`, `rg_none.parquet` | four row groups, a string column dictionary encoded in two of them and plain in the other two, nulls in most columns: a column read in runs of row groups on several threads must read as it does in one pass. Written by DuckDB (`scripts/make_row_group_fixtures.sql`) |
| `mix_none.parquet`, `mix_snappy.parquet`, `mix_gzip.parquet`, `mix_zstd.parquet`, `mix_b.parquet` | one table in four page compressions, and the table it is compared with: any two of the four as one side, in either order, must read as one table. Dictionary and plain pages of text and of numbers, nulls in most columns. Written by DuckDB 2.0.1 (`scripts/make_mixed_codec_fixtures.sql`) |
| `cut_fastparquet.parquet`, `cut_polars.parquet`, `cut_whole.parquet`, `cut.csv` | one table by two writers that end a page's last bit-packed group after its last value instead of writing the group in full, fastparquet 2026.5.0 (version-1 pages) and Polars 0.19.19 (version-2 pages); by fastparquet as plain values, which have no groups; and as text (`scripts/make_cut_group_fixtures.py`) |

They are written by pyarrow (`scripts/make_parquet_fixtures.py`), not by this project: a reader
tested only against files its own writer produced tests nothing. `typed.csv` is the stated
expectation for how a typed column becomes text (integers and decimals in full, floats in the
shortest round-trip form, dates `YYYY-MM-DD`, timestamps ISO 8601), and `uuid_a.csv` and `half.csv`
are for UUIDs and half-precision floats, so a change to that rule fails a test rather than passing
quietly.

# Budget

`budget/long_text_a.parquet` and `budget/long_text_b.parquet` hold 20 MB of nullable text each, one
page of it, in 5.5 KB: what a run holds of such a file against the budget it was given is all theirs
to show. `tests/turbo_budget.rs` writes the same rows as CSV. Written by
`scripts/make_long_text_fixtures.py`, as are `budget/long_bytes_a.parquet` and
`budget/long_bytes_b.parquet`: 2 MB of digests each in a column of bytes that says nothing of text,
which take twice as much in a report, where a byte that is no UTF-8 is a character of three.

# Fold

`fold/` is one small pair, written as CSV, newline-delimited JSON and dictionary and plain Parquet,
for `--ignore-case` outside ASCII: compara folds Unicode case, so keys and values whose case differs
only beyond ASCII (`CAFÉ`/`café`, `K` U+212A/`k`) must match the same way in every format.
`scripts/make_fold_fixtures.py` writes the files and says what each row is for.

Its `pad` column holds values that are only whitespace, which generated data never does. Under
`--trim` such a value is nothing, and nothing is absent, as an empty cell is, in every format.
Before 0.7.0 it was a value unless `--empty-is-null` was given too, and the Parquet path once
read it otherwise than CSV did.

# Delta

`delta/` holds two Parquet files of the shape of a Delta table's checkpoint, one row an action and
every column of the other actions null in it. `src/parquet.rs` reads them.

| File | What it is there for |
|---|---|
| `checkpoint.parquet` | the checkpoint of a table of four appends and a delete, as `deltalake` 1.7 writes it |
| `mostly_null.parquet` | 5,000,002 rows in 10 KB, null but for `add.path` in the first and the last: a run of nulls is a few bytes however long, so a file's size says nothing of its rows (written by pyarrow, one row group, version-2 pages) |

# Hostile

`hostile/` holds Parquet files that are not meant to be compared at all: each broke a reader once,
and `tests/hostile.rs` requires a clean refusal from all of them. The rest of that test's cases are
footers small enough to write inline.

| File | What it was |
|---|---|
| `zstd_bomb.parquet` | one zstd page whose header says 36 KB and whose stream inflates to 256 MB of zeros (written by pyarrow, then the page body swapped) |
| `negative_page_size.parquet` | a mutant of `formats/b_dict_snappy.parquet` with a negative compressed page size |
| `delta_header.parquet` | a mutant of `formats/a_delta_v2.parquet` whose `DELTA_BINARY_PACKED` header asks for a 10^16-value miniblock |
| `page_values_bomb.parquet` | found by fuzzing: a data page that claims 1.47 billion values in 1.5 KB |
| `bit_width_overflow.parquet` | found by fuzzing: a page whose packed values claim 110 bits each |
| `snappy_length.parquet` | found by fuzzing: a snappy page of 11 bytes by its header whose stream opens with a length of 11.5 GB |
| `dict_index_past_end.parquet` | a dictionary of three strings, and a data page whose run of 100 indices names a fourth (written by pyarrow, then the run's value byte set to 3) |
| `run_past_page.parquet` | `formats/mix_zstd.parquet` with one byte changed in `qty`'s compressed page, which still expands: a bit-packed run in it claims 592 million values where 248 have bytes, and was read as 172 changed rows where 52 are |
