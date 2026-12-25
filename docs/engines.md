# Engines and formats

Three backends, one result contract: every engine returns identical counts and
column statistics for the same input, and the test suite asserts it cell for
cell. `--engine auto` takes the first one that can load the input, in this
order.

| Engine | Implementation | Memory model | Use it for |
|---|---|---|---|
| `turbo` | mapped file, byte-level index; CSV, JSON and Parquet | off-heap bytes, index in memory | the default, and the fastest |
| `sortmerge` | external sort, merge join | bounded memory, spills to disk | files past what memory can index |
| `native` | over the `csv` crate | in-memory, row-oriented | the dependency-light baseline |

**Which to run: leave it to `auto`.** `auto` runs `turbo`, and `turbo` is
the fastest engine on every input it reads, so naming another engine, or
running a pair under two engines to compare them, gains nothing: every
engine gives the same answer. `auto` hands a CSV or TSV pair to
`sortmerge` by itself, and says so on standard error, in two cases only:

- `turbo`'s indexes do not fit the heap this process may have (a
  container's limit or `ulimit -d`), and that limit leaves `sortmerge` at
  least 10 MB; `sortmerge` spills to the temporary directory and takes a few
  times as long;
- `turbo` declines the file for what it is: lines that end in a carriage
  return alone, or a column name longer than 8 MB.

A stated budget (`--memory`, `COMPARA_MEMORY`) does not hand a pair over: one
that does not hold `turbo`'s indexes is refused, naming one that does.

Name `--engine sortmerge` yourself only to skip `turbo`'s attempt when you
already know its indexes cannot fit the limit, or to compare the pair under a
budget `turbo` refuses. `sortmerge` and `native`
read CSV and TSV only; Parquet and JSON are read by `turbo` alone.
Named with no memory limit set, or with one at least twice what the pair
is estimated to need, `sortmerge` and `native` say so on standard error
and answer all the same.

All three read values as text, with no type inference, so `1.0` and `1` stay
different unless a tolerance is set, and all three treat an empty field as
absent whether or not it is quoted. A Parquet column is the exception, on
either side: it stores typed values, so a column it holds as numbers
compares by value with the other file's text (`31.40` against the DOUBLE
31.4 is no change), and a date, time or timestamp column by instant (`T` or
a space, a zero fraction or none, `Z` or nothing).

## Input formats

`turbo` decides what a file is by its content rather than its name: a Parquet
magic number, a leading `{` or `[`, or a CSV header.

| Format | How it is read |
|---|---|
| CSV | mapped, scanned eight bytes at a time; a field is an offset and a length; a UTF-8 byte order mark is skipped; the separator (comma, semicolon, tab or pipe) is read from the header line unless `--delimiter` names it |
| TSV | the CSV reader with a tab for the separator, found in the header line like any other; the same rows as TSV and as CSV give the same answer and the same export |
| JSON | one object per line (NDJSON), one top-level array of objects, or objects one after another (`jq .`), with only space and a comma between two of them; a line break inside a string of NDJSON is refused (JSON writes it `\n`); the columns are the keys of every object, in the order the file first shows them, so a field a writer leaves out of its first row is still a column; a value is found by its key rather than its position, and a key is the name its escapes spell (`"caf\u00e9"` is `café`); `\uXXXX` is decoded, so an escaped and a literal character compare equal; `null` and a missing key are both absent; a name repeated in one object takes its last value, `null` included, key column or not; a name that is not UTF-8 is refused |
| Parquet | pages decoded into an arena; dictionary-encoded columns point at the dictionary entry, so a repeated value costs eight bytes a row |

**CSV as files have it.** Every engine reads a CSV file the same way,
the files that are not quite CSV included. A quote means something only as
the first byte of a field, so `5" nail` is the text it looks like. Text
after a closing quote stays in the value: `"ab"cd` is `abcd`. A quote that
is never closed takes the rest of the file as its field. Lines end in a
line feed, with or without a carriage return before it. A file whose lines
end in a carriage return alone (the classic Mac ending, Excel's "CSV
(Macintosh)") is read by `sortmerge` and `native`: `auto` compares it with
one of them and says so, and `--engine turbo` declines it.

**Nested JSON.** A value that is an object or an array is compared as its
JSON text: any difference inside it is a change to that column, and the
report and export show the text. The space between its tokens is not part
of it, and a string's characters are read however they are escaped
(`\u00e9` or `é`, `\/` or `/`), so the same records written pretty or
compact, by `jq` or by Python, are the same table. The order of an object's
keys and the spelling of a number (`1.0`, `1`) are as written, as a
top-level number's is: the same object with its keys in another order is a
change. To compare those by value, flatten nested values into top-level keys
first (`jq`, or the writer's own option), and each nested field becomes a
column compared on its own.

The Parquet reader is written here rather than taken from a crate, to keep that
representation instead of converting to Arrow arrays. It reads PLAIN,
dictionary (`PLAIN_DICTIONARY`, `RLE_DICTIONARY`), RLE booleans and the
version-2 delta encodings; uncompressed, snappy, gzip, zstd and LZ4-raw pages;
data pages v1 and v2; definition levels for optional columns. It refuses, by
name, nested or repeated schemas, `BYTE_STREAM_SPLIT`, LZO and Brotli.

A typed Parquet value is rendered to text by a fixed rule: byte arrays as their
bytes, booleans `true`/`false`, integers and decimals in full, floats in the
shortest round-trip form (a half-precision one as the 32-bit float it is; of two
as short and as near, the one that ends in an even digit), dates `YYYY-MM-DD`,
timestamps ISO 8601, UUIDs in their 36 lower-case characters.
`tests/fixtures/formats/typed.csv`, `uuid_a.csv`, `half.csv` and `ties.csv` are
that rule written down. DuckDB writes some 32-bit floats to a CSV in more digits
than that (`448290.375` for `448290.38`): compare those with `--tolerance`, or
as Parquet. Of several files read as one table each is rendered by its own
schema, so a decimal is `1.50` where its file has it with two digits after the
point and `1.500` where the next has three: the same value, and two keys.

Every compared column of a Parquet file is decoded into memory, a word per
cell and its values' text, before the join. Under a stated budget
(`--memory`, `COMPARA_MEMORY`) the footer and page headers say how much that
is, and a budget that cannot hold it, the key indexes and a column of each
file in flight is refused before a page is decoded, with the budget that
would do; the budget left over sets how many columns are decoded at once.
A column in flight is a word per row and its largest page, decompressed: a
writer that looks at a page's size every thousand rows makes one of 50 MB of
rows of 50 KB. The headers do not say how much text a page of prefix-shared
values (`DELTA_BYTE_ARRAY`) has, so under a budget their lengths are read
first, which decompresses those pages once more.
A Parquet file against a text one is refused only a budget under what its
decode holds for certain (a word per cell, the text of pages that give its
length, and a page), and stopped before its decode takes more than the budget, or
once the text file is found to have more rows than a sample of it gave and
their index needs more than the budget has left.

Under every engine, a stated budget also counts the rows a report (`-o`) and
an export (`--export-dir`) hold, which are known only once the inputs are
read. Each row the lists of changed, added and removed rows keep is counted
at its bytes, beside what the engine holds (counted as it holds it:
`turbo`'s index and decoded Parquet columns as allocated, `native`'s stores,
`sortmerge`'s merge buffers at their share of the budget), and a run they
would take past the budget is refused once the lists are filled, naming a
`--memory` that holds them and, for a report, a `--max-rows` that does.
`sortmerge` counts its sort the same way, two batches of each file's rows,
each a sixteenth of the budget and at least 1 MB, or as long as the longest
row: a budget that does not hold them is refused with the one that does,
from the files' first rows before anything is sorted, or once longer rows
are read. Nothing the process or the allocator holds is read for it, so the same
files, budget, `--threads` and `--max-rows` answer or are refused the same
on every system and every run, and in a library call. Without a report the engines hold none of its rows,
and under a budget `turbo` writes an export's changed rows a few megabytes
at a time. Which rows differ, and how long they are, is not known before the
files are read, so `turbo`'s refusal there names a budget for a report or an
export that holds the rows of a pair where 1 in 100 differs, as long as a
sample of them, and the keys of as many changed rows as the smaller file has;
where one of the two takes less, or no differing row at all, it also names the
smaller budget and the pairs that one holds. With more or longer rows that
differ, the run may be refused again once they are read, naming what holds
them.

Two Parquet files take a columnar path instead, which never builds a row: it
joins on the key columns, then compares one column at a time, string columns
by dictionary id or bytes and booleans, integers, floats, dates, times,
timestamps and decimals of up to eight bytes as one word per value. A cell is
rendered by the rule above only when the report shows it or `--export-dir`
lists it. Added and removed rows are known from the join, so their cells are
written out during that pass; which rows changed is known only after the last
column, so an export reads the compared columns once more and writes out just
those rows. It costs that second pass and the text it writes, rather than
holding every column of both files at once. How many columns are in flight
at once is set by the budget (`--memory`, `COMPARA_MEMORY`, or what the
machine has free) and, under a heap limit (a container's limit or
`ulimit -d`), by the room that limit leaves once the key columns are joined:
the costliest columns are counted as if they all overlap, so the room a run
needs does not depend on which columns its threads happen to read together.
Under a stated budget each column's cost is read from the footers the same
way, and a budget that cannot hold the key columns, their index and the
costliest column is refused before anything is read, naming one that can.
With a report, what its rows of changed, added and removed cells take is
known only as the columns are compared, and so is what an export's changed
rows will take: each column counts them, and a report or export that would
take the run past the budget is refused once every column is counted,
naming the budget it needs, rather than answered over it. A budget, like a heap limit, under twice what the run is estimated
to need has every thread share one malloc arena and run on a smaller stack,
so it counts half a megabyte a thread, where an arena each counts four. A column the two files store as
different types, or in an encoding other than PLAIN, dictionary and, for
booleans, RLE, goes the row-by-row way instead, with the same answer; data
pages v1 and v2 are read either way. A file
compressed with LZO or Brotli is read by neither way: the refusal names the
file and the codecs to recompress it with.
