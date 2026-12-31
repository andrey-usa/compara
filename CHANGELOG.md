# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Breaking

- **Rows of a repeated key that differ make the run exit 1.** Of a key met more than
  once in a file only the first row was compared, and a change in the others was
  not found: `1,a,1` and `1,b,2` against `1,a,1` and `1,b,3` exited 0. Now the
  rows of such a key are compared as a group, in any order: each needs an equal
  row in the other file, or the key counts as changed, once. A run that passed can
  fail now. If those rows may differ, take them out of the files first; if they are
  not one thing, give `--key` the column that tells them apart.
- The same rows of a key in another order no longer count as a change.
- The line of counts says how many of the changed keys are repeated ones,
  `(changed 104, 2 of them repeated keys)`, where there is one. The JSON summary
  always has the number, `counts.changed_dup_keys`.
- With `--tolerance`, rows of one key that are too many and too alike to be paired
  off, thousands of them, are an error, exit code 2, that names the key.
- For the library: `Counts` has the public field `changed_dup_keys`, so code that
  writes it out field by field needs it. `Profile::apply_to` takes the profile itself,
  and `Want::for_options` returns a `Result`. `memory::Input::Text` has the field
  `fewest`, the fewest rows the file may have.
- **A quote that is never closed in a CSV stops the run**, exit code 2, with its line.
  Every row after it was read as part of one value and was not compared: a file of
  two rows with `1,"a` in the first counted as one row, and as unchanged beside
  itself. In a folder of files the next file's first quote closed it; now the file
  is named. `compara head` says the same of the rows it shows.
- **A carriage return outside quotes that no line feed follows stops the run too**, in
  a CSV whose header ends in a line feed. `auto` and `turbo` dropped it at the end
  of a value, so that `a` and a carriage return were equal to `a`, and kept it
  elsewhere, where `sortmerge` and `native` ended the row. Files in which every line
  ends in a carriage return alone are read as before.

### Added

- `--fail-on-columns` makes the exit code 4 when a column is in one file only, unless
  `-i` names it or `-c` names the columns to compare. A note was all that said so.
- npm has compara again, from 0.12.0 on: `npm install -g compara` or `npx compara`, with
  a build for each system in a package of its own and provenance. It had 0.5.3 before.
- `compara-gen-data --repeat-keys` writes a pair in which one key in ten has two
  rows in each file.
- `compara-gen-data --columns N` writes a pair of 20 or more columns.
- For the library: `memory::hold_budgets_as_the_command_line()`, called before any
  thread is started, sets the process's allocator up as the command line does, so that
  a comparison with `Options::memory` set does not pass its budget by a heap a thread.

### Changed

- In the report, a key whose rows are the same but for their number says that one
  file has more rows with it.
- Files in which many keys repeat take longer, since all their rows are compared.
  With 200,000 rows a side and one key in ten on two rows, `auto` takes 0.6% more
  instructions on CSV and 10% more on Parquet
  ([run 52990442653](https://github.com/andrey-usa/compara/actions/runs/52990442653)).
  Where nearly every key repeats, a CSV pair takes 0.75 to 1.6 times as long as in 0.12.0
  on two threads, up to 2.4 times on one thread and up to 4 times where every value is
  quoted, and up to 94 MB more memory (3M rows a file, a local measurement).
- `auto` takes less than half the time on a pair of CSV files of 256 MB or more that is
  read from disk and in which nearly every key repeats: 1.2 s where 0.12.0 took 4.3 with
  50 rows a key, and 1.6 where it took 3.3 with two, of 4M rows a file on two threads
  (a disk held to 542 MB/s, a local measurement). With a report it takes less than half
  the memory too.
- Of the objects under a prefix, or matching a pattern, the ends are no longer all held
  in memory at once, 64 KB of each. They go to the temporary file as they come, and a
  prefix it has no room for is refused before most of them are fetched.
- Text under a prefix that is partitioned by its paths is asked for once an object, not
  twice.
- Many small objects of text under a prefix that is partitioned by its paths, or
  compressed, are downloaded sixteen at a time, not four.
- `compara columns` reads no more of a CSV object than the 64 KB its header ends in, or
  as much again until it does. It downloaded the whole object.
- `compara head` downloads no more of an object than the rows it shows are in: the
  start of a CSV or of newline-delimited JSON, or the first row groups of a Parquet
  file. Of the later objects under a prefix it reads the start of text and the footer
  of Parquet. It downloaded them all.
- `turbo`, which also compares a Parquet file with a CSV one, writes a Parquet file's
  columns into its rows a block of rows at a time.
- `turbo` takes less time on Parquet columns of numbers, decimals, dates and times, and
  so does an export of them: each value was made a string of its own before it was
  written.
- `turbo` takes less time on Parquet files of thousands of columns.
- `auto` compares two Parquet files a column at a time where one has decimals of more
  than eighteen digits, or bytes of one fixed length above eight, such as a hash. One
  such column sent the whole pair to `turbo`, which reads every row. The decimals have
  to be of one size and scale in both files.
- `auto` takes less time to compare the text columns of two Parquet files where a file
  has no dictionary for them.
- In a container with a memory limit, or under `ulimit -d`, `--export-dir` gathers the
  changed values of two Parquet files on every thread where the limit has ample room.
  Under any limit it used one.
- The files of a folder are listed once, and the memory estimate and the run go by the
  same ones. They were listed again for the run, and `--engine sortmerge` and `native`
  opened them once more for the estimate.
- Messages that count one file, column or key say so in the singular:
  `1 Parquet file read`, not `1 Parquet files read as one`.
- A column's name is held fewer times, and an export's header is written from the names
  where they are. Files of thousands of columns or of long names take less memory, and
  a smaller budget (`--memory`) answers for them.
- Two Parquet files start no more threads than their columns are work for. `auto` at
  `--threads 1` started one for every compared column and `turbo` one for every
  column of both files, which for a table of thousands of columns was most of the run.
- The footers of a folder's Parquet files are read one at a time, each parsed once. All
  were held, and parsed twice, before the first row was read.
- `auto` takes less memory for two Parquet files, and a smaller `--memory` answers for
  them. The indexes of the keys go once the rows are matched, a page in gzip, zstd or
  LZ4 is expanded where it stays, not in a second place first, and of the dictionaries
  of a column only the smaller file's goes into a table.
- Where `--memory` is too small for two Parquet files, the budget that `auto` names is
  near what the run takes. It was often half as much again or more, since the pages of
  a column counted twice. For a report and for `--export-dir` it names two: one that
  holds every row, and a smaller one that holds them where at most 1 row in 100
  differs. It named one, and the run could be refused again at it once the rows were
  read.
- The rows that a report or an export of `turbo` lists count near what they take in
  `--memory`. They counted 1.75 times their size however long they were, so budgets
  were refused that would have held the run, and those named were larger than needed.
- A Parquet file's whole numbers, decimals, dates and times count in the budget that
  `turbo` names, and `auto` for a Parquet file against a CSV or JSON one, at the
  length the least and the greatest that the footer tells have. They counted at the
  longest their type allows.
- `COMPARA_PARALLEL_INSERT` is no longer read. It built the key index on every thread,
  which took longer than the one thread of the default, and could hold up to 1.8 MB more
  than `--memory` where keys repeat very often.

### Fixed

- `compara columns` on a prefix of text printed the names in the first object alone. A
  name that only a later JSON object has was missing, and CSV objects with unlike
  headers were not refused, as they are by `compare` and in a local folder.
- Two Parquet files whose keys are long could take `auto` past `--memory`, with a report
  where more rows differ than it shows: each column holds the keys of the rows it
  chooses among, on every thread at once, and those were not counted.
- With long keys `auto` could also pass `--memory` where a report lists many added and
  removed rows, or repeated keys, and where an export is written beside it. The keys in
  the report's lists count now, as do its sections of repeated keys, which hold the
  keys shown and no longer every one that repeats, and the threads that compress it.
- For two Parquet files with columns of bytes that are no text, such as digests, the
  `--memory` that `auto` names was refused in its turn where most rows differ, since
  each such byte is written as three. `--export-dir` could also pass the budget there: a
  block of rows was counted without the quotes it is written with.
- With many threads a larger `--memory` could be refused where a smaller one answered,
  for Parquet files whose text is stored as what each value adds to the one before.
- Under a heap limit, a container's or `ulimit -d`, two JSON files with very many
  columns could end in an abort, `failed to allocate an alternative stack`. How freely a
  run starts its threads goes by an estimate of the memory it needs, and that counted
  neither columns nor the rows of a JSON array written on one line. It counts both now,
  and more of what `--engine turbo` holds of Parquet files and `--engine native` of CSV.
- `--engine turbo`, and `auto` on a Parquet file beside a text one, name the file when a
  Parquet page in it will not decode. They said what was wrong and not in which file.
- `auto` and `turbo` counted one row too many in a CSV whose last line is a carriage
  return and nothing else.
- The delimiter compara finds by itself is no longer one that stands inside a quoted
  column name: `"Name, first";"Age, years"` was read by the comma, and the key column
  was not found.
- In a CSV whose lines end in a carriage return alone, rows could decide the
  delimiter: one with `a;b;c;d` under the header `id,"x;"` made it a semicolon, and the
  file, or a folder with it, was refused. In a folder partitioned by its directories
  `native` and `sortmerge` could put the partition's value inside a row's own and
  compare that.
- All CSV files of a folder are read by the delimiter of the first.
- A file that is a header with no line ending was refused in a folder of files whose
  lines end in a carriage return alone.
- A control character in a column name, a value or a file name is shown as its escape,
  `\u{1b}`, in the table of `compara head`, in notes and errors, and in what `compara
  columns` prints on a terminal. It was written as it is, so a file could clear the
  screen of whoever looked at it. Output for programs, `--csv`, `--json` and a pipe,
  has it unchanged.

## [0.12.0] - 2026-12-27

### Changed

- **A CSV row with more fields than its header stops the run**, exit code 2, with
  its line. The values past the last column were compared with nothing and no
  word was said: `1,Smith, Ann,10` against `1,Smith, Ann,99` counted as unchanged.
  Empty fields at a row's end are still read. `--allow-extra-fields`, or
  `allow_extra_fields = true` in a profile, reads such rows as before, and a note
  counts them.
- A note counts the CSV rows that have fewer fields than their header, whose
  missing ones are read as empty. The JSON summary has both numbers for each side
  in `meta`: `a_short_rows`, `a_long_rows`, `b_short_rows` and `b_long_rows`.
- `--trim`, `--ignore-case` and `--tolerance` cost little beside a plain compare
  with `auto` and `turbo`, which now compare a value where it lies. With all three,
  200,000 rows a side of CSV, NDJSON or Parquet take 1.1 to 1.35 times the
  instructions of a plain compare; they took 3 to 42 times as many, each value being
  made into a string first
  ([run 52028825972](https://github.com/andrey-usa/compara/actions/runs/52028825972)).
  `sortmerge` and `native` still make strings.
- For the library: `Options` has the public field `allow_extra_fields`, and
  `EngineMeta` has `a_uneven` and `b_uneven`, so code that writes either out field
  by field needs them. `Want::read_with` opens a folder by a delimiter given.

### Fixed

- In a folder of CSV files partitioned by name, such as `date=2026-10-01/`, every row
  has its partition's values. A row with fewer fields than the header had them in
  the first column it lacked, one that ended in a separator had none, and neither
  had any row between two quotes in the middle of values, as in `5" nail`. A file
  that begins with a byte order mark and whose first column is the partition's no
  longer gets that column twice, and a column name with a line break in it no longer
  has the partition's name put inside it. With the partition's column in the key,
  such rows counted as added and removed though nothing in them had changed.
- The CSV files of a folder are joined by the delimiter that `--delimiter` gives. It
  was detected in their headers all the same, and where it was another one the
  partition's column became part of the last column.
- A quote inside a column name, as in `5" pipe`, no longer makes the rows after it
  part of the header when the files of a folder are joined. Such a folder was
  refused, or rows of it were left out.
- A folder of CSV files whose header opens a quote that is never closed, by the
  delimiter given or detected, is refused. All of such a file is its header, and
  two folders of them counted as the same. So is a folder of two files or more
  where a header is longer than 16 MB: the rest of it was counted as a row.
- Bytes that are not UTF-8 are told apart under `--trim`, `--ignore-case` and
  `--tolerance`. Each was read as the same replacement character, so under
  `--encoding latin1 --trim`, `Café` and `Cafè` counted as unchanged, and as keys
  they counted as one key met twice. `--ignore-case` took `É` and `é` in such files
  for the same in this way: there it folds A to Z alone, and a note says so.
- Under `--ignore-case` a CSV or Parquet cell that holds JSON is read as JSON
  before its case is dropped. `{"city": "\u00c9vora"}` counted as changed against the
  same object in an NDJSON file.
- CSV files of one side whose headers differ only in the quotes around names,
  `id,v` and `"id","v"`, are read as one table. They were refused.
- A Parquet file whose footer is damaged is refused in a directory as it is alone.
  A changed byte that gives a field no type was taken there for the end of the
  field's struct.
- A download is no longer stopped now and then because "other writers are filling"
  a nearly full temporary directory when the writer was the run itself, reading its
  other input.

## [0.11.1] - 2026-12-26

### Changed

- The Parquet files of a directory, a pattern or a Delta table may store a
  column in other types: whole numbers that became floats with their first
  null, a wider number, a time as INT96, text, no value yet, or required in one
  file and nullable in the next. Such a side was refused, a column being
  "stored as another type". Each file is read by its own types, and no value is
  rounded to another file's.
- The Parquet files of one side may have their columns in any order, each being
  matched by its name. A file with another order than the first was refused.
  CSV files still need one order.
- `compare` says so when no key of A is in B, and that keys match by their text: a
  time or a decimal in a Parquet key is seldom written the same way in a CSV file.

### Fixed

- A Parquet time stored as INT96, as Spark, Hive and Impala may store it, is read
  whole in every year. Before 1677-09-21 and after 2262-04-11 it was read as
  another time: 9999-12-31 as 1816-03-29T05:56:08.066277376. Against the same time
  in a CSV or JSON file, or in a Parquet file that stores it another way, such a
  value counted as changed.
- A time without seconds, `2026-09-01 10:00`, in a CSV or JSON file or a Parquet
  column of text, is the same as a Parquet timestamp's 10:00:00. It counted as
  changed. In a key it still has to be written as the Parquet file has it.

## [0.11.0] - 2026-12-26

### Changed

- The report measures its columns in the font it uses, so a key or a value
  that fits is shown whole. A key as short as `SO-00001` could be cut off.
- The report's link to download the shown rows can be read in dark mode.
- The docs are new: a short page for each task, with examples that CI runs,
  and the benchmarks as small tables.
- `auto` compares Parquet files with version-2 data pages on the columnar path,
  where it handed every one of them to `turbo`: pyarrow 27 writes them by
  default. Such a pair takes what the same pair with version-1 pages takes, far
  fewer instructions than before. Pages a writer leaves uncompressed in a
  compressed column are read too, and booleans stored as runs, as pyarrow
  stores them in these pages. The delta encodings still go to `turbo`. The
  answers are the same.
- `turbo` copies the values of a Parquet page without nulls at once, not one at
  a time: with the rest of this release, 200,000 rows a side take 1,537.2M
  instructions from dictionary pages where 0.10.0 took 1,744.4M, and 1,240.7M
  from plain ones where it took 1,412.1M
  ([run 51862682184](https://github.com/andrey-usa/compara/actions/runs/51862682184)).
  `auto` takes that path for a Parquet file against a text one, and for the
  pairs the columnar path does not read.
- `turbo` formats the export's `added.csv` and `removed.csv` on the threads, as
  it does `changed.csv`, and no longer starts them anew for every block of
  rows of the three files. The files are the same.
- A directory, a pattern or a Delta table of thousands of small files is read
  faster. Parts of up to 64 KB are joined through one buffer and written
  together, where each took system calls of its own; a compressed or a
  partitioned part no longer clears buffers of a megabyte each; and in a
  container, a directory of more than 128 Parquet parts no longer waits for the
  disk after every one. 400 gzipped CSV files of 28 rows a side take 309.9M
  instructions where 0.10.0 took 2,831.0M, and as many Parquet files 332.3M
  where it took 379.0M
  ([run 51862682184](https://github.com/andrey-usa/compara/actions/runs/51862682184)).
  The answers are the same.
- `turbo` orders the added and removed rows of an export or a report by a word
  a row, most rows' keys compared once, and reads the rows through that order
  where it copied every one into a second list: less time and less memory for
  a pair with many of them. The lists its threads fill stay apart, where they
  were copied into one, and are sized for the rows to come, where they doubled
  as they filled and could take twice their rows; the rows are put in order on
  every thread. A budget (`--memory`) weighs a listed row half as much, so it
  answers from smaller ones. The files and the report are the same.
- The release binaries are built by rustc 1.101.0; those of 0.10.0 were by
  1.100.1. On the code of 0.10.0 the new compiler alone moves the perf gate's
  counts by -0.4% to +0.9%, most on Parquet files with plain pages under
  `auto`: 727.7M instructions became 734.5M
  ([run 51758602544](https://github.com/andrey-usa/compara/actions/runs/51758602544)).

### Fixed

- Each file of a side that is several Parquet files (a directory, a pattern, a
  Delta table) is read by its own schema, and its cells are compared by it. They
  must store a column in the same type, and may mean different things by it: a
  timestamp in milliseconds in one and in microseconds in the next, a decimal
  of another scale, a date where the other has a number. Every file after the
  first was read by the first one's: `2026-01-02T03:04:05.678` in microseconds
  after a file in milliseconds read as a day in the year 57974, with nothing
  said, and equal rows were reported as changed. Such a column sends the pair
  to `turbo`, where it is compared or a key.
- `--ignore-case` compares the times of a Parquet file by value too:
  `2026-01-02 03:04:05` in a CSV against the timestamp it is was reported as
  changed under it. With or without it, the `T` and the `Z` of such a time may
  be lowercase, as RFC 3339 allows: `2026-01-02t03:04:05z` is the same time.
- A Parquet file with a schema and no row group, as Spark writes for a partition
  with no rows, is a file of no rows in a directory. The directory was refused,
  every column of the file being "stored as another type".
- A float in a Parquet file that lies halfway between its two shortest
  spellings is written with the even one, as pyarrow, Polars, Python and
  JavaScript write it. A FLOAT of 324.328125 read as `324.32813` where they have
  `324.32812`, so against a CSV or a JSON file of the same table equal cells
  were reported as changed, and a float key did not match.
- UUID columns in Parquet files read as their text
  (`01234567-89ab-cdef-fedc-ba9876543210`), as DuckDB, Polars and pyarrow write
  it, and half-precision floats (FLOAT16) as numbers. Both were read as the
  bytes they are stored in: against a CSV or a JSON file of the same table no
  such key matched and every such value was a change, and a report or an export
  had replacement characters in their place. `auto` compares the UUIDs of two
  Parquet files by their bytes, on the columnar path, where a pair with one
  went to `turbo`.
- Decimals of more than 38 digits in Parquet files are read whole. Such a
  value takes more than 16 bytes, and all after the first 16 was left out:
  values that differ there were reported the same, and two keys as one. Those
  of up to 76 digits are read, and a longer one is refused.
- Unsigned 64-bit numbers of 2^63 and more in Parquet files read as they are,
  not as negative ones: against a CSV of the same table each was reported as
  changed, and a report or an export had the negative number.
- A Parquet file whose footer gives a decimal column a scale no decimal has is
  refused by the column's name. Each value was written out with as many zeros
  as the scale says: a file of four rows ended the run on a signal, or kept it
  busy for minutes.
- A profile's long list of names no longer ends the run on a signal at a tight heap
  limit (`ulimit -d`, a container's), and nor does one after `-k`, `-c` or `-i`. A
  refusal names the first twelve that were not found and how many there are: for 10,000
  it repeated them all, 150 KB.
- A stated budget (`--memory`) is held where the columns' names are most of what a run
  holds: JSON files of many long names, an export of thousands of Parquet columns, and
  `sortmerge` on tens of thousands of columns. They could hold more than the budget
  they answered under.
- `auto` and `turbo` name a budget that answers for two Parquet files whose text is
  stored as what it does not share with the value before it, in pages of up to 4 MB.
  A budget of a few megabytes was refused with one that was refused again, for the
  text as it is in the file.
- `auto` says only what `turbo` needs where a budget (`--memory`) is too small for two
  Parquet files that `turbo` alone reads. It named the budget of the reader that
  does not take them, and then both.
- `native` holds the budget (`--memory`) it answers under. It weighed only the rows a
  report lists, and stored both files whatever they took. Under a stated budget it
  now counts both files' rows first, and refuses a pair that does not fit with a
  budget that holds it.
- `turbo`'s refusal of a budget (`--memory`) before the files are read counts
  the rows a report or an export will hold where 1 row in 100 differs, as long
  as a sample of the files' rows, so the first `--memory` it names answers.
  With long rows it named one that was refused again once they were read. It
  says so where more or longer rows that differ may still need more, and names
  a smaller budget beside it with the pairs that one answers. The same runs are
  refused.
- `turbo` answers a Parquet file against a CSV one of long rows under a budget
  (`--memory`) that holds the pair. A CSV file's key index is planned from a
  sample of its rows, and beside a Parquet file it was given that plan and none
  of what the budget had left: where the sample gave too few rows the pair was
  refused under every budget, each refusal naming a megabyte or so more. The
  first budget named now holds as many rows as so short a sample is likely to
  miss, and where a file has more still, the second answers; two CSV files with
  more rows than their samples gave are told that budget at once too, where
  they could be refused four times.
- `turbo` holds the budget (`--memory`) it answers under where a Parquet file
  has a long text column. Such a column was held twice as it was read, in room
  that had doubled, and its pages, as long as 1,000 of its rows, were in no
  count, so a run could hold well over its budget. Under a budget each block is
  counted before it is taken, so a pair is refused while it holds no more than
  its budget, and two such Parquet files answer from smaller ones.
- `turbo` takes room under a budget for as many rows of a CSV file as it was
  planned for. A file whose first rows are its shortest took it for as many of
  those as its bytes would make, and could hold more than its budget.
- `auto` holds the budget (`--memory`) it answers under for two Parquet files
  of many columns, and for an export of rows that change in few of their
  columns. What it holds of each column whatever its rows was in no count: a
  few rows of thousands of columns could hold several times their budget. An
  export counted a changed row's cells in the columns that differ, where
  `changed.csv` has every compared one, and could hold several times its budget
  too. Such a budget is refused now, with one that holds the pair. Under a heap
  limit an export of thousands of columns is answered or refused, where it
  could end the run on a signal.
- So is a Parquet pair with plain pages of numbers, dates or times under
  `auto`: the values of a page were taken room for with no check.
- An export under a budget gathers as many columns at once as it has room for
  with their cells as they are written. Text that is not UTF-8 takes up to
  three times what the file holds, and such columns could hold a little more
  than their budget.
- The refusal of a directory whose Parquet files differ in their columns lists
  the first twelve of them, control characters escaped, and how many there are.
- A directory, a pattern or a Delta table of so many files that their list
  does not fit in the memory the process may use is refused with a message that
  says so, where the run was aborted.
- So is one of so many Parquet files that the footer they are joined under does
  not fit.
- A Parquet file of many columns with long names is compared or refused under a
  heap limit (a container's, `ulimit -d`), by `auto` and `turbo`, where it
  could end the run on a signal. Its names are read where the file has them
  instead of being copied at each step, so such a file answers from smaller
  limits. What `auto` keeps of each column it compares is checked too, which
  ended the run when all of them were compared.
- `compara head` of such a file, or of a CSV one as wide, is shown or refused
  under a heap limit too. It copied the names and made each line it
  printed in one piece; now it writes a cell at a time.
- A JSON file of many columns is compared, shown by `compara head` or refused
  under a heap limit by `auto` and `turbo`, where it could end the run on a
  signal, and its names are read in time in line with their number: each was
  looked for among those before it, and names that begin and end alike
  (`customer_000017_amount_usd`) were told apart one by one. Objects that leave
  columns out, or give them in another order than the first, are read for their
  names in fewer instructions too.
- A table of many columns is compared, or refused, in time in line with their
  number. For two Parquet files `auto` searched the header some ten times for
  each compared column, so tens of thousands of columns took seconds however
  few the rows. A search for each column is gone too from `turbo` where Parquet
  names are not UTF-8, from the refusals of names the files do not have and of
  a directory whose Parquet files differ in their columns, from the note on
  columns only one file has, and from the choice of what to fetch of a remote
  Parquet file.
- `compara head -n` takes any number for a text file. Room was taken for that
  many rows before one was read, so `-n 999999999999999` ended on a signal and
  the largest number there is in an internal error.
- A Parquet file without a field its table is read by is refused, and the
  field named, by `auto` and `turbo`: one damaged byte in a footer can leave it
  without its row count, or a column without its name, and the first was read
  as no rows, the second as an empty name. `auto` answered such a file as an
  empty table, all of the other side's rows added, with no word of the damage.
  So is a field stored as another type than the format gives it or stored
  twice, a page's header without its counts or its encoding, and a row count
  that is not the row groups' own. A column of fixed-length values without a
  length is refused too, where its values were read as empty.
- A version-2 Parquet page is held to its header by every reader: `turbo`
  took a negative length of its levels for none, did not check the size of
  values the header calls uncompressed, nor the length before booleans stored
  as runs, and could answer from misread values. Arrow before 3.0 wrote
  compressed values under a header that calls them uncompressed; such a file
  is now refused. A page of nulls alone that stores nothing for its values is
  read, where a compressed column of them was refused.
- `turbo` read other values than a Parquet file holds, with no word of it,
  from pages of the delta encodings: 32-bit integers where one lies 2^31 or
  more from the one before it, unsigned ones of 2^31 and more, and decimals
  stored as DELTA_BYTE_ARRAY, which came out as their raw bytes. Such pages
  are what pyarrow writes when asked for these encodings and what arrow-rs
  writes with `parquet_2_0` and no dictionaries.
- A Parquet page of one value under a delta encoding is read: "a Parquet page
  ends in the middle of a value" was said of the files of pyarrow, DuckDB
  (`parquet_version v2`) and the Rust writer (arrow-rs) alike, for a table of
  one row, or a last page with one value in it.
- A Parquet page of nulls alone is read whatever encoding it names. arrow-rs
  with `parquet_2_0` and no dictionaries stores not one byte for the values of
  such a page, and was refused in the same words. A Delta checkpoint with such
  a page in a column it is read for was refused for its encoding.
- A Parquet page that ends past what the footer says its column chunk holds
  is refused by `auto` and `turbo`, as pyarrow refuses it: a damaged page
  header that moved an uncompressed page along could be read as other values.
  Files by parquet-mr before 1.2.9, which left the header of a dictionary's
  page out of that size, are still read.
- Such a file at a URL, compared with some of its columns left out, was
  fetched only as far as that size says, and the last values of a column
  could be read as others. What the size leaves out is now fetched too.
- A `type_length` on a Parquet column that is not of fixed-length values, which
  means nothing and which fastparquet writes on its integers, is no longer
  taken for part of the column's type. A directory of parts by fastparquet and
  by another writer was refused, a column in it being "stored as another type",
  and a pair by the two went to `turbo` where the columnar path reads both, in
  far fewer instructions.
- `auto` and `turbo` on Parquet files under a stated budget (`--memory`,
  `COMPARA_MEMORY`) counted each thread an arena of its own from a budget
  twice what the run holds, where the command line keeps one arena for every
  thread up to twice its estimate of the run, which is larger. Runs at many
  threads were refused for arenas they did not have, and a refusal could name
  a budget lower than the one it refused. Threads are now counted as the
  budget has the arenas chosen from the same estimate, made from the files'
  footers and `--threads`, as the command line makes it, so the same files,
  budget and threads are refused or answered the same on every machine and in
  a library call, and a refusal names a budget that answers. No run that
  answered before is refused, and no run holds more than its budget.
- A library compare (`compara::engine::compare`) under a stated budget
  (`Options::memory`, `COMPARA_MEMORY`) answered at the budget the command
  line names but could hold well over it: nothing in a library process
  chooses the malloc arenas, so the compare's threads kept the runtime's
  2 MB stacks. Under a stated budget they now run on an engine's 512 KB
  stack, decided from the budget, in a library call as on the command line
  (where a budget at least twice the estimate also left them 2 MB); the
  process's allocator settings and its own threads are left as they are.
  What a library call can still hold over the budget is the arena glibc
  gives each thread; `MALLOC_ARENA_MAX=1` in the process keeps it to one, as
  the command line does. Which runs answer or are refused, the budgets
  named, and the answers are unchanged.
- `turbo` (and `auto` where it runs it) with `--export-dir` under a stated
  budget could hold several times the budget when the rows are long: the
  changed rows are written in blocks, and a block took as many rows whatever
  their length. A block now takes rows by their text, a row longer than a
  block is counted at what it holds, and a run whose export passes the
  budget is refused before its rows are formatted, leaving no `changed.csv`.
  The block counts for 4 MB in the budget where it counted for 8 MB, so an
  export also answers from a budget 4 MB lower.
- `sortmerge` (and `auto` where it hands a pair to it, as it does a file
  whose lines end in a carriage return alone) could hold many times a stated
  budget when the rows are long, on three threads or more: what it reads
  ahead of its merge was cut in blocks of a number of rows, whatever their
  length. The blocks, the rows at the heads of the sorted runs, and the
  batches the files are sorted in are now sized by the bytes of their rows,
  under a budget, under a heap limit and without either.
- `sortmerge` answered under any stated budget, however small, holding what
  it held. It now counts what its sort and its merge hold of the files -
  batches, runs, rows as long as the longest, the columns' names, and a
  report's repeated keys - and refuses a budget that does not hold it,
  naming one that does: before the files are sorted where their first rows
  tell, and as soon as they do otherwise. The same files, budget and threads
  answer or are refused the same on every machine and in a library call.
- Writing a report (`-o`) of long rows took several times what a stated budget
  counts for it, under every engine: a row was written with room for the most
  its JSON can be, six times its text, and its compressed blocks were held
  until the whole row was compressed. A row is now written in pieces, and the
  writer holds the same whatever the length of a row, with or without a budget.
  The report is the same, byte for byte. A list of a few such rows is now
  counted at the room it doubles into: `sortmerge` could hold a little over its
  budget.
- Writing a report (`-o`) under a stated budget compressed it on a lane for
  every core of the machine, which the budget does not count: a pair could
  answer within it on one machine and over it on another with more cores. Under
  a stated budget the report is now compressed on one lane for each 8 MB of it,
  up to `--threads`, or 8 where that is not given, whatever the machine's
  cores. The report is the same whatever the lanes.
- A report on standard output (`-o -`), or at a name written in place (a pipe,
  a device), is made whole before any of it goes out, and was made in memory,
  which a stated budget did not count. Under a stated budget it is now made in
  a file in `TMPDIR`, removed with the run; where there can be none, `-o -` is
  refused before the files are compared. Without a budget nothing changes.
- Under a stated budget, whether each thread gets a malloc arena of its own
  was decided for as many gzip lanes as the machine has cores, where the
  report has the lanes the budget gives it: the same run could take another
  arena choice on a larger machine. It is now decided for those lanes.
- A report refused under `--memory` could be told to give a budget no larger
  than the one refused ("give `--memory 316M` or more" at 320M): where a
  budget has room for a malloc arena a thread, a smaller one that has the
  threads share one can answer. The budget named is now always larger than
  the one refused, and answers.
- With `--export-dir`, the `--memory` that `turbo` (and `auto` where it runs
  it) names in a refusal before the files are read holds every row changed,
  far more than a pair with few changed rows takes. The refusal now also
  names the budget that does where at most 1 row in 100 differs: "give
  `--memory 40M` or more, or `--memory 25M` where at most 1 row in 100
  differs". The first value also counts every thread the run starts, as the
  check after the files are read does; it could be refused once more, naming
  a little more.
- A Delta table whose commit file holds a line that is not JSON was
  reported "at line 1" whatever line of the commit it was on: the error now
  names the commit file, its line and the column in it, and says to compare
  an export of the table.
- A download from a server that takes no ranges was stopped when the other
  input was being written to `TMPDIR` at the same time, though both fit: a
  60 MB download beside a 150 MB table on a disk with 256 MB free ended in
  "other writers are filling it", where the writer was the run itself, and a
  download that began after some of the table was written had less room, so
  the same run was refused or not by which came first. The room a download
  keeps free is for the run's other files too: they no longer stop it, or
  take from the room it has.
- A file downloaded whole, from a server that takes no ranges, failed the
  run at once when its connection dropped part-way. It is now asked for
  again, up to three times, as a part of a ranged download is. A request
  given up after its tries now says how many there were and to try again
  later.
- Under a heap limit (`ulimit -d`, a container's) or a stated budget, a check
  of the heap in use could count a large block twice while another thread
  grew it: Linux counts a block the kernel moves at its new place before it
  unmaps the old one, and the count was read with no lock. A check in that
  moment could make a thread wait, start fewer threads or refuse a run that
  fits. The heap in use is now read only while none of compara's large
  blocks is being reallocated.
- `auto` refused a side made of Parquet files that differ in page compression
  ("a parquet column changes compression between row groups", exit 2), where
  `--engine turbo` read them: a directory or glob of such files, or an
  ordinary Delta table, whose compacted files are zstd beside the snappy ones
  appended since. Each column chunk is now read by its own codec, in any mix
  of none, Snappy, gzip, zstd and LZ4_RAW, on the columnar path.
- `auto` refused a Parquet pair with a text column that has no value in a whole
  file or row group ("a parquet data page wants a dictionary there is none
  of", exit 2), as pyarrow writes one on version-1 dictionary pages. Such a
  column is read as the nulls it holds, as `--engine turbo` read it.
- `auto` on a Parquet file whose footer calls a column uncompressed when its
  pages are not could answer from the compressed bytes. An uncompressed page
  must now be as long as its header says, as `turbo` requires.
- `auto` answered a damaged Parquet file that `turbo` refuses, wrongly and
  without a word: a bit-packed run that claims more values than its page has
  left was read to the page's end, and values past it as zeros. One changed
  byte could turn every row into a changed one. Such a run is now refused in
  definition levels, dictionary indices and a Delta checkpoint's pages.
- `turbo`, and `auto` wherever it runs it, refused Parquet files whose writer
  ends a page's last bit-packed group after its last value ("a Parquet page
  ends in the middle of a value"): categorical columns of more than 128
  categories by fastparquet before 2026.9.0, and dictionary columns by Polars
  0.19. They are now read, as the columnar path already read them.
- A Parquet file whose footer gives a column one type in its schema and
  another beside its pages could be answered from misread values: `auto` read
  the pages by the second type and `turbo` by the first. Both now refuse it.
- A disk that fills under `sortmerge`'s spilled runs or an `--export-dir` file
  is said as that: "No space left on device" was all most runs said, naming
  neither the file nor the directory. The error now names the file, or
  `TMPDIR` and what was being written there, the room it had and what to do;
  so does one under `-o`, `--json` or an output on its way to object storage,
  and a disk quota is told the same way. As before, such a run ends in exit 2
  and leaves no file of its own. So does one stopped by a file size limit
  (`ulimit -f`), which the system ended with no message, the file it was
  writing left half done; it is told to raise that limit.
- A standard output that cannot be written, on a full disk or past a file size
  limit, is told as that by every command, in exit 2 with what to do:
  "internal: failed printing to stdout" was said, in exit 101, of all but
  `-o -` and `--json -`. A standard error that cannot be written loses its
  notes and nothing else: the answer and the exit code are those of any other
  run, where a run with something to say there ended in exit 101.
- Standard input that a file size limit or a disk quota stops on its way to
  `TMPDIR` is told as that, with the directory and what to do, where it was
  "cannot read standard input"; so are a download, a part of a directory and
  what a compressed file expands to, which was said not to decompress.
- A run refused for one side, a file that is not there or one `TMPDIR` has no
  room for, waited for the other side's download to end before it said so. The
  download now stops, and what it had written goes, as soon as the first
  refusal is known. So does standard input, which was read to its end: a pipe
  that has none was kept in `TMPDIR` until that was full, or waited for without
  end (on Windows, one that says nothing still is, to its next bytes). For the
  library: `Source::open_both` opens a pair this way.
- A prefix, a pattern or a Delta table in object storage whose list of objects
  did not fit a heap limit (`ulimit -d`, a container's) ended the run on signal
  6. It is refused, as a directory's list is, at all but the lowest limits, and
  a prefix's takes less memory.
- A Parquet file at a URL or in object storage, alone or under a prefix, whose
  footer does not fit in the memory the process may use is refused, before the
  footer is fetched, where the run was aborted. It took twice the footer and
  takes it once, and nothing beside what is already read for one of up to
  64 KB. What a Parquet reader keeps of a footer of many long names, of a
  local file as of a remote one, is refused the same way, and the files of a
  directory or a prefix are joined without a second copy of each footer. A
  footer that says it is longer than its file is told with both sizes and
  what to do.
- An export, a report or a summary on its way to object storage under a heap
  limit (`ulimit -d`, or a container's) that does not hold eight of its parts
  of 16 MB is sent as many at a time as there is room for, and refused with
  none, where the run was aborted once the comparison was done. So is one sent
  in a single request, up to 32 MB.
- A partition directory or a path in a Delta table's log with a `%` that
  escapes nothing, before a character of several bytes (`rate=5%€`), ended the
  run in an internal error, and `%+1` was read as an escape. Such a `%` is now
  read as itself.

### Security

- A `compara.toml` of more than 1 MB is refused by its size, before it is
  read: `--profile` reads the working directory's, which a checked-out
  repository may have brought. An error repeats at most 64 bytes of a line, a
  name or a value of one, where it repeated all of it. `\u` in a string takes
  four hexadecimal digits: `"\u+069d"` was read as `id`.
- An error shows the control characters of a column name or a profile as
  escapes: a file could send the terminal its own sequences.
- The container image's base images (the Rust compiler image, the
  distroless base and the Dockerfile syntax frontend) are named by digest
  as well as tag, so an image build takes the images that were reviewed;
  Dependabot moves the digests in pull requests, and a test fails on an
  image named by tag alone. `docker build` no longer takes a
  `RUST_VERSION` build argument: the compiler is the oldest supported Rust.
- The release workflow runs the emulators and the BuildKit that build the
  container image at pinned versions named by digest, where it took
  whatever their floating tags pointed to; the same test fails on a
  workflow image without a digest.
- An `http(s)://` input from a server that sends no length had no size
  limit: an endless body filled `TMPDIR`'s disk until the run failed with
  "No space left on device". A download now has a cap, on Linux, macOS and
  Windows alike: `TMPDIR`'s free space when the first download in flight
  started, less 1 GB or 5% of the disk (at most half of what is free),
  shared by the downloads in flight together (A and B, the parts of a
  prefix), and for each download `COMPARA_MAX_DOWNLOAD` (`512M`, `8G`)
  where that is lower. A Content-Length over it is refused before a byte is
  written, a body with none as it passes the cap, and a planned ranged
  download before it begins (exit 2, naming the URL, the size, the cap,
  `TMPDIR` and the variable). A `COMPARA_MAX_DOWNLOAD` that is not a size is
  an error. A full `TMPDIR` is said as that, with what to set, where it was
  the system's bare "No space left on device".
- A `compara.toml` list written over very many lines, or a very long profile
  name with many keys under it, was read again from its start on every line,
  so a small file could keep the run busy for minutes. `--profile NAME` reads
  the `compara.toml` of the working directory, so a checked-out repository
  could hang the run. Both are now read once; what a file means is unchanged.
- A gzip or zstd file inside a directory, a glob, a Delta table or an object
  storage prefix was expanded into `TMPDIR` however far it went, where the
  same file given by itself is refused past 1 GB and 1000 times its size. It
  is now refused as that one is, naming the file, and `COMPARA_MAX_EXPANSION`
  sets the bound for both.
- What the files of a directory, a glob, a Delta table or an object storage
  prefix came to together in `TMPDIR` had no bound: 3 MB of gzip in three
  parts, each within the limit above, wrote 3 GB there, and a path's partition
  value, added to every row, could make a file many times as long. The disk was
  filled, and the file that met its end was then said to be unreadable ("cannot
  read part.gz: No space left on device"); so were a standard input and a
  decompressed copy too large for it. All of a run's inputs written there, A's
  and B's, downloads included, now share the room the disk had when the first
  was made: each is counted as it is written, and one that would pass that room
  is refused before the write (exit 2), naming the file, the room and `TMPDIR`,
  with what to do. The room is what `df` calls available: what ext4 keeps for
  root is left to it, where a run as root could fill that too.
- A page of a Delta table's Parquet checkpoint sized its buffers from what its
  header claims, so a small file could end the run by a signal instead of a
  refusal. It is now held to the limit every other Parquet page is.
- A Delta table whose Parquet checkpoint claimed more rows than it holds
  ended the run by a signal (2^40 rows in 200 bytes asked for 26 TB). A
  checkpoint whose columns do not hold the rows its footer says is now
  refused, naming the table and the file, and so is one whose column chunks
  overlap. An honest checkpoint may hold any number of rows in few bytes, and
  is read in memory that grows with its paths rather than its rows: a row used
  to take 72 bytes, null or not. One too large for the heap limit is refused
  where it aborted.
- `auto` and `turbo` did not count the names of the files' columns in a stated
  budget (`--memory`, `COMPARA_MEMORY`), so a pair of many columns could hold
  more than twice its budget. They are counted now, and such a budget is
  refused, naming one that answers.
- `auto` and `turbo` did not count a report's list of repeated keys in a stated
  budget, so a report with many could hold more than twice its budget. Every
  such key is held packed now, in less memory, and counted. Long keys that
  repeat may need a larger budget than one that answered over itself.

## [0.10.0] - 2026-12-21

### Changed

- `--engine sortmerge` or `native` named where `turbo` fits (no memory
  limit, or one at least twice what the pair is estimated to need) says on
  standard error that every engine gives the same answer and the default is
  the fastest; the answer and the exit code are unchanged. `--help`, the
  README and docs/options.md now say to leave `--engine` out: `auto` moves
  a pair to `sortmerge` by itself when `turbo`'s index does not fit the
  memory limit or `turbo` cannot read the file.
- A CSV cell or Parquet string that holds JSON text, compared with the
  nested value of a JSON file, is read once, its quotes undone, checked and
  compared as it is read, where it was copied and read four times; the same
  for such a cell in a key, which is hashed as it is read. The answers are
  unchanged.
- `turbo` keeps each row's place in a file in 4, 5 or 8 bytes, as the
  file's size needs, where it kept 8, and builds its index lists at their
  exact size, one at a time: an index takes less memory, and a pair too big
  for the heap is still refused by the counted need before an index is built.
- An output that cannot be written (`-o`, `--json`, an export: a directory,
  a read-only file, one another program holds open) is refused before any
  input is read, with the message the write would give, not after the whole
  compare.
- An error in a directory or prefix of JSON parts read as one table names
  the part and the line in it, not a line of the parts joined end to end,
  which could be in a later part than the one at fault.
- With a report (`-o`), `sortmerge` builds the report's payload straight from
  the rows it kept packed, without decoding them into cells first, so the
  report itself takes less heap, and a report under a heap limit
  (`ulimit -d`, or a container's) is written under lower limits than
  before. The report's bytes are unchanged.
- With a report (`-o`), `native` and `turbo` copy the rows the report shows
  out of the files they hold once, packed as `sortmerge` keeps them, let the
  files go, and write the payload from the copies; they made each row a
  string per cell first, and `turbo` copied it twice. A report whose sections
  are long (many added or removed rows, every row changed) takes much less
  heap, is written under lower heap limits, and takes fewer instructions to
  write. The report's bytes are unchanged. `native` no longer builds the
  report's rows for a run without a report. The columnar Parquet path
  (`auto` on two Parquet files) holds the rows and the changed cells its
  report shows packed the same way, not as a string per cell.
- A report (`-o`) is written to its file as it is made: the payload's JSON
  goes through gzip and base64 a block at a time, each block compressed on
  every core while the next is written, where the whole JSON, its gzip, its
  base64 and the page were each held at once before, and the compressing
  waited for the whole JSON. A report with long sections takes less heap and
  time and is written under lower heap limits. The report's bytes are unchanged, and a
  run that is refused or cannot write the whole report part way leaves the
  file that was at the name, as before. A report to standard output, a FIFO
  or a device, or into a directory that takes no new file, is still made
  whole first.

- Under a heap limit (`ulimit -d`, or the one compara sets inside a container
  with a memory limit) every thread shared one malloc arena, so with several
  threads every allocation queued on its lock, even in a run far from its
  limit. A comparison now estimates its peak heap before its first thread,
  from its inputs (a text file's rows from its first and last blocks and its
  columns from its first line, a Parquet file's from its footer, a directory
  or glob of up to 128 parts from its parts, one of more uncompressed text
  parts from 128 of them with the rest scaled by their bytes, a zstd file
  from the sizes its frames hold, a single gzip or zstd input from the most
  it may expand to)
  and the report and export it writes, and gives each thread its own arena
  when the limit is at least twice that. Such a run also starts its threads
  as it does without a limit, without the check against the limit each
  thread start makes near it. Below that line, and for standard input, URLs
  and inputs whose size bounds nothing, it keeps one arena and the check, as
  before, so no run that answered is refused. With no heap limit nothing is
  estimated, and no input is read for it. `COMPARA_PHASES` prints the choice
  and `compara env` the rule.
- Inside a container, a run that far from its heap limit no longer hands
  the files it writes (the parts of a directory or glob joined into one, an
  expanded input written to disk) to the disk as it goes and waits for them:
  the first bytes it writes, up to half of what the limit holds past twice
  its estimated need, are left to the page cache, and only what comes after
  them is written behind as before. A directory or glob of parts no longer
  takes longer inside a container than outside it. Nearer the limit, or
  with no estimate, every file is written behind as before.
  `COMPARA_PHASES` prints how much is left to the page cache.
- The estimate behind that line counts what a report takes now that it is
  written as it is made from rows kept packed: a run with a report is
  estimated lower and gets an arena a thread under lower heap limits. The
  estimate also counts the inputs' bytes (a text file's size, a compressed
  one's expansion, what a Parquet file's pages expand to), as what a report
  and an export hold and what Parquet decodes goes with them: with rows and
  cells alone, rows 1 KB or 4 KB wide took several times the estimate, so
  such a run was given an arena a thread, and started its threads without
  the check, under limits it came near. `compara env` names the row size its
  example assumes.
- That estimate counts the rows `native` holds (`--engine native`): it reads
  both files into memory, where the other engines index files they map, and
  took several times the estimate, so such a run was given an arena a
  thread, and started its threads without the check, under limits it needed
  nearly all of; it now gets one only under a limit twice what it holds.
  `native` writes an export from the rows it holds, so an export no longer
  adds to its estimate. The other engines' estimates are unchanged.
- With a report (`-o`), `native`'s estimate is the larger of what it holds
  with the copies it makes of the rows the report shows, and the report, not
  the rows and the report added up: it drops the rows it holds before the
  report is made from the copies, so it gets an arena a thread under lower
  heap limits. The other engines' estimates, and `native`'s without a
  report, are unchanged.
- A CSV table partitioned by directory is copied with fewer instructions:
  each line's quotes, and with the part's own partition column replaced each
  record's fields, are found 64 bytes at a time with masks, where they were
  found a byte at a time. The bytes copied are unchanged.
- A CSV table partitioned by directory whose parts lack a partition column
  is copied with fewer instructions: the fields each row gets for it are
  made once a part, where each was made, in an allocation of its own, for
  every row. The bytes copied are unchanged.
- A report section cut at `--max-rows` chooses the rows it shows with fewer
  instructions under `turbo` and the columnar Parquet path: a CSV key whose
  columns are the row's first fields is read straight from the row, a key of
  plain text is encoded in one piece, and the keys are compared on the bytes
  after the start they all share. The rows shown are unchanged.
- Under a memory budget small enough that every thread shares one malloc
  arena, `turbo`'s report (`-o`) and export (`--export-dir`) no longer slow
  down with more threads: a thread decodes the rows it copies into a buffer
  it keeps, where each cell was a string of its own that the threads took
  turns to allocate and free, and the changed-row export decodes each block
  of rows on every thread, where a block the budget keeps small was decoded
  on one. The bytes written are unchanged.
- `turbo`'s changed-row export (`--export-dir`) formats its rows as the
  file's bytes on every thread, where one thread wrote them a field at a
  time, and puts them in key order by a word a row that holds the first
  key's leading bytes, comparing keys in full only where two words tie, in
  fewer instructions at any thread count, CSV or Parquet. The bytes written
  are unchanged.

### Fixed

- Under a heap limit (`ulimit -d`, or a container's) near what a run needs,
  whether it answered or ran out of memory could change from run to run on
  the same files: the C library decided whether a buffer of a few megabytes
  was a mapping of its own or a stretch of the shared heap from the blocks
  freed before it, in whatever order the threads freed them, and a stretch
  of the heap went on counting against the limit after it was freed. Under a
  heap limit the size from which a block is mapped on its own now stays at
  the C library's 128 KB, and the free room the heap keeps at its top at
  1 MB. A pair that was refused in some runs well above what it needed now
  answers on every run just above it.
- A stated budget (`--memory`, `COMPARA_MEMORY`) for a Parquet pair, under
  `turbo` and on the columnar path, counted each thread by the malloc arenas
  the process had chosen, which a library call (`compara::engine::compare`)
  never chooses: the same files, budget and `--threads` were refused there
  where the command line answered, and named a larger budget. Each thread
  now counts as the budget has the arenas chosen, so the refusal and the
  budget it names depend only on the inputs, the budget and `--threads`. The
  command line's decisions, and how many columns it decodes at once, are
  unchanged.
- A stated budget for a Parquet file against a CSV or JSON file, under
  `turbo` and `auto`, weighed only the Parquet file's decoded columns, so a
  run whose key indexes, program and threads took it past the budget
  answered anyway, holding more than the budget. Such a pair is now refused
  before a page is read for what it holds for certain (the Parquet file's
  decode as far as its pages say, a column of it in flight, both key
  indexes, the program's own and the threads, the text file's rows from a
  sample of it), naming a budget that answers; run, the decode keeps to what
  the rest leaves it, and the text file's rows are counted before its index
  is made.
- Under a stated budget that chooses one arena for every thread, what a run
  held could still change from run to run with the order its threads freed
  their blocks, as it did under a heap limit: the C library's mapping size
  and heap top are now kept fixed there too, so what such a run holds no
  longer changes from run to run.
- A stated budget for two CSV or JSON files, under `turbo` and `auto`,
  weighed nothing before the files were read, so a budget below what the key
  indexes, the program and the threads take was answered anyway, holding
  more than the budget. Such a pair is now refused before it is read, from
  counts alone (each file's key index for the rows a sample of it gives, the
  program's own, the threads as the budget has the arenas chosen, the
  sweep's lists, and with a report or export the room its rows start in),
  naming a budget that answers. Joined after both are indexed, each file's
  rows are counted once swept, before its index is made, so a sample that
  gave too few is refused there. A pair that a cold page cache or little
  free memory would join inside the first file's sweep, which holds more, is
  joined after both are indexed where the budget holds only that, so whether
  it is refused before it is read does not turn on what the machine holds.
  `auto` refuses such a pair as `turbo` does; it still moves a CSV pair to
  `sortmerge` under a heap limit (`ulimit -d`, a container's) that `turbo`'s
  indexes do not fit.
- With a report (`-o`) and many threads, `turbo` (and `auto` on CSV or JSON)
  could hold more than a stated budget it had answered, by a different
  amount on each run: each part of the join, choosing the rows with the
  least keys a capped section shows, held every key it chose among at once,
  and how many parts did so at the same moment turned on the threads, which
  the budget did not count. Under a budget the parts now hold their keys
  only while they choose, four at a time, and the budget counts what four of
  them held, from what they held; the merge, which chooses among every
  part's rows anyway, no longer has each part encode all its keys first.
  Such runs now keep to the budget, and a pair whose join's keys outweigh
  its report's rows is refused naming a budget that holds them. Without a
  budget the parts no longer encode every key to trim their lists before the
  merge, which takes fewer instructions.
- Under a heap limit, a part of `turbo`'s join whose room for its keys ran
  out part way through could start choosing again with the keys it had
  plus all of them, and stop on an internal error (exit 101) instead of the
  out-of-memory refusal. The keys are now started again from none.
- A run that failed after writing some of its outputs left them at their
  names: an export file (`--export-dir`) written before a stated budget
  refused the run for its report's rows, before the report's rows ran out of
  memory under a heap limit (`sortmerge` left `changed.csv`, `native` all
  three files), or before the report or the summary could be written. Read
  after exit 2, such a file looked like the run's result, or replaced the
  file an earlier run had left there. Now the export files, the report
  (`-o`) and the summary (`--json`) are each written beside their names and
  moved onto them together once the last is whole; a run that fails leaves
  every name as it found it. A library `compare` with an export does the
  same with its export files. Nothing more is written or held for this: the
  move is the one each output ended with already. A name written in place (a
  FIFO, a device, a directory that takes no new file) is written as before.
- A stated budget (`--memory`, `COMPARA_MEMORY`) did not count the rows a
  report (`-o`) or an export (`--export-dir`) holds, under any engine, so a
  run with many changed rows could hold several times its budget. Now each
  row the lists keep is counted at its bytes, beside what the engine holds
  of the inputs, and a run they would take past the budget is refused (exit
  2), naming a `--memory` that holds them and, for a report, a `--max-rows`
  that does. The decision is made from counts alone, so the same files,
  budget, `--threads` and `--max-rows` answer or are refused the same on
  every system and every run, and in a library call. What the engine holds
  is counted as it holds it -- `turbo`'s index and decoded Parquet columns
  as allocated, `native`'s stores, `sortmerge`'s buffers -- not from the
  memory estimates: a run whose report fits beside it answers. `sortmerge`'s
  buffers are counted at the share of the budget they may take. The answers
  are unchanged.
- Under a stated budget (`--memory`, `COMPARA_MEMORY`) `turbo` wrote an
  export's changed rows (`--export-dir`) in blocks of 16,384 rows decoded
  whole, which on a wide pair could pass a small budget by itself. Under a
  budget a block now holds about 4 MB. The export files are unchanged.
- An export (`--export-dir`) without a report held the report's first 50,001
  changed rows, which nothing read, under `turbo` and `sortmerge` (and
  `sortmerge` decoded them into cells): They now hold none. The export files
  are unchanged.
- A report (`-o`) written under a heap limit (`ulimit -d`, or a container's)
  could abort ("memory allocation of 65536 bytes failed", exit 134) instead
  of being refused: the room for each gzip compressor was checked by asking
  for its blocks and giving them back, and the C library then placed the
  compressor's own blocks elsewhere, where the last one found no room. The
  check now asks twice, the second time from where the compressor starts,
  and such a run answers or is refused, without the abort.
- Two Parquet files compared under a heap limit (`ulimit -d`, or a
  container's) were refused or answered at random near the limit: the
  columnar path read as many columns at once as it had threads, whatever the
  limit, so the room a run needed was whichever columns the threads happened
  to read together. Under a heap limit the columns in flight are now planned
  from the room it leaves, and a column's two dictionaries share one id
  table that points at their values rather than copying each, sized once,
  with a column's changed pairs kept as one bit each: such a pair now
  answers or is refused the same on every draw, and needs less. Without a
  limit the plan is as before; the id table and the bits take dictionary
  pages fewer instructions under `auto`. The answers are unchanged.
- A stated budget (`--memory`, `COMPARA_MEMORY`) for two Parquet files was
  weighed against a figure under what the columnar path needs: the key
  columns, their index and one column at a word a row a side. A budget that
  passed was refused partway under a heap limit of its size, or answered
  over it without one, and the budget a refusal named did not hold the run.
  The need is now weighed from the footers: the key columns (read in runs,
  and coded where both files keep a dictionary), the index and the pairs,
  the threads (as the budget has the malloc arenas chosen, as the other
  engines count them), and each compared column in flight, the costliest
  first; the columns in flight under a budget are as many as it holds. What
  a report (`-o`) keeps of the changed, added and removed rows is weighed as
  the columns are compared, and a report that would take the run past the
  budget is refused then (exit 2), naming a budget that holds it. Budgets
  that answered before without holding the run are refused, naming one that
  holds it. A budget under a megabyte is said in kilobytes, where a 4 KB
  budget read as "the 0 MB budget".
- A stated budget (`--memory`, `COMPARA_MEMORY`) with no heap limit left
  each thread a malloc arena of its own and the runtime's 2 MB stack, so a
  budget named for two Parquet files counted 4 MB a thread. A stated budget
  now chooses the arenas as a heap limit (`ulimit -d`, or a container's)
  does, whichever is less where there are both: under twice what the run is
  estimated to need, every thread shares one arena and an engine's thread
  runs on a 512 KB stack, and a thread counts half a megabyte, so budgets
  named for many threads are lower, and a run answers under a heap limit of
  the budget it names. With no budget, or a budget at least twice the
  estimate, nothing changes. The answers are unchanged.
- Without a report (no `-o`), the columnar path held the first 50,001
  changed cells of every compared column, and of the added and removed rows,
  though nothing showed them. It holds none of them now, so such a pair
  needs less under a heap limit. The answers are unchanged.
- A stated budget (`--memory`, `COMPARA_MEMORY`) raised `turbo`'s memory on
  text files instead of bounding it. A pair past half the budget was joined
  inside A's sweep, the plan for a pair past what the machine can cache, and
  each stretch of A that sweep read set aside room for a whole report
  section of copied rows: with a report, such a pair held several times more
  under a budget than with none, and under a heap limit (`ulimit -d`) with
  the same `--memory` it was refused (or, under `auto`, handed to
  `sortmerge`) where it answered without one. A stated budget no longer
  chooses the join, which is the machine's page cache's to decide (a pair on
  disk is still joined inside its sweep, as before), so such a pair holds
  under every budget what it holds with none. Where a pair is joined inside
  its sweep (read from disk, or past what the machine can cache), the
  sweep's copies of the report's rows take the room they need, an eighth of
  a stated budget or heap limit at most and nothing past the budget, instead
  of a section's worth for every stretch. The answers are unchanged.
- The estimate of a zstd input whose content is shorter than a sample
  decompressed the whole file when skippable frames followed the content
  (the sample's 64 KiB of output was never filled, so the decoder streamed
  every compressed byte to prove the content had ended). The sample now
  reads at most 64 KiB + 32,768 x 8 bytes of compressed input; a file cut by
  that room keeps the bound its frames gave. The sample's decoder buffer and
  its room are taken with a check, so under a heap limit too small for them
  the estimate is skipped and the run refuses as before (exit 2). The
  answers are unchanged.
- `turbo` took no notice of `--memory` (or `COMPARA_MEMORY`) on Parquet,
  named or taken by `auto` (a Parquet file against a text one, or a pair the
  columnar path declines): it decoded every compared column whatever the
  budget, holding several times a small one. For two Parquet files under a
  stated budget it now weighs, from the footer and the page headers, what
  the decode, the key indexes and a column of each file in flight need, and
  refuses before a page is decoded a budget that cannot hold them, naming
  the one that would; the budget left over sets how many columns are decoded
  at once. A file whose pages decode to more than the weighing allowed
  (prefix-shared byte arrays) is stopped between columns. A Parquet file
  against a text one is refused only a budget under what its decode holds
  for certain, and stopped only once its decode holds more than the whole
  budget. With no budget stated nothing changes.
- A CSV file with tens of thousands of columns could abort `sortmerge` under
  a heap limit (`ulimit -d`, or a container's) on a busy machine: exit 134,
  "memory allocation of 131072 bytes failed", rarely, for a pair of 100,000
  columns. The buffer a row is written through to a sorted run grew to
  128 KB with no check while the other side's rows had taken the rest of the
  heap. It is now taken with a check, as is the list the merge reads a row's
  cells back into, and a run without the room is refused (exit 2), naming
  what needed it.
- `--json` built a `serde_json::Value` of every column's statistics before
  printing it, and a 100,000-column table could run a heap limit
  (`ulimit -d`) out while the tree grew ("memory allocation of 632 bytes
  failed", abort, under every engine). The summary is streamed from the
  result through a fixed, checked buffer instead; its bytes are unchanged,
  and such a pair answers where it aborted.
- `auto` refused a Parquet pair with a text column on version-1 pages in
  DELTA_LENGTH_BYTE_ARRAY or DELTA_BYTE_ARRAY ("only PLAIN and dictionary
  parquet encodings are read here", exit 2), though `--engine turbo` reads
  them: the columnar path called them a broken file rather than declining
  them. It declines them now, as it does those encodings in a number column
  and version-2 pages, and `turbo` answers.
- A report section cut at `--max-rows` (changed, added or removed rows)
  showed different rows under different engines: `native` and `sortmerge`
  showed the rows with the least keys, the section's first rows in the key
  order it is sorted in, while `turbo` and the columnar Parquet path (`auto`
  on two Parquet files) showed the first rows they met in the file, sorted.
  Every engine now shows the `--max-rows` rows with the least keys, so a
  report does not depend on `--engine`; what a list holds stays bounded by
  `--max-rows`, not by the file. Sections that are not cut, the counts and
  the export are unchanged.
- `auto` on a Parquet pair the columnar path declines (delta-encoded text,
  version-2 pages, a fixed-length column, a key stored differently in the
  two files) and `turbo` then refuses for a value longer than a field said
  the columnar refusal first ("only PLAIN and dictionary parquet encodings
  are read here; the slower reader ... could not read them either: ..."),
  which no one can act on. It says `turbo`'s alone now, as `--engine turbo`
  does: the column, the length, and to leave the column out (`--ignore`).
- `auto` on a Parquet pair whose plain or dictionary pages hold a value
  longer than a field (8 MB) said only
  `a parquet value is larger than eight megabytes` and the file. It now says
  what `--engine turbo` says, word for word: the file, the column, the
  value's length, and to leave the column out (`--ignore`).
- A Parquet file compressed with Brotli or LZO, which no engine reads, was
  refused under `auto` with "the parquet schema is not one this path
  reads" and the other reader's "this Parquet file is compressed with
  Brotli", naming neither the file nor what to do. Both halves now name the
  codec, the second names the file, and the message ends with the codecs to
  recompress it with (Snappy, gzip, zstd, LZ4_RAW or none). Other refusals
  of a Parquet footer by `turbo` now name the file too.
- `turbo` sized its row lists for a directory or glob of many small text
  parts at many times their rows: each part's header after the first is
  blanked to newlines where the parts are joined, and the lists were sized
  from a sample's newlines, those empty lines included. A directory whose
  first parts held one row each could peak at many times the heap the same
  rows take as one file, and `--engine turbo` needed as much more under a
  heap limit (`ulimit -d`). Empty lines are not counted or scaled now: such
  a directory peaks about as the one file does, and the answers are
  unchanged.
- A CSV row with tens of thousands of fields in its first 64 KB (empty or
  short fields) could abort `native` and `sortmerge` under a heap limit
  (`ulimit -d`, or a container's): exit 134, "memory allocation of
  524288 bytes failed" for a row of 60,000 empty fields, and, rarely, for a
  2 MB row read by both of `sortmerge`'s sides at once. The reader's list of
  where each field ends grew to 512 KB with no check, as a row was looked at
  only past its first 64 KB. Each block's delimiters are now counted, and a
  row with more fields than the reader has room for is looked at from there:
  the growth is checked, and a run without the room is refused (exit 2),
  naming what the row needs.
- `turbo` read a Parquet value longer than a field can be (8 MB) as no
  value: two different values of 9 MB were the same (changed 0, exit 0), in
  any encoding and in a fixed-length column. So did `auto` for a Parquet
  file against a CSV or JSON one, and for a Parquet pair the columnar path
  hands to `turbo` (data page v2, fixed-length columns), and `head` showed
  such a cell empty. Such a value is now refused (exit 2), naming the file,
  the column and the value's length, as the columnar path already refused
  it; `--ignore` that column to compare the rest.
- `turbo` read a JSON key or a CSV column name longer than a field can be
  (8 MB) as no bytes at all, the column "". Such a JSON key was compared as
  one column with the file's real "" key, and two files' different long CSV
  names as one column: changes went unreported, or were reported between
  columns that differ (3,000 rows of 3,000 for two 9 MB names). A JSON key
  is now read whole at any length, its copy checked. A CSV name that long is
  declined, with its start and length (exit 2 with `--engine turbo`), and
  `auto` compares the pair with `sortmerge` or `native`, which read it whole.
- `turbo` put a change in a column past the 65,536th of a CSV file on the
  wrong column: a change in column 70,000 was reported on column 4,463. The
  counts of changed rows were right; the column tallies and the report's
  cells were not.
- A CSV header of tens of thousands of columns or more could abort every
  engine under a heap limit (`ulimit -d`, or a container's): exit 134,
  "memory allocation of 3145728 bytes failed" for 100,000 columns, and for
  600,000. Every list, lookup and tally kept per column is allocated with a
  check now, and such a pair is refused (exit 2), naming what did not fit
  and its size, where the run answered before it still answers. `native` and
  `sortmerge` also find a wide pair's columns through one sorted order of
  the header, where they searched the header once for each column, in time
  that grew with the square of its width.
- A glob over a directory tree (`compare 'g/*/*.csv' ...`) was refused
  (exit 2) when symlinks led more than 16 ways into a directory the pattern
  could never match. The walk now enters only directories a prefix of the
  pattern can still match. A walk that lists more than 4,096 entries
  through symlinks in all is refused (exit 2, naming the count), where
  2,016 links could list 201,700 copies of the same files.
- With a report (`-o`) under a heap limit (`ulimit -d`, or a container's),
  compressing the report could abort (exit 134) where the room for the
  compressor ran out; it is refused now (exit 2), naming what did not fit.
  The room is the allocator's own answer, so a report it can compress is
  never refused for it.
- With a report (`-o`) under a heap limit, `turbo`'s join (and `pqdiff`'s,
  for Parquet pairs) could abort (exit 134, "memory allocation of 524288
  bytes failed") growing its lists of the rows the report shows; it is
  refused now (exit 2), naming the list.
  A list the cap (`--max-rows`) bounds is allocated for no more than the cap
  allows, where its last doubling took room for 65,536 rows at the default
  50,001.
- With a report (`-o`) of a Parquet pair under a heap limit, building the
  report's rows could abort (exit 134, "memory allocation of 10 bytes
  failed": a value, once the room kept for small allocations was spent;
  or of a row's 640 bytes, or of a sort's 1.2 MB); it is refused now
  (exit 2), naming what did not fit. A removed or added row's values are
  moved into the report rather than copied, so such a report also needs
  less heap. The report's rows and their order are unchanged.
- Under a heap limit, starting a thread could abort the run (exit 134,
  "failed to allocate an alternative stack") when another thread's large
  allocation, already under way as the room for the new thread was looked
  at, landed after it and took that room. A thread is now started only once
  such allocations have landed, and is refused if the room is then not
  there, its work done by the thread that asked for it.
- Under a heap limit, turbo could abort the run (exit 134, "memory
  allocation of 1568 bytes failed") once a sweep's chunks were done, growing
  the list their threads' results were gathered in (a 200,000-row pair at 16
  threads). That list, the threads', and the lists the chunks are then
  gathered into are now sized before the sweep starts, and refused (exit 2)
  if they do not fit.
- With `--export-dir` under a heap limit (`ulimit -d`, or a container's),
  the run could abort (exit 134) where it should have answered or refused:
  `pqdiff` grew each lane's block of encoded rows with no refusal, and the
  export files of the CSV engines were written from a copy of every added,
  removed and changed cell. A block's room is now asked for with a refusal
  (exit 2), and the files are written from the rows the join holds, without
  the copy, so CSV runs in the band of limits where that copy aborted them
  now answer.
- A refusal or error on two Parquet files met after they were read --
  comparing them, writing the export files (`--export-dir`) or making the
  report -- was said after "reading the Parquet files:", as if the files
  were at fault. It now names the stage it met: "comparing the Parquet
  files:", "writing the export files:" or "making the report:"; the same
  with `--engine turbo`, and for a Parquet file against a text one
  ("comparing the files:"). Exit codes and answers are unchanged.
- A gzip or zstd part of a directory or glob, a gzip or zstd input expanded
  to a temporary file, or standard input under a heap limit could abort
  (exit 134, "memory allocation of 1048576 bytes failed"): the buffer a part
  was read through (gzip; zstd's decoder's own), the one a part with no
  partition columns was copied through, the one an input was expanded to
  disk through and the one standard input was spooled through had no
  refusal. They are now taken with one, and such runs are refused, naming
  the buffer and the limit (exit 2). The bytes copied are unchanged.
- A gzip or zstd input under a heap limit could abort (exit 134, "memory
  allocation of 1048576 bytes failed") while it was expanded: its read
  buffer, the zstd decoder's own and the buffer it is expanded into had no
  refusal. They are now taken with one, and the decoders read through the
  one buffer rather than a second of their own; the runs where it aborted
  are refused, naming the buffer and the limit (exit 2). The expanded bytes
  are unchanged.
- With `--export-dir` under a heap limit, `turbo` could abort (exit 134,
  "memory allocation of 262144 bytes failed") writing the changed rows'
  file: it gathered each block of 16,384 rows into a list of its own. The
  list is now sized once, with a refusal, and reused for every block; the
  runs where it aborted now answer. The export files are unchanged.
- With a report (`-o`) under a heap limit, `turbo` could abort (exit 134,
  "memory allocation of 480000 bytes failed") sorting the report's rows:
  the stable sort's scratch, whose room was checked first and then freed for
  the sort, was not always there when the sort asked for it. The rows, each
  a distinct key, are now sorted in place, in the same order. The `native`
  engine's report and export sorts, and `turbo`'s order of the exported
  changed rows, take no unchecked scratch either; the order is unchanged.
- `--engine native` aborted (exit 134) at every heap limit (`ulimit -d`, or
  a container's) below the one it answered at: none of its allocations had
  a refusal, and its join copied every added, removed and changed row, a
  string a cell, before the report kept its first 50,000. It now joins on
  row numbers, grows its stores through checks and turns only the rows the
  report shows into values, so a run that does not fit is refused (exit 2,
  naming what needed the room) and a run needs less: pairs that aborted at
  every limit below the one they answered at now answer under limits well
  below it. The answers and the export files are unchanged.
- A CSV whose lines end in a carriage return alone was read whole to sniff
  its delimiter, by `native` and by `sortmerge`, the engines `auto` hands
  such a file to: under a heap limit the run aborted (exit 134, "memory
  allocation of 16777216 bytes failed"). The delimiter is sniffed from the
  header line alone.
- A directory or glob of CSV parts whose lines end in a carriage return
  alone had no header found in its parts: a second part was refused for a
  header unlike the first's, or, alike to the byte, blanked out as a
  repeated header, so the side was its first part alone and the run said
  nothing (two such parts of 20,002 rows each counted 20,002 rows, exit 0).
  A table partitioned by directory read such a part as one line, held whole:
  its partition value went after its last row only, and under a heap limit
  the run aborted (exit 134). Such a part's header ends at either line
  ending, a partitioned part is read a line at a time, and a side whose
  parts end their lines unalike is refused (exit 2), naming both.
- A table partitioned by directory whose part ends its lines in a line feed
  read each line into a buffer that grew unchecked, so one line longer than
  the heap allows aborted the run under a heap limit (exit 134), and under
  higher limits with the part's own partition column replaced, whose record
  was copied again. Each line, the copy of a record, the header's fields and
  the buffers a part is read and copied through grow through a check (the
  buffers' megabyte aborted the run when the other side's line had taken the
  heap), and a line too long for the heap is refused (exit 2), naming the
  part. Such a part is also copied with fewer instructions: its line endings
  are found 32 bytes at a time. The bytes written are unchanged.
- `native` and `sortmerge` read a CSV record into buffers the `csv` crate
  doubles unchecked, so under a heap limit (`ulimit -d`, or a container's)
  one long record aborted the run (exit 134) where `turbo` refused it (a
  6 MB field, or a row of two million empty fields), `auto` included when it
  hands such a pair on. Each doubling past a record of 64 KB has its room
  promised first, and a record too long for the heap is refused (exit 2,
  "out of memory: a CSV record needs ..."). The room counted is what a copy
  of the buffers would take (three copies for the header, which the reader
  copies twice once it is read), and while it is promised the large checked
  allocations of other threads (`sortmerge`'s batches among them) keep out
  of it. Where that room is not there, a buffer of a megabyte or more that
  the C library keeps in a mapping of its own, and so is extended in place,
  is counted by its growth alone, and the room is weighed again once what
  other threads promised for growth already made is given back: a row of two
  million fields under `sortmerge`, which counting copies refused under some
  limits, is read as it was without the check. Records are read as before,
  and no record under 64 KB, nor any run without a heap limit, is looked at.
- A column name is a field of the header, and every engine copies the names
  a few times (the resolved columns, the report's and the export's headers)
  with no failure path, so under a heap limit a long name aborted the run
  (exit 134): a 6 MB name under `turbo`, and so `auto`, and under
  `sortmerge`. Each copy is now checked, and a name too long for the heap is
  refused (exit 2, "out of memory: a column name needs ..."; `auto` hands
  the pair to `sortmerge` where it has room). Names are copied once per
  header, never per row, and two copies no run read are no longer made.
- An error that names columns copied each name whole into its message: a key
  not found beside a 6 MB column name made a 6 MB error, an `-i` or `-c`
  name in neither file and a column named twice 12 MB, and under a heap
  limit those copies aborted the run (exit 134) under every engine. An error
  now shows a name's first 64 bytes or less, then `…` and its length in
  bytes. A JSON key first met in a later object was copied without a check,
  kept so by `turbo`'s reader, and, written with an escape, decoded into a
  copy in every row that holds it; one in the first object was copied for
  each piece of the file read on a thread of its own: a 6 MB key aborted
  `turbo`. Each copy is now checked or not made, the escaped key is looked
  up as it is read, and a key too long for the heap is refused (exit 2, "out
  of memory: a column name needs ..."). The answers are unchanged.
- `sortmerge` refused a row of a few megabytes, read back from a sorted run
  under a heap limit, with "error: the sortmerge engine failed: out of
  memory" and nothing else (a 6 MB field). It now says what ran out, its
  size and the limit ("out of memory: a row read back from a sorted run
  needs 6 MB, and this process may use 48.0 MB ...: raise it"), and reads
  such a row a megabyte at a time, each step checked. Any other read or
  write refused memory by the system says the limit and what to do, too, and
  `auto` counts it as a refusal.
- `native` keeps a row's number in 32 bits, and past 4,294,967,294 rows in
  a file a run would have answered wrong. It refuses the next row (exit 2,
  "too many rows for the 32-bit key index", naming the file), as `turbo`
  does.
- An error in a JSON file, or in a directory of JSON parts, whose lines end
  in a carriage return alone named the wrong line: such a part was counted
  as one line, so a bad row on its third line was said to be on its first.
  Lines are now counted as the parts end them, a carriage return alone
  ending one in a file whose first line ends that way.
- A part of a directory or glob whose header passes its first 64 KB had it
  looked for in a window as long as the part (up to 16 MB), copied twice
  more, and a Parquet part's footer was copied whole three times, each with
  no failure path: under a heap limit (`ulimit -d`, or a container's) the
  run aborted (exit 134) before comparing. The window now starts at 64 KB
  and is extended as it is read, a later part's header is blanked where it
  was read, and the copies are refused (exit 2, "out of memory: the header
  of ... needs ...") when the heap has no room for them.
- serde 1.0.230: 1.0.229, which the lockfile had, was yanked upstream.
- Under a heap limit (`ulimit -d`, or a container's), `native` and
  `sortmerge` could leave the room held for the reader's copies of a wide
  CSV header short of what the copies took: each time one of the header's
  two buffers grew, the room held was replaced by room for that buffer's
  copies alone, so a wide header, or one long name followed by a few more,
  held less than its copies took. A check in another thread before the
  copies could take the rest, and a copy could then abort (exit 134). The
  room held now covers the copies of both buffers, and each new hold
  replaces the last in one weighing, so a header that fits is read as before
  and one that does not is refused (exit 2).
- With an export (`--export-dir`), a stated budget's refusal before the
  files are read (`--memory`, `COMPARA_MEMORY`) named a `--memory` that the
  export then refused again: it left out the changed rows' keys the export
  holds while it puts them in key order, and the join's picks of them. The
  refusal now names a budget that holds as many changed rows' keys as the
  smaller file has rows, as long as a sample of the first file's rows has
  them (a Parquet file's from its footer), and that budget answers, for CSV,
  JSON and Parquet under `turbo`, and under `auto` but for two Parquet
  files. Which runs answer and which are refused is unchanged. Where few
  rows changed, the budget named is more than the run needs. A report's rows
  (`-o`), an export's added and removed rows, and the changed rows `auto`
  exports from two Parquet files are known only once the files are joined,
  so a run with many of them is still refused once more, naming the budget
  that holds them.
- `auto` on two Parquet files with an export (`--export-dir`) under a stated
  budget (`--memory`, `COMPARA_MEMORY`) held more than the budget at 32
  threads: the export's files are encoded in blocks on every thread, and a
  wave of 8,192-row blocks, one a thread, could be every block of a pair,
  which the budget did not count. At the budget its refusal named, the run
  held more than that budget, and under a heap limit of that size
  (`ulimit -d`) it was refused. Blocks are now written in order as they are
  done, while the threads encode the next ones, with at most 16 blocks and
  8 MB of text in flight however many threads there are, counted where the
  compared columns kept for the export, gone by then, do not already hold
  it: the run now holds less than that budget and answers under that heap
  limit. The same files are written. And at 16 threads, a budget past the
  run's floor could name a lower one, which was refused again naming a
  higher one: the budget named was weighed with the run's own choice of
  keeping the compared columns, not with the one a run under it makes. It
  now names one that answers. Which runs answer and which are refused is
  unchanged.

### Security

- A URL given where the command goes (`compara https://user:token@host/a.csv
  b.csv -k id`, with `compare` left out) was printed whole, credentials
  included, in the "unknown command" error. It is now masked there as in
  every other message that names a URL.
- serde_json 1.0.157, for RUSTSEC-2026-0649, RUSTSEC-2026-0650 and
  RUSTSEC-2026-0659. None of them was reachable through compara: the first
  two need serde_json's `raw_value` feature, which nothing in compara's build
  turns on, and the third needs JSON read straight into a map with `bool`
  keys, which compara does not do. The update clears the scanners that flag
  0.9.1.
- The release workflow installs the Zig tools that link the Linux binaries
  at pinned versions checked against their published hashes, and the
  package checker at a pinned version.

## [0.9.1] - 2026-12-03

### Changed

- `turbo` joins a CSV pair of 256 MB or more that is on disk rather than in
  the page cache (most of a sample of its pages not resident) inside the
  first file's read, as it already did for a pair past memory, so the
  join no longer waits for the last byte; a pair in the page cache keeps the
  plan it had. In that join, past memory too, each file's rows are now put
  in its index as the file is read rather than after its last byte, so the
  run ends about when the reading does.
- A named `sortmerge` starts under smaller heap limits (`ulimit -d`, or a
  container's) than before, and under `--engine auto` a CSV pair that does
  not fit `turbo` falls back to it under those limits too. Under a heap
  limit, the threads an engine starts for its own work (a lane, a sort, the
  merge's read-ahead, a Parquet decode) run on smaller stacks, which the
  limit counts whether or not a thread goes deep into them; a thread that
  opens an input, which may run a transfer, keeps the runtime's stack. As
  many threads start as before: what the smaller stacks give back goes to
  the data.
- With a report (`-o`), `sortmerge` holds the report's lists of changed,
  added and removed rows, and of the most repeated keys, as compactly as it
  reads the rows, and makes the report's rows of them only once the merge's
  buffers are freed. A report under a heap limit (`ulimit -d`, or a
  container's) is written under lower limits than before, where it was
  refused.

### Fixed

- With a report (`-o`), `turbo`'s fused join (taken for a pair past half
  the memory, or past half of `--memory`) showed the second file's last row
  run into another row's cells when that file did not end with a newline:
  the rows it keeps for the report are copied end to end, and a copy with
  no newline read as the start of the next. The counts and `--json` were
  right. A copy now always ends with a newline.
- `turbo`'s fused join (taken for a pair past half the memory, or past
  half of `--memory`) could leave out rows added in the second file when a quoted
  field in the first spans lines. The first file is swept from guessed row
  starts; a start guessed inside such a field read the field's next line as
  a row, and if that line's key was one only the second file had, the
  second file's row was counted as found there. The sweep from the wrong
  guess was redone, but what it had marked was not undone: the row was
  missing from the added count and from the report's added rows. It is
  undone now, before the sweep is run again.
- A Delta table whose checkpoint's schema nests thousands of levels deep
  aborted (exit 134, stack overflow): 20,000 levels on the second input,
  80,000 on the first. A schema is now walked without recursion and refused
  past 128 levels (exit 2), the nesting the log's JSON commits are held to,
  and a group that claims more children than the schema lists is refused at
  once rather than counted out for hours.
- A directory compared as one table (`compare dir/ ...`) whose tree nests
  past 128 levels is refused (exit 2, naming the limit) rather than walked
  by recursion; files below the system's longest path were left out without
  a word, and the run could answer exit 0 on the rest. A symlink back to a
  directory that holds it is refused too: one such link read every file
  under it 41 times, two of them never finished.
- A glob (`compare 'exports/*a*b*.csv' ...`, or a pattern after an object
  storage prefix) took time exponential in its stars: `*a*a*a*a*a*a*a*a*a*a*b*`
  against one file name of sixty characters did not finish, and an object
  store's listing names are not the user's. A name is now matched in time
  proportional to its length times the pattern's, `**` across segments the
  same way, and the same names match as before.
- A directory that symlinks reach by more than 16 paths in one walk is
  refused (exit 2, naming the link and the first path) rather than listed
  each time: directories that each hold two links to the next, with no loop
  among them, reach the last by 2^depth paths, and 24 levels never finished.
  Up to 16, a link is read like a copy of the directory, as before; a
  partition directory linked as two partitions gives its rows under both.
- `sortmerge` under a heap limit aborted (exit 134, "memory allocation of
  ... bytes failed") on a file whose keys repeat, under limits it starts
  under: its list of the most repeated keys copied every key, was sorted
  whole at each key past `--max-rows`, and built the report's section at
  the end, none of it asked for with a refusal. The list is now kept only
  for a report (`-o`), as `turbo` keeps it; without one only the counts are
  kept. Its room is asked for with a refusal (exit 2, naming the limit, and
  a lower `--max-rows` as another way out), and a key that would not make
  the list is turned away without a copy.
- With a report (`-o`), such a file still aborted under a heap limit, in
  both engines: `sortmerge` built the report's lists of changed, added and
  removed rows, and `turbo` kept the repeated keys' values and sorted the
  report's rows, with allocations that cannot refuse, so `--engine auto`
  aborted too rather than handing the pair on. They are now asked for with
  a refusal (exit 2, naming the list and the limit, with a lower
  `--max-rows` as another way out where it lists fewer), and `sortmerge`
  copies a changed row only when the report's list holds it. With the heap
  that full, `sortmerge` could also abort in giving a block of rows back to
  the merge's read-ahead; that no longer allocates.
- Under a heap limit, `--engine auto` was sometimes refused (exit 2) where
  a named `sortmerge` answered, on a pair `turbo` handed on for want of
  memory: the C library kept the room `turbo`'s threads had freed mapped in
  heaps of their own, which the limit counts and which `sortmerge`'s
  threads could not use. Under a heap limit, on Linux with glibc, every
  thread now allocates from one heap, and what is freed there is given back.
- The refusal of a row the merge's read-ahead has no room for is written in
  the room set aside for it, as `sortmerge`'s other refusals at the limit
  are, where formatting it afresh could abort too.
- `turbo` no longer slows down with the square of the row count on large
  keyed pairs. Its index keeps each key's hash folded to 32 bits, and among
  `n` distinct keys about `n * n / 2^33` pairs share a fold; each such pair
  was proved by reading both rows' keys back from the file, at random, in
  the index's insertion and again in the join's lookup, and once the pair
  no longer fits in memory beside its indexes each of those reads went to
  the disk. The index now keeps one more byte of each key's hash beside the
  fold (one byte a row; its memory estimate counts it) and compares it
  before any read, which spares 255 in 256 of them. The answers are the
  same: the byte only filters, and the keys' bytes still decide.

## [0.9.0] - 2026-11-25

### Added

- `compara-gen-data --unique-keys` writes the pair without its repeated
  keys (0.01% of a file's), every other row the same.

### Changed

- A Hive part whose rows hold a partition column themselves gives it the
  directory's value in every row, as DuckDB reads such a table (CSV, JSON
  and Parquet parts) and Polars (Parquet parts). A CSV or Parquet part kept
  its own value, and a JSON part went by its first row: with the column
  there, rows without it had none; without it, the directory's value
  replaced the later rows' own.
- JSON is compared with fewer instructions: where the CPU has AVX2 (x86-64)
  or NEON (ARM), the walk over each row's keys reads its bytes a vector
  register at a time, and tells each member by one compare; elsewhere it
  reads them as before, with the same answers. On the perf gate's pair of
  200,000 compact NDJSON rows a side, a compare takes 1,318.7M instructions
  against 0.8.0's 1,702.5M (-22.5%, with the next entry's change;
  [run 45638875050](https://github.com/andrey-usa/compara/actions/runs/45638875050), cachegrind).
- NDJSON written with a space after each comma and colon, as Python's
  `json.dumps` writes it by default, is compared with about as many
  instructions as compact NDJSON (1.05x), where 0.8.0 took 2.13x: each
  member is told by its name and separators as the file's first row spells
  them. On the perf gate's 200,000-row pair, 3,624.6M instructions became
  1,382.5M (-61.9%,
  [run 45638875050](https://github.com/andrey-usa/compara/actions/runs/45638875050)). The perf gate counts both
  spellings, so a change that loses this fails.
- The release binaries, the perf gate and the benchmarks are built by one
  named rustc, 1.100.0 (`rust-toolchain.toml`), where each run took the
  stable Rust of its day, and each names it: a release's notes give the
  rustc of its binaries, and the perf gate and the benchmark results the
  rustc of every binary they count. A new rustc moves those counts with no
  change to the code, so a bump shows what the compiler alone moves.
- A pair too large to hold in memory, which the text engine joins inside the
  first file's sweep, has each file's pages let go of once they are read
  (Linux): under a container's memory limit the kernel then takes back plain
  page cache instead of pages it must first unmap, and the run's peak RSS
  falls to a fraction of the two files' size. Pairs that fit are unchanged.
- An `http(s)://` file whose first request is redirected (every GitHub
  release asset is sent to a signed URL on its CDN) has its parts asked
  where it was sent, rather than each redirected again; once that address
  refuses them, as a signed URL does when it expires, the URL itself is
  asked again.
- The weekly comparison against other tools (bench-contenders) leads with
  pairs where no key repeats in a file, on which each tool runs its plainest
  query; the pairs that repeat keys, where the others have to be told to
  keep a key's first row, stay as a table of their own. Parquet is also
  measured as Polars and DuckDB write it with their defaults, beside
  `compara-gen-data`'s own; ClickHouse (`clickhouse local`) joins on the
  unique-key pairs; and the tools' order turns each round.

### Fixed

- A nested JSON value against a CSV cell or a Parquet string holding the
  same JSON as `json.dumps` writes it (`{"a": [1, 2]}`) was changed, and
  equal only when the JSON was compact: the cell was read as written, the
  nested value past its spacing. A text cell that is one JSON object or
  array is now read the same way against a nested value, key columns too;
  other text, and a JSON string, is compared as written.
- A partitioned JSON part with a row that never closes (a brace missing, a
  string left open) is refused by its own name and the line the row opens
  on. The rows from it on had been given no partition values, and the
  error named a line of the joined parts, in a later part.
- A lone surrogate in a nested JSON value (`["\ud800"]`) is shown as its
  escape in the report and the export, where every one read as U+FFFD:
  two different values looked alike, and under `--trim` or
  `--ignore-case` they were equal.
- The same for a JSON string (`"\ud800"` against `"\ud801"`): under
  `--trim` or `--ignore-case` the two were equal, as cells and as keys, and
  in the report a changed row showed no changed cell. They now compare
  apart under every option, and a lone surrogate is shown as its escape.
  Every other value is shown and exported as written, so a lone surrogate
  and a string holding its six characters (`\ud800`) look alike; the cell
  is still listed as changed.
- On Windows, a URL whose server refused the connection was reported as the
  raw error, without saying the connection was refused or that a proxy was
  set: Windows words it "actively refused", or in the language it is set
  up in. It is now told as on Unix, in any language, as is a connection
  the system gave up on.
- On Windows, `-o NUL` and `--json NUL` failed (exit 2, after the whole
  compare) since 0.8.0 wrote each output beside its name and moved it
  there. `NUL` and the other names Windows takes as devices (`CON`, `AUX`,
  in any directory and any case) are written as devices again, as
  `/dev/null` is on Unix: the output is thrown away and the run succeeds.
- On Windows, an output another program has open without letting it be
  replaced is left as it was, and the error says so and what to do (close
  it there, or name another file), where it said only "Access is denied" or
  "being used by another process".
- An output written in place (a directory that takes no new file, another
  user's file in a sticky directory, a file mounted at the name) that a
  failed run cut short is named in the error as left incomplete: what is
  there is the start of the new file and can look whole.
- `sortmerge` read every spilled run through a 64 KB buffer of its own, so
  under a heap limit (`ulimit -d`, a container's) a large file's buffers grew
  with the file, not the limit, and the merge aborted (exit 134) or ran out
  of open files. Each run is now read through a share of the heap the merge
  may have, taken with a refusal rather than an abort, and runs beyond what
  fits, or beyond what `ulimit -n` allows, are merged in passes first; equal
  keys keep their order in the file. A row also asks its batch for room
  enough for lower case (`--ignore-case`) and for a column named twice.
- `sortmerge` sorting a batch under a heap limit (`ulimit -d`, a
  container's) took the batch's sort order, the stable sort's scratch copy
  of it, the buffer the run is written through and room in the list of runs
  from the allocator with no way to refuse them, and near the limit the
  process aborted (exit 134, "memory allocation of ... bytes failed"); so
  could a merge reading back a row longer than the ones before it. Each is
  now asked for with a refusal (exit 2, naming the limit), and the sort
  needs no scratch copy: equal keys are ordered by their place in the file.
  The batches the sort gives back are let go of before the merge's passes,
  which had been refused the room they held, and a refusal at the limit is
  written in room set aside for it, where writing it could abort too.
- Under `--engine auto`, a CSV pair that does not fit `turbo` now falls back
  to `sortmerge` under any heap limit a named `sortmerge` starts under, where
  it had been refused under limits `sortmerge` alone would have answered in,
  and a named `sortmerge` starts under smaller limits than before. At 16
  threads under such a limit, `auto` was still refused where `--engine
  sortmerge` answered: the C library keeps a finished thread's stack mapped
  for the next thread, the limit counts it, and `turbo`'s threads had taken
  most of the limit before it handed the pair over. Under a heap limit
  (`ulimit -d`, or a container's), thread stacks now take at most a third of
  it, so under a tight limit fewer threads run, and the fallback sizes
  `sortmerge` from what `turbo` left.
- A run killed while `sortmerge` spilled (SIGKILL, the OOM killer, an
  abort) left its runs in the temporary directory for good, and enough such
  runs filled the disk; a killed run's spooled standard input, download,
  decompressed copy or table of parts stayed there too. The next run that
  makes a temporary file or directory now removes what killed runs left
  there: only files and directories by compara's own names, this user's and
  closed to others, a file with no other name, a directory holding only the
  files compara writes in it, whose process is gone and whose run is over:
  each run now locks each of its temporary files and directories and names
  it `...-locked`, and such a one goes once nothing of it has changed for a
  minute. One an earlier version left (no lock, and its run may be going on
  in another pid namespace that shares the directory) waits until nothing
  of it has changed for a day. Anything else is left, and nothing is
  followed through a link. Unix only.
- A URL read near a heap limit (`ulimit -d`, or a container's) no longer
  ends the process on signal 6, "memory allocation of ... bytes failed":
  the HTTP client grows each connection's read buffer with no way to refuse,
  and sixteen requests in flight on each side took the last of the heap.
  A read now keeps no more requests in flight than the heap has room for,
  and a thread started meanwhile leaves that room; with none for one
  request it is refused, exit 2, with the limit and what to do.
- A refusal at the heap limit (`ulimit -d`, or a container's) could end on
  signal 6, "memory allocation of 8 bytes failed", while it wrote its own
  message, most often with `--json` and `--export-dir`. The message is now
  written into room set aside at start, and names the limit and what to
  do, as the other refusals do.
- An `s3://`, `gs://` or `az://` object behind a server that does not
  answer the request for its end (`Range: bytes=-n`) with a 501, as Fastly
  does, was asked again ten times, for seconds to minutes, and then failed.
  It is now read as such an `https://` file is: its start first (under a
  prefix, its end by its first byte, the listing having given its size),
  then ranges that name their first byte. A 501 to any store request is no
  longer asked again: it says the server does not do what was asked. Once
  a store or an `https://` host has refused it, its next objects are not
  asked for their end that way: each later object under a prefix saves a
  round trip.

### Security

- A temporary file a run writes and then reads back (standard input, a
  download, a decompressed input, the files of a directory or a prefix
  combined, each object of a compressed prefix) is read only while its name
  is still the file the run made, never through a link. In a temporary
  directory others can rename files in, another user's file, or a link to
  one, put at the name after the file was written had been read and
  compared in place of the input; the run now stops with an error that says
  so and asks for a `TMPDIR` of the user's own. For the library:
  `source::open_input` and `source::input_metadata` open an input as the
  engines do.

- What a run writes into its own temporary directories (`sortmerge`'s
  sorted runs, an export or an output on its way to object storage) is
  made, read and removed through the directory it created, never by its
  name: in a temporary directory others can write to, a name swapped for a
  link or another directory after it was made had sent those files there,
  and the run's clean-up had removed that directory. A new temporary
  directory must be this user's, readable by no one else. For the library:
  `source::upload` takes an open `File` instead of a path.

- A URL is shown by its scheme, host and path, with `…` for a password
  before its host (`http://…@host/`) and for its query string or fragment
  (`https://host/a.csv?…`), wherever compara names one: errors, the step
  lines on standard error, `--json` and the report. A presigned S3 or Azure
  SAS URL, a token in a query string, or a user and password, given as an
  input, an output or a proxy, had been shown whole; and a request to a
  signed URL a redirect had sent the input to could show the end of its
  signature in an error. Object storage URLs (`s3://`, `gs://`, `az://`)
  carry no credential and are shown as given.

## [0.8.0] - 2026-11-21

### Added

- `-o -` writes the HTML report to standard output, with the counts on
  standard error, as `--json -` does for the summary (both at once is
  refused). It replaces `-o /dev/stdout`, which is a link and now refused.

### Changed

- An `https://` file is read over HTTP/1.1, a connection to each part, also
  from a server that offers HTTP/2 (CloudFront and Google Cloud Storage
  public URLs among them), as `s3://`, `gs://` and `az://` already were:
  over one HTTP/2 connection every part's TLS and framing ran on one
  thread.
- An output that names one of the inputs is refused before anything is
  read (exit 2): `-o a.csv`, `--json ./a.csv`, a hard link to A, or an
  `--export-dir` whose `added.csv` is B would have replaced the input. Paths
  are compared as files, not as spellings.
- A JSON file that names columns with escapes, as Python's `json.dumps`
  does by default for any name outside ASCII, is compared in under half
  the instructions where an ignored value differs in every row: such a
  name is matched by the spelling the file gives it, and the check that a
  matched row is unchanged reads past it instead of parsing both rows.
  200,000 rows with one such name: 3,890.7M instructions to 1,772.9M
  ([run 44913596938](https://github.com/andrey-usa/compara/actions/runs/44913596938), cachegrind, one thread,
  against 0.7.0).
- In a container (or under `ulimit -d`), a pair whose key indexes
  cannot fit the heap goes to the sortmerge engine once its rows
  are counted, instead of after building indexes it then throws away:
  10M rows a side under a 512 MB limit, 52.8 s to 35.9 s ([run 44738688220](https://github.com/andrey-usa/compara/actions/runs/44738688220),
  cold cache, median of five interleaved rounds against 0.7.0). The note says how much the
  indexes need. Where they fit, nothing changes, also when one file's rows
  are much longer than the other's.
- A JSON file is refused for what comparing it would cost, not for its
  shape: when its objects times the columns compared pass 17.2 billion
  cells (2^34) and 256 for each byte of the file. 200,000 objects of 2 of
  20,000 keys each (7.7 MB) were refused as "not one table", even with
  `-c` naming every column; with it they compare in 0.26 s ([run 44738688220](https://github.com/andrey-usa/compara/actions/runs/44738688220),
  warm cache, median of five). The refusal says how many cells, and names
  `--compare`.
- `-c` (or `-i`, `-k`) naming many columns is checked against the files'
  headers by lookup, not a search per name: comparing a sparse JSON table
  with `-c` naming all 20,000 of its columns took 0.87 s and now takes
  0.26 s ([run 44738688220](https://github.com/andrey-usa/compara/actions/runs/44738688220), 200,000 objects of 2 keys each, warm cache,
  median of five, against the build before the lookup: 0.7.0 refuses that
  table).

### Fixed

- An `https://` file is read from a server that does not answer the
  request for its end (`Range: bytes=-n`, which brings the size with it):
  every GitHub release asset failed with `HTTP 501`, Fastly's
  "Unsupported client range", after three more tries, and a server that
  answered 416 without a size was read as an empty file. compara now asks
  for the file's start, which says the size, and reads on in ranges that
  name their first byte, as before in parallel and, for Parquet, only the
  footer and the columns compared. One that refuses every range is an
  error naming both requests and what to do.
- A server that answered the request for an `https://` file's last 64 KB
  with a longer span had all of it held in memory, however long: an
  answer longer than asked is now refused, naming it.
- A JSON file framed by its braces (one top-level array, or objects one
  after another as `jq .` writes them) with anything but space and a
  comma between two rows was read as some other rows. A stray `]` in a
  stream of objects ended the rows of the part of the file holding it, so
  the rows read moved with the thread count (100,000 read as 50,001 at
  one or two threads, 99,998 at four and up, exit 1); text after an
  array's closing `]` was dropped, and text after an object was skipped to
  the end of its line with any object on it (99,999 of 100,000). Such a
  file is now refused with the line and what to do, at every thread
  count, as is an object in it that cannot be followed to its closing
  brace (`[1, 2}`, a number running into a `{`).
- A line break inside a string of a later row of newline-delimited JSON
  (written raw where JSON writes `\n`) ended the row there for the row
  reader, and the rest of the line was a row with no key: two files
  differing past the break compared as equal, exit 0. The file is now
  refused with the line; `json.loads` and jq refuse it too.
- An object of newline-delimited JSON broken before its closing brace (a
  name with no colon, a missing quote, a line cut short at the end of the
  file) was read as far as the break, and the rest of its line was
  dropped: its later members compared as absent, or its key did and the
  row was added and removed. Such a file is now refused with the line, as
  `json.loads` refuses it.
- A JSON member name that is not UTF-8 (a Latin-1 `caf\xE9`, say) was
  listed with a replacement character but looked up as written, so the
  column had no values on either side and its changes went unreported
  with exit 0. Such a file is now refused with the line, the name's bytes
  and how to convert it (`iconv`); JSON text is UTF-8 (RFC 8259) and
  Python's `json.loads` refuses it too.
- A name repeated in one JSON object now takes its last value for every
  column, as `json.loads`, JavaScript and jq read it: a key column took
  its first, so `{"id":9,"id":10}` was row 9 for `-k id` and 10
  otherwise, and a later `null` did not clear an earlier value
  (`{"v":"a","v":null}` against `{"v":"b","v":null}` said changed). A file
  with no repeated name is read as before, at the same cost.
- A JSON key written with an escape was never read: Python's `json.dumps`
  writes every non-ASCII name that way by default (`"caf\u00e9"`), PHP
  writes `/` as `\/`. The column was listed but had no values on either
  side, so its changes went unreported with exit 0, and the same name
  written plainly on the other side made every row changed. A key is now
  the name its escapes spell, a key column's included.
- A nested JSON value (an object or an array) was compared as written, its
  spacing included, so the same records pretty-printed and compact compared
  as changed in every row with one: 133,212 rows changed of 298,486
  matched, where the records differ in 2,925 (local). The space between
  its tokens is no longer part of the value, and a string inside it is
  read however its characters are escaped (`\u00e9` or `é`, `\/` or
  `/`), as a top-level string always was. Key order and a number's
  spelling still count. The report and export show a nested value compact.
- The parts of a Hive-partitioned JSON table gave their partition values
  to every line that opened with a brace: in a pretty-printed part, the
  objects inside a row's arrays too, and in a part with several objects on
  a line, the first alone. A row's own object gets them now, after its
  members.
- A URL whose server stopped sending (an answer's headers and then
  nothing, or no answer at all) held the compare for good, over HTTP and
  from an object store alike, its progress line counting on. A read now
  waits 30 s for the answer and for each piece of it, what AWS's Java SDK
  waits and `curl --speed-time`'s default (`COMPARA_READ_TIMEOUT=<seconds>`
  waits longer), then asks again as for a dropped connection; a transfer
  ends, and says so, once its server has sent nothing on any request for
  twice that. One request stalled while others are answered, or every
  request in flight stalled once, still reads through. Object stores wait
  the same and ask again as they do after any failure, and their reads no
  longer stop at five minutes a request, which cut off an 8 MB part on a
  link under 28 KB/s. A server sending 1 KB a second is waited for. Every
  request stalled, at the default timeout: no end in 150 s to an error at
  60.1 s over HTTP and 60.1 s as S3 ([run 44913596938](https://github.com/andrey-usa/compara/actions/runs/44913596938),
  over loopback, median of three, against 0.7.0).
- A plain `http(s)://` PUT -- an output to a presigned URL -- had no time
  limit: a server that took the connection and then stopped, reading
  nothing, or reading it all and never answering, held compara for good;
  and one reading slowly was cut off after 30 s, by the HTTP client's
  TCP_USER_TIMEOUT, whose count runs on while a receiver's window opens and
  shuts again. The body is now read from the file as it goes (it was read
  into memory whole: 1 GiB more held during the upload), and the upload
  ends once the server has taken nothing for 30 s (`COMPARA_READ_TIMEOUT`)
  and the time what it may still be reading would take at 16 KB/s, the
  slowest pace waited for: compara sees only what the sockets take, and
  they hold megabytes, so a stopped server and a slow one look the same
  until then. The error says what happened, that compara gives up on a
  server taking less than 16 KB/s, and what to do. Against 0.7.0 ([run 44913596938](https://github.com/andrey-usa/compara/actions/runs/44913596938),
  over loopback, median of three): a 19 KB body to a server that reads it
  and never answers, no end in 150 s to an error at 32.1 s; 398 KB never
  read, 30.3 s to 55.1 s; 398 KB read at 32 KB/s, done in 12.2 s by both;
  at 1 KB/s, cut off at 30.3 s before and at 55.1 s now, the floor named.
- An output to a URL whose server reset the connection under a body of
  megabytes killed compara with SIGPIPE, exit 141 and no message (SIGPIPE's
  default, restored so that `compara head | head -1` ends quietly, caught
  the socket too). The upload's own error says what happened now, exit 2.
- A connection dropped or reset on a URL's first request, for the end of
  the object (its size, and a Parquet footer), failed the compare: exit 2,
  "error decoding response body". It is asked again, as every later range
  is.
- A URL's object overwritten part-way through the read, on a server that
  does not check `If-Match`, was read as one file stitched from two
  versions: 200,000 rows came out with 23,133 duplicate keys, exit 1. Each
  ranged answer's ETag, and the object size it gives, are now checked
  against those of the first, and a change is the same error as a refused
  `If-Match`: the object changed while it was being read. An answer for
  bytes other than those asked is asked for again, then an error.
- A ranged answer that ran past the range asked (from a server or proxy
  that ignores where a range ends) was written past it, over the next part
  where that had come in first: a wrong answer, no error. For the end of
  the object, whose bytes are placed by their count, all of them landed
  early: A 199,955 rows of 200,000, exit 1. Such an answer is asked for
  again, over HTTP and from the stores, and none of it is written.
- A JSON file of pretty-printed objects one after another, as `jq .`
  writes them, was read a line at a time: two objects were six rows, and
  two such files that differed compared as identical (exit 0). Its rows are
  now its objects, as a JSON array's are, and so are several objects on one
  line, where all but the first were dropped. A file read as
  newline-delimited JSON (its first object on one line of its own) whose
  later lines are not one object each is refused with the line and how to
  rewrite it (`jq -c .`); a line that was not an object had been a row with
  no key.
- A Parquet file compared under a heap limit (a container's, or
  `ulimit -d`) too small for its decoded columns stopped with exit 134
  ("memory allocation of ... failed") at most limits between too small
  to start and enough: 2M rows a side against a CSV, in memory, from
  300 to 500 MB. Its reader's allocations are checked now, so the run
  is refused with exit 2 and what did not fit. Two Parquet files
  compared by columns did the same where their dictionaries are
  interned and the report's changed cells are held.
- `--engine sortmerge` (and `auto`, where it falls back to it) near its
  heap limit (a container's, or `ulimit -d`) stopped with exit 134
  ("memory allocation of ... failed") at many limits just above the
  smallest it starts at, as its merge read ahead or its sort filled a
  batch. A block or batch that cannot grow is now handed on as it is and
  reused once read, so the run answers as without a limit, or is refused
  with exit 2 and what to raise. The merge's read buffers, one per
  spilled run, can still abort below that on files many times the limit.
- Where the system refuses a thread (a container's process limit, or a
  memory limit its stack counts against), the sortmerge and native engines
  and turbo's streaming join stopped with exit 101 ("failed to spawn
  thread"); they now do that work on the thread they have, with the same
  answer. A URL input or output is read and written on that thread too,
  where it was a panic and exit 101 ("OS can't spawn worker thread").
  Where the system gives some threads but not as many as two URL inputs
  could use, they no longer exit 101, 2 ("reading B panicked") or hang:
  each thread a transfer reads on is one compara starts itself, and one
  refused is a thread fewer, with the same answer. Where threads are
  plentiful, reads are as fast as before.
- The names of the JSON columns found past a file's first object are held
  to one budget for the file, shared by every thread reading it: 64 MB,
  or a quarter of `--memory` (or of the heap limit) when that is less.
  Each thread had 64 MB of its own and held each name twice, so a file of
  long keys took 200 MB of peak RSS at `--threads 1` and 780 MB at 4
  before it was refused, whatever `--memory` said; now 137 and 149 MB,
  and under `--memory 64M` it is refused at 41-52 MB ([run 44738688220](https://github.com/andrey-usa/compara/actions/runs/44738688220), 300
  names of 1 MB, warm cache, median of five against 0.7.0).
  Whether a file's names fit is the same at every thread count: names
  that every thread's piece meets are counted once, not once a piece.
- A JSON key with no value (`"zz":}`, `"q":,`) or no colon names no
  column, in the first object as in the later ones: the row parser reads
  no member there, and `compara columns` listed a column empty in every
  row.
- The report, the JSON summary and the export CSVs are written beside
  their names and moved into place once complete: a run that fails, is
  stopped or fills the disk leaves the file that was there before, not
  half of a new one, and a file that is replaced keeps its permissions.
  A killed run can leave its unfinished `.compara-<pid>-<n>.part` there,
  safe to delete. A file the user may write in a directory that takes no
  new file is written in place, as before.
- A file named with `__PAYLOAD__` (or `__MODE__`, `__TITLE__`) in it gave a
  blank report that said the browser could not decode it: the template's
  slots were looked for in text already put in, and the payload went into
  the page title.
- The report's "Download shown rows as CSV" quotes a value that holds a
  carriage return; such a value split its row in a spreadsheet.

### Security

- `-o`, `--json` and `--export-dir` refuse a symbolic link at the name of
  a file they would write (exit 2, saying so) and leave what it points to
  alone. They wrote through it: in a shared directory (`/tmp`, a CI
  workspace) a link left at `report.html` turned the run into an overwrite
  of the file it named. A link at the export directory's own name is
  refused too. `/dev/stdout` is such a link (`-o -` writes the report there);
  a FIFO or a device named directly (`/dev/null`) is still written.
- The HTML report carries a Content-Security-Policy that forbids it any
  connection, image, frame or form: it already loaded nothing and showed
  values as text, and now a value that ever got past the escaping could not
  fetch, post, beacon or load an image to send the report's data. A script
  could still navigate the page or open a window to an address that carries
  it (a policy cannot forbid that), so the escaping stays what keeps scripts
  out.

## [0.7.0] - 2026-11-17

### Added

- A column only one of the two files has is named in a note after the
  counts: `note: column only in B, not compared: carrier`. Such a column
  is not compared, and nothing on the terminal said so: a target that had
  lost a column compared as identical to its source, exit 0. The note is
  on standard error and changes no exit code; `-i` naming the column, or
  `-c` naming the columns to compare, says it is known. The JSON summary
  lists such columns as before (`meta.only_in_a`, `meta.only_in_b`).

### Changed

- Under `--trim`, a value of only spaces or tabs is the empty cell it
  looks like: `"  "` against an empty or missing value is no change. It was
  a change unless `--empty-is-null` was given too, which surprised most
  people who asked for `--trim`, since an empty cell is already the same as
  a missing one in CSV, JSON and Parquet alike. The answer changes for a
  comparison run with `--trim` alone on such values: they were counted as
  changed, blanked or filled and are now unchanged. `--empty-is-null` is
  still accepted, on the command line and in a profile, and changes
  nothing.

### Fixed

- A quote inside an unquoted field no longer joins rows. CSV gives a quote
  meaning only as the first byte of a field; anywhere else it is content,
  as in `5" nail`, and `native` and `sortmerge` have always read it so.
  The turbo engine found the end of a row by counting quotes, so one such
  quote took every row up to the next one like it as part of its own: a
  200,000-row file with an inch mark in every thousandth row was read as
  100,000 rows, and against a copy that differed in four of the swallowed
  rows it was reported identical, exit 0. A row with a quote that opens no
  field is now read field by field, as the other engines read it. The
  split of a large file across threads fell back on the same count: its
  bounds are now checked, and a file they are wrong for is read in one
  piece (one inch mark ahead of a quoted field of many lines gave 203,217
  rows of a 200,000-row file at four threads). Rows with no quote are
  scanned as before; a row with quotes takes a few more instructions for
  the check.
- Text between a closing quote and the delimiter is part of the value:
  `"ab"cd` is `abcd`, and `"John "Johnny" Smith"`, from an export that did
  not double its quotes, is `John Johnny" Smith"`, as `native` and
  `sortmerge` read them. turbo kept the quoted part and dropped the rest,
  so two files that differed only after a closing quote compared as
  identical. A quoted field the file ends in without closing keeps its
  last byte, which was dropped as if it were the closing quote.
- `--delimiter` refuses a quote or a line break, which no reader could
  split a row on.
- A file whose lines end in a carriage return alone is compared: the
  classic Mac line ending, which Excel still writes as "CSV (Macintosh)".
  The turbo engine ends a row at a line feed, so it read such a file as
  one long header line and no rows, and two of them that differed came
  out as `A 0 rows | B 0 rows`, exit 0. It now declines the file by its
  first line, and `auto` compares the pair with `sortmerge` (`native`
  where there is no room for it), which read either line ending, and
  says so in a note that names the input as it was given. `--engine
  turbo` says what it met and what reads it. `columns` and `head` read
  such a file as well.
- A JSON file's columns are the keys of every object in it, not of the
  first. A writer that leaves a null field out of its object (Spark's
  does, and Go's `omitempty`) leaves the column out of the first object
  whenever the first row has no value there; that column was then no
  column, and two files that differed only in it were reported identical,
  with exit code 0. Newline-delimited JSON and a top-level array are both
  read so, `compara columns` lists the same columns, in the order the file
  first shows them on any number of threads, and `compara head` lists
  those of the rows it shows. Every object's keys are now read once
  before the compare, which a JSON compare pays for in time; CSV and
  Parquet are untouched. A file in which no object has a key is refused
  as that.
  A file whose objects share almost no keys (every object naming a
  column of its own) is not one table and is refused as that, in under a
  second, unless `--compare` names the columns: its cells are the square
  of its rows.
- A table with tens of thousands of columns is read in the time its bytes
  take. Each column's name was searched for in the list of all of them,
  so the time grew with the square of the width.
- `--delimiter '\t'` and `--delimiter tab` are a tab, on the command line
  and as a profile's `delimiter`. Only the first character of the value was
  taken, so `'\t'` split every row on a backslash and `tab` on the letter
  t, and the run ended on a key column that was "not in A". A value longer
  than one character is now refused, with the tab's spelling.
- `--tolerance inf` and `--tolerance nan` are refused. Infinity made every
  pair of numbers equal and NaN was no tolerance at all, and neither said
  so.
- `compara head` keeps a row on one line when a value holds a line break
  or a tab: the aligned table shows it as `\n`, `\r` or `\t` (`--csv`
  prints the value as it is). A break used to start a new line in the
  middle of the table.
- A Parquet compare whose files fail in more than one column says the
  same error on every run and every machine: the first failing column in
  the order the columns are read, the one `--threads 1` reports. The
  columns are read on several threads, and the error was whichever thread
  failed first, so one fuzzed file gave "a snappy Parquet page declares
  11542724607 bytes" on one run and "unknown type in the parquet
  metadata" on another (15 of 25 runs at 8 threads; the test that holds
  it failed on a macOS runner). Columns after a known failure are no
  longer read.
- A profile whose list runs over several lines is read. `key = [` with
  one name to a line under it, as formatters write a list, was taken a
  line at a time: an empty key, and the comparison refused for having
  none.
- A profile says what it does not understand. A key it does not have
  (`ignore_cas = true`, `threads = 4`) and a flag that is not `true` or
  `false` (`trim = yes`) changed nothing and said nothing, so the
  comparison ran without the option; each is now refused with its line,
  and a key one or two letters off a real one with the real one. A
  profile name that is not in the file is answered with the names that
  are, and `--config` without `--profile`, which used nothing from the
  file, is refused.
- An option given more than once is no longer half ignored. The first
  value was the whole answer: `-k order_id -k line_no` compared on
  `order_id` alone, and the second of two `-o` was a report nobody
  wrote. The options that name columns (`-k`, `-c`, `-i`) now add up,
  and any other option given twice with two values is refused by name.
- `columns` and `head` look at one file and refuse a second, which was
  passed over without a word.
- The time on the counts line is written to the millisecond; a run
  under one printed `0s`.
- A name that matches a column but for its case, or for spaces around
  it, is answered with that column: `key column "id" not in A (its
  columns: "id ", " v"); a name is matched exactly, case and spaces
  included: there is "id " for "id"`. A header of `ID` or `id ` gave a
  list in which the name seemed to be there. The same for `--compare`
  and `--ignore`; a name with a space at either end is shown in quotes.
- `--engine native` and `--engine sortmerge` say that a file is not
  UTF-8 and which engine compares it by its bytes. They answered with a
  parse error from the CSV reader, after the note that `--encoding
  latin1` prints to say the counts will be right.

### Security

- chrono and humantime, which the cloud reader (object_store 0.14.2, its
  latest) depends on, are now marked unmaintained by RustSec
  (RUSTSEC-2026-0543, RUSTSEC-2026-0542). Neither is a vulnerability and
  neither has a fixed version; both are listed in `deny.toml`, with that
  reason, so the audits in CI still fail on any other advisory.
- Temporary files are the user's alone. compara spools standard input,
  downloads from object storage, decompressed copies and a table read
  from many files to the temporary directory, which most machines share
  between their users, and it made them with the default mode: under the
  usual umask every user of the machine could read them, a table fetched
  with the caller's cloud credentials included. The directories it made
  there were open the same way: the runs the `sortmerge` engine spills,
  which hold every row of both files, and an export or report on its way
  to object storage. Files are now made readable and writable by their
  owner only and directories closed to everyone else, each in one step
  and only where nothing is, under a name that cannot be guessed from the
  process id. Windows keeps its temporary directory per user and was not
  affected.

## [0.6.1] - 2026-11-10

### Added

- `compara skill` prints the agent skill this version carries: how an
  agent finds the key, reads the counts and the changed columns as JSON,
  and gets the rows, with the options that change the answer. A test
  holds every option it names to one `compara --help` lists.

### Security

- A snappy page in a Parquet file is held to the size its page header
  gives before any room is made for it. The stream opens with a length
  of its own, and the columnar reader took that length's word: a 2.8 KB
  file whose 11-byte page opened with "11.5 GB follow" had that much
  address space reserved, and was then refused as out of memory, or as
  a page that would not decompress, depending on the machine. It is now
  refused at once as what it is (`a snappy Parquet page declares
  11542724607 bytes where its header says 11`), and a length that the
  stream's bytes could not expand to (64 bytes from every three is the
  format's most) is refused before the header is asked. Found by the
  nightly fuzz job ([run
  42802471876](https://github.com/andrey-usa/compara/actions/runs/42802471876));
  the file is `tests/fixtures/hostile/snappy_length.parquet`.
- Keys built to share one hash made a compare quadratic: every engine
  hashed keys with a fixed FNV, and a file whose keys cancel each other's
  words put every row in one probe chain, so the work grew with the square of
  the rows (`tests/hostile.rs` builds such keys). Keys are now hashed by a full 64x64-bit multiply,
  folded, by a multiplier and from a start chosen at random for each run,
  so they can't be built to collide. Results are the same as before, byte
  for byte, and no slower: turbo takes 3.0% fewer instructions at 50k rows
  and 2.4% fewer at 200k than 0.6.0 does with this and the 32-bit hash
  below (cachegrind, [run 42703350843](https://github.com/andrey-usa/compara/actions/runs/42703350843)). `COMPARA_HASH_SEED` fixes the keys for a run that
  must repeat exactly (a benchmark).

### Changed

- On a CPU with AVX-512BW the turbo engine's CSV scan steps 64 bytes at a
  time instead of 32, chosen at run time, so the released binaries reach
  it without being built for it; AVX2, NEON and the portable scan stay as
  they were, and the output is the same byte for byte. Where memory
  bounds the scan it changes nothing: on a GitHub runner with a Xeon
  Platinum 8573C a 2M-row CSV pair compares in 0.215 s against 0.211 s
  before (median of 7, [run
  42764485535](https://github.com/andrey-usa/compara-polyglot-experiments/actions/runs/42764485535)).
  On two machines where the CPU bounded it, the two CSV sweeps took less
  than half their time before (indicative: measured outside CI).
- On arm64 the turbo engine's CSV scan packs its 32 compare bytes into a
  mask with three pairwise adds and one lane read, where it took four
  horizontal adds; same mask, same output. A 2M-row CSV pair compares in
  0.172 s against 0.196 s before on GitHub's arm64 runner (median of 7,
  interleaved), with 11.0% fewer instructions (cachegrind; [run
  42772693608](https://github.com/andrey-usa/compara-polyglot-experiments/actions/runs/42772693608)).
- A gzip or zstd input is expanded into memory on Linux while it fits a
  quarter of the memory free (inside a container, a sixth of the heap
  limit, which it then comes out of), and to `TMPDIR` past that. A 10M-row
  `.csv.zst` pair compares in 3.03 s on a 4-core runner, with the same
  counts as DuckDB (best of 3, the `zstd` job of bench-contenders, [run
  41494922719](https://github.com/andrey-usa/compara/actions/runs/41494922719)).
- The sortmerge engine sorts each batch by an eight-byte key prefix held
  beside the row number, reading the key text only on a tie; same output.
  With the spill record below, sortmerge takes 30.9% fewer instructions at
  50k rows and 30.1% fewer at 200k than 0.6.0 (cachegrind, [run
  42703350843](https://github.com/andrey-usa/compara/actions/runs/42703350843)).
- The turbo engine keeps each row's key hash in 32 bits rather than 64 (it
  only ever filtered candidates; the key bytes decide), and frees the
  duplicate-key counts once the duplicate sections are written: 1.9% fewer
  instructions at 50k rows and 0.9% fewer at 200k (cachegrind, [run
  40973415500](https://github.com/andrey-usa/compara/actions/runs/40973415500)); same output.
- The sortmerge engine's spilled runs hold each row as one record (its
  length, a length per cell, then its text), read back in two reads and
  checked once, where each cell was read and checked on its own: about a
  quarter fewer instructions: 24.3% fewer at 50k rows and 23.4% fewer at
  200k with runs forced to spill (cachegrind, [run
  40996649319](https://github.com/andrey-usa/compara/actions/runs/40996649319)); runs on disk about the same size; same
  output. A damaged run (cut short,
  lengths that don't add up, text that isn't UTF-8) is an error.

### Fixed

- A file with two columns of the same name was compared with one of them
  left out and no word about it; it is refused now, naming the side and the
  column (`A has two columns named "id"`), unless `-i` or `-c` leaves that
  column out. A name repeated inside one JSON object is still one column,
  its last value; unnamed columns (a header ending in commas) are not
  repeats.
- `--encoding` was accepted and ignored. Latin-1 and the Windows code pages
  still compare correctly as bytes and now say so in a note; UTF-16 and
  UTF-32, which can't, are refused with how to convert, as is a name that
  isn't an encoding. A UTF-16 file is recognized by its byte-order mark
  instead of failing on a header of noise.
- A key that isn't in a file says which side lacks it and what columns that
  side has, without "the turbo engine failed" before it: nothing failed.
- Delta-encoded Parquet integers whose deltas need more than 32 bits (an
  INT64 column with large jumps between rows) lost their high bits and were
  read as wrong values; they are read whole now.
- At a tight heap limit (a container's, or `ulimit -d`) a run could abort
  (SIGABRT) instead of refusing with exit 2: while one side's checked
  allocation met the ceiling, the other side's thread could meet it with a
  small one. The reserve kept for the refusal now covers that too; a test
  holds it (`the_band_where_it_aborts_does_not_grow`, green on Linux, ARM,
  macOS and Windows in [run
  40372192496](https://github.com/andrey-usa/compara/actions/runs/40372192496)).

### Changed

- Messages say what happened in plain words:
  - an option compara doesn't have is named as unknown (`--bogus` used to be
    reported as needing a value), and an unknown command names the
    commands there are in one line instead of printing the whole usage;
  - an empty file, a UTF-16 file and a binary file are each said as what
    they are, by every command and engine, instead of a strange column name
    and a missing key;
  - a cloud read with no credentials starts with what to set, and the
    store's retry log is left out; a URL that can't be reached says why (the
    host name does not resolve, nothing answers on that port, no answer
    within 30 s) and that a proxy is set when one is;
  - exit 3 says it came from `--fail-on-dups`;
  - a Parquet file that can't be read says so (`reading the Parquet files:
    …`) instead of "the turbo engine failed";
  - standard input and a decompressed file are named as given (`standard
    input is empty`, `e0.gz is empty`), not as the temporary copy read;
  - a pipe or process substitution given as a file (`<(…)`) says to pipe
    into `-` instead;
  - a `--delimiter` that isn't in a file's header says so, and what the
    header has, instead of quietly reading every row as one column.
- The counts line labels what it shows: `duplicate keys A 0, B 1 | engine
  turbo, 0.4s`, and `1 row` is singular. The HTML report says
  `engine turbo` and `1 row` too, and its tab title and heading agree.
- `--help` fits 80 columns, describes every option, and says what the three
  engines are for.

### Security

- Through a proxy (`HTTPS_PROXY`), a table at a name that leads to a cloud
  metadata address (a hosts entry or DNS name for 169.254.169.254), or at
  a metadata service's own name (`metadata.google.internal`), was read: the
  proxy looked the name up, past compara's check. The name is looked up
  before the request goes to the proxy, and refused like the address
  (`COMPARA_ALLOW_LINK_LOCAL=1` allows it); so is a redirect to one. A name
  only the proxy can look up still goes to it. Found by red-teaming the
  0.6 check.

- A Parquet page that claims more values, or more uncompressed bytes, than
  its stored bytes can hold by the decompression-bomb rule (past 1 GB, more
  than 1000 times) is refused before anything is sized from it
  (`COMPARA_MAX_EXPANSION`). Found by fuzzing: a 9.7 KB file had 2.8 GB
  reserved for a page that claimed 1.47 billion values.
- A Parquet page that claims a bit width wider than its values (found by
  fuzzing) is refused with a message; a debug build panicked on it and a
  release one read garbage.

- A gzip or zstd input that expands past 1 GB to more than 1000 times its
  size is refused as a decompression bomb; it was expanded whole into
  `TMPDIR` first (`COMPARA_MAX_EXPANSION=<times>`, 0 for no limit).
- `http(s)://` inputs and their redirects no longer reach link-local
  addresses (cloud metadata services: 169.254.169.254, fe80::/10,
  fd00:ec2::254), by address or by name (`COMPARA_ALLOW_LINK_LOCAL=1`
  allows it); redirects stop after 10, and a refused one says why.

## [0.6.0] - 2026-10-26

Tables compared where they are: in S3, Google Cloud Storage and Azure, on
the web, as directories and globs of parts, and as Delta Lake tables at a
version. A container image and a GitHub Action. Faster on every format,
and inside a container's memory limit a refusal that says why rather than
an OOM kill.

### Added

- Inputs from object storage and the web: `s3://`, `gs://`, `az://` (and
  `adl`, `azure`, `abfs`, `abfss`), `http://` and `https://`, wherever a
  file is accepted. Credentials come from each cloud's own environment --
  `AWS_*` and `~/.aws` profiles (keys, session tokens, `AWS_ENDPOINT_URL`
  for MinIO and the like, web identity for EKS, ECS task roles, instance
  metadata), `GOOGLE_*` and application default credentials, `AZURE_*`
  (account keys, SAS, service principals, managed and workload identity)
  -- and a presigned or SAS URL is read as it is. Objects are read in 8 MB
  ranges, sixteen at a time (`COMPARA_FETCH_CONCURRENCY`), into a temporary
  file. A Parquet object is read only as far as the comparison reads it:
  its footer and the column chunks of the key and compared columns, so
  `--compare` on two columns of a wide table fetches those two. `columns`
  on a remote Parquet file reads its last 64 KB. The `cloud` feature is on
  by default; without it the binary reads local files only. Every range is
  read from the version whose first bytes were read (`If-Match` on its
  ETag), so an object overwritten mid-read is an error rather than a file
  stitched from two versions; throttled and failed ranges are retried.
  A plain HTTP server that ignores ranges sends the object whole; it is
  written to disk as it arrives (the temporary directory's room checked
  first), never held in memory.
- A download that takes a while says how far it has got every ten seconds
  on stderr, so a CI job's or a pod's log shows it moving
  (`COMPARA_PROGRESS` sets the seconds; 0 turns it off).
- Outputs to the same places: `-o`, `--json` and `--export-dir` take an
  `s3://`, `gs://` or `az://` URL (or a presigned `https://` one), written
  in one request or as a multipart upload of 16 MB parts. `--json -` prints
  the summary on standard output, and the counts line goes to standard
  error, so a pipeline or a CI step reads one JSON document.
- A directory, a quoted glob (`'out/date=*/*.parquet'`, `**` for any depth)
  or an object storage prefix (`s3://bucket/orders/`, or the same without the
  slash when no object has that name) is a side: its files, read as one table
  in path order. CSV and TSV parts must share a header, Parquet parts a
  schema (names, order, types, nullability), and the error names the part
  and the difference; compressed parts are expanded on the way. Remote parts
  are fetched with sixteen ranges in flight across all of them, Parquet
  parts only as far as the comparison reads them. Hive partition
  directories (`date=2026-10-01/`) are columns of the table, as text, unless
  the files already have them: a Parquet part gets a column chunk of one
  dictionary value per row group, a CSV or JSON part the value in every row.
  `.`- and `_`-prefixed names are passed over; Iceberg tables are refused.
- Delta Lake tables, local or in object storage, at their latest version or
  at `@vN` (`s3://lake/orders@v41`): the files the log says make that
  version, from its last checkpoint and the commits after it, so two
  versions of a table compare like two tables. Deletion vectors, column
  mapping, V2 checkpoints and a log cleaned up past the version asked for
  are refused with what to do instead; a Delta table further down a
  directory is named rather than read as loose files.
- Credentials as each cloud's own tools find them, laptops included: an AWS
  profile that uses SSO, an assumed role or a `credential_process` is
  resolved as the AWS CLI resolves it; an `az login` is used when Azure has
  nothing else; and with no credentials at all a public bucket is read
  unsigned rather than refused.
- `--exit-zero`: exit 0 when the tables differ, for a scheduled job whose
  output is the report -- a Kubernetes Job, an Airflow task -- where exit 1
  would mark the run failed.
- `-` for either file reads standard input.
- Gzip and zstd files are read as what they hold, by their first bytes
  rather than their names (`.csv.gz`, `.ndjson.zst`); bzip2, xz and zip are
  named and refused rather than read as a CSV.
- `compara env`: the CPUs, memory, container limit, heap limit and
  temporary directory this process sees, with the room left in it, and
  where each cloud's credentials would come from (keys, a profile, web
  identity, a CLI sign-in, metadata) -- by what is set, nothing fetched. A
  download or a table of parts that the temporary directory has no room for
  is refused before it starts, with how much it needs and where.
- A container image, `ghcr.io/andrey-usa/compara`: the release binary on
  distroless for `linux/amd64` and `linux/arm64`, non-root, with build
  provenance and an SBOM.
- A GitHub Action (`uses: andrey-usa/compara@v0`): installs the release
  binary, compares, writes the counts and the most-changed columns to the job
  summary, and fails the step on differences; its outputs are the counts and
  the JSON summary's path.

### Changed

- A closed pipe ends the process quietly, as it ends `cat`: `compara head
  big.csv | head -1` used to print an internal error.
- Faster on every format and thread count. On 2M-row pairs, 4-core GitHub
  Actions runners, best of five (CI run 39728278163), the time against the
  C port of the same tool: CSV 0.75x at one thread and 0.83x at four, TSV
  0.74x and 0.81x, NDJSON 0.52x and 0.67x, Parquet 0.57x and 0.73x.
  - Quoted CSV: the row end and the join's register count follow quotes by
    parity, a register at a time, instead of a scan per quoted field and a
    field walk per quoted row. On the same 2M rows with their text fields
    quoted, 0.61x the C port's time at one thread and 0.63x at four (CI run
    39729954571).
  - Parquet: the join reads each key column through a form settled once per
    column, and compares short keys by a load or two instead of `memcmp`:
    the match sweep runs in half the instructions.
  - Buffers of 4 MB or more are advised onto transparent huge pages, so
    filling them takes a page fault per 2 MB rather than per 4 KB: on the
    2M-row Parquet pair 75,651 faults become 16,889.
  - NDJSON rows are proved equal before they are parsed, and the CSV join's
    register count, key hash and index insert do less per row.
- Inside a container with a memory limit, the heap is held under that limit
  (`RLIMIT_DATA`, a sixteenth below it), so running out of memory is a
  refusal that says what needed how much -- exit 2 -- rather than an OOM kill
  with no message (exit 137). Under `--engine auto` a CSV pair whose indexes
  do not fit is then compared by the `sortmerge` engine, which spills to
  disk, with the same answer. `COMPARA_CONTAIN=0` turns this off. In a
  container, files being written -- spilled runs, downloads, expanded gzip
  -- are handed to the disk as they go rather than left dirty in the page
  cache, where they count against the same limit: a 160 MB container whose
  heap stayed under 120 MB was OOM-killed by them.
- `sortmerge` sizes its batches from the heap it may have, and builds the
  report's rows only when there is a report: a summary run of a 2M-row CSV
  pair now completes in a 40 MB heap (`ulimit -d`), where it failed in
  100 MB. Named with `--engine sortmerge` in a heap under 24 MB, it is
  refused before it starts rather than aborted midway; under 48 MB `auto`
  doesn't fall back to it on its own, and its refusal says that
  `--engine sortmerge` tries it.
- The README has a table of comparisons read from S3 against DuckDB's
  `httpfs` (CI run 39793328982): at 10M rows a side, 2.7 times faster on a
  Parquet pair, 2.8 on CSV, 6.0 on a table of Parquet parts, in a third to
  a half of its memory.
- The README's speed table is rerun on this code (CI runs 39728430053 and
  39729034092): at ten million rows and four threads, CSV 1.20 s to 1.08 s,
  NDJSON 2.79 s to 1.26 s, Parquet 1.41 s to 1.17 s. Its input column was
  labelled "a side" but held both files; it says so now.

## [0.5.3] - 2026-10-22

Two Parquet files compared up to 2.5 times faster, JSON files that are one
top-level array, and two silent wrong answers on JSON input fixed.

### Added

- A JSON file can be one top-level array of objects, compact or
  pretty-printed, as well as one object per line: the rows are the array's
  objects and the columns the keys of the first one. Newline-delimited JSON
  reads as fast as before.

### Fixed

- A JSON value that is an object or an array was read as absent, so two
  different nested values compared as the same missing value and the change
  went unreported (0.5.2 and earlier). It is now compared as its JSON text,
  as written, and the report and export show that text. The README says what
  that means for key order and spacing, and when to flatten first.
- A pretty-printed top-level JSON array whose rows hold objects on lines of
  their own lost rows when read on several threads: a split guessed at the
  next line opening an object could land inside a row, and the rows read
  from there were dropped without a word (200,000 rows counted as 100,718
  at four threads). Splits are now checked as CSV splits are, and redone on
  bounds that follow the array's depth when a guess was wrong; the guess
  itself takes the column the first row opens at. Top-level arrays were new
  in 0.5.3-alpha.1; 0.5.2 did not read them.

### Changed

- Two Parquet files compare faster on the columnar path. Snappy pages are
  expanded with whole-word copies; a column's row groups are read in runs on
  threads of their own, both sides at once, so a file with fewer columns
  than cores no longer leaves cores idle; a slot of the key index holds its
  row, so a match costs one cache miss less, the cells a probe compares are
  prefetched, and integer, date and other word keys are hashed a column at a
  time; the compared columns go largest first and each is compared on
  several threads; the footer is parsed once per file. In CI (run
  39468615515, a 4-core runner, a 5M-row pair written by pyarrow, counts
  only) the comparison took 1.26 s at one thread, 0.79 s at two and 0.56 s
  at four, against 2.34 s, 1.53 s and 1.40 s for 0.5.3-alpha.1; DuckDB took
  6.73 s, 3.94 s and 3.13 s and Polars 4.98 s, 3.32 s and 2.73 s on the same
  runner. With the changed rows written out: 1.29 s, 1.09 s and 0.72 s,
  against 2.43 s, 2.19 s and 1.90 s. Answers are the same; a footer the
  row-group runs cannot trust is read in one pass, as before.
- `--export-dir` on two Parquet files keeps the decoded compared columns for
  the export when the memory budget has room for them, instead of reading
  each column a second time.
- The key index is built on one thread unless `COMPARA_PARALLEL_INSERT` is
  set: the parallel build, taken from 1M rows on, measured slower.
- Each occupied slot of the key index is ranked with one POPCNT per key where
  the CPU has it, chosen at run time.
- `COMPARA_PHASES=1` also prints each compared Parquet column's read and
  compare times.
- The README lists TSV and JSON as input formats of their own, with how each
  is read: TSV through the CSV reader, JSON as one object per line or one
  top-level array of objects, its columns the keys of the first object.

## [0.5.2] - 2026-10-16

### Added

- `compara-gen-data --format tsv` writes the CSV rows tab-separated, so a TSV
  pair can be benchmarked against the same rows in CSV. On a 1M-row pair TSV
  is within 5% of CSV on every engine (`turbo` 0.15 s against 0.14 s,
  `native` 1.33 s against 1.28 s, `sortmerge` 2.07 s against 1.98 s, four
  threads) and gives the same answer and export files, which
  `tests/formats.rs` now holds every engine to.

### Changed

- On x86-64 the CSV, TSV and NDJSON readers scan with AVX2 when the CPU has
  it, asked at run time, so the release binaries and `cargo install` get the
  vector scan that before needed a build made with `-C target-cpu=x86-64-v3`.
  On a 2M-row pair, four threads, CSV counts in 0.24 s against 0.28 s (paired
  1.16x), TSV 1.19x, NDJSON 1.02x, level with the x86-64-v3 build on all three;
  answers and export files are the same, byte for byte. A CPU without AVX2,
  and aarch64, scan eight bytes at a time as before.
- `--export-dir` on two Parquet files runs on the columnar path. Before, it
  stopped with "--export-dir is not supported on the parquet path" unless
  `--engine turbo` was given, which reads the files row by row: on a 1M-row
  pair with 60,000 changed rows that took 1.48 s and 766 MB, now 0.31 s and
  363 MB; at 5M rows 11.3 s and 3.8 GB, now 1.8 s and 1.7 GB. The files are
  the same, byte for byte.
- `--export-dir` without `-o` no longer gathers the report's rows, which
  nothing then reads.
- Two Parquet files compressed with gzip, zstd or LZ4 are compared on the
  columnar path, as snappy and uncompressed ones were. Before, any of them
  sent the pair through the row-by-row reader, and zstd is what polars writes
  by default: a 2M-row pair it wrote took 1.14 s at two threads, now 0.39 s,
  what the same pair written with snappy takes.

## [0.5.1] - 2026-10-14

### Changed

- `compare` writes the HTML report only with `-o`/`--out`. Without an output
  flag it prints the counts and writes nothing; before, it wrote
  `<a>__vs__<b>.html` into the working directory. `--json` and
  `--export-dir` write their files on their own, and `--no-compress` without
  `-o` is an error.
- `--engine sortmerge` or `--engine native` on a Parquet or JSON input exits 2
  with a message. Before, a Parquet pair took the columnar path anyway and
  the report said `parquet`.
- `--memory` and `COMPARA_MEMORY` apply to two Parquet files: they decide how
  many columns are read at once, and a pair that needs more than a stated
  budget is refused before anything is read. Before, the columnar path
  ignored them.
- Two Parquet files with boolean, integer, float, date, time, timestamp or
  decimal columns are compared on the columnar path, a word per value. Before,
  one such column sent the pair through the row-by-row reader: a 1M-row file
  written by DuckDB took 1.9 s and 4.5 s of CPU, now 0.4 s and 1.0 s.
- `native` holds rows packed and indexes keys without copying them: a 1M-row
  pair took 27 s and 2.9 GB, now 1.6 s and 0.7 GB; 10M rows take 33 s and
  6.7 GB, where 72 s and 25.7 GB were reported.
- `sortmerge` reads and sorts the two files at once and merges with a heap:
  a 1M-row pair took 9.8 s, now 2-3 s; 10M rows 209 s, now 35 s, in 260 MB.

### Fixed

- A CSV or JSON side compared with a Parquet side showed changed cells that
  held the same value: `31.40` against the DOUBLE 31.4, `12345` against the
  DECIMAL 12345.00, `2026-09-01 02:15:00` against the timestamp
  `2026-09-01T02:15:00`. A column Parquet stores as numbers now compares by
  exact value, and a temporal one by instant; a 100k-row CSV against its own
  Parquet export went from 100,000 changed rows to none.
- A UTF-8 byte order mark at the start of a CSV or NDJSON file became part of
  the first column's name in the default engine (`key column(s) missing`),
  and made an NDJSON file read as CSV.
- The weekly contender benchmark now holds DuckDB and pandas to compara's
  counts on the same question: it counted duplicate keys per row, read empty
  strings as NULL and did not map `unchanged`.

Hostile Parquet and NDJSON files are refused with exit 2 and a message,
where before a few bytes could crash or exhaust the process (found by
mutation fuzzing; each case is a test in `tests/hostile.rs`):

- a zstd page whose stream expands past its header's size was decompressed
  in full first: a 133 KB file used 8 GB of memory. Decompression now
  stops one byte past the declared size (zstd, gzip, snappy, LZ4).
- a footer nested 200,000 structs deep overflowed the stack; nesting past
  64 levels is refused.
- a list count larger than the footer could hold sized an allocation of
  up to 100 GB (abort) or, for lists of bools, looped for hours.
- a string length, page size or value count near 2^64 or negative wrapped
  the bounds checks and panicked.
- a `DELTA_BINARY_PACKED` header claiming a 10^16-value miniblock, and an
  RLE run of billions of values, were materialized up front (abort).
- an NDJSON file cut off right after a key's opening quote panicked
  `head` and `compare`.
- `--no-compress` reports: a value holding `<!--<script>` kept the
  report's script from running (a blank page). Every `<` in the embedded
  JSON is now written `\u003c`.

### Security

- Release workflow: read-only token by default, write access only for the
  job that creates the release; signed build provenance for the archives;
  every action pinned to a commit. CI runs `cargo audit`.

## [0.5.0] - 2026-10-09

First release as a standalone project.

### Added

- `compare`, `columns` and `head` over CSV, newline-delimited JSON and Parquet,
  with either side in any format.
- Three engines with one result contract: `turbo` (default), `sortmerge`
  (bounded memory, spills to disk) and `native`.
- A self-contained HTML report, a JSON summary (`--json`), uncapped CSV exports
  (`--export-dir`) and `--summary` for counts only.
- Profiles in `compara.toml` for recurring comparisons.
- `compara --version`.
- `compara-gen-data --row-group-size` and `--dict-limit` for the Parquet
  layout.
- Prebuilt binaries for Linux (x86_64, aarch64; glibc 2.28+), macOS (arm64,
  x86_64) and Windows (x64); packages for crates.io, npm, PyPI, Homebrew and
  Scoop.

### Changed

- The data generator and the benchmark harness are `compara-gen-data` and
  `compara-bench` (the latter behind the `bench` feature).

[0.6.0]: https://github.com/andrey-usa/compara/releases/tag/v0.6.0
[0.5.3]: https://github.com/andrey-usa/compara/releases/tag/v0.5.3
[0.5.2]: https://github.com/andrey-usa/compara/releases/tag/v0.5.2
[0.5.1]: https://github.com/andrey-usa/compara/releases/tag/v0.5.1
[0.5.0]: https://github.com/andrey-usa/compara/releases/tag/v0.5.0
