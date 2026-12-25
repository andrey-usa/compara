# Input formats

compara looks at a file's content to see what it is. The two sides can be of [different kinds](../guides/mixed-formats.md).

| Format | How it's recognized |
|---|---|
| CSV and TSV | The first line has the names of the columns, separated by a comma, a semicolon, a tab or a pipe |
| JSON | It begins with `{` or `[` |
| Parquet | By its own mark |
| gzip and zstd | Read as what they hold. One that grows to more than 1,000 times its size, and past 1 GB, is refused |

## CSV

- A value in quotes can hold separators and line breaks. Two quotes inside it stand for one.
- A quote in the middle of a value is a normal character, as in `5" nail`.
- Lines end the Unix way or the Windows way.
- A [byte order mark](https://en.wikipedia.org/wiki/Byte_order_mark) at the beginning is skipped.
- `--delimiter` names a separator that compara doesn't find by itself.

## Text encoding

Files are read as UTF-8. If both files use another encoding, such as Latin-1 or a Windows code page, name it: `--encoding latin1`. The counts are then right, and special characters in the report may look wrong.

If only one of them does, convert that one: `é` is written with other bytes in Latin-1 than in UTF-8, and counts as a change.

<!-- run -->
<!-- run: printf 'id,name\n1,Café table\n' > new.csv; iconv -f utf-8 -t latin1 new.csv > old.csv -->
```console
$ iconv -f latin1 -t utf-8 old.csv | compara compare - new.csv -k id
A -: read 22 B from standard input in 0.0s
A 1 row | B 1 row | matched 1 (changed 0) | added 0 | removed 0 | duplicate keys A 0, B 0 | engine turbo, 0.001s
```

UTF-16 has to be converted too. The error says how:

<!-- run -->
<!-- run: printf 'id,name\n1,Blue mug\n' | iconv -t UTF-16 > excel.csv -->
```console
$ compara compare excel.csv examples/orders_2026-08.csv -k id
error: excel.csv is UTF-16 (a UTF-16 byte-order mark, or every other byte of its header zero); compara reads UTF-8: convert it (iconv -f utf-16 -t utf-8)
```

## JSON

- One object on each line, one array of objects, or objects one after the other as `jq` prints them.
- The columns are the names in all objects, not only in the first.
- If an object has the same name twice, the last value counts.
- `null` and a missing name are the same.

## Parquet

- Compression: none, snappy, gzip, zstd and LZ4. Not LZO or Brotli.
- Columns with simple values: text, numbers, dates, times, true and false. Not lists or nested columns.
- All common ways to store the values. The error names one that it can't read, such as `BYTE_STREAM_SPLIT`.

When a number or a date from a Parquet file is written to an export or a report, it looks like this:

| Type | Written as |
|---|---|
| Date | `2026-09-01` |
| Date and time | `2026-09-01T10:00:00` |
| Decimal with two places | `62.00` |
| Floating point | The shortest text that gives the same number |
| Boolean | `true` or `false` |
