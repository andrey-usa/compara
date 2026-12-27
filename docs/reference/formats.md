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
- Lines end the Unix way or the Windows way, or, in every line of a file, in a carriage return alone, as old Mac programs wrote it.
- A [byte order mark](https://en.wikipedia.org/wiki/Byte_order_mark) at the beginning is skipped.
- `--delimiter` names a separator that compara doesn't find by itself.

### Rows longer or shorter than the header

A row with more values than the header has columns is an error. Most often a value holds the separator and isn't in quotes, and every value after it is in the wrong column:

<!-- run -->
```csv
# old.csv
id,name,price
1,Desk lamp,39.00
2,Mug, blue,14.00
```

```csv
# new.csv
id,name,price
1,Desk lamp,39.00
2,Mug, blue,12.50
```

```console
$ compara compare old.csv new.csv -k id
error: old.csv: line 3 has 1 field more than the header, so the values after the first extra separator are in the wrong columns: put a value that holds the separator in quotes, or leave out what is past the last column with --allow-extra-fields
```

With `--allow-extra-fields` such rows are read, and the values past the last column aren't compared. Here that hides the new price, so a note counts the rows:

```console
$ compara compare old.csv new.csv -k id --allow-extra-fields
A 2 rows | B 2 rows | matched 2 (changed 0) | added 0 | removed 0 | duplicate keys A 0, B 0 | engine turbo, 0.001s
note: 1 row of A has more fields than its header: the extra ones are not compared
note: 1 row of B has more fields than its header: the extra ones are not compared
```

Separators at the end of a row with nothing after them are no error. In a row with fewer values than the header, the missing ones are read as empty, and a note counts these rows too.

### Quotes and line ends that don't add up

A quote that is never closed is an error, with the line it's on. Every row after it would be part of one value, and wouldn't be compared:

<!-- run -->
```csv
# old.csv
id,name,price
1,"Desk lamp,39.00
2,Mug,14.00
```

```csv
# new.csv
id,name,price
1,Desk lamp,39.00
2,Mug,12.50
```

```console
$ compara compare old.csv new.csv -k id
error: old.csv: line 2 opens a quote that is never closed, so the rows after it would be read as one value: close it, or put a value that holds a quote in quotes and double that quote ("5"" pipe")
```

So is a carriage return outside quotes with no line feed after it, in a file whose first line ends the Unix or the Windows way. Some programs end the row there, others drop the character, so the row can't be read for sure. In quotes it's a character like any other.

In a folder of files, the message names the file.

## Text encoding

Files are read as UTF-8. If both files use another encoding, such as Latin-1 or a Windows code page, name it: `--encoding latin1`. The counts are then right, and special characters in the report may look wrong. With `--ignore-case`, only A to Z are letters in such files: `É` and `é` count as a change.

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
