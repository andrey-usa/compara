# Your first comparison

Here are two price lists, one from yesterday and one from today. What changed? You need a terminal and about three minutes.

## 1. Make two files

<!-- run -->
```csv
# old.csv
id,name,price,stock
1,Desk lamp,39.00,12
2,Blue mug,14.00,40
3,Wool blanket,62.00,5
4,Paper clock,25.00,8
```

```csv
# new.csv
id,name,price,stock
1,Desk lamp,39.00,12
2,Blue mug,12.50,40
3,Wool blanket,62.0,5
5,Red kettle,48.00,20
```

The mug got cheaper, the clock is gone, and there is a new kettle. Someone also wrote `62.0` in place of `62.00`.

## 2. Compare them

`-k` names the key: the column that says which rows belong together.

```console
$ compara compare old.csv new.csv -k id
A 4 rows | B 4 rows | matched 3 (changed 2) | added 1 | removed 1 | duplicate keys A 0, B 0 | engine turbo, 0.001s
```

`A` is the first file and `B` the second. Three ids are in both files, and two of those rows changed. One row was added (the kettle) and one removed (the clock).

## 3. See the changes

`--export-dir` writes the rows as CSV files:

```console
$ compara compare old.csv new.csv -k id --export-dir diff
A 4 rows | B 4 rows | matched 3 (changed 2) | added 1 | removed 1 | duplicate keys A 0, B 0 | engine turbo, 0.000s
$ cat diff/changed.csv
id,name (A),name (B),price (A),price (B),stock (A),stock (B)
2,Blue mug,Blue mug,14.00,12.50,40,40
3,Wool blanket,Wool blanket,62.00,62.0,5,5
```

Every column is there twice, as it was in `A` and as it is in `B`. The other rows are in `diff/added.csv` and `diff/removed.csv`.

If you'd rather look at the changes in your browser, ask for a report and open it:

```console
$ compara compare old.csv new.csv -k id -o report.html
A 4 rows | B 4 rows | matched 3 (changed 2) | added 1 | removed 1 | duplicate keys A 0, B 0 | engine turbo, 0.000s
Report: report.html (18 KB)
```

## 4. Leave out what isn't a change

`62.0` and `62.00` are the same price. In a CSV file they are two different texts, so the blanket counts as changed. With a tolerance, compara compares numbers as numbers:

```console
$ compara compare old.csv new.csv -k id --tolerance 0.001
A 4 rows | B 4 rows | matched 3 (changed 1) | added 1 | removed 1 | duplicate keys A 0, B 0 | engine turbo, 0.000s
```

One change is left, and that's the mug.

## 5. Use the answer in a script

The exit code is `0` when the tables are the same, `1` when they differ and `2` for an error:

```console
$ compara compare old.csv new.csv -k id > counts.txt; echo $?
1
$ compara compare old.csv old.csv -k id > counts.txt; echo $?
0
```

## Where to go next

- [Choose the key](guides/choose-the-key.md), when one column isn't enough
- [See what changed](guides/see-the-rows.md), in a report, as CSV or for each column
- [Ignore differences that don't matter](guides/small-differences.md)
- [Compare in CI](guides/ci.md), with a finished GitHub Action
