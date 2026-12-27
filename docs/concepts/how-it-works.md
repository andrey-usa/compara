# How a comparison works

compara finds each row of one file in the other, by the key, and compares their columns. So neither the order of the rows matters nor the order of the columns.

<!-- run -->
```csv
# old.csv
id,name,price
1,Desk lamp,39.00
2,Blue mug,14.00
3,Wool blanket,62.00
```

```csv
# sorted.csv
price,id,name
62.00,3,Wool blanket
39.00,1,Desk lamp
14.00,2,Blue mug
```

```console
$ compara compare old.csv sorted.csv -k id
A 3 rows | B 3 rows | matched 3 (changed 0) | added 0 | removed 0 | duplicate keys A 0, B 0 | engine turbo, 0.003s
```

## Step by step

1. compara looks at the beginning of each file, to see whether it's CSV, JSON or Parquet.
2. It makes an index of the keys: a list that says where the row of each key is.
3. It looks up every key of one file in the index of the other.
4. Where both files have the key, it compares the columns.
5. It prints the counts, and writes the files you asked for.

It never changes the files it compares.

## Where a row ends up

| Count | The row is |
|---|---|
| unchanged | In both files, and all compared columns are equal |
| changed | In both files, and at least one compared column differs |
| added | Only in the second file |
| removed | Only in the first file |

The line of counts gives `matched`, which is unchanged and changed together. All of them count keys: rows that share one are compared [as a group](../guides/choose-the-key.md#what-a-repeated-key-does), and count once.

## Which columns are compared

All that both files have, except the key. `-i` takes some out, and `-c` names the only ones that count.

## Why it's fast

A database first turns every field into a value and stores it. compara leaves the text where it is and compares the bytes. For Parquet files it compares one column after the other, and reads no column that it doesn't need. All processor cores work at once.

[The benchmarks](../benchmarks.md) show what that brings.
