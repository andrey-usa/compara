# Use the answer in a script

The exit code says what came out, so a script needs no more than an `if`.

<!-- run -->
```sh
# check.sh
if compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv \
    -k order_id,line_no -i updated_at --export-dir diff > counts.txt 2>&1
then
  echo "Nothing changed."
else
  echo "Something changed. See diff/."
fi
```

```console
$ sh check.sh
Something changed. See diff/.
```

| Exit code | Meaning |
|---|---|
| `0` | The tables are the same |
| `1` | They differ |
| `2` | An error, such as a missing file. The message says what to do |
| `3` | Duplicate keys, only with `--fail-on-dups` |
| `4` | A column that only one file has, only with `--fail-on-columns` |

An error is neither yes nor no. Where that matters, look at the code itself, as the next example does.

## Allow a few changes

Take the numbers from the JSON summary. This check passes as long as less than 20% of the rows changed:

```sh
# limit.sh
compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv \
  -k order_id,line_no -i updated_at --json summary.json > /dev/null 2>&1
[ $? -le 1 ] || exit 2

jq -e '.counts | .changed < .matched * 0.2' summary.json > /dev/null &&
  echo "Few enough changes."
```

```console
$ sh limit.sh
Few enough changes.
```

## When a difference is no failure

A nightly job may only have to write its report. With `--exit-zero` the exit code is `0`, whether the tables differ or not. Errors still give `2`.

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no -i updated_at -o report.html --exit-zero
A 800 rows | B 799 rows | matched 787 (changed 104, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.002s
Report: report.html (20 KB)
note: column only in B, not compared: carrier
$ echo $?
0
```

## When nothing may be written

compara writes only the files you name. `--summary` makes sure of it: together with an option that writes a file, it's an error.
