# compara compare

```text
compara compare A B -k COLUMNS [options]
```

`A` and `B` are files, folders, patterns or [addresses](addresses.md), or `-` for standard input.

## What is compared

| Option | What it does |
|---|---|
| `-k`, `--key COLUMNS` | The key: one column, or several with commas. Needed, unless a profile has it |
| `-c`, `--compare COLUMNS` | Compare only these columns |
| `-i`, `--ignore COLUMNS` | Leave these columns out |
| `-p`, `--profile NAME` | Take the options of a [profile](config.md) |
| `--config PATH` | Where the file with the profiles is |

You can give `-k`, `-c` and `-i` more than once: `-k order_id -k line_no` is the same as `-k order_id,line_no`. Any other option may stand only once.

## What counts as equal

| Option | What it does |
|---|---|
| `--tolerance N` | Two numbers are equal when they are at most this far apart |
| `--trim` | Ignore spaces at the beginning and the end of a value |
| `--ignore-case` | Ignore upper and lower case |
| `--empty-is-null` | Does nothing any more: empty and missing are always the same. Old scripts may still have it |

`--trim` and `--ignore-case` apply to the key as well. [What counts as equal](../concepts/equal.md) has the details.

## How files are read

| Option | What it does |
|---|---|
| `--delimiter D` | What separates the columns of a CSV file, such as `';'` or `'\t'` for a tab. compara finds it by itself |
| `--encoding NAME` | The text encoding of both files, if it isn't UTF-8, such as `latin1` |
| `--allow-extra-fields` | Read CSV rows that have more values than the header has columns, without the extra ones. Otherwise [they are an error](formats.md#rows-longer-or-shorter-than-the-header) |

## What is written

Without one of these, compara only prints the counts.

| Option | What it writes |
|---|---|
| `-o`, `--out PATH` | A report for the browser. `-` prints it |
| `--max-rows N` | How many rows of each kind the report holds. The default is 50,000 |
| `--no-compress` | A report for browsers from before 2023. It's larger |
| `--export-dir DIR` | `changed.csv`, `added.csv` and `removed.csv`, with every row |
| `--json PATH` | A [summary for programs](json-summary.md). `-` prints it, and the counts go to standard error |
| `--summary` | Nothing. Together with an option that writes a file, it's an error |

`PATH` and `DIR` can be addresses in the cloud.

## Exit code

| Option | What it does |
|---|---|
| `--fail-on-dups` | Exit with `3` when a file has duplicate keys |
| `--fail-on-columns` | Exit with `4` when a file has a column that the other doesn't. A column named after `-i` doesn't count, and with `-c` none does |
| `--exit-zero` | Exit with `0` also when the tables differ |

## Speed and memory

| Option | What it does |
|---|---|
| `--memory SIZE` | How much memory it may take, such as `8G`. The default is what the machine or the container has free |
| `--threads N` | How many threads it uses. The default is one for each processor core |
| `--engine NAME` | Leave it out. [Engines](../concepts/engines.md) says why |
