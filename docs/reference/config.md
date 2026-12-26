# compara.toml

A file with the options of comparisons that you run often. [Give a comparison a name](../guides/profiles.md) shows how to use it.

```toml
[profiles.orders]
key = ["order_id", "line_no"]
ignore = ["updated_at"]
tolerance = 0.01

[profiles.stock]
key = "sku"
compare = ["on_hand", "reserved"]
trim = true
```

`compara compare old.csv new.csv -p orders` uses the first one.

## Settings of a profile

| Setting | Like the option | Value |
|---|---|---|
| `key` | `--key` | A list of columns |
| `compare` | `--compare` | A list of columns |
| `ignore` | `--ignore` | A list of columns |
| `tolerance` | `--tolerance` | A number |
| `trim` | `--trim` | `true` or `false` |
| `ignore_case` | `--ignore-case` | `true` or `false` |
| `empty_is_null` | `--empty-is-null` | `true` or `false`. It does nothing any more |
| `delimiter` | `--delimiter` | A character, such as `";"` |
| `encoding` | `--encoding` | A name, such as `"latin1"` |
| `allow_extra_fields` | `--allow-extra-fields` | `true` or `false` |
| `max_rows` | `--max-rows` | A whole number |
| `engine` | `--engine` | Leave it out |

All are optional. An option on the command line wins over the profile.

## Where it is

compara uses the first of these that it finds:

1. The file that `--config` names
2. `compara.toml` in the current folder
3. `~/.config/compara/compara.toml`

A setting that doesn't exist, or a value of the wrong kind, is an error that names the line. Other tables in the file are left alone.
