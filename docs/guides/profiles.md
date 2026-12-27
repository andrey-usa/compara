# Give a comparison a name

You run the same comparison each night? Write its options into a file called `compara.toml`:

<!-- run -->
```toml
# compara.toml
[profiles.orders]
key = ["order_id", "line_no"]
ignore = ["updated_at", "carrier"]
tolerance = 0.01
```

Then `-p` and the name stand for all of them:

```console
$ compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -p orders
A 800 rows | B 799 rows | matched 787 (changed 89, 2 of them repeated keys) | added 10 | removed 12 | duplicate keys A 1, B 1 | engine turbo, 0.004s
```

The file can hold as many profiles as you like. An option on the command line wins over the same one in the profile.

compara looks for the file in the folder you're in, and then for `~/.config/compara/compara.toml`. `--config` names another one. A misspelled setting is an error, with its line.

[compara.toml](../reference/config.md) lists every setting.
