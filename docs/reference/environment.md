# Environment variables

You rarely need one. For most of them there is an option, or a default that works.

Set one in front of the command, or for the whole session with `export`:

<!-- run -->
```console
$ COMPARA_MEMORY=2M compara compare examples/orders_2026-08.csv examples/orders_2026-09.csv -k order_id,line_no
error: comparing these files with the turbo engine needs about 6 MB here (both files' key indexes, and the program and its threads), more than the 2.0 MB budget: give `COMPARA_MEMORY=6M` or more; where many keys repeat it may be refused again, once they are read
```

## Memory and disk

| Variable | What it sets |
|---|---|
| `COMPARA_MEMORY` | How much memory compara may take, like `--memory` |
| `TMPDIR` | The folder for temporary files |
| `COMPARA_MAX_EXPANSION` | How many times its size a compressed file may grow. The default is `1000`, and `0` means any |

## The cloud and the web

| Variable | What it sets |
|---|---|
| `COMPARA_FETCH_CONCURRENCY` | How many parts it loads at once. The default is 16 |
| `COMPARA_READ_TIMEOUT` | How many seconds it waits for a silent server. The default is 30 |
| `COMPARA_MAX_DOWNLOAD` | The largest file it loads, such as `8G` |
| `COMPARA_PROGRESS` | How often a long download says how far it is, in seconds. The default is 10, and `0` is never |
| `COMPARA_ALLOW_LINK_LOCAL` | `1` allows addresses such as `169.254.169.254` |
| `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY` | Your proxy, and the hosts to reach without it |

The variables for credentials are on [Addresses and credentials](addresses.md).
