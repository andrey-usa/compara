# Compare in CI

With GitHub Actions, one step compares two files. It fails when they differ, and shows the counts on the run's page.

```yaml
- uses: andrey-usa/compara@v0
  with:
    a: baseline/orders.csv
    b: out/orders.csv
    key: order_id,line_no
    args: -i updated_at --tolerance 0.01
```

This is a good check for a program that writes a file: keep one correct result in the repository, and compare each new one with it.

## Settings

| Setting | What it does |
|---|---|
| `a`, `b`, `key` | The two files, and the key. An [address](object-storage.md) works too |
| `args` | Any other option of `compara compare` |
| `report` | Where to write the report, such as `out/diff.html` |
| `fail-on-differences` | `false` only tells you about differences. The step passes |
| `version` | The release to use, such as `0.11.0`. The newest one if you leave it out |

## Use the numbers in a later step

Give the step an `id`, and its results are at hand:

```yaml
- uses: andrey-usa/compara@v0
  id: orders
  with:
    a: baseline/orders.csv
    b: out/orders.csv
    key: order_id
    fail-on-differences: false
- run: echo "${{ steps.orders.outputs.changed }} rows changed"
```

There are `identical`, `changed`, `added`, `removed`, and `summary` with the path of the JSON summary.

## Files in the cloud

Sign in with your cloud's own action first, such as [the one from AWS](https://github.com/aws-actions/configure-aws-credentials). Then use `s3://` addresses.

## Other services

compara is one program and returns `1` when the files differ, so any service can run it. If yours starts containers, use [the image](container.md).
