### Breaking
- CSV rows with more fields than the header are now an error; `--allow-extra-fields` allows them

### Improvements
- Faster `--trim`, `--ignore-case` and `--tolerance`

### Bug fixes
- Wrong results in partitioned CSV folders
- Wrong matches in non-UTF-8 text with `--trim`, `--ignore-case` or `--tolerance`

[Changelog](https://github.com/andrey-usa/compara/blob/v0.12.0/CHANGELOG.md#0120---2026-12-27)
