# Install compara

## Check that it works

<!-- run -->
```console
$ compara --version
compara 0.10.0
```

Next: [your first comparison](tutorial.md), about three minutes long.

## Where it runs

| System | Processor |
|---|---|
| Linux | x86-64 and Arm64 |
| macOS | Apple silicon and Intel |
| Windows | x86-64 |

compara is one file, and it needs nothing else: no Python, no database, no service in the background.

## Update or remove

| Installed with | Update | Remove |
|---|---|---|
| pip | `pip install -U compara` | `pip uninstall compara` |
| uv | `uv tool upgrade compara` | `uv tool uninstall compara` |
| Homebrew | `brew upgrade compara` | `brew uninstall compara` |
| Scoop | `scoop update compara` | `scoop uninstall compara` |
| Cargo | `cargo install --locked compara` | `cargo uninstall compara` |
| The archive from a release | Put the new file in its place | Delete the file |

To run it in a workflow or a container, see [Compare in CI](guides/ci.md) and [Run in a container](guides/container.md). To build it yourself, see [Contributing](../CONTRIBUTING.md).
