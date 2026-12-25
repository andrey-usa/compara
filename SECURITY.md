# Security

compara reads files that may come from anyone. A file that makes it crash, hang, read memory it shouldn't, or give a wrong count is a bug, and we'd like to know about it.

## Report a problem

Please report it [privately on GitHub](https://github.com/andrey-usa/compara/security/advisories/new), not in a public issue. Only the newest release gets fixes.

## Files made to do harm

A broken or hostile file ends in an error and exit code `2`. Every way in which this once went wrong is now a test in `tests/hostile.rs`, and CI runs them for each change.

| A file that | What happens |
|---|---|
| Is compressed and grows to more than 1,000 times its size, past 1 GB | It's refused. The variable `COMPARA_MAX_EXPANSION` sets another limit |
| Claims more values in a Parquet page than the page can hold | It's refused |
| Truly describes a billion equal values in a few kilobytes | It's read, and needs the memory for that many rows |

Because of the last one, give files you don't trust a memory limit: `ulimit -v`, or a container.

## What compara writes

- It writes only the files you name. A symbolic link in their place is refused, and so is the name of an input file.
- A file is written beside its name first, and moved there when it's complete.
- Where that isn't possible, such as in a folder you may not add to, it's written in place. A run that fails can then leave half a file, and the error names it.
- Temporary files are open to you alone, and compara deletes them at the end. If a run is killed, a later one removes what it left (on Linux and macOS).

## Your disk

Downloads and temporary files are checked against the free space before they are written. What doesn't fit is refused, and leaves nothing behind. A download also leaves some room free: at least 1 GB or 5% of the disk, or half of what is free on a small one.

The sorted parts of `--engine sortmerge` and your own exports aren't part of that check. If they fill the disk, you get an error that names the folder.

## The network

- compara contacts the addresses you give it, and the sign-in service of your cloud. Nothing else.
- It refuses link-local addresses such as `169.254.169.254`, where cloud machines keep their credentials. That includes a redirect to one, and a request through a proxy. `COMPARA_ALLOW_LINK_LOCAL=1` allows them.
- Other private addresses work, because many tables are stored there.

## Reports and exports

- A report shows every value as text, so a script in your data doesn't run. It loads nothing from the network. As a second layer, a [content security policy](https://developer.mozilla.org/docs/Web/HTTP/CSP) forbids it any connection, picture or form.
- An exported CSV file has the values exactly as they were. A spreadsheet program may take one that begins with `=`, `+`, `-` or `@` for a formula. So open exports that you don't trust as text.

## Files that are still being written

Compare a copy of them. If another program shortens a file while compara reads it, the system can end the run.

## Unsafe code

The program is written in Rust. Its `unsafe` blocks read several bytes at once behind a check of the bounds, look up places in tables of a fixed size, map files into memory and call the system.

One value from a file is used without a check at that place: the index into a Parquet dictionary. It was checked before, when the page was decoded.
