#!/usr/bin/env python3
"""The text of a release's page on GitHub.

    python3 packaging/release_notes.py [--ref REF]
        The short notes, packaging/release-notes.md, if they are right: what a
        user meets, a line each, under Breaking, Improvements and Bug fixes,
        and a link to this version's part of the changelog. They are written
        in the commit that sets the version. Where they are missing, of
        another version or of another form, what is wrong, and exit code 1.

    python3 packaging/release_notes.py [--ref REF] --toolchain DIR --run URL [--page FILE]
        The page: the notes, then a line with the rustc of the binaries (a
        file for each target in DIR) and the run that built them. With --page,
        the page there is already, with that line in the place of its own.

--ref reads the files of a commit or tag instead of the working tree.
"""
import argparse
import os
import re
import subprocess
import sys
import tomllib

NOTES = "packaging/release-notes.md"
HEADINGS = ["### Breaking", "### Improvements", "### Bug fixes"]
BUILT = "Binaries built "


def faults(notes, version, repository, changelog):
    """What is wrong with the short notes of `version`, a line each."""
    if notes is None:
        return [f"missing: write the short notes of {version}"]
    entry = re.search(rf"^## (\[{re.escape(version)}\].*)$", changelog, re.M)
    if not entry:
        return [f"CHANGELOG.md has no entry for {version}"]
    # As GitHub makes a heading's anchor.
    anchor = re.sub(r"[^\w\- ]", "", entry[1].strip().lower()).replace(" ", "-")
    link = f"[Changelog]({repository}/blob/v{version}/CHANGELOG.md#{anchor})"
    *parts, last = notes.strip("\n").split("\n\n")
    of = re.search(r"/blob/v([^/]+)/CHANGELOG\.md", last)
    if of and of[1] != version:
        return [f"these are the notes of {of[1]}: write the short notes of {version}"]
    out = [] if last == link else [f"the last line is not {link}"]
    if not parts:
        out.append(f"no heading: one of {', '.join(HEADINGS)}")
    headings = []
    for part in parts:
        heading, *lines = part.split("\n")
        headings.append(heading)
        if heading not in HEADINGS:
            out.append(f"a heading that is none of {', '.join(HEADINGS)}: {heading!r}")
        if not lines:
            out.append(f"nothing under {heading!r}: leave it out")
        out += [f"not a line of a list, '- ' first and no full stop: {line!r}" for line in lines
                if not re.fullmatch(r"- \S(.*[^\s.])?", line)]
    known = [h for h in headings if h in HEADINGS]
    if known != [h for h in HEADINGS if h in known]:
        out.append(f"each heading once, in this order: {', '.join(HEADINGS)}")
    return out


def built(rustcs, run):
    """The line on the binaries, from `target: rustc ...` for each target."""
    used = {line.split(": ", 1)[1] for line in rustcs}
    if len(used) == 1:
        return f"{BUILT}by {used.pop()} in {run}."
    return f"{BUILT}in {run} by {'; '.join(rustcs)}."


def rebuilt(page, line):
    """The page there is, with `line` for its own on the binaries."""
    lines = page.replace("\r\n", "\n").rstrip("\n").split("\n")
    at = [i for i, text in enumerate(lines) if text.startswith(BUILT)]
    if at:
        lines[at[0]] = line
    else:
        lines += ["", line]
    return "\n".join(lines)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--ref")
    p.add_argument("--toolchain")
    p.add_argument("--run")
    p.add_argument("--page")
    a = p.parse_args()

    def read(name):
        if not a.ref:
            return open(name, encoding="utf-8").read() if os.path.exists(name) else None
        there = subprocess.run(["git", "ls-tree", "--name-only", a.ref, name], check=True, capture_output=True, text=True)
        if not there.stdout:
            return None
        return subprocess.run(["git", "show", f"{a.ref}:{name}"], check=True, capture_output=True).stdout.decode()

    line = None
    if a.toolchain:
        names = sorted(os.listdir(a.toolchain))
        rustcs = [open(os.path.join(a.toolchain, n), encoding="utf-8").read().strip() for n in names]
        line = built(rustcs, a.run)
    if a.page:
        print(rebuilt(open(a.page, encoding="utf-8").read(), line))
        return
    package = tomllib.loads(read("Cargo.toml"))["package"]
    notes = read(NOTES)
    wrong = faults(notes, package["version"], package["repository"], read("CHANGELOG.md") or "")
    if wrong:
        # In a workflow, an error that its summary shows.
        mark = "::error title=release notes::" if os.environ.get("GITHUB_ACTIONS") else ""
        sys.exit("\n".join(f"{mark}{NOTES}: {text}" for text in wrong))
    print(notes.strip("\n") + (f"\n\n{line}" if line else ""))


if __name__ == "__main__":
    main()
