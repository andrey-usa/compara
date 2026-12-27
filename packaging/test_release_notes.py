#!/usr/bin/env python3
"""Tests of release_notes.py.

    python3 packaging/test_release_notes.py
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import release_notes  # noqa: E402

REPOSITORY = "https://github.com/o/n"
CHANGELOG = "# Changelog\n\n## [Unreleased]\n\n## [1.2.0] - 2026-12-27\n\n- x\n\n## [1.1.0] - 2026-12-01\n"
LINK = "[Changelog](https://github.com/o/n/blob/v1.2.0/CHANGELOG.md#120---2026-12-27)"
NOTES = f"### Breaking\n- A row is an error; `--allow` allows it\n\n### Bug fixes\n- Wrong results in folders\n- B\n\n{LINK}\n"
RUN = "[run 7](https://github.com/o/n/actions/runs/7)"


def faults(notes, version="1.2.0", changelog=CHANGELOG):
    return release_notes.faults(notes, version, REPOSITORY, changelog)


class Notes(unittest.TestCase):
    def test_right_ones(self):
        self.assertEqual(faults(NOTES), [])
        self.assertEqual(faults(f"### Improvements\n- Faster\n\n{LINK}"), [])

    def test_missing_or_of_another_version(self):
        self.assertEqual(faults(None), ["missing: write the short notes of 1.2.0"])
        old = NOTES.replace("v1.2.0", "v1.1.0").replace("120---2026-12-27", "110---2026-12-01")
        self.assertEqual(faults(old), ["these are the notes of 1.1.0: write the short notes of 1.2.0"])
        self.assertEqual(faults(NOTES, "1.3.0"), ["CHANGELOG.md has no entry for 1.3.0"])
        # 1.2.0 is not 1x2.0, nor the part of a longer one.
        self.assertEqual(faults(NOTES, "1.2"), ["CHANGELOG.md has no entry for 1.2"])

    def test_of_another_form(self):
        for old, new, said in [
            ("### Bug fixes", "### Fixes", "a heading that is none of"),
            ("### Breaking", "## Breaking", "a heading that is none of"),
            ("### Breaking", "### Bug fixes", "each heading once, in this order"),
            ("- A row is an error; `--allow` allows it\n", "", "nothing under '### Breaking'"),
            ("- B", "- B.", "not a line of a list"),
            ("- B", "B", "not a line of a list"),
            ("- B", "-  B", "not a line of a list"),
            ("#120---2026-12-27", "#120", "the last line is not [Changelog]"),
            (LINK, "", "the last line is not [Changelog]"),
        ]:
            with self.subTest(new=new):
                self.assertIn(old, NOTES)
                self.assertTrue(any(said in f for f in faults(NOTES.replace(old, new))), faults(NOTES.replace(old, new)))
        breaking, fixes, link = NOTES.strip().split("\n\n")
        self.assertTrue(any("in this order" in f for f in faults("\n\n".join([fixes, breaking, link]))))
        self.assertTrue(any("no heading" in f for f in faults(LINK)))
        self.assertTrue(faults(""))


class Page(unittest.TestCase):
    def test_the_line_on_the_binaries(self):
        line = release_notes.built(["a: rustc 1.9 (x)", "b: rustc 1.9 (x)"], RUN)
        self.assertEqual(line, f"Binaries built by rustc 1.9 (x) in {RUN}.")
        line = release_notes.built(["a: rustc 1.9 (x)", "b: rustc 1.8 (y)"], RUN)
        self.assertEqual(line, f"Binaries built in {RUN} by a: rustc 1.9 (x); b: rustc 1.8 (y).")

    def test_a_rebuild_keeps_the_rest_of_the_page(self):
        after = "\n\n**Full Changelog**: https://github.com/o/n/compare/v1.1.0...v1.2.0"
        page = NOTES + "\nBinaries built by rustc 1.8 in [run 6](u)." + after
        want = NOTES + "\nBinaries built by rustc 1.9." + after
        self.assertEqual(release_notes.rebuilt(page, "Binaries built by rustc 1.9."), want)
        self.assertEqual(release_notes.rebuilt(page.replace("\n", "\r\n") + "\r\n", "Binaries built by rustc 1.9."), want)
        self.assertEqual(release_notes.rebuilt("By hand\n", "Binaries built by rustc 1.9."),
                         "By hand\n\nBinaries built by rustc 1.9.")


if __name__ == "__main__":
    unittest.main()
