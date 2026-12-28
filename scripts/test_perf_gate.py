#!/usr/bin/env python3
"""Tests of perf_gate.py's verdicts, on counts made up here: no binary runs.

    python3 scripts/test_perf_gate.py
"""
import contextlib
import io
import os
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import icount  # noqa: E402
import perf_gate  # noqa: E402

FILES = """--small s_a.csv s_b.csv --large l_a.csv l_b.csv --json j_a.ndjson j_b.ndjson
    --json-spaced p_a.ndjson p_b.ndjson --parquet d_a.parquet d_b.parquet --parquet-plain v_a.parquet v_b.parquet
    --report l_a.csv l_b.csv --report d_a.parquet d_b.parquet --export s_a.csv s_b.csv --export e_a.parquet e_b.parquet
    --export-memory 24M --export-apart x_a.csv x_b.csv
    --repeated r_a.csv r_b.csv --repeated r_a.parquet r_b.parquet
    --wide f_a.parquet f_b.parquet m_a.parquet m_b.parquet
    --wide f_a.ndjson f_b.ndjson m_a.ndjson m_b.ndjson""".split() + ["--normalised-args=--trim --tolerance 0.001"]


class Gate(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.parts = []
        for f in ("csv.gz", "parquet"):
            sides = [os.path.join(self.dir.name, f, side) for side in "ab"]
            for side in sides:
                os.makedirs(os.path.join(side, "part=1"))
                open(os.path.join(side, "part=1", f"0.{f}"), "w", encoding="utf-8").close()
            self.parts += ["--parts", *sides]

    def costs(self, name, *lines):
        path = os.path.join(self.dir.name, name)
        with open(path, "w", encoding="utf-8") as f:
            f.write("# a comment\n\n" + "".join(line + "\n" for line in lines))
        return path

    def gate(self, grown, *options, counter="cachegrind", arena=None, dear=None):
        """The gate's exit code and output when each row costs its base's
        count times 1 + grown[row], and the arenas arena[row] of it more; a
        row of `dear` costs that many times as much on both."""
        rows = {("sortmerge", "s_a.csv", None): "sortmerge small", ("sortmerge", "l_a.csv", None): "sortmerge large",
                ("turbo", "s_a.csv", None): "turbo small", ("turbo", "l_a.csv", None): "turbo large",
                ("turbo", "j_a.ndjson", None): "NDJSON compact", ("turbo", "p_a.ndjson", None): "NDJSON spaced"}
        for eng in ("turbo", "auto"):
            rows[eng, "d_a.parquet", None] = f"Parquet dictionary pages {eng}"
            rows[eng, "v_a.parquet", None] = f"Parquet plain pages {eng}"
            rows[eng, "l_a.csv", "report"] = f"report CSV {eng}"
            rows[eng, "d_a.parquet", "report"] = f"report Parquet {eng}"
            rows[eng, "s_a.csv", "export"] = f"export CSV {eng}"
            rows[eng, "e_a.parquet", "export"] = f"export Parquet {eng}"
        for eng, f in (("turbo", "parquet"), ("auto", "parquet"), ("turbo", "ndjson")):
            name = f"wide {'Parquet' if f == 'parquet' else 'NDJSON'} {eng}"
            rows[eng, f"f_a.{f}", None], rows[eng, f"m_a.{f}", None] = f"{name} small", f"{name} large"
        rows["turbo", "x_a.csv", "export"] = "export apart CSV turbo"
        rows["auto", "r_a.csv", None] = "repeated CSV"
        rows["auto", "r_a.parquet", None] = "repeated Parquet"
        rows["auto", self.parts[1], None] = "parts gzip CSV"
        rows["auto", self.parts[4], None] = "parts Parquet"
        self.assertLessEqual(set(grown), set(perf_gate.SPREAD))
        counted = set()

        def count(used, binary, files, args, _env, output=None):
            self.assertEqual(used, counter)
            row = rows[args[args.index("--engine") + 1], files[0], output]
            if "--memory" in args:
                row = "export --memory CSV turbo"
            if "--trim" in args:
                self.assertEqual(args[args.index("--trim"):][:3], ["--trim", "--tolerance", "0.001"])
                row = {"l_a.csv": f"normalised CSV {args[args.index('--engine') + 1]}",
                       "j_a.ndjson": "normalised NDJSON turbo", "d_a.parquet": "normalised Parquet auto"}[files[0]]
            counted.add(row)
            n = (4_000_000_000 if files[0][:2] in ("l_", "m_") else 1_000_000_000) * (dear or {}).get(row, 1)
            head = binary == "head"
            return round(n * (1 + (grown.get(row, 0) if head else 0))), \
                None if counter == "perf" else 100_000 + round(n * (arena or {}).get(row, 0) * head)

        out = io.StringIO()
        argv = ["perf_gate.py", "--head", "head", "--base", "base", *FILES, *self.parts, *options]
        with mock.patch.object(perf_gate, "count", count), mock.patch.object(perf_gate, "count_output", count), \
                mock.patch.object(perf_gate, "choose", lambda _: counter), \
                mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(out):
            code = perf_gate.main()
        self.assertEqual(counted, set(perf_gate.SPREAD), "every row counted has a bound, and every bound a row")
        return code, out.getvalue()

    def test_every_bound_holds_its_own_row(self):
        held = perf_gate.Growth(0.05, {})
        for row, spread in perf_gate.SPREAD.items():
            with self.subTest(row):
                bound = held.bound(row, "cachegrind")
                self.assertTrue(perf_gate.ROOM + spread <= bound < 0.03, bound)
                self.assertEqual(self.gate({row: bound - 0.0001})[0], 0)
                code, out = self.gate({row: bound + 0.0001})
                self.assertEqual(code, 1)
                self.assertEqual([line for line in out.splitlines() if line.startswith("FAIL")],
                                 [f"FAIL: {row}: {bound + 0.0001:+.2%} instructions against the base "
                                  f"(bound +{bound:.1%})"])

    def test_a_cost_that_grows_faster_than_the_file_fails(self):
        for name, what in (("sortmerge", "rows"), ("turbo", "rows"), ("wide Parquet turbo", "columns"),
                           ("wide Parquet auto", "columns"), ("wide NDJSON turbo", "columns")):
            with self.subTest(name):
                self.assertEqual(self.gate({}, dear={f"{name} large": 1.37})[0], 0)
                code, out = self.gate({}, dear={f"{name} large": 1.4})
                self.assertEqual(code, 1)
                self.assertEqual([line for line in out.splitlines() if line.startswith("FAIL")],
                                 [f"FAIL: {name}: four times the {what} cost 5.60x the instructions (bound 5.5x)"])

    def test_a_cut_section_as_dear_as_it_was_fails(self):
        self.assertEqual(self.gate({"report CSV turbo": 0.038})[0], 1)

    def test_the_default_holds_under_another_counter(self):
        self.assertEqual(self.gate({"report CSV turbo": 0.049}, counter="perf")[0], 0)
        self.assertEqual(self.gate({"report CSV turbo": 0.051}, counter="perf")[0], 1)

    def test_a_row_that_takes_more_from_the_arenas_fails(self):
        for row in perf_gate.SPREAD:
            with self.subTest(row):
                bound = perf_gate.arena_bound(row)
                code, out = self.gate({}, arena={row: bound - 0.0001})
                self.assertEqual(code, 0, out)
                self.assertIn(f"nearest its bound: {row}, {bound - 0.0001:+.3%} of its instructions", out)
                code, out = self.gate({}, arena={row: bound + 0.0001})
                self.assertEqual(code, 1)
                self.assertEqual([line.split(", in the")[0] for line in out.splitlines() if line.startswith("FAIL")],
                                 [f"FAIL: {row} arena: {bound + 0.0001:+.2%} of the row's instructions"])

    def test_the_arenas_cost_taken_on_purpose_is_let_through(self):
        head = self.costs("head.txt", "turbo large arena | 0.5% | a list a row, sized by its cells")
        costs = ("--costs", head, "--base-costs", self.costs("none.txt"))
        self.assertEqual(self.gate({}, *costs, arena={"turbo large": 0.0059})[0], 0)
        self.assertEqual(self.gate({}, *costs, arena={"turbo large": 0.0061})[0], 1)
        self.assertEqual(self.gate({"turbo large": 0.021}, *costs)[0], 1, "not a cost of the row's whole count")

    def test_a_counter_that_does_not_tell_the_arenas_holds_none_to_a_bound(self):
        code, out = self.gate({}, counter="perf", arena={"turbo large": 0.5})
        self.assertEqual(code, 0, out)
        self.assertNotIn("arenas", out)

    def test_the_arenas_are_told_by_the_function(self):
        path = self.costs("1.counts", "events: Ir", "fl=malloc.c", "fn=malloc", "1 5", "2 6", "fn=_int_malloc", "1 70",
                          "fl=arena.c", "fn=_int_malloc", "9 8", "fn=_int_free", "1 900", "fn=_int_realloc", "3 100",
                          "fn=my_int_malloc", "4 4000", "summary: 5089")
        self.assertEqual(icount.arena_count(path), 178)

    def test_a_library_without_symbols_is_refused(self):
        said = mock.Mock(returncode=1, stdout='{"instructions": 9, "counter": "cachegrind", "arena": null}\n')
        with mock.patch.object(perf_gate.subprocess, "run", lambda *_, **__: said), \
                self.assertRaises(SystemExit) as refused:
            perf_gate.count("cachegrind", "head", ["a", "b"], [], {})
        self.assertIn("libc6-dbg", str(refused.exception))

    def test_a_cost_counts_until_the_base_has_paid_it(self):
        grown = {"report CSV turbo": 0.038}
        head = self.costs("head.txt", "report CSV turbo | 3% | shows the least keys")
        taken = self.gate(grown, "--costs", head, "--base-costs", self.costs("none.txt"))
        self.assertEqual(taken[0], 0, taken[1])
        self.assertIn("| +3.80% | +2.0% and +3.0% taken |", taken[1])
        # The base ships the change: the line is spent, whatever its reason says now.
        paid = self.costs("paid.txt", "report CSV turbo | 3.0% | shows the least keys, as every engine does")
        self.assertEqual(self.gate(grown, "--costs", head, "--base-costs", paid)[0], 1)
        # The same cost taken again since is a new one.
        twice = self.costs("twice.txt", *["report CSV turbo | 3% | why"] * 2)
        self.assertEqual(self.gate(grown, "--costs", twice, "--base-costs", paid)[0], 0)
        # It is that row's alone, and no more than it says.
        self.assertEqual(self.gate({"report CSV auto": 0.038}, "--costs", head, "--base-costs", paid)[0], 1)
        self.assertEqual(self.gate({"report CSV turbo": 0.051}, "--costs", head, "--base-costs", "/none")[0], 1)

    def test_a_base_from_before_the_list_has_no_costs(self):
        head = self.costs("head.txt", "report CSV turbo | 3% | why")
        code, out = self.gate({"report CSV turbo": 0.038}, "--costs", head, "--base-costs", "/none")
        self.assertEqual(code, 0, out)
        self.assertIn("NOTE: no /none", out)

    def test_a_line_that_cannot_be_read_is_refused_by_its_number(self):
        for line, says in (("report csv turbo | 3% | why", "no row 'report csv turbo'"),
                           ("report CSV turbo | 3 | why", "write it as 1.5%"),
                           ("report CSV turbo | -3% | why", "write it as 1.5%"),
                           ("report CSV turbo | 0% | why", "write it as 1.5%"),
                           ("report CSV turbo | 3% |", "no reason"),
                           ("report CSV turbo | 3%", "no reason")):
            with self.subTest(line), self.assertRaises(SystemExit) as refused:
                perf_gate.costs_taken(self.costs("bad.txt", line), "/none")
            self.assertIn(says, str(refused.exception))
            self.assertIn("line 3", str(refused.exception))

    def test_the_list_in_the_tree_reads(self):
        perf_gate.read_costs(os.path.join(HERE, "perf_costs.txt"), perf_gate.SPREAD)

    def test_a_row_since_renamed_is_read_in_the_base(self):
        base = self.costs("base.txt", "report HTML turbo | 3% | why")
        self.assertEqual(self.gate({}, "--costs", self.costs("head.txt"), "--base-costs", base)[0], 0)

    def test_counts_run_side_by_side_and_come_back_in_their_places(self):
        both = threading.Barrier(2, timeout=60)

        def count(_counter, binary, files, args, _env):
            both.wait()
            return f"{binary} {files} {args}"

        asked = {row: (row, "args", None) for row in ("one", "two", "three")}
        with mock.patch.object(perf_gate, "count", count):
            counts = perf_gate.count_all("cachegrind", [("head", {}), ("base", {})], asked, 2)
        self.assertEqual(counts, {row: [f"head {row} args", f"base {row} args"] for row in asked})

    def test_a_count_that_fails_ends_the_gate_before_the_rest(self):
        begun = []

        def count(_counter, _binary, files, _args, _env):
            begun.append(files)
            if files:
                time.sleep(0.05)  # five seconds for all of them: long enough to be stopped in
            sys.exit(f"perf_gate: {files} exited 2")

        asked = {n: (n, "args", None) for n in range(50)}
        with mock.patch.object(perf_gate, "count", count), self.assertRaises(SystemExit) as ended:
            perf_gate.count_all("cachegrind", [("head", {}), ("base", {})], asked, 1)
        self.assertEqual(str(ended.exception), "perf_gate: 0 exited 2")
        self.assertLess(len(begun), 100)

    def test_a_second_pair_for_one_row_is_refused(self):
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()) as said:
            self.gate({}, "--report", "l_a.csv", "l_b.csv")
        self.assertIn("two pairs for one row, report CSV turbo", said.getvalue())

    def test_a_count_leaves_out_the_caller_s_variables(self):
        with mock.patch.dict(os.environ, {"PATH": "/bin", "COMPARA_THREADS": "3", "FILLER": "x" * 9999}, clear=True):
            self.assertEqual(perf_gate.environment({"COMPARA_MEMORY": "24M"}), {"PATH": "/bin", "COMPARA_MEMORY": "24M", **perf_gate.FIXED})


if __name__ == "__main__":
    unittest.main()
