#!/usr/bin/env python3
"""arena_gate: hold one glibc arena's cost to 2% (T-0069's A/B, gated each release).

    arena_gate.py --bin BIN --gen BIN [--rows 10m] [--memory 8g] [--runs 7]
                  [--threshold 0.02] [--configs auto:4,auto:16,sortmerge:4,sortmerge:16]
                  [--work DIR] [--delete] [--json OUT]

The same binary is run twice: `base` with glibc's default arenas, and `base_am1`
with one arena forced (`GLIBC_TUNABLES=glibc.malloc.arena_max=1`), which is what
T-0069 does under a heap limit (contain() -> RLIMIT_DATA -> mallopt(M_ARENA_MAX,1)).
Both run in a cgroup of --memory, so the run is the memory-capped case contain()
makes, on a --rows-row CSV pair (compara-gen-data, seed 7), keyed on
(account_id, txn_id) with updated_at ignored, in interleaved rounds whose order
alternates, the inputs dropped from the page cache before each run. Where the
machine has no cgroup to make (no systemd-run through sudo, no cgroup v1), the
run goes on uncapped with a warning: the tunable still forces one arena, so the
A/B holds, only the heap limit is missing.

Each config's number is the median of --runs. The gate fails when base_am1's
median wall is over --threshold (2%) above base's on any config; the median of
the per-round base_am1/base ratios is the bound (paired, so a drift of the whole
machine moves both arms together), and the medians and spread are printed beside
it. Counts are checked equal in every run (the correctness gate).

Wall time on a shared runner moves with the machine, so this is a guard, not a
ruler: it fails a real regression, and a run over the bound from noise alone is
flagged by the spread printed beside the medians. Prints a Markdown table (for
$GITHUB_STEP_SUMMARY); exits 1 on a bound broken or a counts mismatch.
"""
import argparse
import datetime
import json
import os
import statistics
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from bench_changes import Cap, counts_of, run_one  # noqa: E402
from bench_contenders import env, resident, set_cache  # noqa: E402
from buildinfo import rustc_of  # noqa: E402

KEY = ["account_id", "txn_id"]
IGNORE = "updated_at"
TUNABLE = "GLIBC_TUNABLES=glibc.malloc.arena_max=1"
ARMS = ("base", "base_am1")


def parse_configs(text):
    """`auto:4,sortmerge:16` -> [("auto", "4"), ("sortmerge", "16")]; no threads = auto."""
    configs = []
    for item in text.split(","):
        item = item.strip()
        if not item:
            continue
        engine, _, threads = item.partition(":")
        configs.append((engine, threads.strip() or "0"))
    return configs


def arm_cmd(binary, a, b, engine, threads, out_json):
    cmd = [binary, "compare", a, b, "-k", ",".join(KEY), "-i", IGNORE, "--engine", engine]
    if threads and threads != "0":
        cmd += ["--threads", threads]
    return cmd + ["--json", out_json]


def spread(times):
    med = statistics.median(times)
    return (statistics.pstdev(times) / med) if med else 0.0


def measure_config(args, engine, threads, files, cap):
    """--runs interleaved rounds of base and base_am1 on one config; the runs of each arm
    in round order (so the two lists pair by round)."""
    runs = {name: [] for name in ARMS}
    label = f"{engine} t{threads or 'auto'}"
    for i in range(args.runs):
        for name in (ARMS if i % 2 == 0 else ARMS[::-1]):
            set_cache("cold", files)
            res = resident(files)
            out_json = os.path.join(args.work, f"counts-{engine}-t{threads}-{name}.json")
            cmd = arm_cmd(args.bin, files[0], files[1], engine, threads, out_json)
            if name == "base_am1":
                # `env` sets the tunable inside the cgroup, so it survives sudo's env reset.
                cmd = ["env", TUNABLE] + cmd
            r = run_one(cmd, args.work, cap)
            r["resident"] = res
            r["result"] = counts_of(out_json) if r["exit"] in (0, 1) else {"refused": r["stderr"][-200:]}
            runs[name].append(r)
            print(f"{label} round {i + 1} {name}: exit {r['exit']}, {r['wall_s']:.2f} s wall, "
                  f"{r['cpu_s']:.2f} s CPU, {r['peak_rss_mb']} MB, {res} of inputs cached, {r['result']}",
                  flush=True)
    return runs


def check_counts(engine, threads, runs):
    """The correctness gate: base and base_am1 are the same binary, so every run's counts agree."""
    ref = runs["base"][0]["result"]
    for name in ARMS:
        for r in runs[name]:
            if r["result"] != ref:
                sys.exit(f"correctness gate: {engine} t{threads} counts {r['result']} on {name}, {ref} on base")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--bin", required=True, help="the release compara binary (run as base and base_am1)")
    ap.add_argument("--gen", required=True, help="compara-gen-data (the head's)")
    ap.add_argument("--rows", default="10m", help="rows a side, as compara-gen-data takes them")
    ap.add_argument("--memory", default="8g", help="the cgroup's MemoryMax: the heap limit contain() reads")
    ap.add_argument("--runs", type=int, default=7, help="interleaved rounds; each number is the median")
    ap.add_argument("--threshold", type=float, default=0.02, help="the bound: base_am1 over base by this share fails")
    ap.add_argument("--configs", default="auto:4,auto:16,sortmerge:4,sortmerge:16",
                    help="engine:threads pairs; threads 0 or empty = auto")
    ap.add_argument("--work", default="arena-gate-data")
    ap.add_argument("--delete", action="store_true", help="delete the CSV pair once measured")
    ap.add_argument("--json")
    args = ap.parse_args()
    args.bin, args.gen = os.path.abspath(args.bin), os.path.abspath(args.gen)
    args.work = os.path.abspath(args.work)
    os.makedirs(args.work, exist_ok=True)
    configs = parse_configs(args.configs)
    if not configs:
        sys.exit("--configs is empty")

    a, b = (os.path.join(args.work, f"{args.rows}_{s}.csv") for s in "ab")
    if not (os.path.exists(a) and os.path.exists(b)):
        subprocess.run([args.gen, "--rows", args.rows, "--out-dir", args.work, "--prefix", args.rows, "-f", "csv"],
                       check=True)
    files = [a, b]

    cap = None
    try:
        cap = Cap(args.memory)
    except SystemExit:
        print(f"::warning::arena_gate: no cgroup memory limit here ({args.memory}); running uncapped")
    rows, bad = [], []
    try:
        for engine, threads in configs:
            runs = measure_config(args, engine, threads, files, cap)
            check_counts(engine, threads, runs)
            base = [r["wall_s"] for r in runs["base"]]
            am1 = [r["wall_s"] for r in runs["base_am1"]]
            ratios = [x / y for x, y in zip(am1, base) if y > 0]
            med_ratio = statistics.median(ratios)
            bm, am = statistics.median(base), statistics.median(am1)
            over = med_ratio - 1
            verdict = "FAIL" if over > args.threshold else "ok"
            if over > args.threshold:
                bad.append(f"{engine} t{threads or 'auto'}: one arena {over:+.2%} over base (bound +{args.threshold:.0%})")
            rows.append([f"{engine} t{threads or 'auto'}", f"{bm:.3f}", f"{am:.3f}", f"{med_ratio:.4f}x",
                         f"{spread(base):.0%}", f"{spread(am1):.0%}", str(len(base)), verdict])
    finally:
        if cap is not None:
            cap.close()

    if args.delete:
        for f in files:
            os.remove(f)

    built = rustc_of(args.bin) or "unknown"
    cap_note = cap.kind if cap is not None else "uncapped (no cgroup here)"
    print(f"Built by: {built}\n")
    print(f"One glibc arena vs default arenas, {args.rows} rows/side CSV, {cap_note}, "
          f"cold cache, median of {args.runs} interleaved rounds ({env().get('runner') or 'local'}):\n")
    cols = ["config", "base s", "base_am1 s", "am1/base", "base spread", "am1 spread", "n", "verdict"]
    print("| " + " | ".join(cols) + " |")
    print("|" + "---|" * len(cols))
    for r in rows:
        print("| " + " | ".join(r) + " |")
    print()
    for msg in bad:
        print(f"FAIL: {msg}")
    print("arena gate: " + ("FAILED" if bad else "ok"))

    if args.json:
        doc = {"generated_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
               "run_id": os.environ.get("GITHUB_RUN_ID"), "commit": os.environ.get("GITHUB_SHA"),
               "rows": args.rows, "memory": args.memory, "runs": args.runs, "threshold": args.threshold,
               "built_by": built, "env": env(), "configs": {}}
        for (engine, threads), r in zip(configs, rows):
            doc["configs"][f"{engine}:{threads}"] = r
        with open(args.json, "w") as f:
            json.dump(doc, f, indent=1)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())