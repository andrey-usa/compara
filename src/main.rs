//! The command line.
//!
//! ```text
//! compara compare A.csv B.csv --key id,region [--compare c1,c2] [--out report.html]
//! compara compare A.csv B.csv --profile orders
//! ```
//!
//! Exit codes: 0 identical, 1 differences found, 2 error, 3 duplicate keys (only
//! with `--fail-on-dups`), 4 a column in one file only (with `--fail-on-columns`).
//! That makes it a drop-in CI or pipeline gate.

// They panic where the output takes no more, a full disk: `say!` fails the
// command instead, and `tell!` drops the line.
#![deny(clippy::print_stdout, clippy::print_stderr)]

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use compara::error::{Error, Result};

#[global_allocator]
static ALLOCATOR: compara::hugepages::HugePages = compara::hugepages::HugePages;
use compara::options::listed;
use compara::source::{Source, Want};
use compara::{Options, profiles, tell};

/// The agent skill: what an agent reads to use compara (`compara skill`).
const SKILL_MD: &str = include_str!("../skills/compara/SKILL.md");

const USAGE: &str = "\
usage: compara <command> [options]

commands:
  compare A B     Compare two tables on a composite key and print the counts;
                  with -o, also write an HTML report
  columns FILE    Print one file's column names, one per line
  head FILE       Print the first rows of one file (default 10)
  version         Print the version (also --version)
  env             Print what this process sees: CPUs, memory and its limits,
                  the temporary directory, and whether URLs can be read
  skill           Print the agent skill: how an agent uses compara

A, B and FILE are paths, `-` for standard input, or with cloud support s3://,
gs://, az:// and https:// URLs. Gzip and zstd files are read as what they hold.
A directory, a quoted glob ('out/date=*/*.parquet', `**` for any depth) or an
object storage prefix (s3://bucket/orders/) is its files read as one table, in
path order; names starting with `.` or `_` in a directory are passed over, and
Hive partition directories (date=2026-10-01/) are columns. A Delta table is read
at its latest version, or at TABLE@vN (s3://lake/orders@v41).

columns and head read CSV, newline-delimited JSON and Parquet, and neither reads
more of the file than it has to: `columns` on Parquet reads the footer, and
`head` stops at the first page. Both take --delimiter.

head options:
  -n, --rows N            Rows to show (default 10)
      --csv               Print as CSV instead of an aligned table

compare options:
  -k, --key COLS          Comma-separated key column(s) (or from --profile)
  -c, --compare COLS      Columns to compare (default: every common non-key
                          column)
  -i, --ignore COLS       Columns to skip
  -p, --profile NAME      Profile name from compara.toml
      --config PATH       Path to compara.toml
      --trim              Strip whitespace before comparing
      --ignore-case       Compare text without regard to case
      --empty-is-null     Kept for old scripts: an empty value and a missing one
                          are always equal (and with --trim, one of spaces)
      --tolerance N       Absolute numeric tolerance
      --max-rows N        Rows embedded per report section (default 50000)
      --delimiter D       Force the delimiter: one character, or '\\t' for a
                          tab (default: detected)
      --encoding ENC      UTF-8 (the default) is read as text; Latin-1 or a
                          Windows code page compares as bytes (right counts);
                          UTF-16 is refused
      --allow-extra-fields
                          Compare a CSV file whose rows have more fields than
                          its header, without the extra ones (default: such a
                          row is an error, named by its line)
      --engine E          Leave it out: auto (the default) runs turbo, the
                          fastest, and every engine gives the same answer.
                          auto moves a pair to sortmerge itself, and says so,
                          when turbo's index does not fit the memory limit or
                          turbo cannot read the file. sortmerge (sorts on
                          disk) and native (the simple baseline) read CSV only
      --threads N         Threads to use (default: every core, or the
                          container's CPU quota)
      --memory SIZE       Memory to plan for, e.g. 8G (default: what the
                          machine or container has free); decides how many
                          columns of two Parquet files are read at once;
                          Parquet that needs more than SIZE one column at a
                          time is refused, and so is Parquet that --engine
                          turbo, which decodes every compared column, cannot
                          fit in SIZE, and a report or export whose rows
                          would pass SIZE
      --export-dir DIR    Write full changed, added and removed CSVs here (a
                          directory, or a URL prefix such as s3://bucket/run/)
  -o, --out PATH          Write the HTML report here, a path or a URL, or
                          `-` for standard output (no report without it)
      --json PATH         Write a JSON summary (counts and column statistics)
                          here, a path or a URL; `-` prints it, and the counts
                          line goes to stderr
      --no-compress       Report: embed plain JSON instead of gzip (for older
                          browsers)
      --summary           Print the counts, write nothing, and refuse any flag
                          that would (the default without -o, --json or
                          --export-dir)
      --fail-on-dups      Exit 3 when either file has duplicate keys
      --fail-on-columns   Exit 4 when a column is in one file only, unless -i
                          names it or -c names the columns to compare
      --exit-zero         Exit 0 when the tables differ: for a scheduled job
                          whose output is the report, where a difference is
                          not a failure (a Kubernetes Job, an Airflow task)

Exit codes: 0 identical, 1 differences found, 2 error, 3 duplicate keys (with
--fail-on-dups), 4 a column in one file only (with --fail-on-columns).
";

/// Replaces the panic hook with one that cannot hang.
///
/// The hook the standard library installs takes a lock, then symbolises the
/// stack, and symbolising allocates. Under a memory budget that allocation can
/// fail, and the allocation error hook reaches for the same lock the panicking
/// thread is already holding: the process stops, in a state no timeout of its
/// own will end. On a benchmark runner a hang is the worst of the three
/// outcomes -- worse than the abort it replaced -- because nothing after it
/// runs. Two threads panicking at once also interleave the default hook's
/// output mid-word, which is how `memory allocation of 800040080004008000400
/// bytes failed` got printed.
///
/// So: one line, one write, no backtrace -- and `RUST_BACKTRACE` does not change
/// that. It used to: this hook printed `Backtrace::force_capture()` whenever
/// the variable was set, on the theory that it did not take the lock. It does.
/// `Backtrace`'s `Display` resolves symbols under the same backtrace lock, the
/// allocation error hook reaches for it, and the thread waits on itself; a
/// second panicking thread then waits on the stderr lock and `main` on `join`.
/// Measured at a 4.5 MB `ulimit -d`: 4 hangs in 30 runs with `RUST_BACKTRACE`
/// set, none in 30 without. And "the caller's risk" was nobody's choice:
/// `setup-rust-toolchain` exports `RUST_BACKTRACE` to every CI job, and plenty
/// of shells set it globally, which is how `tests/out_of_memory.rs` came to
/// fail intermittently on pull requests that touched nothing near it.
///
/// A backtrace is still there for whoever asks for this program's one by name:
/// `COMPARA_BACKTRACE=1`. It can hang under a memory cap, for the reason above.
fn quiet_panics() {
    std::panic::set_hook(Box::new(|info| {
        let what = info
            .payload()
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| info.payload().downcast_ref::<String>().map(|s| s.as_str()))
            .unwrap_or("a panic with no message");
        let mut err = std::io::stderr().lock();
        match info.location() {
            Some(at) => {
                let _ = writeln!(
                    err,
                    "error: internal: {what} at {}:{}",
                    at.file(),
                    at.line()
                );
            }
            None => {
                let _ = writeln!(err, "error: internal: {what}");
            }
        }
        if std::env::var_os("COMPARA_BACKTRACE").is_some() {
            let _ = writeln!(err, "{}", std::backtrace::Backtrace::force_capture());
        }
        let _ = err.flush();
    }));
}

#[cfg(unix)]
const SIGPIPE: std::ffi::c_int = 13;
#[cfg(unix)]
const SIGXFSZ: std::ffi::c_int = 25;
#[cfg(unix)]
const SIG_DFL: usize = 0;
#[cfg(unix)]
const SIG_IGN: usize = 1;

/// Has two signals end a run as its user expects. The program's alone to
/// choose: a library leaves its caller's as they are.
///
/// A closed pipe ends the process quietly, as it ends `cat`: `compara head
/// big.csv | head -1` is not an error. Rust ignores SIGPIPE, so a write to a
/// closed pipe would fail, and be told as an error, instead.
///
/// A write past a file size limit (`ulimit -f`) fails as one to a full disk
/// does, and is told as that: by default its signal ends the process there,
/// with no message and the file it was writing left half done.
fn set_signals() {
    #[cfg(unix)]
    {
        unsafe extern "C" {
            fn signal(signum: std::ffi::c_int, handler: usize) -> usize;
        }
        // SAFETY: sets the disposition of two signals to one of the C
        // library's own; no handler of this program is installed.
        unsafe {
            signal(SIGPIPE, SIG_DFL);
            signal(SIGXFSZ, SIG_IGN);
        }
    }
}

/// A line on standard output, as `println!` takes it, or the command's error.
/// All that a command prints there goes through here or [`print_text`], for
/// one that is full (a disk, a file size limit) to end the command as any
/// other output that cannot be written does.
macro_rules! say {
    ($($line:tt)*) => {
        print_line(format_args!("{}\n", format_args!($($line)*)))
    };
}

/// Writes `line`, which ends in a line feed: standard output holds nothing of
/// it back, so its failure is seen here.
fn print_line(line: std::fmt::Arguments) -> Result<()> {
    let written = std::io::stdout().lock().write_fmt(line);
    written.map_err(|e| stdout_failed("", &e))
}

/// Writes `text`, flushed: a last line with no line feed would be written
/// when the process ends, where nothing sees it fail.
fn print_text(text: &str) -> Result<()> {
    let mut out = std::io::stdout().lock();
    out.write_all(text.as_bytes())
        .and_then(|()| out.flush())
        .map_err(|e| stdout_failed("", &e))
}

/// The error of a write to standard output of `what` ("the report ", or
/// nothing).
fn stdout_failed(what: &str, e: &std::io::Error) -> Error {
    use compara::source::{Place, make_room};
    let todo = match make_room(e.kind(), Place::Stdout) {
        "" => "; send it somewhere else",
        todo => todo,
    };
    Error::new(format!("cannot write {what}to standard output: {e}{todo}"))
}

fn main() -> ExitCode {
    set_signals();
    quiet_panics();
    compara::alloc::hold_reserve();
    // Inside a container, out of memory is a refusal, not an OOM kill.
    compara::memory::contain();
    let args: Vec<String> = std::env::args().skip(1).collect();
    // A comparison sets its arenas itself, from its inputs, before its first
    // thread (`cmd_compare`).
    if args.first().map(String::as_str) != Some("compare") {
        compara::memory::one_heap_under_limit();
    }
    let status = run(&args);
    report_peak_rss();
    ExitCode::from(status)
}

fn run(args: &[String]) -> u8 {
    let Some(command) = args.first() else {
        tell!("{}", USAGE.trim_end());
        return 2;
    };
    let done = match command.as_str() {
        "-h" | "--help" | "help" => print_text(USAGE).map(|()| 0),
        "-V" | "--version" | "version" => say!("compara {}", env!("CARGO_PKG_VERSION")).map(|()| 0),
        "compare" => cmd_compare(&args[1..]),
        "columns" => cmd_columns(&args[1..]),
        "env" => print_env().map(|()| 0),
        "skill" => print_text(SKILL_MD).map(|()| 0),
        "head" => cmd_head(&args[1..]),
        other => {
            // The one line that matters, not 60 lines of usage it scrolls
            // away under. Named as every message names a URL: without its
            // credentials.
            let shown = compara::redact::urls(other);
            let hint = if std::path::Path::new(other).exists() || other.contains('.') {
                format!(" (to compare files: compara compare {shown} B -k KEY)")
            } else {
                String::new()
            };
            tell!(
                "error: unknown command {shown:?}{hint}; the commands are compare, columns, \
                 head, env, skill and version (compara --help)"
            );
            return 2;
        }
    };
    done.unwrap_or_else(|e| {
        // An output written in place that the failure cut short is named,
        // since what is left there can look complete.
        tell!("error: {e}{}", compara::output::incomplete_note());
        2
    })
}

/// A small GNU-style argument reader: `--name value`, `--name=value`, `-n value`
/// and bare flags, with everything else treated as a file argument.
struct Args {
    values: Vec<(String, Option<String>)>,
    positional: Vec<String>,
}

/// The options that take no value. Anything else consumes the token after it,
/// which is how a file path can appear before, between or after the options.
const FLAGS: [&str; 12] = [
    "trim",
    "ignore-case",
    "allow-extra-fields",
    "empty-is-null",
    "no-compress",
    "fail-on-dups",
    "fail-on-columns",
    "exit-zero",
    "summary",
    // `head --csv`. A value-taking flag left out of this list does not fail
    // quietly -- it eats the token after it -- but it does fail confusingly:
    // `head a.csv --csv` reported "--csv needs a value".
    "csv",
    "help",
    "h",
];

/// The options that take a value, long and short. A name in neither list is
/// a typo or an option compara doesn't have, and is refused by name rather
/// than taking the token after it as its value.
const VALUED: [&str; 22] = [
    "key",
    "k",
    "compare",
    "c",
    "ignore",
    "i",
    "profile",
    "p",
    "config",
    "tolerance",
    "max-rows",
    "threads",
    "memory",
    "delimiter",
    "encoding",
    "engine",
    "export-dir",
    "out",
    "o",
    "json",
    "rows",
    "n",
];

/// The options that take a list of names. Given more than once they add
/// up: `-k id -k region` is `-k id,region`.
const LISTS: [&str; 3] = ["key", "compare", "ignore"];

/// An option's long name, whichever way it was written.
fn long_name(name: &str) -> &str {
    match name {
        "k" => "key",
        "c" => "compare",
        "i" => "ignore",
        "p" => "profile",
        "o" => "out",
        "n" => "rows",
        other => other,
    }
}

impl Args {
    fn parse(argv: &[String]) -> Result<Self> {
        let mut values: Vec<(String, Option<String>)> = Vec::new();
        let mut positional = Vec::new();
        let mut i = 0;
        while i < argv.len() {
            let token = &argv[i];
            let Some(rest) = token.strip_prefix('-').map(|r| r.trim_start_matches('-')) else {
                positional.push(token.clone());
                i += 1;
                continue;
            };
            if rest.is_empty() {
                positional.push(token.clone());
                i += 1;
                continue;
            }
            let name = rest.split_once('=').map_or(rest, |(n, _)| n);
            if !FLAGS.contains(&name) && !VALUED.contains(&name) {
                return Err(Error::new(format!(
                    "unknown option: {}{name} (compara --help lists them)",
                    if token.starts_with("--") { "--" } else { "-" }
                )));
            }
            let (name, value) = match rest.split_once('=') {
                Some((name, value)) => (long_name(name), Some(value.to_string())),
                None if FLAGS.contains(&rest) => (rest, None),
                None => {
                    let value = argv
                        .get(i + 1)
                        .ok_or_else(|| Error::new(format!("{token} needs a value")))?;
                    i += 1;
                    (long_name(rest), Some(value.clone()))
                }
            };
            // An option that holds one value, given two: the first was
            // used and the second dropped without a word, so `-o a -o b`
            // wrote one report and `--max-rows 5 --max-rows 50` kept 5.
            if let (Some(new), false) = (&value, LISTS.contains(&name))
                && let Some(old) = values
                    .iter()
                    .find(|(n, v)| n == name && v.as_ref() != Some(new))
                    .and_then(|(_, v)| v.as_ref())
            {
                return Err(Error::new(format!(
                    "--{name} is given twice, as {old} and as {new}: it takes one value"
                )));
            }
            values.push((name.to_string(), value));
            i += 1;
        }
        Ok(Args { values, positional })
    }

    /// An option's value. `short` is for the reader: every name is held
    /// by its long form.
    fn get(&self, long: &str, _short: Option<&str>) -> Option<&str> {
        self.values
            .iter()
            .find(|(name, _)| name == long)
            .and_then(|(_, value)| value.as_deref())
    }

    /// A list option's names, from every time it was given. The first was
    /// the whole answer, so `-k id -k region` compared on `id` alone.
    fn list(&self, long: &str) -> Result<Option<Vec<String>>> {
        use compara::alloc::{COLUMN_NAMES, name as copied, push};
        let mut names: Option<Vec<String>> = None;
        for (name, value) in &self.values {
            if name == long {
                let names = names.get_or_insert_default();
                for one in listed(value.as_deref().unwrap_or_default()) {
                    push(names, copied(one)?, COLUMN_NAMES)?;
                }
            }
        }
        Ok(names)
    }

    fn flag(&self, long: &str) -> bool {
        self.values.iter().any(|(name, _)| name == long)
    }

    fn number<T: std::str::FromStr>(&self, long: &str) -> Result<Option<T>> {
        match self.get(long, None) {
            None => Ok(None),
            Some(v) => v
                .parse::<T>()
                .map(Some)
                .map_err(|_| Error::new(format!("--{long} must be a number, got: {v}"))),
        }
    }
}

fn cmd_compare(argv: &[String]) -> Result<u8> {
    let args = Args::parse(argv)?;
    if args.flag("help") || args.flag("h") {
        print_text(USAGE)?;
        return Ok(0);
    }
    if args.positional.len() < 2 {
        return Err(Error::new(
            "compare needs two files: compara compare A.csv B.csv --key ...",
        ));
    }
    if args.positional.len() > 2 {
        return Err(Error::new(format!(
            "compare takes two inputs, A and B, and was given {}; a glob the shell expanded \
             gives one per file -- quote it ('data/*.parquet') and compara reads its files as \
             one table, or name the directory",
            args.positional.len()
        )));
    }
    let (a_spec, b_spec) = (args.positional[0].as_str(), args.positional[1].as_str());
    if a_spec == "-" && b_spec == "-" {
        return Err(Error::new("only one side can be read from standard input"));
    }

    let mut opt = Options::default();
    if let Some(name) = args.get("profile", Some("p")) {
        let (file, mut found) = profiles::find(args.get("config", None))?;
        let profile = found
            .remove(name)
            .ok_or_else(|| profiles::not_found(name, file.as_deref(), &found))?;
        profile.apply_to(&mut opt);
    } else if args.get("config", None).is_some() {
        // A file of profiles with none named changes nothing: say so, as
        // for any other flag that would be ignored.
        return Err(Error::new(
            "--config names a file of profiles; add --profile NAME to use one of them",
        ));
    }

    // Only options actually given override the profile, hence the `if let`s.
    if let Some(names) = args.list("key")? {
        opt.key = names;
    }
    if let Some(names) = args.list("compare")? {
        opt.compare = Some(names);
    }
    if let Some(names) = args.list("ignore")? {
        opt.ignore = names;
    }
    opt.trim |= args.flag("trim");
    opt.ignore_case |= args.flag("ignore-case");
    opt.empty_is_null |= args.flag("empty-is-null");
    opt.allow_extra_fields |= args.flag("allow-extra-fields");
    if let Some(v) = args.number::<f64>("tolerance")? {
        opt.tolerance = v;
    }
    if let Some(v) = args.number::<usize>("max-rows")? {
        opt.max_rows = v;
    }
    if let Some(v) = args.number::<usize>("threads")? {
        opt.threads = Some(v);
    }
    if let Some(v) = args.get("memory", None) {
        opt.memory = Some(compara::memory::parse_size(v).ok_or_else(|| {
            Error::new(format!(
                "--memory must be a size such as 512M or 8G, got: {v}"
            ))
        })?);
    }
    if let Some(v) = args.get("delimiter", None) {
        opt.delimiter = compara::options::parse_delimiter(v)?;
    }
    if let Some(v) = args.get("encoding", None) {
        opt.encoding = v.to_string();
    }
    if let Some(v) = args.get("engine", None) {
        opt.engine = v.to_string();
    }
    // An export to object storage is written here first and copied there
    // after; the engines write to a directory.
    let mut export_to: Option<(String, compara::source::TempDir)> = None;
    if let Some(v) = args.get("export-dir", None) {
        if compara::source::is_remote(v) {
            let dir = compara::source::TempDir::new("export")?;
            opt.export_dir = Some(dir.path().to_string_lossy().into_owned());
            opt.export_staged = Some(dir.dir().clone());
            export_to = Some((v.to_string(), dir));
        } else {
            opt.export_dir = Some(v.to_string());
        }
    }
    if opt.key.is_empty() {
        return Err(Error::new("--key (or a profile with key) is required"));
    }

    // Without -o there is no report: the counts line is the answer, and the
    // engine skips collecting the rows a report would embed. `--summary` says
    // so explicitly, and refuses an output flag rather than quietly ignoring
    // one, because "write this here" and "write nothing" cannot both be
    // honoured and guessing which was meant is how a file silently stops
    // appearing.
    let summary_only = args.flag("summary");
    if summary_only {
        for (flag, short) in [("out", Some("o")), ("json", None), ("export-dir", None)] {
            if args.get(flag, short).is_some() {
                return Err(Error::new(format!(
                    "--summary writes nothing; --{flag} asks it to"
                )));
            }
        }
    }
    let report = args.get("out", Some("o")).map(PathBuf::from);
    if report.is_none() && args.flag("no-compress") {
        return Err(Error::new(
            "--no-compress is about the HTML report; add -o <path> to write one",
        ));
    }
    // Only the report embeds rows. An export is every row, which each engine
    // keeps for it whether or not this is set.
    opt.row_lists = report.is_some();
    // `-` is standard output for the report as for the summary; one stream
    // cannot carry both.
    let json_to_stdout = args.get("json", None) == Some("-");
    let report_to_stdout = report.as_deref() == Some(Path::new("-"));
    if json_to_stdout && report_to_stdout {
        return Err(Error::new(
            "-o - and --json - both ask for standard output; send one of them to a file",
        ));
    }
    check_outputs(&args, [("A", a_spec), ("B", b_spec)])?;

    // Before the first thread: glibc fixes its arenas when one first needs
    // one. The report's gzip lanes can be more than `--threads`.
    let threads = opt.thread_budget().max(compara::report::lanes_for(&opt));
    let outputs = compara::memory::Outputs {
        report_rows: opt.row_lists.then_some(opt.max_rows as u64),
        export: opt.export_dir.is_some(),
    };
    // The engine that runs, as far as it is known before either input is
    // read: the one named, or the one `auto` resolves to in this build.
    // `auto` hands a text pair `turbo` declines (lines that end in a carriage
    // return alone) to `native` only under a heap limit below sortmerge's
    // floor, which no estimate's room for arenas is under, so the estimate
    // need not know.
    let asked = opt.engine_name().unwrap_or(compara::Engine::Auto);
    let engine = compara::engine::resolve_engine(asked);
    let inputs = [a_spec, b_spec].map(compara::source::Named::new);
    // A disk-based or baseline engine named where `turbo` fits gains nothing
    // over `auto`: the answer is the same and `turbo` is the fastest. Someone
    // trying the engines against each other is told so once, on standard
    // error: with no memory limit, or with one at least twice the
    // conservative estimate of what the pair needs.
    if matches!(engine, compara::Engine::SortMerge | compara::Engine::Native) {
        let limit = match (
            compara::memory::heap_limit(),
            compara::memory::stated(opt.memory),
        ) {
            (Some(h), Some(m)) => Some(h.min(m)),
            (h, m) => h.or(m),
        };
        let fits = match limit {
            None => Some("no memory limit is set"),
            Some(limit) => compara::memory::estimated_need_of(
                inputs.each_ref(),
                compara::Engine::Auto,
                threads,
                outputs,
            )
            .ok()
            .filter(|need| need.saturating_mul(2) <= limit)
            .map(|_| "this pair fits the limit set"),
        };
        if let Some(why) = fits {
            let role = if engine == compara::Engine::Native {
                "the simple baseline"
            } else {
                "only for a pair whose index does not fit the memory limit"
            };
            tell!(
                "note: every engine gives the same answer, and the default (turbo) is the \
                 fastest: leave --engine out here ({why}); {engine} is {role}"
            );
        }
    }
    // With no heap limit and no stated budget every thread gets an arena
    // whatever the need, so the inputs are not looked at for it: a
    // directory's estimate reads up to 128 of its parts.
    let stated = compara::memory::stated(opt.memory);
    let need = match (compara::memory::heap_limit(), stated) {
        (None, None) => Err("there is no heap limit and no stated budget"),
        // `auto` reads two Parquet files a page at a time, where a named
        // `turbo` decodes them.
        _ => {
            let by_auto = asked == compara::Engine::Auto && engine == compara::Engine::Turbo;
            let engine = if by_auto { asked } else { engine };
            compara::memory::estimated_need_of(inputs.each_ref(), engine, threads, outputs)
        }
    };
    let arenas = compara::memory::arenas_for(need, stated);
    // Made here, before either input is opened to be compared: a run that can
    // have none is refused at no cost.
    let spool = (report_to_stdout && stated.is_some())
        .then(|| {
            compara::source::TempDir::new("out").map_err(|e| {
                Error::new(format!(
                    "-o - under a stated budget makes the report in a temporary file first: {e}, \
                     or name a file with -o"
                ))
            })
        })
        .transpose()?;
    if std::env::var_os("COMPARA_PHASES").is_some() {
        tell!("{}", arenas.describe());
        if let Some(line) = compara::memory::describe_write_behind() {
            tell!("{line}");
        }
    }

    let [a, b] = inputs;
    let (a, b) = Source::open_named(a, b, &Want::for_options(&opt)?)?;
    for source in [&a, &b] {
        delimiter_note(source, &opt);
    }
    for (side, source) in [("A", &a), ("B", &b)] {
        for step in source.steps() {
            tell!("{side} {}: {step}", source.spec());
        }
    }

    // Every file the run writes -- the export, the report, the summary -- is
    // held off its name until the last of them is written: a run that fails
    // after the first leaves none of them to be read as its result.
    let held = std::sync::Arc::new(compara::output::Held::default());
    opt.held = Some(held.clone());
    let (mut result, packed) = compara::engine::compare_packed(a.path(), b.path(), &mut opt)
        .map_err(|e| as_given(e, &[&a, &b]))?;
    result.meta.engine_meta.a_uneven.short += a.short_rows();
    result.meta.engine_meta.b_uneven.short += b.short_rows();
    for (meta, source) in [(&mut result.meta.a, &a), (&mut result.meta.b, &b)] {
        if source.path() != Path::new(source.spec()) {
            meta.name = source.name();
            meta.path = source.spec().to_string();
            meta.size = source.stored_size();
        }
    }

    let mut written: Option<(String, u64)> = None;
    if let Some(out_path) = report {
        let compress = !args.flag("no-compress");
        // The report written to `out` as it is made, no whole page held.
        let write_to = |out: &mut dyn Write| match packed.as_ref() {
            Some(p) => {
                let sections = p.sections(&result);
                let head = compara::report::PayloadHead::of(&result);
                compara::report::write_packed(&head, &sections, compress, out)
            }
            None => compara::report::write(&result, compress, out),
        };
        if report_to_stdout {
            let bytes = write_whole(spool.as_ref(), write_to, |page| {
                let mut out = std::io::stdout().lock();
                std::io::copy(page, &mut out)
                    .and_then(|_| out.flush())
                    .map_err(|e| stdout_failed("the report ", &e))
            })?;
            written = Some(("standard output".to_string(), bytes));
        } else {
            let dest = out_path.to_string_lossy().into_owned();
            let bytes = write_report(&dest, write_to, stated.is_some(), &held)?;
            written = Some((dest, bytes));
        }
    }
    // `--json -` is the summary on standard output, for a pipe or a CI step;
    // the counts line goes to standard error so the output stays one document.
    if let Some(path) = args.get("json", None) {
        write_json_summary(&result, path, json_to_stdout, &held)?;
    }
    held.land()?;
    if let Some((dest, dir)) = &export_to {
        let mut names = dir.dir().names()?;
        names.sort();
        for name in names {
            let to = format!("{}/{name}", dest.trim_end_matches('/'));
            compara::source::upload(dir.dir().open(&name)?, &to)?;
        }
    }

    let c = &result.counts;
    let repeated = match c.changed_dup_keys {
        0 => String::new(),
        1 => ", 1 of them a repeated key".to_owned(),
        n => format!(", {} of them repeated keys", comma(n)),
    };
    let line = format!(
        "A {} | B {} | matched {} (changed {}{repeated}) | added {} | removed {} | \
         duplicate keys A {}, B {} | engine {}, {:.3}s",
        rows(c.a_rows),
        rows(c.b_rows),
        comma(c.matched),
        comma(c.changed),
        comma(c.added),
        comma(c.removed),
        comma(c.a_dup_keys),
        comma(c.b_dup_keys),
        result.meta.engine,
        result.meta.seconds
    );
    let report_line = written.as_ref().map(|(dest, bytes)| {
        format!(
            "Report: {} ({:.0} KB)",
            compara::redact::urls(dest),
            *bytes as f64 / 1024.0
        )
    });
    let writes_files = written.is_some()
        || ["json", "export-dir"]
            .iter()
            .any(|n| args.get(n, None).is_some());
    for text in std::iter::once(line).chain(report_line) {
        if json_to_stdout || report_to_stdout {
            tell!("{text}");
        } else {
            // The run's files are on their names by now, where a run that
            // fails before this leaves none.
            say!("{text}").map_err(|e| match writes_files {
                true => e.with_hint("; the files asked for are written"),
                false => e,
            })?;
        }
    }
    // Two files of one table seldom share no key: more often each writes its
    // keys in a way of its own, and the counts read as if every row were new.
    if c.matched == 0 && c.added > 0 && c.removed > 0 {
        tell!(
            "note: no key of A is in B. Keys match by their text: \
             `compara head FILE` shows how a file has them"
        );
    }
    // A row that is not as long as its header is compared all the same, and
    // the counts do not say so.
    let meta = &result.meta.engine_meta;
    for (side, uneven) in [("A", meta.a_uneven), ("B", meta.b_uneven)] {
        for (n, what) in [
            (
                uneven.short,
                "fewer fields than its header: the missing ones are read as empty",
            ),
            (
                uneven.long,
                "more fields than its header: the extra ones are not compared",
            ),
        ] {
            if n > 0 {
                let have = if n == 1 { "has" } else { "have" };
                tell!("note: {} of {side} {have} {what}", rows(n as i64));
            }
        }
    }
    // A column only one file has is not compared, and nothing above says
    // so: a target that lost a column compared as identical to its source,
    // exit 0. Said last, where it is read. Not for a column the options
    // leave out themselves: `-i` names it, or `-c` names the others.
    let mut one_sided = false;
    if opt.compare.is_none() {
        // In order, to be looked up in: a wide table can differ from the
        // other in every column, and `-i` name them all.
        opt.ignore.sort_unstable();
        let meta = &result.meta.engine_meta;
        for (side, names) in [("A", &meta.only_in_a), ("B", &meta.only_in_b)] {
            let left = || {
                let left = names.iter().map(String::as_str);
                left.filter(|n| opt.ignore.binary_search_by(|i| i.as_str().cmp(n)).is_err())
            };
            let what = match left().take(2).count() {
                0 => continue,
                1 => "column",
                _ => "columns",
            };
            one_sided = true;
            let list = compara::columns::first_names(left());
            tell!("note: {what} only in {side}, not compared: {list}");
        }
    }

    if args.flag("fail-on-dups") && (c.a_dup_keys > 0 || c.b_dup_keys > 0) {
        // Exit 3 says nothing on its own: name the option that chose it.
        tell!(
            "exit 3 (--fail-on-dups): duplicate keys, A {}, B {}",
            comma(c.a_dup_keys),
            comma(c.b_dup_keys)
        );
        return Ok(3);
    }
    if args.flag("fail-on-columns") && one_sided {
        tell!("exit 4 (--fail-on-columns): the files don't have the same columns");
        return Ok(4);
    }
    let code = if result.identical() || args.flag("exit-zero") {
        0
    } else {
        1
    };
    // The process ends when this returns, and the kernel takes its memory back
    // in one step. Dropping the result first freed the report's rows a string
    // at a time -- several hundred thousand of them at the default row cap,
    // 45ms of a 1.7s run on a 4M-row pair -- for nothing anyone can observe.
    std::mem::forget(result);
    Ok(code)
}

/// Refuses, before any input is read, an output that would land on an input
/// (the report written over A, an export over the file it came from) or
/// through a link. Inputs and outputs are compared as files, not as
/// spellings: `./a.csv`, an absolute path and a hard link all name A.
fn check_outputs(args: &Args, inputs: [(&str, &str); 2]) -> Result<()> {
    let local = |v: &str| v != "-" && !compara::source::is_remote(v);
    let mut outputs: Vec<(&str, PathBuf)> = Vec::new();
    for (flag, short, shown) in [("out", Some("o"), "-o"), ("json", None, "--json")] {
        if let Some(v) = args.get(flag, short).filter(|v| local(v)) {
            compara::output::refuse_link(Path::new(v)).map_err(|e| {
                Error::new(format!(
                    "{shown}: {e}, or write to standard output with `{shown} -`"
                ))
            })?;
            // A name that cannot be written is refused here, before any input
            // is read, so the refusal costs no compare; the write checks again.
            compara::output::probe(Path::new(v), true)
                .map_err(|e| Error::new(format!("{shown}: {e}")))?;
            outputs.push((shown, PathBuf::from(v)));
        }
    }
    if let Some(dir) = args.get("export-dir", None).filter(|v| local(v)) {
        let dir = Path::new(dir);
        compara::output::refuse_link(dir).map_err(|e| Error::new(format!("--export-dir: {e}")))?;
        for name in ["added.csv", "removed.csv", "changed.csv"] {
            let file = dir.join(name);
            compara::output::refuse_link(&file)
                .map_err(|e| Error::new(format!("--export-dir: {e}")))?;
            // The export directory is created after this runs, so only a file
            // already there is probed; a missing one is left to the write.
            compara::output::probe(&file, false)
                .map_err(|e| Error::new(format!("--export-dir: {e}")))?;
            outputs.push(("--export-dir", file));
        }
    }
    for (flag, out) in &outputs {
        for (side, spec) in inputs {
            if local(spec)
                && (same_file(out, Path::new(spec)) || compara::source::reads_file(spec, out))
            {
                return Err(Error::new(format!(
                    "{flag} would write {} over input {side} ({spec}); name another file",
                    out.display()
                )));
            }
        }
    }
    Ok(())
}

/// Whether two paths name one existing file: the same device and inode on
/// Unix, so a hard link counts; the same canonical path elsewhere.
fn same_file(a: &Path, b: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        match (fs::metadata(a), fs::metadata(b)) {
            (Ok(x), Ok(y)) => x.dev() == y.dev() && x.ino() == y.ino(),
            _ => false,
        }
    }
    #[cfg(not(unix))]
    {
        match (fs::canonicalize(a), fs::canonicalize(b)) {
            (Ok(x), Ok(y)) => x == y,
            _ => false,
        }
    }
}

/// Has `write` make the report whole before `put` puts any of it where it
/// goes, for what cannot take back half of one: standard output, a name
/// written in place. It is made in a file of `spool` under a stated budget,
/// which counts no page, and in memory otherwise. Returns its size in bytes.
fn write_whole(
    spool: Option<&compara::source::TempDir>,
    write: impl FnOnce(&mut dyn Write) -> std::result::Result<u64, compara::report::WriteError>,
    put: impl FnOnce(&mut dyn std::io::Read) -> Result<()>,
) -> Result<u64> {
    let Some(spool) = spool else {
        let page = compara::report::in_memory(write)?;
        put(&mut page.as_bytes())?;
        return Ok(page.len() as u64);
    };
    let (mut page, bytes) = compara::report::in_file(spool, write)?;
    put(&mut page)?;
    Ok(bytes)
}

/// The report written to `dest` as it is made, through a file beside it that
/// is moved onto the name once the report is whole: a refusal or a write error
/// part way leaves whatever was at the name, never part of a report. A name
/// that is written in place (a FIFO, a device, a directory that takes no new
/// file) gets the report made whole first ([`write_whole`], under a budget if
/// one is `stated`). The finished report is left with `held`, moved onto its
/// name with the run's other outputs. Returns the report's size in bytes.
fn write_report(
    dest: &str,
    write: impl FnOnce(&mut dyn Write) -> std::result::Result<u64, compara::report::WriteError>,
    stated: bool,
    held: &std::sync::Arc<compara::output::Held>,
) -> Result<u64> {
    use compara::report::WriteError;
    if compara::source::is_remote(dest) {
        let dir = compara::source::TempDir::new("out")?;
        let (page, bytes) = compara::report::in_file(&dir, write)?;
        compara::source::upload(page, dest)?;
        return Ok(bytes);
    }
    let path = Path::new(dest);
    let Some(out) = compara::output::Output::create_staged(path)? else {
        let spool = stated
            .then(|| compara::source::TempDir::new("out"))
            .transpose()?;
        return write_whole(spool.as_ref(), write, |page| {
            let mut out = compara::output::Output::create(path)?;
            std::io::copy(page, &mut out).map_err(|e| compara::output::write_failed(path, &e))?;
            out.commit()
        });
    };
    let mut out = out.held_by(Some(held));
    let bytes = write(&mut out).map_err(|e| match e {
        WriteError::Refused(e) => e,
        WriteError::Write(e) => compara::output::write_failed(path, &e),
    })?;
    out.commit()?;
    Ok(bytes)
}

/// Room the JSON summary is written through, in bytes: one fixed buffer,
/// taken with a checked allocation, so `--json` needs no heap beyond the
/// result it prints (a 100,000-column summary built a `Value` tree
/// of every column and aborted at a 96 MB heap limit).
const SUMMARY_ROOM: usize = 64 * 1024;

/// Writes the `--json` summary of `result` to `dest` (`to_stdout`: `-`),
/// streamed through a fixed buffer: the bytes `summary()` printed, without
/// the tree.
fn write_json_summary(
    result: &compara::CompareResult,
    dest: &str,
    to_stdout: bool,
    held: &std::sync::Arc<compara::output::Held>,
) -> Result<()> {
    let buf = compara::alloc::sized::<u8>(SUMMARY_ROOM, "the JSON summary")?;
    if to_stdout {
        let mut out = FixedBuffer::new(std::io::stdout().lock(), buf);
        return result
            .write_summary(&mut out)
            .and_then(|()| out.write_all(b"\n"))
            .and_then(|()| out.flush())
            .map_err(|e| stdout_failed("the summary ", &e));
    }
    if compara::source::is_remote(dest) {
        let dir = compara::source::TempDir::new("out")?;
        let (summary, _) = compara::report::in_file(&dir, |local| {
            let mut out = FixedBuffer::new(local, buf);
            let written = result.write_summary(&mut out).and_then(|()| out.flush());
            written
                .map(|()| 0)
                .map_err(compara::report::WriteError::Write)
        })?;
        compara::source::upload(summary, dest)?;
        return Ok(());
    }
    let path = Path::new(dest);
    let mut output = compara::output::Output::create(path)?.held_by(Some(held));
    {
        let mut out = FixedBuffer::new(&mut output, buf);
        let written = result.write_summary(&mut out);
        written
            .and_then(|()| out.flush())
            .map_err(|e| compara::output::write_failed(path, &e))?;
    }
    output.commit()
}

/// A writer that gathers small writes in a buffer of fixed size, taken once
/// with a checked allocation, and passes larger ones straight on: it never
/// grows, so serializing through it cannot abort at a heap limit.
struct FixedBuffer<W: Write> {
    sink: W,
    buf: Vec<u8>,
}

impl<W: Write> FixedBuffer<W> {
    fn new(sink: W, buf: Vec<u8>) -> Self {
        Self { sink, buf }
    }

    fn write_out(&mut self) -> std::io::Result<()> {
        if !self.buf.is_empty() {
            self.sink.write_all(&self.buf)?;
            self.buf.clear();
        }
        Ok(())
    }
}

impl<W: Write> Write for FixedBuffer<W> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let room = self.buf.capacity() - self.buf.len();
        if data.len() > room {
            self.write_out()?;
            if data.len() >= self.buf.capacity() {
                self.sink.write_all(data)?;
                return Ok(data.len());
            }
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.write_out()?;
        self.sink.flush()
    }
}

/// `compara env`: what this process sees of the machine, for whoever is
/// working out why a container run behaved as it did.
fn print_env() -> Result<()> {
    let mb = |b: u64| format!("{} MB", b >> 20);
    say!("compara {}", env!("CARGO_PKG_VERSION"))?;
    say!(
        "cloud inputs: {}",
        if cfg!(feature = "cloud") {
            "s3://, gs://, az://, http(s):// (credentials from the environment)"
        } else {
            "no (built without the `cloud` feature)"
        }
    )?;
    for (scheme, source) in compara::source::credential_sources() {
        say!("  {scheme}:// credentials: {source}")?;
    }
    say!(
        "cpus: {}",
        std::thread::available_parallelism().map_or(1, |n| n.get())
    )?;
    match compara::memory::probe() {
        Some(m) => say!(
            "memory: {} limit, {} available",
            mb(m.limit),
            mb(m.available)
        ),
        None => say!("memory: unknown"),
    }?;
    match compara::memory::container_limit() {
        Some(l) => say!("container memory limit: {}", mb(l)),
        None => say!("container memory limit: none"),
    }?;
    match compara::memory::contained() {
        Some(c) => say!(
            "heap limit: {} (from the container's; out of memory is refused, not killed)",
            mb(c)
        ),
        None => say!("heap limit: none set"),
    }?;
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    match compara::memory::heap_limit() {
        None => say!("malloc arenas: one a thread (no heap limit)"),
        Some(limit) => say!(
            "malloc arenas: one a thread for a comparison whose estimated need is at most 1/{} \
             of the heap limit, else one shared by every thread (standard input, URLs, \
             directories of more than {} parts that are not all uncompressed text, and \
             directories of compressed files that do not say what they expand to: one); at \
             {threads} threads with a report, up to {} rows of 20-column CSV in all, at {} \
             bytes a row",
            compara::memory::ROOM_FOR_ARENAS,
            compara::memory::MOST_PARTS,
            comma(compara::memory::most_rows_for_arenas(limit, threads) as i64),
            compara::memory::ENV_ROW_BYTES,
        ),
    }?;
    if compara::memory::contained().is_some() {
        say!(
            "write-behind: files written are handed to the disk as they go, but for a \
             comparison given an arena a thread, whose first bytes written, up to half of the \
             heap limit past {}x its estimated need, are left to the page cache",
            compara::memory::ROOM_FOR_ARENAS,
        )?;
    }
    if let Ok(v) = std::env::var("COMPARA_MEMORY") {
        say!("COMPARA_MEMORY: {v}")?;
    }
    let tmp = std::env::temp_dir();
    let writable = compara::source::temp_dir_writable();
    let free = compara::source::free_space(&tmp)
        .map(|b| format!(", {} free", compara::source::human(b)))
        .unwrap_or_default();
    say!(
        "temp dir: {} ({}{free})",
        tmp.display(),
        if writable {
            "writable"
        } else {
            "NOT writable: set TMPDIR"
        }
    )
}

/// `e` with each input's temporary copy named as the user gave it:
/// `standard input` for `-`, else the file or URL (`eg.gz`), so a message
/// about an empty or binary input points at something they can find.
fn as_given(e: Error, sources: &[&Source]) -> Error {
    sources.iter().fold(e, |e, s| s.explain(e))
}

/// `n rows`, or `1 row`.
fn rows(n: i64) -> String {
    count(n, "row")
}

fn count(n: i64, what: &str) -> String {
    format!("{} {what}{}", comma(n), if n == 1 { "" } else { "s" })
}

/// `1234567` as `1,234,567`.
fn comma(n: i64) -> String {
    let digits = n.unsigned_abs().to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    if n < 0 {
        out.push('-');
    }
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// Prints this process's peak resident set size for the benchmark harness, when
/// it asks.
///
/// Rust has no portable API for it, so this reads `VmHWM` from `/proc`; on a
/// platform without it nothing is printed and the harness records no figure
/// rather than a wrong one.
fn report_peak_rss() {
    if std::env::var_os("COMPARA_PRINT_PEAK_RSS").is_none() {
        return;
    }
    let Ok(status) = fs::read_to_string("/proc/self/status") else {
        return;
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let kb: String = rest.chars().filter(char::is_ascii_digit).collect();
            if !kb.is_empty() {
                tell!("PEAK_RSS_KB {kb}");
            }
            return;
        }
    }
}

/// `compara columns FILE` — the column names, one per line.
///
/// One per line rather than a comma list because that is what a shell wants:
/// the whole point of asking is usually to build a `--key` out of the answer,
/// and `paste -sd,` turns this into one.
fn cmd_columns(argv: &[String]) -> Result<u8> {
    let args = Args::parse(argv)?;
    if args.flag("help") || args.flag("h") {
        print_text(USAGE)?;
        return Ok(0);
    }
    let first = one_file(&args, "columns")?;
    let mut opt = Options::default();
    apply_read_options(&args, &mut opt)?;

    let source = Source::open(first, &Want::footer_only().read_with(&opt))?;
    delimiter_note(&source, &opt);
    let shape = compara::engine::shape(source.path(), &opt).map_err(|e| as_given(e, &[&source]))?;
    // As they are for a program, which looks for one by its bytes.
    let terminal = std::io::IsTerminal::is_terminal(&std::io::stdout());
    for name in &shape.columns {
        if terminal {
            say!("{}", compara::columns::escaped(name))?;
        } else {
            say!("{name}")?;
        }
    }
    // To stderr so the names on stdout stay pipeable on their own.
    let columns = count(shape.columns.len() as i64, "column");
    match shape.rows {
        Some(n) => tell!("{}: {columns}, {}", shape.format, rows(n)),
        None => tell!("{}: {columns} (row count needs a full read)", shape.format),
    }
    Ok(0)
}

/// The one file `columns` or `head` looks at. A second was passed over in
/// silence, so `compara columns a.csv b.csv` answered for `a.csv` alone.
fn one_file<'a>(args: &'a Args, command: &str) -> Result<&'a String> {
    match args.positional.as_slice() {
        [file] => Ok(file),
        [] => Err(Error::new(format!(
            "{command} needs a file: compara {command} data.csv"
        ))),
        many => Err(Error::new(format!(
            "{command} looks at one file, and was given {}: {}",
            many.len(),
            many.join(", ")
        ))),
    }
}

/// `compara head FILE [-n N]` — the first rows, aligned, or `--csv` for a
/// machine.
fn cmd_head(argv: &[String]) -> Result<u8> {
    let args = Args::parse(argv)?;
    if args.flag("help") || args.flag("h") {
        print_text(USAGE)?;
        return Ok(0);
    }
    let first = one_file(&args, "head")?;
    let want = match args.get("rows", Some("n")) {
        Some(text) => text
            .parse::<usize>()
            .map_err(|_| Error::new(format!("--rows must be a whole number, got: {text}")))?,
        None => 10,
    };
    let mut opt = Options::default();
    apply_read_options(&args, &mut opt)?;

    let source = Source::open(first, &Want::head(want).read_with(&opt))?;
    delimiter_note(&source, &opt);
    let (columns, rows) =
        compara::engine::head(source.path(), want, &opt).map_err(|e| as_given(e, &[&source]))?;
    if args.flag("csv") {
        print_lines(|out| {
            write_csv(out, &columns)?;
            rows.iter().try_for_each(|row| write_csv(out, row))
        })?;
        return Ok(0);
    }
    print_table(&columns, &rows)?;
    Ok(0)
}

/// The two flags that change how a file is *read* rather than compared;
/// `--encoding` is checked as `compare` checks it.
fn apply_read_options(args: &Args, opt: &mut Options) -> Result<()> {
    if let Some(v) = args.get("delimiter", None) {
        opt.delimiter = compara::options::parse_delimiter(v)?;
    }
    if let Some(v) = args.get("encoding", None) {
        opt.encoding = v.to_string();
        if let Some(note) = compara::options::encoding_note(v)? {
            tell!("note: {note}");
        }
    }
    Ok(())
}

/// A note when `--delimiter` isn't in a text file's header: every row then
/// reads as one column, and nothing else would say why.
fn delimiter_note(source: &Source, opt: &Options) {
    use std::io::Read;
    let Some(d) = opt.delimiter else { return };
    let mut head = Vec::with_capacity(4096);
    let Ok(file) = compara::source::open_input(source.path()) else {
        return;
    };
    if file.take(64 * 1024).read_to_end(&mut head).is_err() {
        return;
    }
    let line = head.split(|&b| b == b'\n').next().unwrap_or_default();
    let text = String::from_utf8_lossy(line);
    let lead = text.trim_start_matches('\u{feff}').trim_start();
    if lead.is_empty()
        || head.starts_with(b"PAR1")
        || lead.starts_with(['{', '['])
        || text.contains(d)
    {
        return;
    }
    let seen = [',', '\t', ';', '|']
        .into_iter()
        .map(|c| (text.matches(c).count(), c))
        .max()
        .filter(|(n, _)| *n > 0);
    let has = match seen {
        Some((_, c)) => format!("; its header has {c:?} (leave --delimiter out to detect it)"),
        None => String::new(),
    };
    let name = if source.spec() == "-" {
        "standard input"
    } else {
        source.spec()
    };
    tell!(
        "note: --delimiter {d:?} is not in {name}'s header, so each row reads as one column{has}"
    );
}

/// Writes one CSV line, quoting only what has to be quoted: a cell at a time,
/// since the line of a wide table is as long as all its cells.
fn write_csv(out: &mut dyn Write, cells: &[String]) -> std::io::Result<()> {
    for (i, cell) in cells.iter().enumerate() {
        if i > 0 {
            out.write_all(b",")?;
        }
        if !cell.contains([',', '"', '\n', '\r']) {
            out.write_all(cell.as_bytes())?;
            continue;
        }
        out.write_all(b"\"")?;
        for (j, part) in cell.split('"').enumerate() {
            if j > 0 {
                out.write_all(b"\"\"")?;
            }
            out.write_all(part.as_bytes())?;
        }
        out.write_all(b"\"")?;
    }
    out.write_all(b"\n")
}

/// The most characters of a cell that the aligned table shows, so one wide
/// column cannot push the rest off screen.
const CAP: usize = 32;

/// Puts in `shown` what the aligned table shows of `cell`, and answers its
/// characters.
///
/// One row is one line: a line break or a tab inside a value is shown as its
/// escape, or the rows after it no longer line up, and so is any control
/// character, or a terminal would act on it (`--csv` prints the value as it
/// is). A longer cell ends in a marker rather than a silent cut: a preview
/// that quietly shortens a value teaches the wrong thing about the data.
fn clip(cell: &str, shown: &mut String) -> usize {
    shown.clear();
    let (mut count, mut marked) = (0, 0);
    // Whether `c` had room.
    let mut push = |c: char| {
        if count == CAP {
            shown.truncate(marked);
            shown.push('…');
            return false;
        }
        shown.push(c);
        count += 1;
        if count == CAP - 1 {
            marked = shown.len();
        }
        true
    };
    for c in cell.chars() {
        let had_room = if c.is_control() {
            c.escape_default().all(&mut push)
        } else {
            push(c)
        };
        if !had_room {
            return CAP;
        }
    }
    count
}

/// Writes one line of the aligned table, a cell at a time, with no spaces
/// after its last cell that shows anything.
fn write_aligned(
    out: &mut dyn Write,
    cells: &[String],
    width: &[usize],
    shown: &mut String,
) -> std::io::Result<()> {
    let last = cells.iter().rposition(|cell| {
        clip(cell, shown);
        !shown.trim_end().is_empty()
    });
    for (i, cell) in cells.iter().enumerate().take(last.map_or(0, |at| at + 1)) {
        clip(cell, shown);
        if Some(i) == last {
            out.write_all(shown.trim_end().as_bytes())?;
        } else {
            let pad = width.get(i).copied().unwrap_or(0);
            write!(out, "{shown:<pad$}  ")?;
        }
    }
    out.write_all(b"\n")
}

/// Prints an aligned table.
fn print_table(columns: &[String], rows: &[Vec<String>]) -> Result<()> {
    let mut shown = String::with_capacity((CAP + 1) * 4);
    let mut width = compara::alloc::sized(columns.len(), "the width of each column")?;
    width.extend(columns.iter().map(|c| clip(c, &mut shown)));
    for row in rows {
        for (width, cell) in width.iter_mut().zip(row) {
            *width = clip(cell, &mut shown).max(*width);
        }
    }
    print_lines(|out| {
        write_aligned(out, columns, &width, &mut shown)?;
        for (i, &w) in width.iter().enumerate() {
            let gap = if i > 0 { "  " } else { "" };
            write!(out, "{gap}{:-<w$}", "")?;
        }
        out.write_all(b"\n")?;
        rows.iter()
            .try_for_each(|row| write_aligned(out, row, &width, &mut shown))
    })
}

/// Hands `write` a buffered standard output, and flushes it.
fn print_lines(write: impl FnOnce(&mut dyn Write) -> std::io::Result<()>) -> Result<()> {
    let mut out = std::io::BufWriter::with_capacity(32 << 10, std::io::stdout().lock());
    write(&mut out)
        .and_then(|()| out.flush())
        .map_err(|e| stdout_failed("", &e))
}

#[cfg(all(test, unix))]
mod tests {
    /// The signals and dispositions `set_signals` passes are the C library's,
    /// and its `signal` takes and returns a handler as wide as the library's.
    #[test]
    fn the_signal_declaration_is_the_c_library_s() {
        assert_eq!(super::SIGPIPE, libc::SIGPIPE);
        assert_eq!(super::SIGXFSZ, libc::SIGXFSZ);
        assert_eq!(super::SIG_DFL, libc::SIG_DFL);
        assert_eq!(super::SIG_IGN, libc::SIG_IGN);
        assert_eq!(size_of::<usize>(), size_of::<libc::sighandler_t>());
    }
}
