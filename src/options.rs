//! Runtime parameters and engine names.

use serde::Serialize;
use std::fmt;
use std::str::FromStr;

use crate::columns::shown_name;
use crate::error::{Error, Result};

/// Which comparison backend to run.
///
/// [`Engine::Auto`] resolves to the first concrete engine that can run here, in
/// declaration order. Every concrete engine must return identical `counts` and
/// `columns` for the same input; the tests and CI both assert that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    /// Picks the first available concrete engine.
    Auto,
    /// Byte-level: maps the file and indexes it in place, building no string
    /// for a cell unless that cell reaches the report.
    Turbo,
    /// External sort then merge join: bounded memory, spills to disk, size
    /// limited by disk rather than RAM.
    SortMerge,
    /// This project, over the `csv` crate: in-memory, row-oriented.
    Native,
}

impl Engine {
    /// The real backends, in `Auto` preference order.
    pub const CONCRETE: [Engine; 3] = [Engine::Turbo, Engine::SortMerge, Engine::Native];

    /// The name used on the command line and in the report.
    pub fn label(self) -> &'static str {
        match self {
            Engine::Auto => "auto",
            Engine::Turbo => "turbo",
            Engine::SortMerge => "sortmerge",
            Engine::Native => "native",
        }
    }
}

impl FromStr for Engine {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Engine::Auto),
            "turbo" => Ok(Engine::Turbo),
            "sortmerge" => Ok(Engine::SortMerge),
            "native" => Ok(Engine::Native),
            other => Err(Error::new(format!(
                "unknown engine: {}. Choose one of auto, turbo, sortmerge, native",
                shown_name(other, false)
            ))),
        }
    }
}

impl fmt::Display for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

/// How many rows each report section embeds by default. Counts are always exact
/// regardless.
pub const DEFAULT_MAX_ROWS: usize = 50_000;

/// Everything that varies per comparison. Nothing about a specific dataset
/// belongs in the code, so key columns, compared columns and normalisation are
/// all runtime parameters.
///
/// The JSON names are snake_case to match the other implementations, which read
/// and write the same contract.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Options {
    /// The composite key; at least one column is required.
    #[serde(skip)]
    pub key: Vec<String>,
    /// The columns to diff, or `None` for every common non-key column.
    #[serde(skip)]
    pub compare: Option<Vec<String>>,
    /// Columns to skip entirely.
    #[serde(skip)]
    pub ignore: Vec<String>,

    pub trim: bool,
    pub ignore_case: bool,
    /// Read and echoed in the summary, and changes nothing: an empty value
    /// is always absent, and so is one `--trim` empties.
    pub empty_is_null: bool,
    pub tolerance: f64,
    /// Compare a CSV file whose rows hold a value past the header's last
    /// column, without that value, rather than refuse it. Such a row is most
    /// often one whose separator inside a value is not quoted, and then every
    /// value after it stands one column too far to the right.
    pub allow_extra_fields: bool,
    pub max_rows: usize,
    pub delimiter: Option<char>,
    pub encoding: String,
    pub engine: String,
    pub threads: Option<usize>,
    pub export_dir: Option<String>,
    /// The directory `export_dir` names, held open, when it is compara's own
    /// staging directory for an export bound for object storage: the files
    /// are made in it through the directory, not by its name, which anyone
    /// may swap in a shared temporary directory.
    #[serde(skip)]
    pub export_staged: Option<std::sync::Arc<crate::source::WorkDir>>,
    /// Where the export files are left once written, off their names, for
    /// whoever set it to land with [`Held::land`] when the whole run has
    /// succeeded: the command line, which writes the report and the summary
    /// after them. Unset, [`compare`] holds them itself and lands them as it
    /// returns its result, so a run that fails leaves none of them.
    ///
    /// [`Held::land`]: crate::output::Held::land
    /// [`compare`]: crate::engine::compare
    #[serde(skip)]
    pub held: Option<std::sync::Arc<crate::output::Held>>,

    /// How much memory the comparison may count on, in bytes, or `None` to
    /// ask the machine (see [`crate::memory`]). For text it decides whether a
    /// large pair is joined after both files are indexed or inside A's sweep.
    /// For two Parquet files it decides how many columns are decoded at once,
    /// and a pair that needs more than a budget set here even one column at a
    /// time is refused; `turbo`, which decodes every compared column of a
    /// Parquet file, is refused a budget set here that cannot hold them, and
    /// so is a text pair whose key indexes and threads it cannot hold.
    /// What is refused, and the budget a refusal names, depend only on the
    /// inputs, the budget and [`Options::threads`]: each thread counts as the
    /// command line sets the process up under that budget, one malloc arena
    /// for every thread below twice the run's need and an engine's smaller
    /// stack. The comparison's own threads take that smaller stack under a
    /// budget set here in any process; the arenas stay the process's. One
    /// whose threads get an arena each, as glibc gives them unless the
    /// process says otherwise (`MALLOC_ARENA_MAX=1` does), can hold more:
    /// gen-data's 200,000-row Parquet pairs under `auto` at 16 threads, up
    /// to 1.3 times the budget the command line names, and 1.5 times at 32.
    /// [`hold_budgets_as_the_command_line`], called before any thread is
    /// started, sets the process up as the command line does. The rows a
    /// result lists ([`Options::row_lists`]) come on top either way: they are
    /// handed over as strings, 50 to 85 MB for 50,000 changed rows of 20
    /// columns.
    ///
    /// [`hold_budgets_as_the_command_line`]: crate::memory::hold_budgets_as_the_command_line
    #[serde(skip)]
    pub memory: Option<u64>,

    /// Whether the engine materialises the report's rows.
    ///
    /// The counts, the per-column stats and the duplicate-key tallies are the
    /// whole of what a summary needs, and they are exact either way: a section
    /// records how many rows it dropped, so the totals do not depend on any of
    /// them being kept. What this turns off is the rest -- decoding up to
    /// `max_rows` rows per section into `String`s, sorting them, diffing their
    /// cells, and walking every duplicated key to build that section.
    ///
    /// It is `true` by default because a library caller asking for a [`Diff`]
    /// wants the rows in it. The CLI sets it false for `--summary`, which is
    /// the invocation that writes nothing.
    ///
    /// [`Diff`]: crate::contract::Diff
    #[serde(skip)]
    pub row_lists: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            key: Vec::new(),
            compare: None,
            ignore: Vec::new(),
            trim: false,
            ignore_case: false,
            empty_is_null: false,
            tolerance: 0.0,
            allow_extra_fields: false,
            max_rows: DEFAULT_MAX_ROWS,
            delimiter: None,
            encoding: "utf-8".to_string(),
            engine: Engine::Auto.label().to_string(),
            threads: None,
            export_dir: None,
            export_staged: None,
            held: None,
            memory: None,
            row_lists: true,
        }
    }
}

impl Options {
    /// Options for a comparison on the given key, everything else defaulted.
    pub fn with_key<I, S>(key: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Options {
            key: key.into_iter().map(Into::into).collect(),
            ..Options::default()
        }
    }

    /// How many threads a comparison may use in total, `--threads` or the
    /// machine.
    ///
    /// Both files are read at once and each is split further, so this is the
    /// width of the whole run rather than of one file. It lives here rather
    /// than in one engine because every path that spreads work has to agree
    /// with the flag, and they did not: the text engine asked this, and the
    /// columnar Parquet reader asked the machine, so `--threads 1` on a Parquet
    /// pair ran on every core -- which is the one thing that flag is for.
    ///
    /// The report's gzip lanes are counted apart ([`crate::report::lanes_for`]):
    /// the machine's cores, or, under a stated budget, what it has room for up
    /// to `--threads`. Without a budget, `--threads 1` with a report measured
    /// 1.19x cores for them.
    pub fn thread_budget(&self) -> usize {
        self.threads.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        })
    }

    /// Checks the options are usable and normalises the defaults.
    pub fn validate(&mut self) -> Result<()> {
        if self.key.is_empty() {
            return Err(Error::new("at least one key column is required"));
        }
        if !self.tolerance.is_finite() {
            return Err(Error::new(format!(
                "--tolerance must be a finite number, got {}",
                self.tolerance
            )));
        }
        if self.tolerance < 0.0 {
            return Err(Error::new(format!(
                "--tolerance must not be negative, got {}",
                self.tolerance
            )));
        }
        if self.max_rows == 0 {
            return Err(Error::new("--max-rows must be positive, got 0"));
        }
        if self.threads == Some(0) {
            return Err(Error::new("--threads must be positive, got 0"));
        }
        if self.memory == Some(0) {
            return Err(Error::new("--memory must be positive, got 0"));
        }
        if self.encoding.is_empty() {
            self.encoding = "utf-8".to_string();
        }
        if let Some(note) = encoding_note(&self.encoding)? {
            crate::tell!("note: {note}");
            if self.ignore_case {
                crate::tell!(
                    "note: under --encoding {}, --ignore-case takes A to Z alone for letters: \
                     an É and an é in these files are two values",
                    shown_name(&self.encoding, false)
                );
            }
        }
        if self.engine.is_empty() {
            self.engine = Engine::Auto.label().to_string();
        }
        self.engine_name()?;
        self.delimiter_byte()?;
        Ok(())
    }

    /// The requested engine, parsed.
    pub fn engine_name(&self) -> Result<Engine> {
        self.engine.parse()
    }

    /// The forced delimiter as a byte, or `None` when it should be sniffed.
    ///
    /// The CSV readers here are byte-oriented, so a multi-byte delimiter cannot
    /// be honoured; that is rejected rather than silently truncated.
    pub fn delimiter_byte(&self) -> Result<Option<u8>> {
        match self.delimiter {
            None => Ok(None),
            // A quote or a line break is what a delimiter is told apart
            // from: as the delimiter too, no reader here could split a row.
            Some(c @ ('"' | '\n' | '\r')) => Err(Error::input(format!(
                "--delimiter cannot be a quote or a line break, got {c:?}"
            ))),
            Some(c) if c.is_ascii() => Ok(Some(c as u8)),
            Some(c) => Err(Error::new(format!(
                "--delimiter must be an ASCII character, got {c:?}"
            ))),
        }
    }
}

/// `--delimiter`'s value (and a profile's `delimiter`) as the character it
/// names; an empty value leaves the delimiter to be detected.
///
/// A tab cannot be typed into most command lines or a TOML string without an
/// escape the shell or this parser leaves alone, so `\t` and `tab` name it.
/// Anything else longer than one character is refused: taking its first
/// character read `\t` as a backslash and `tab` as the letter t.
pub fn parse_delimiter(value: &str) -> Result<Option<char>> {
    if value == "\\t" || value.eq_ignore_ascii_case("tab") {
        return Ok(Some('\t'));
    }
    let mut chars = value.chars();
    match (chars.next(), chars.next()) {
        (None, _) => Ok(None),
        // Refused here, where it is read, by the rule the readers hold it to:
        // checked only when a file was opened, it came after notes that the
        // delimiter was not in the file's header.
        (Some(c), None) => {
            let probe = Options {
                delimiter: Some(c),
                ..Options::default()
            };
            probe.delimiter_byte()?;
            Ok(Some(c))
        }
        _ => Err(Error::new(format!(
            "--delimiter must be one character, got {} (a tab is --delimiter '\\t')",
            shown_name(value, true)
        ))),
    }
}

/// Splits `"a, b ,c"` into a list; an empty string yields nothing at all.
pub fn parse_list(value: &str) -> Vec<String> {
    listed(value).map(str::to_string).collect()
}

/// [`parse_list`]'s names, for a caller that keeps them with a check.
pub fn listed(value: &str) -> impl Iterator<Item = &str> {
    value.split(',').map(str::trim).filter(|s| !s.is_empty())
}

/// What `--encoding` means here, for a name given: nothing to say for UTF-8,
/// a note for an encoding whose bytes still compare right, and a refusal for
/// one that can't be compared as bytes or isn't an encoding at all.
///
/// Cells are compared as their bytes and shown as UTF-8; no reader decodes
/// another encoding. Latin-1 and the Windows code pages keep every
/// delimiter, quote and newline the byte it is in ASCII, so a pair in one of
/// them compares cell for cell; only the report's text is off. UTF-16 and
/// UTF-32 don't: their commas are two or four bytes.
pub fn encoding_note(name: &str) -> Result<Option<String>> {
    let lower = name.trim().to_ascii_lowercase().replace('_', "-");
    // A profile may give it: what a message repeats is cut to a name's length.
    let name = shown_name(name, false);
    let single_byte = lower.starts_with("iso-8859-")
        || lower.starts_with("iso8859-")
        || lower.starts_with("windows-125")
        || lower.starts_with("cp125")
        || matches!(
            lower.as_str(),
            "latin1" | "latin-1" | "l1" | "cp1252" | "macroman" | "mac-roman" | "koi8-r" | "koi8-u"
        );
    if lower.is_empty() || matches!(lower.as_str(), "utf-8" | "utf8" | "ascii" | "us-ascii") {
        Ok(None)
    } else if single_byte {
        Ok(Some(format!(
            "--encoding {name}: compara compares the bytes of each cell, so the counts are right; \
             values are shown as UTF-8, so the report may show some characters wrongly"
        )))
    } else if lower.starts_with("utf-16")
        || lower.starts_with("utf-32")
        || lower.starts_with("ucs-")
    {
        Err(Error::input(format!(
            "--encoding {name}: compara reads UTF-8 and ASCII-compatible encodings, not {name}; \
             convert the files first (iconv -f {name} -t utf-8)"
        )))
    } else {
        Err(Error::input(format!(
            "--encoding {name}: not an encoding compara knows. It reads UTF-8, and Latin-1 or Windows \
             code-page files compare correctly as bytes"
        )))
    }
}

#[cfg(test)]
mod encoding_tests {
    use super::encoding_note;

    #[test]
    fn encodings_are_read_said_or_refused() {
        for name in ["", "utf-8", "UTF8", "ascii"] {
            assert_eq!(encoding_note(name).unwrap(), None, "{name}");
        }
        // Their bytes compare right: a note, not a refusal.
        for name in ["latin1", "ISO-8859-1", "cp1252", "windows-1252"] {
            assert!(
                encoding_note(name)
                    .unwrap()
                    .unwrap()
                    .contains("counts are right"),
                "{name}"
            );
        }
        for name in ["utf-16", "UTF-16LE", "utf-32"] {
            let err = encoding_note(name).unwrap_err();
            assert!(
                err.is_input() && err.to_string().contains("iconv"),
                "{name}: {err}"
            );
        }
        assert!(
            encoding_note("bogus")
                .unwrap_err()
                .to_string()
                .contains("not an encoding compara knows")
        );
    }
}
