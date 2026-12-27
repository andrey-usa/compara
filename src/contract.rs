//! The result contract.
//!
//! This is the API, and it is shared byte for byte with the Python, TypeScript,
//! Java and Go implementations of this tool: the same JSON, the same report
//! template, so a report from any of them is interchangeable. Add a field rather
//! than reshaping an existing one.
//!
//! A CSV cell is an `Option<String>`: values are read as text with no type
//! inference, and an empty field — quoted or not — is absent rather than a
//! zero-length string.

use serde::ser::{SerializeSeq, SerializeStruct};
use serde::{Serialize, Serializer};

use crate::options::Options;

/// One CSV cell. `None` is an absent value.
pub type Val = Option<String>;

/// The row totals. Always exact, even when the embedded row lists are capped by
/// `max_rows`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub a_rows: i64,
    pub b_rows: i64,
    pub a_keys: i64,
    pub b_keys: i64,
    pub matched: i64,
    pub unchanged: i64,
    pub changed: i64,
    pub added: i64,
    pub removed: i64,
    pub a_dup_keys: i64,
    pub a_dup_rows: i64,
    pub b_dup_keys: i64,
    pub b_dup_rows: i64,
    /// How many of the changed keys are in one of the files more than once.
    /// The rows of such a key are compared as a group, in any order; it counts
    /// once, as changed where they cannot all be paired with an equal row.
    pub changed_dup_keys: i64,
}

/// How one compared column fared across the matched rows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ColumnStat {
    pub name: String,
    pub changed: i64,
    pub blanked: i64,
    pub filled: i64,
}

/// One differing cell of a changed row.
///
/// It serialises as the array `[column_index, a, b]`; changed rows carry these
/// triples rather than whole rows, and keeping the payload sparse is what keeps
/// a large report small.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CellDiff {
    pub column: usize,
    pub a: Val,
    pub b: Val,
}

impl Serialize for CellDiff {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut seq = s.serialize_seq(Some(3))?;
        seq.serialize_element(&self.column)?;
        seq.serialize_element(&self.a)?;
        seq.serialize_element(&self.b)?;
        seq.end()
    }
}

/// One field of an embedded row.
///
/// Rows are heterogeneous: added, removed and duplicate rows hold cell values,
/// a duplicate row ends with its occurrence count, and a changed row ends with
/// the list of differing cells. Untagged, so each variant serialises as the bare
/// JSON the other implementations write.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum Cell {
    Value(Val),
    Count(i64),
    Diffs(Vec<CellDiff>),
}

impl Cell {
    /// The cell's value, for the code paths that know a row holds only values.
    pub fn value(&self) -> Option<&str> {
        match self {
            Cell::Value(v) => v.as_deref(),
            _ => None,
        }
    }
}

/// A capped list of rows plus the header for them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Section {
    pub cols: Vec<String>,
    pub rows: Vec<Vec<Cell>>,
    pub truncated: bool,
}

impl Section {
    /// Caps a row list at `max_rows` and records whether anything was cut.
    pub fn capped(cols: Vec<String>, mut rows: Vec<Vec<Cell>>, max_rows: usize) -> Self {
        let truncated = rows.len() > max_rows;
        rows.truncate(max_rows);
        Section {
            cols,
            rows,
            truncated,
        }
    }

    /// An empty section, for a comparison that produced nothing in this category.
    pub fn empty(cols: Vec<String>) -> Self {
        Section {
            cols,
            rows: Vec::new(),
            truncated: false,
        }
    }
}

/// One of the two compared files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FileMeta {
    pub name: String,
    pub path: String,
    pub size: u64,
}

/// The rows of a CSV file that do not have as many fields as its header.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Uneven {
    /// Rows with fewer: a field that is not there compares as an empty one.
    pub short: u64,
    /// Rows with a value past the last column, which is not compared. They
    /// are refused unless [`Options::allow_extra_fields`] is set.
    pub long: u64,
}

/// What the engine resolved before comparing, and the rows it met that are not
/// as the header says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineMeta {
    pub key: Vec<String>,
    pub compared: Vec<String>,
    pub only_in_a: Vec<String>,
    pub only_in_b: Vec<String>,
    pub a_cols: usize,
    pub b_cols: usize,
    pub a_uneven: Uneven,
    pub b_uneven: Uneven,
}

/// [`EngineMeta`] completed with the run's own facts.
///
/// Serialised flat, because that is the shape the report template and the other
/// implementations read.
#[derive(Debug, Clone)]
pub struct Meta {
    pub engine_meta: EngineMeta,
    pub a: FileMeta,
    pub b: FileMeta,
    pub engine: String,
    pub seconds: f64,
    pub generated: String,
    pub options: Options,
}

impl Serialize for Meta {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let m = &self.engine_meta;
        let mut st = s.serialize_struct("meta", 16)?;
        st.serialize_field("key", &m.key)?;
        st.serialize_field("compared", &m.compared)?;
        st.serialize_field("only_in_a", &m.only_in_a)?;
        st.serialize_field("only_in_b", &m.only_in_b)?;
        st.serialize_field("a_cols", &m.a_cols)?;
        st.serialize_field("b_cols", &m.b_cols)?;
        st.serialize_field("a_short_rows", &m.a_uneven.short)?;
        st.serialize_field("a_long_rows", &m.a_uneven.long)?;
        st.serialize_field("b_short_rows", &m.b_uneven.short)?;
        st.serialize_field("b_long_rows", &m.b_uneven.long)?;
        st.serialize_field("a", &self.a)?;
        st.serialize_field("b", &self.b)?;
        st.serialize_field("engine", &self.engine)?;
        st.serialize_field("seconds", &self.seconds)?;
        st.serialize_field("generated", &self.generated)?;
        st.serialize_field("options", &self.options)?;
        st.end()
    }
}

/// What an engine produces, before the run's own facts are attached.
#[derive(Debug)]
pub struct EngineResult {
    pub meta: EngineMeta,
    pub counts: Counts,
    pub columns: Vec<ColumnStat>,
    pub changed: Section,
    pub added: Section,
    pub removed: Section,
    pub dup_a: Section,
    pub dup_b: Section,
    /// The report's rows still packed, for an engine that kept them that way.
    /// The CLI writes its report from these; [`crate::compare`] ignores them.
    pub packed: Option<crate::engine::sortmerge::PackedReport>,
}

impl EngineResult {
    /// The report's rows still packed, taken out: the engine that built them
    /// has no more use for them once the result is handed on.
    pub fn take_packed(&mut self) -> Option<crate::engine::sortmerge::PackedReport> {
        self.packed.take()
    }
}

/// A finished comparison.
#[derive(Debug, Clone, Serialize)]
pub struct CompareResult {
    pub meta: Meta,
    pub counts: Counts,
    pub columns: Vec<ColumnStat>,
    pub changed: Section,
    pub added: Section,
    pub removed: Section,
    pub dup_a: Section,
    pub dup_b: Section,
}

impl CompareResult {
    /// Whether the two files carry the same data under the options given.
    pub fn identical(&self) -> bool {
        self.counts.changed == 0 && self.counts.added == 0 && self.counts.removed == 0
    }

    /// The subset written by `--json`: everything except the embedded rows.
    pub fn summary(&self) -> serde_json::Value {
        serde_json::json!({
            "meta": self.meta,
            "counts": self.counts,
            "columns": self.columns,
        })
    }

    /// Writes the `--json` summary to `w` as pretty JSON: the same bytes
    /// [`CompareResult::summary`] prints, streamed from the result.
    ///
    /// The `Value` tree above holds a four-key map and a value for every
    /// column: for 100,000 columns that ran a 96 MB heap limit out and
    /// aborted while the tree grew. This borrows every field and
    /// writes it as it is met, so the summary needs no heap of its own.
    pub fn write_summary<W: std::io::Write>(&self, w: W) -> std::io::Result<()> {
        serde_json::to_writer_pretty(w, &Summary(self)).map_err(std::io::Error::from)
    }
}

/// The summary as [`CompareResult::write_summary`] streams it: every field in
/// the order a `serde_json::Value`'s sorted map printed it. The unit test
/// below pins the bytes to `summary()`'s.
struct Summary<'a>(&'a CompareResult);

impl Serialize for Summary<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let r = self.0;
        let mut st = s.serialize_struct("summary", 3)?;
        st.serialize_field("columns", &SummaryColumns(&r.columns))?;
        st.serialize_field("counts", &SummaryCounts::of(&r.counts))?;
        st.serialize_field("meta", &SummaryMeta::of(&r.meta))?;
        st.end()
    }
}

struct SummaryColumns<'a>(&'a [ColumnStat]);

impl Serialize for SummaryColumns<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut seq = s.serialize_seq(Some(self.0.len()))?;
        for c in self.0 {
            seq.serialize_element(&SummaryColumn {
                blanked: c.blanked,
                changed: c.changed,
                filled: c.filled,
                name: &c.name,
            })?;
        }
        seq.end()
    }
}

#[derive(Serialize)]
struct SummaryColumn<'a> {
    blanked: i64,
    changed: i64,
    filled: i64,
    name: &'a str,
}

#[derive(Serialize)]
struct SummaryCounts {
    a_dup_keys: i64,
    a_dup_rows: i64,
    a_keys: i64,
    a_rows: i64,
    added: i64,
    b_dup_keys: i64,
    b_dup_rows: i64,
    b_keys: i64,
    b_rows: i64,
    changed: i64,
    changed_dup_keys: i64,
    matched: i64,
    removed: i64,
    unchanged: i64,
}

impl SummaryCounts {
    fn of(c: &Counts) -> Self {
        Self {
            a_dup_keys: c.a_dup_keys,
            a_dup_rows: c.a_dup_rows,
            a_keys: c.a_keys,
            a_rows: c.a_rows,
            added: c.added,
            b_dup_keys: c.b_dup_keys,
            b_dup_rows: c.b_dup_rows,
            b_keys: c.b_keys,
            b_rows: c.b_rows,
            changed: c.changed,
            changed_dup_keys: c.changed_dup_keys,
            matched: c.matched,
            removed: c.removed,
            unchanged: c.unchanged,
        }
    }
}

#[derive(Serialize)]
struct SummaryFile<'a> {
    name: &'a str,
    path: &'a str,
    size: u64,
}

#[derive(Serialize)]
struct SummaryOptions<'a> {
    allow_extra_fields: bool,
    delimiter: Option<char>,
    empty_is_null: bool,
    encoding: &'a str,
    engine: &'a str,
    export_dir: Option<&'a str>,
    ignore_case: bool,
    max_rows: usize,
    threads: Option<usize>,
    tolerance: f64,
    trim: bool,
}

#[derive(Serialize)]
struct SummaryMeta<'a> {
    a: SummaryFile<'a>,
    a_cols: usize,
    a_long_rows: u64,
    a_short_rows: u64,
    b: SummaryFile<'a>,
    b_cols: usize,
    b_long_rows: u64,
    b_short_rows: u64,
    compared: &'a [String],
    engine: &'a str,
    generated: &'a str,
    key: &'a [String],
    only_in_a: &'a [String],
    only_in_b: &'a [String],
    options: SummaryOptions<'a>,
    seconds: f64,
}

impl<'a> SummaryMeta<'a> {
    fn of(m: &'a Meta) -> Self {
        let e = &m.engine_meta;
        let o = &m.options;
        Self {
            a: SummaryFile {
                name: &m.a.name,
                path: &m.a.path,
                size: m.a.size,
            },
            a_cols: e.a_cols,
            a_long_rows: e.a_uneven.long,
            a_short_rows: e.a_uneven.short,
            b: SummaryFile {
                name: &m.b.name,
                path: &m.b.path,
                size: m.b.size,
            },
            b_cols: e.b_cols,
            b_long_rows: e.b_uneven.long,
            b_short_rows: e.b_uneven.short,
            compared: &e.compared,
            engine: &m.engine,
            generated: &m.generated,
            key: &e.key,
            only_in_a: &e.only_in_a,
            only_in_b: &e.only_in_b,
            options: SummaryOptions {
                allow_extra_fields: o.allow_extra_fields,
                delimiter: o.delimiter,
                empty_is_null: o.empty_is_null,
                encoding: &o.encoding,
                engine: &o.engine,
                export_dir: o.export_dir.as_deref(),
                ignore_case: o.ignore_case,
                max_rows: o.max_rows,
                threads: o.threads,
                tolerance: o.tolerance,
                trim: o.trim,
            },
            seconds: m.seconds,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> CompareResult {
        let options = Options {
            trim: true,
            ignore_case: true,
            empty_is_null: true,
            tolerance: 0.25,
            delimiter: Some(';'),
            encoding: "latin-1".to_string(),
            engine: "sortmerge".to_string(),
            threads: Some(4),
            export_dir: Some("/tmp/out".to_string()),
            ..Options::default()
        };
        CompareResult {
            meta: Meta {
                engine_meta: EngineMeta {
                    key: vec!["id".to_string()],
                    compared: vec!["a".to_string(), "b".to_string()],
                    only_in_a: vec!["left".to_string()],
                    only_in_b: vec![],
                    a_cols: 4,
                    b_cols: 3,
                    a_uneven: Uneven::default(),
                    b_uneven: Uneven { short: 2, long: 1 },
                },
                a: FileMeta {
                    name: "a.csv".into(),
                    path: "data/a.csv".into(),
                    size: 120,
                },
                b: FileMeta {
                    name: "b.csv".into(),
                    path: "data/b.csv".into(),
                    size: 99,
                },
                engine: "sortmerge".into(),
                seconds: 0.125,
                generated: "2026-12-18T00:00:00+00:00".into(),
                options,
            },
            counts: Counts {
                a_rows: 3,
                b_rows: 4,
                a_keys: 3,
                b_keys: 3,
                matched: 2,
                unchanged: 1,
                changed: 1,
                added: 1,
                removed: 1,
                a_dup_keys: 0,
                a_dup_rows: 0,
                b_dup_keys: 0,
                b_dup_rows: 0,
                changed_dup_keys: 0,
            },
            columns: vec![
                ColumnStat {
                    name: "a".into(),
                    changed: 1,
                    blanked: 0,
                    filled: 1,
                },
                ColumnStat {
                    name: "b".into(),
                    changed: 0,
                    blanked: 2,
                    filled: 0,
                },
            ],
            changed: Section::empty(vec!["id".into(), "a".into()]),
            added: Section::empty(vec!["id".into(), "a".into()]),
            removed: Section::empty(vec!["id".into(), "a".into()]),
            dup_a: Section::empty(vec!["id".into()]),
            dup_b: Section::empty(vec!["id".into()]),
        }
    }

    /// `--json` writes the bytes `summary()` printed, without the `Value`
    /// tree: same keys in the same order, same spacing, same numbers.
    #[test]
    fn the_streamed_json_summary_is_byte_for_byte_the_value_it_replaces() {
        let result = sample();
        let value = serde_json::to_string_pretty(&result.summary()).unwrap();
        let mut streamed = Vec::new();
        result.write_summary(&mut streamed).unwrap();
        assert_eq!(String::from_utf8(streamed).unwrap(), value);
    }
}
