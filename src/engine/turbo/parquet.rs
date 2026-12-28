//! Reading Parquet without giving up the representation the engine is built on.
//!
//! Everything else this engine reads is a row of contiguous bytes, so a field is
//! an offset and a length and nothing is copied. Parquet is columnar and has no
//! row at all: the values of one row live in as many column chunks as there are
//! columns, page-compressed, and often as indices into a dictionary. So the
//! pages are decoded once, into an arena, and a field becomes an offset and a
//! length *into that arena* — the same word the CSV and JSON readers produce,
//! and the same join over it.
//!
//! The one thing worth doing well is the dictionary. Where a column is
//! dictionary-encoded — which is most string columns in most files — the
//! dictionary is decoded once and every row's field points *at the dictionary
//! entry*, so a column of ten million rows over a few thousand distinct values
//! costs eight bytes a row and nothing more. That is what makes this reader
//! smaller in memory than reading the equivalent CSV rather than larger.
//!
//! Columns are decoded in parallel, since they share nothing until they are
//! stitched into rows.
//!
//! **How a value becomes text.** This tool compares text — `1.0` and `1` are
//! different unless a tolerance is set — so a typed Parquet value has to be
//! rendered, and the rule is fixed rather than clever: byte arrays are their
//! bytes, booleans are `true` and `false`, integers and decimals are written out
//! in full, floats take their shortest round-trip form, dates are `YYYY-MM-DD`,
//! timestamps ISO 8601 and UUIDs lower-case hex in groups. A Parquet file
//! compares against a CSV of the same data exactly when the CSV spells its values
//! that way.

use std::borrow::Cow;
use std::fmt::{LowerExp, Write as _};
use std::num::NonZeroU64;
use std::ops::Range;
use std::path::Path;
use std::str::FromStr;

use super::Stored;
use super::codec::{Codec, decompress};
use super::encoding::{Hybrid, bit_width, delta_binary_packed};
use super::field::{ABSENT, Field, MAX_FIELD_LEN, TOO_LONG, is_real, pack};
use super::slab::Slab;
use super::thrift::{self, kind};
use crate::alloc::{self, Small};
use crate::columns::{SHOWN_NAME, Typed};
use crate::error::{Error, Result};
use crate::parquet::{
    CHUNK_FIELDS, CHUNK_MARK, COLUMN_FIELDS, ChunkEnd, DECIMAL_FIELDS, FILE_FIELDS, GROUP_FIELDS,
    INTEGER_FIELDS, LISTED, LOGICAL_FIELDS, PageHead, SCHEMA_FIELDS, TIME_FIELDS, length_prefixed,
    read_page_head, schema_name,
};

const MAGIC: &[u8; 4] = b"PAR1";

// ---------------------------------------------------------------------------
// What the footer says
// ---------------------------------------------------------------------------

/// A physical type, as Parquet stores the bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Physical {
    Boolean,
    Int32,
    Int64,
    Int96,
    Float,
    Double,
    ByteArray,
    FixedLen,
}

impl Physical {
    fn from_id(id: i32) -> Result<Physical> {
        Ok(match id {
            0 => Physical::Boolean,
            1 => Physical::Int32,
            2 => Physical::Int64,
            3 => Physical::Int96,
            4 => Physical::Float,
            5 => Physical::Double,
            6 => Physical::ByteArray,
            7 => Physical::FixedLen,
            other => {
                return Err(Error::new(format!(
                    "this Parquet file has a column of physical type {other}, which does not exist"
                )));
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unit {
    Millis,
    Micros,
    Nanos,
}

/// How a value of this column is written out as text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Render {
    /// The bytes are the value: a UTF-8 string, or anything else the file calls
    /// a byte array.
    Text,
    Bool,
    Int {
        signed: bool,
    },
    Float,
    Double,
    Decimal {
        scale: i32,
    },
    Date,
    Time {
        unit: Unit,
    },
    Timestamp {
        unit: Unit,
        utc: bool,
    },
    /// Of 16 fixed bytes, and no other type ([`render_for`]).
    Uuid,
}

impl Render {
    /// What comparing a column read this way goes by, against another file's
    /// text ([`Reader::stored`]).
    fn typed(self) -> Typed {
        match self {
            Render::Int { .. } | Render::Float | Render::Double | Render::Decimal { .. } => {
                Typed::Number
            }
            Render::Date | Render::Time { .. } | Render::Timestamp { .. } => Typed::Instant,
            Render::Text | Render::Bool | Render::Uuid => Typed::Text,
        }
    }

    /// Its number in a mark ([`Own::mark`]).
    fn number(self) -> i64 {
        match self {
            Render::Text => 0,
            Render::Bool => 1,
            Render::Float => 2,
            Render::Double => 3,
            Render::Date => 4,
            Render::Uuid => 5,
            Render::Int { signed } => 6 + i64::from(signed),
            Render::Time { unit } => 8 + unit as i64,
            Render::Timestamp { unit, utc } => 11 + 2 * unit as i64 + i64::from(utc),
            Render::Decimal { scale } => 17 + i64::from(DECIMAL_DIGITS) + i64::from(scale),
        }
    }

    /// The one of number `n`.
    fn numbered(n: i64) -> Option<Render> {
        let unit = |n| match n {
            0 => Unit::Millis,
            1 => Unit::Micros,
            _ => Unit::Nanos,
        };
        let most = i64::from(DECIMAL_DIGITS);
        Some(match n {
            0 => Render::Text,
            1 => Render::Bool,
            2 => Render::Float,
            3 => Render::Double,
            4 => Render::Date,
            5 => Render::Uuid,
            6 | 7 => Render::Int { signed: n == 7 },
            8..=10 => Render::Time { unit: unit(n - 8) },
            11..=16 => Render::Timestamp {
                unit: unit((n - 11) / 2),
                utc: n % 2 == 0,
            },
            _ if (17..=17 + 2 * most).contains(&n) => Render::Decimal {
                scale: (n - 17 - most) as i32,
            },
            _ => return None,
        })
    }
}

/// How a file has a column: in what type its values are stored, how they read,
/// and whether one may be missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Own {
    physical: Physical,
    render: Render,
    /// [`ColumnInfo::type_length`].
    type_length: u32,
    nullable: bool,
}

impl Own {
    /// The mark of a chunk that has its column this way ([`CHUNK_MARK`]): a
    /// secret of this process, which wrote the file it reads one in, and a
    /// number. Any other file's says nothing, or that file would read here as
    /// it does nowhere else.
    pub(crate) fn mark(self) -> [u8; 16] {
        let number = u64::from(self.nullable)
            | (self.physical as u64) << 1
            | (self.render.number() as u64) << 4
            | u64::from(self.type_length) << 12;
        let mut mark = [0; 16];
        mark[..8].copy_from_slice(&Own::secret());
        mark[8..].copy_from_slice(&number.to_le_bytes());
        mark
    }

    pub(crate) fn marked(mark: &[u8]) -> Option<Own> {
        let number = mark.strip_prefix(&Own::secret())?;
        let number = u64::from_le_bytes(number.try_into().ok()?);
        Some(Own {
            physical: Physical::from_id((number >> 1 & 7) as i32).ok()?,
            render: Render::numbered((number >> 4 & 0xFF) as i64)?,
            type_length: u32::try_from(number >> 12).ok()?,
            nullable: number & 1 == 1,
        })
    }

    fn secret() -> [u8; 8] {
        let keys = crate::keyhash::keys();
        crate::keyhash::fold(keys.start, keys.mul).to_le_bytes()
    }

    pub(crate) fn nullable(self) -> bool {
        self.nullable
    }

    fn kind(self) -> ValueKind {
        ValueKind {
            physical: self.physical,
            render: self.render,
            type_length: self.type_length as usize,
        }
    }
}

/// One leaf column of the schema.
#[derive(Clone)]
struct ColumnInfo {
    /// Where the file has its name: left there, since a footer of long names
    /// is most of its bytes, and a reader of the columns' kinds needs none.
    name: Range<usize>,
    physical: Physical,
    render: Render,
    /// Whether a chunk of it is of another kind ([`Chunk::own`]).
    mixed: bool,
    /// Whether a chunk of it has bytes that are no text ([`Span::BYTES`]).
    bytes: bool,
    /// Bytes per value for `FIXED_LEN_BYTE_ARRAY`, 0 for any other type.
    type_length: usize,
    /// One when the column is optional, so a definition level below it is a null.
    max_def_level: u8,
}

/// One column's bytes within one row group.
#[derive(Clone)]
struct Chunk {
    /// The physical type its pages were written in, which is the schema's or
    /// `own`'s.
    physical: Option<Physical>,
    /// How the file it came from has the column, where that is not as the
    /// schema does.
    own: Option<Own>,
    codec: Codec,
    num_values: i64,
    data_page_offset: u64,
    dictionary_page_offset: Option<NonZeroU64>,
    total_compressed_size: i64,
    /// What the chunk's pages expand to, headers included: a bound on the
    /// bytes its text values decode to ([`Reader::need`]).
    total_uncompressed_size: i64,
    /// The encodings the chunk's pages use, a bit each (the footer's list),
    /// with bit 31 for one this reader has no number for.
    encodings: u32,
    span: Span,
}

/// How long the whole numbers of a chunk are by the least and the greatest the
/// footer says it has: the most digits either has, [`Span::NEGATIVE`] beside
/// them where one is, or 0 where it does not say. Numbers, decimals, dates and
/// times are stored so. Of byte arrays, whether they are text by those two
/// ([`Span::BYTES`]). A chunk has one of these, and a wide file many chunks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Span(u8);

impl Span {
    const NEGATIVE: u8 = 0x80;

    /// Of a chunk of byte arrays: the least or the greatest is no UTF-8. Of
    /// bytes that are no text the greatest begins with a high one.
    const BYTES: Span = Span(Span::NEGATIVE);

    /// The least and the greatest as a chunk of type `physical` stores them.
    fn of(physical: Physical, least: &[u8], greatest: &[u8]) -> Span {
        if physical == Physical::ByteArray {
            // One cut short within a character may be the start of a text.
            let text = |stored| match std::str::from_utf8(stored) {
                Ok(_) => true,
                Err(e) => e.error_len().is_none(),
            };
            return match text(least) && text(greatest) {
                true => Span::default(),
                false => Span::BYTES,
            };
        }
        let value = |stored: &[u8]| {
            Some(match physical {
                Physical::Int32 => i128::from(i32::from_le_bytes(stored.try_into().ok()?)),
                Physical::Int64 => i128::from(i64::from_le_bytes(stored.try_into().ok()?)),
                Physical::FixedLen if (1..=size_of::<i128>()).contains(&stored.len()) => {
                    big_endian(stored)
                }
                _ => return None,
            })
        };
        let (Some(least), Some(greatest)) = (value(least), value(greatest)) else {
            return Span::default();
        };
        // Told the wrong way round, they tell nothing.
        if least > greatest {
            return Span::default();
        }
        let digits = least.unsigned_abs().max(greatest.unsigned_abs());
        let digits = digits.checked_ilog10().unwrap_or(0) as u8 + 1;
        Span(digits | if least < 0 { Span::NEGATIVE } else { 0 })
    }

    /// The most bytes any of its values is written in as `render` has them.
    fn widest(self, render: Render) -> Option<u64> {
        let negative = self.0 & Span::NEGATIVE != 0;
        let digits = u64::from(self.0 & !Span::NEGATIVE);
        if digits == 0 {
            return None;
        }
        let sign = u64::from(negative);
        // The digits of ten thousand days, or as many seconds, and more: years
        // of four digits, 1696 to 4707, on either side of 1970.
        let dated = |most: u64| digits <= most - sign;
        match render {
            // Past 2^63 an unsigned value has the bits of a negative one.
            Render::Int { signed: false } if negative => None,
            Render::Int { .. } => Some(digits + sign),
            Render::Decimal { scale } => Some(match u64::try_from(scale) {
                Ok(0) => digits + sign,
                // A zero at the least before the point.
                Ok(scale) => digits.max(scale + 1) + 1 + sign,
                Err(_) => digits + u64::from(scale.unsigned_abs()) + sign,
            }),
            Render::Date if dated(6) => Some(10),
            Render::Timestamp { unit, utc } => {
                let places = u64::from(per_second(unit).ilog10());
                dated(11 + places).then_some(19 + 1 + places + u64::from(utc))
            }
            _ => None,
        }
    }
}

struct RowGroup {
    num_rows: usize,
    /// What its chunks' pages expand to, or the text they decode to where a
    /// value is kept as what it adds to the one before ([`Reader::figures`]).
    decoded: u64,
    chunks: Vec<Chunk>,
}

/// An open Parquet file: mapped, with its footer read.
pub(super) struct Reader {
    slab: Slab,
    /// The file, as its errors name it.
    path: String,
    columns: Vec<ColumnInfo>,
    row_groups: Vec<RowGroup>,
    rows: usize,
}

/// Whether a file is Parquet, by its magic rather than by its name. A file
/// called `.parquet` that is really a CSV should be read as a CSV, and one
/// called anything else that is really Parquet should still work.
pub(super) fn looks_like_parquet(data: &[u8]) -> bool {
    data.len() >= 12 && &data[..4] == MAGIC && &data[data.len() - 4..] == MAGIC
}

/// What one column holds, as the columnar path (`pqdiff`) needs to know it: how
/// its values are stored and how each reads as text. A column of the same kind
/// in both files can be compared value by value, without rendering a row, and
/// [`ValueKind::write`] renders the cells a report shows by this reader's rule
/// -- so the columnar path and this one give the same answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ValueKind {
    physical: Physical,
    render: Render,
    type_length: usize,
}

/// What the footer says of a column's values.
#[derive(Clone, Copy)]
pub(crate) struct Values {
    /// How they are stored, and none where the column's chunks are of several
    /// kinds.
    pub(crate) kind: Option<ValueKind>,
    /// Whether they are byte arrays, and some seen to be no text.
    pub(crate) bytes: bool,
}

/// What the footer says of every leaf column, in schema order. `data` is the
/// whole file.
pub(crate) fn values(data: &[u8]) -> Result<Vec<Values>> {
    if !looks_like_parquet(data) {
        return Err(Error::new("not a Parquet file"));
    }
    let end = data.len();
    let footer_len =
        u32::from_le_bytes(data[end - 8..end - 4].try_into().expect("four bytes")) as usize;
    let from = end
        .checked_sub(8 + footer_len)
        .ok_or_else(|| Error::new("the Parquet footer is longer than the file"))?;
    // The row groups are held to the schema one at a time and not kept: in a
    // footer of many they are most of what reading it takes.
    let (mut columns, mut held) = (Vec::new(), 0usize);
    let (schema, rows) = read_footer(data, from..end - 8, &mut None, |schema, group| {
        if columns.is_empty() {
            columns = leaf_columns(schema, data)?;
        }
        held = held.saturating_add(group.num_rows);
        group.fits(&mut columns, data)
    })?;
    if columns.is_empty() {
        columns = leaf_columns(&schema, data)?;
    }
    rows_agree(rows, held)?;
    let mut values = alloc::sized(columns.len(), LISTED)?;
    values.extend(columns.iter().map(|c| Values {
        kind: (!c.mixed).then_some(c.own().kind()),
        bytes: c.bytes,
    }));
    Ok(values)
}

/// How a file joined to others has each of its columns, from the schema in its
/// footer. `name` is the file's, for an error.
pub(crate) fn owned(schema: &[u8], name: &str) -> Result<Vec<Own>> {
    let mut r = thrift::Reader::within(schema, 0..schema.len());
    let columns = read_schema(&mut r).and_then(|read| leaf_columns(&read, schema));
    let columns = columns.map_err(|e| e.context(format!("{name}: ")))?;
    let mut owned = alloc::sized(columns.len(), LISTED)?;
    owned.extend(columns.iter().map(ColumnInfo::own));
    Ok(owned)
}

impl ColumnInfo {
    /// How the schema has it.
    fn own(&self) -> Own {
        Own {
            physical: self.physical,
            render: self.render,
            type_length: self.type_length as u32,
            nullable: self.max_def_level > 0,
        }
    }
}

impl ValueKind {
    /// A byte array read as text, or a fixed-length value that is and is longer
    /// than a word: the value is its bytes.
    pub(crate) fn is_text(self) -> bool {
        let sliced = match self.physical {
            Physical::ByteArray => true,
            Physical::FixedLen => self.type_length > size_of::<u64>(),
            _ => false,
        };
        sliced && self.render == Render::Text
    }

    /// Whether the value fits a word: a boolean, an integer, a float, or a
    /// decimal of up to eight bytes. These are what the columnar path keeps as
    /// one `u64` per row.
    pub(crate) fn is_word(self) -> bool {
        match self.physical {
            Physical::Boolean
            | Physical::Int32
            | Physical::Int64
            | Physical::Float
            | Physical::Double => true,
            Physical::FixedLen => {
                matches!(self.render, Render::Decimal { .. }) && (1..=8).contains(&self.type_length)
            }
            Physical::Int96 | Physical::ByteArray => false,
        }
    }

    /// A UUID, whose 16 bytes the columnar path keeps and compares as they
    /// are: two are the same exactly when their texts are, whatever the
    /// options, and in the same order.
    pub(crate) fn is_uuid(self) -> bool {
        self.render == Render::Uuid
    }

    /// A decimal of more bytes than a word has, all of one length, no more of
    /// them than are read ([`write_wide_decimal`]). The columnar path keeps the
    /// bytes: two of one scale are the same number exactly when they are the
    /// same bytes.
    pub(crate) fn is_long_decimal(self) -> bool {
        self.physical == Physical::FixedLen
            && matches!(self.render, Render::Decimal { .. })
            && (size_of::<u64>() + 1..=DECIMAL_BYTES).contains(&self.type_length)
    }

    /// Writes a value that is no text out as text, as [`plain`] would have.
    /// `stored` is what the columnar reader keeps: of a UUID and of a long
    /// decimal the bytes, of any other the eight of a word: an INT32
    /// sign-extended, an INT64 as it is, a float as its bits, a boolean as 0 or
    /// 1, a fixed-length decimal as its unscaled value sign-extended.
    pub(crate) fn write(self, stored: &[u8], out: &mut Vec<u8>) {
        match self.render {
            Render::Uuid => {
                return write_uuid(out, stored.try_into().expect("a UUID's 16 bytes"));
            }
            Render::Decimal { scale } if self.is_long_decimal() => {
                return write_long_decimal(out, stored, scale)
                    .expect("no more bytes than are read");
            }
            _ => {}
        }
        let raw = u64::from_le_bytes(stored.try_into().expect("a word"));
        match self.physical {
            Physical::Boolean => out.extend_from_slice(if raw != 0 { b"true" } else { b"false" }),
            Physical::Int32 => {
                let v = raw as i64 as i32;
                match self.render {
                    Render::Date => write_date(out, v as i64),
                    render => write_number(out, int32(v, render), render),
                }
            }
            Physical::Int64 | Physical::FixedLen => write_number(out, raw as i64, self.render),
            Physical::Float => write_float(out, f32::from_bits(raw as u32)),
            Physical::Double => write_float(out, f64::from_bits(raw)),
            Physical::Int96 | Physical::ByteArray => {}
        }
    }

    /// What a time or a UUID is written in, a year of four digits taken, a long
    /// decimal of all its digits, and bytes of a fixed length, which a hash is
    /// as a rule: of random ones half are no ASCII, and each of those is written
    /// as a character of three bytes at the most. No other value's text is
    /// longer than the columnar path takes a word's or its bytes' to be, but
    /// that of byte arrays that are no text ([`Values::bytes`]). 0 for those.
    pub(crate) fn written_mostly(self) -> usize {
        let fraction = |unit| match unit {
            Unit::Millis => 4,
            Unit::Micros => 7,
            Unit::Nanos => 10,
        };
        match self.render {
            Render::Uuid => UUID_TEXT,
            Render::Time { unit } => 8 + fraction(unit),
            Render::Timestamp { unit, utc } => 19 + fraction(unit) + usize::from(utc),
            Render::Decimal { .. } if self.is_long_decimal() => self.written_most(),
            Render::Text if self.physical == Physical::FixedLen => self.type_length * 2,
            _ => 0,
        }
    }

    /// The most bytes [`ValueKind::write`] writes a value in.
    pub(crate) fn written_most(self) -> usize {
        match (self.physical, self.render) {
            (Physical::Boolean, _) => 5,
            (Physical::Float | Physical::Double, _) => 26,
            (_, Render::Decimal { scale }) if self.is_long_decimal() => {
                decimal_digits(self.type_length) + 3 + scale.unsigned_abs() as usize
            }
            // Nineteen digits, a sign and a point, or the zeros a scale adds.
            (_, Render::Decimal { scale }) => 22 + scale.unsigned_abs() as usize,
            (_, Render::Timestamp { .. }) => 40,
            (_, Render::Date | Render::Time { .. }) => 26,
            (_, Render::Uuid) => UUID_TEXT,
            _ => 20,
        }
    }
}

impl Reader {
    pub(super) fn open(path: &Path) -> Result<Reader> {
        let slab = Slab::map(path)?;
        let data = slab.data();
        if !looks_like_parquet(data) {
            return Err(Error::new(format!(
                "{} does not begin and end with a Parquet magic number",
                path.display()
            )));
        }
        let end = data.len();
        let footer_len =
            u32::from_le_bytes(data[end - 8..end - 4].try_into().expect("four bytes")) as usize;
        let from = end.checked_sub(8 + footer_len).ok_or_else(|| {
            Error::new(format!(
                "{}'s footer is longer than the file",
                path.display()
            ))
        })?;
        // The footer's refusals say "this Parquet file": which one, said first.
        let (columns, row_groups, rows) = read_metadata(data, from..end - 8)
            .map_err(|e| e.context(format!("{}: ", path.display())))?;
        Ok(Reader {
            slab,
            path: path.display().to_string(),
            columns,
            row_groups,
            rows,
        })
    }

    /// The column names, in schema order: this file's header.
    pub(super) fn column_names(&self) -> Result<Vec<String>> {
        let long = self.columns.iter().map(|c| c.name.len()).sum::<usize>() > Small::BLOCK / 4;
        let mut room = long.then(|| Small::new(LISTED));
        let mut names = alloc::sized(self.columns.len(), LISTED)?;
        for c in &self.columns {
            if let Some(room) = &mut room {
                room.take(c.name.len())?;
            }
            names.push(schema_name(self.stored_name(c))?);
        }
        Ok(names)
    }

    /// A column's name as the file has it, which need not be UTF-8.
    fn stored_name(&self, column: &ColumnInfo) -> &[u8] {
        &self.slab.data()[column.name.clone()]
    }

    /// The first column that [`Reader::column_names`] calls `name`.
    fn leaf(&self, name: &str) -> Option<usize> {
        let (data, wanted) = (self.slab.data(), name.as_bytes());
        // Only a name that is not UTF-8 differs from what the file has.
        if !name.contains(char::REPLACEMENT_CHARACTER) {
            return self
                .columns
                .iter()
                .position(|c| data[c.name.clone()] == *wanted);
        }
        self.columns
            .iter()
            .position(|c| String::from_utf8_lossy(self.stored_name(c)) == name)
    }

    /// [`Reader::leaf`] of each of `wanted`. A search of every name for each is
    /// the square of a wide table's width, so past a few the names are put in
    /// order once and each is found by halves, as [`crate::columns::places`]
    /// finds them.
    fn leaves(&self, wanted: &[Option<&str>]) -> Result<Vec<Option<usize>>> {
        const FEW: usize = 8;
        let mut leaves = alloc::sized(wanted.len(), alloc::COLUMN_LOOKUP)?;
        if wanted.len() <= FEW {
            leaves.extend(wanted.iter().map(|name| self.leaf((*name)?)));
            return Ok(leaves);
        }
        // A name that is not UTF-8 is found by what it reads as; any other is
        // what the file has, and bytes alone tell those apart.
        let marked = |name: &&str| name.contains(char::REPLACEMENT_CHARACTER);
        let as_read = wanted.iter().flatten().any(marked);
        let stored = |leaf: usize| self.stored_name(&self.columns[leaf]);
        let cmp = |name: &[u8], other: &[u8]| match as_read {
            true => Self::read_as(name).cmp(Self::read_as(other)),
            false => name.cmp(other),
        };
        let mut order: Vec<usize> = alloc::sized(self.columns.len(), alloc::COLUMN_LOOKUP)?;
        order.extend(0..self.columns.len());
        // Equal names stay in the schema's order, so the first is found.
        order.sort_unstable_by(|&x, &y| cmp(stored(x), stored(y)).then(x.cmp(&y)));
        leaves.extend(wanted.iter().map(|name| {
            let name = (*name)?.as_bytes();
            let at = order.partition_point(|&leaf| cmp(stored(leaf), name).is_lt());
            let found = order.get(at).copied();
            found.filter(|&leaf| cmp(stored(leaf), name).is_eq())
        }));
        Ok(leaves)
    }

    /// The bytes of `name` as [`schema_name`] reads it, without a copy.
    fn read_as(name: &[u8]) -> impl Iterator<Item = u8> {
        name.utf8_chunks().flat_map(|chunk| {
            let damaged = !chunk.invalid().is_empty();
            let mark = if damaged { "\u{FFFD}" } else { "" };
            chunk.valid().bytes().chain(mark.bytes())
        })
    }

    pub(super) fn rows(&self) -> usize {
        self.rows
    }

    /// The file as [`crate::memory::estimated_need`] has it from its footer
    /// ([`crate::parquet::figures`]): its rows, its columns, and what every
    /// column's pages expand to, or the text they decode to where a value is
    /// kept as what it adds to the one before.
    pub(super) fn figures(&self) -> crate::memory::Input {
        let expanded = (self.row_groups.iter()).fold(0u64, |sum, g| sum.saturating_add(g.decoded));
        crate::memory::Input::Parquet {
            rows: self.rows as u64,
            columns: self.columns.len() as u64,
            bytes: expanded,
        }
    }

    /// What the columns at `places` hold, for comparing them with another
    /// file's text: their typed values are rendered in one canonical spelling
    /// (see the module notes), so only their value can be compared. Row group
    /// by row group where a column is mixed: the text one file has is not a
    /// number because the next file has numbers there.
    pub(super) fn stored(&self, places: &[Option<usize>]) -> Result<Stored> {
        let typed = |place: &Option<usize>, group: Option<&RowGroup>| {
            place.map_or(Typed::Text, |leaf| {
                let own = group.and_then(|group| group.chunks[leaf].own);
                own.map_or(self.columns[leaf].render, |own| own.render)
                    .typed()
            })
        };
        let first = self.row_groups.first();
        let mut stored = Stored::new(places.len(), places.iter().map(|p| typed(p, first)))?;
        if (places.iter().flatten()).any(|&leaf| self.columns[leaf].mixed) {
            let mut from = 0u64;
            for group in &self.row_groups {
                stored.run(from, places.iter().map(|p| typed(p, Some(group))))?;
                from = from.saturating_add(group.num_rows as u64);
            }
        }
        Ok(stored)
    }

    /// Column `leaf` as a chunk of it has it.
    fn info(&self, leaf: usize, chunk: &Chunk) -> ColumnInfo {
        let column = self.columns[leaf].clone();
        let Some(own) = chunk.own else {
            return column;
        };
        ColumnInfo {
            physical: own.physical,
            render: own.render,
            type_length: own.type_length as usize,
            max_def_level: u8::from(own.nullable),
            ..column
        }
    }

    /// What [`Reader::project`] of `wanted` holds, from the footer and the
    /// page headers, so a budget it cannot keep to is refused before a page
    /// is decoded.
    ///
    /// Every cell is a field word, eight bytes, row-major, and every value
    /// that is not a dictionary index is its text in the arena. Text values
    /// are no more than the pages they come from expand to, less the length
    /// before each where the page says how many there are; a typed value is
    /// no more than its widest rendering. The one encoding that can outgrow
    /// both, a prefix-shared byte array, has its lengths read
    /// ([`Reader::shared_text`]), for which a page is expanded to at most
    /// `most` bytes.
    ///
    /// Beside those, a column in flight has a field a row of its own, and the
    /// page it is read from is there, expanded, until its values are in the
    /// arena: a writer that looks at a page's size every thousand rows makes
    /// a page of 50 MB of rows of 50 KB. One column at a time is read into the
    /// file's arena itself; each one more has an arena of its own, there twice
    /// as it is folded into the file's.
    ///
    /// `leaves[i]` is the schema column that fills slot `i`, as
    /// [`crate::columns::places`] finds it in [`Reader::column_names`];
    /// `None` leaves the slot absent.
    pub(super) fn need(&self, leaves: &[Option<usize>], most: u64) -> Result<Need> {
        let rows = self.rows as u64;
        let fields = rows
            .saturating_mul(leaves.len() as u64)
            .saturating_mul(FIELD_BYTES);
        let mut text = alloc::sized(leaves.len(), alloc::COLUMN_LOOKUP)?;
        let mut all = Size::default();
        // The most that is there while a column is read, the text before it
        // too; and of one column, the longest text and the largest page.
        let (mut first, mut widest, mut page) = (0u64, 0u64, 0u64);
        for leaf in leaves {
            let size = leaf.map_or(Size::default(), |leaf| self.size(leaf, most));
            first = first.max(
                all.bound
                    .saturating_add(size.bound)
                    .saturating_add(size.page),
            );
            all.sure = all.sure.max(all.exact.saturating_add(size.sure));
            all.bound = all.bound.saturating_add(size.bound);
            all.exact = all.exact.saturating_add(size.exact);
            widest = widest.max(size.bound);
            page = page.max(size.page);
            text.push(if size.text { size.bound } else { 0 });
        }
        let own = rows.saturating_mul(FIELD_BYTES);
        Ok(Need {
            held: fields.saturating_add(all.bound),
            least: fields.saturating_add(all.exact),
            first: own.saturating_add(first.saturating_sub(all.bound)),
            least_first: own.saturating_add(all.sure.saturating_sub(all.exact)),
            per_column: own.saturating_add(widest).saturating_add(page),
            text,
        })
    }

    /// What the pages of column `leaf` expand to, by the footer.
    fn expanded(&self, leaf: usize) -> u64 {
        self.row_groups.iter().fold(0, |sum, g| {
            sum.saturating_add(g.chunks[leaf].total_uncompressed_size.max(0) as u64)
        })
    }

    /// What reading column `leaf` takes ([`Size`]), every row group of it.
    fn size(&self, leaf: usize, most: u64) -> Size {
        let mut size = Size::default();
        for group in &self.row_groups {
            self.add_chunk(&mut size, group, leaf, false, most);
        }
        size
    }

    /// About how many bytes the text of `leaves`' values comes to, a
    /// dictionary's entries as often as they are used: what rows copied out
    /// of the arena take, where [`Reader::need`] counts the arena. `most` as
    /// there.
    pub(super) fn text(&self, leaves: &[Option<usize>], most: u64) -> u64 {
        let mut all = Size::default();
        for &leaf in leaves.iter().flatten() {
            for group in &self.row_groups {
                self.add_chunk(&mut all, group, leaf, true, most);
            }
        }
        all.bound
    }

    /// Decodes the wanted columns into row-major field words and the arena they
    /// point into. `wanted[i]` is the name whose values belong in slot `i`; a name
    /// this file does not have leaves that slot absent in every row.
    ///
    /// Columns are decoded a wave at a time — as many at once as there are
    /// threads — and each wave is folded into the output before the next starts.
    /// Decoding all of them first and stitching afterwards holds two copies of
    /// every field word at the peak, which at ten million rows over nineteen
    /// columns is 1.5 GB per file for nothing.
    ///
    /// `limit` caps the rows decoded, for a preview that must not pay for the
    /// file: pass `usize::MAX` for the whole thing. Decoding stops on a page
    /// boundary at or past the limit, so a ten-row preview of a four-gigabyte
    /// file reads one page per column rather than all of them.
    ///
    /// `room`, under a stated budget, is what this file's decode may hold at
    /// most ([`super::Room`]): each block is counted before it is taken
    /// ([`Arena`]), so a decode that needs more is refused while it holds no
    /// more. There a wave's first column is read into the file's arena, not
    /// into one of its own that is then copied: a long text column is most of
    /// what the file holds, and was held twice.
    pub(super) fn project(
        &self,
        wanted: &[Option<&str>],
        threads: usize,
        limit: usize,
        room: Option<&super::Room>,
    ) -> Result<(Vec<Field>, Vec<u8>)> {
        self.projected(wanted, threads, limit, room)
            .map_err(|e| self.named(e))
    }

    /// `e` with this file's name before it, where it says nothing of which of
    /// the two files is wrong. Memory that could not be had is neither's fault.
    fn named(&self, e: Error) -> Error {
        if e.is_out_of_memory() || e.mentions(&self.path) {
            e
        } else {
            e.context(format!("{}: ", self.path))
        }
    }

    fn projected(
        &self,
        wanted: &[Option<&str>],
        threads: usize,
        limit: usize,
        room: Option<&super::Room>,
    ) -> Result<(Vec<Field>, Vec<u8>)> {
        let width = wanted.len();
        let rows = self.rows.min(limit);
        let mut jobs: Vec<(usize, usize)> = alloc::sized(width, alloc::COLUMN_LOOKUP)?;
        let leaves = self.leaves(wanted)?;
        jobs.extend((leaves.iter().enumerate()).filter_map(|(slot, leaf)| Some((slot, (*leaf)?))));
        drop(leaves);

        let mut fields = alloc::filled(ABSENT, rows.saturating_mul(width), "one field per cell")?;
        let mut arena: Vec<u8> = Vec::new();
        let ways = threads.clamp(1, jobs.len().max(1));

        let mut rest = &jobs[..];
        while !rest.is_empty() {
            let mut wave = &rest[..ways.min(rest.len())];
            // One column at a time, on this thread, where a wave of them is
            // not a thread's work: a table of 10,000 columns and 100 rows
            // started a thread for each.
            let work = (wave.iter()).fold(0u64, |sum, &(_, leaf)| {
                sum.saturating_add(self.expanded(leaf))
            });
            if work < crate::parallel::OWN_THREAD {
                wave = &wave[..1];
            }
            rest = &rest[wave.len()..];
            let mut decoded: Vec<Result<Decoded>> = Vec::with_capacity(wave.len());
            let held = (fields.capacity() as u64).saturating_mul(FIELD_BYTES);
            let before = arena.len() as u64;
            let mine = match room {
                Some(_) => std::mem::take(&mut arena),
                None => Vec::new(),
            };
            // Column `i` of the wave, read into `bytes`, as `room` bounds it.
            let bounded = |i: usize, bytes: Vec<u8>| {
                let limited = room.map(|room| Limit {
                    room,
                    path: &self.path,
                    held: held.saturating_add(if i == 0 { 0 } else { before }),
                    beside: 0,
                });
                let mut arena = Arena {
                    from: bytes.len(),
                    bytes,
                    limit: limited,
                };
                let (slot, leaf) = wave[i];
                let text = room.map_or(0, |room| room.text[slot]);
                let fields = self.decode_column(leaf, limit, text, &mut arena)?;
                let arena = arena.bytes;
                Ok(Decoded { fields, arena })
            };
            let one = |i: usize| bounded(i, Vec::new());
            std::thread::scope(|scope| {
                let handles: Vec<_> = (1..wave.len())
                    .map(|i| crate::parallel::spawn_at(scope, &one, i))
                    .collect();
                decoded.push(bounded(0, mine));
                for handle in handles {
                    decoded.push(
                        handle.join().unwrap_or_else(|_| {
                            Err(Error::new("a Parquet column decoder panicked"))
                        }),
                    );
                }
            });

            let mut columns: Vec<Decoded> = Vec::with_capacity(wave.len());
            for column in decoded {
                columns.push(column?);
            }
            // The wave's bytes join the arena in one exact step, and the first
            // column's are moved rather than copied while the arena is empty.
            // Under a budget the first column's hold the file's before them.
            // Grown a column at a time the arena doubled, so its last growth
            // could ask for as much again as it held, and could not refuse.
            // With waves to come it takes an eighth more, where there is room:
            // in one of thousands of columns every step may move all of it.
            let moved = arena.is_empty() && !columns.is_empty();
            if moved {
                arena = std::mem::take(&mut columns[0].arena);
            }
            let more = columns.iter().map(|c| c.arena.len()).sum();
            let ahead = arena.len() / 8;
            if !rest.is_empty() && more < ahead && arena.capacity() - arena.len() < more {
                let len = arena.len();
                let had = || arena.try_reserve_exact(ahead).is_ok();
                crate::memory::beside_promises(len + ahead, had);
            }
            alloc::grow(&mut arena, more, "the decoded values of a Parquet file")?;

            // The offset is the low bits of the word, so moving a column's bytes
            // into the file's one arena is an addition -- and only the two
            // sentinels have to be left alone.
            let mut placed: Vec<(usize, Vec<Field>, u64)> = Vec::with_capacity(columns.len());
            for (i, (&(slot, _), column)) in wave.iter().zip(columns).enumerate() {
                let base = if moved && i == 0 {
                    0
                } else {
                    arena.len() as u64
                };
                arena.extend_from_slice(&column.arena);
                placed.push((slot, column.fields, base));
            }
            // A block of rows takes every column of the wave before the next
            // block is begun: a column at a time over all of the rows, each
            // cache line of them came and went once a column. One column alone
            // is written in one go.
            let block = match placed.len() {
                0 | 1 => rows.max(1),
                _ => (ROWS_AT_ONCE / size_of::<Field>() / width).max(16),
            };
            for (b, part) in fields.chunks_mut((block * width).max(1)).enumerate() {
                for (slot, column, base) in &placed {
                    // A limited decode stops on a page boundary, so a column
                    // can hold more rows than are wanted, and fewer only if
                    // the file itself does.
                    let column = column.get(b * block..).unwrap_or_default();
                    place(part, width, *slot, column, *base);
                }
            }
        }
        // What the last column's text left of the room taken for it goes back.
        arena.shrink_to_fit();
        Ok((fields, arena))
    }
}

/// The bytes of rows that a wave of columns is written to at a time: a share of
/// a core's own cache. Timed on 1M rows, `turbo` at 16 threads on 4 cores: 40
/// columns took 28% less than a column at a time over all of the rows, 10 took
/// 17% less; from 32 KB to 1 MB the size made no difference.
const ROWS_AT_ONCE: usize = 256 << 10;

/// Writes a column's fields to `slot` of each row of `fields`, which are
/// `width` wide, with the offset in each moved up by `base`. Out of line: the
/// loop runs once a cell, and what is around it cost it registers.
#[inline(never)]
fn place(fields: &mut [Field], width: usize, slot: usize, column: &[Field], base: u64) {
    for (row, &f) in fields.chunks_exact_mut(width).zip(column) {
        row[slot] = if is_real(f) { f + base } else { f };
    }
}

/// What decoding some columns of a file holds ([`Reader::need`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Need {
    /// From the decode to the end of the join: the field words and the arena.
    pub(super) held: u64,
    /// What the decode holds for certain: the field words, and the text of
    /// the values whose pages say exactly how long they are (a dictionary of
    /// text, plain pages of a text column with no nulls, prefix-shared text).
    /// Never more than the decode holds, so a budget under it is one the run
    /// cannot keep to.
    pub(super) least: u64,
    /// On top of `held`, the most that is there with one column decoded at a
    /// time: its fields, and a page before all of the text is there.
    first: u64,
    /// On top of `least`, what is there for certain with one column decoded
    /// at a time: the two are never more than `held` and `first`.
    pub(super) least_first: u64,
    /// On top of those for each column more decoded at once.
    per_column: u64,
    /// At most how many bytes each slot's column of text has, and 0 for a
    /// typed one: at their widest its values are several times what they are.
    pub(super) text: Vec<u64>,
}

impl Need {
    /// On top of `held`, the most that is there with `lanes` columns decoded
    /// at once.
    pub(super) fn beside(&self, lanes: u64) -> u64 {
        self.first
            .saturating_add(self.per_column.saturating_mul(lanes.saturating_sub(1)))
    }
}

/// What reading a column takes ([`Reader::size`]).
#[derive(Clone, Copy, Debug, Default)]
struct Size {
    /// At most how many bytes its text takes in the arena, and how many of
    /// those are certain.
    bound: u64,
    exact: u64,
    /// The most a page of it takes beside the text while it is read, with the
    /// dictionary's fields.
    page: u64,
    /// The most that is there for certain at once: a page, and the text up to
    /// and with it.
    sure: u64,
    /// Whether a chunk of it holds text, not typed values.
    text: bool,
}

/// The bytes of the values decoded so far, and under a stated budget what may
/// be taken beside them ([`Limit`]).
///
/// With no budget it doubles as it fills. Under one, room for all of a text
/// column is taken before its first page, as much as the budget leaves, so
/// the arena is held at about its size, and typed values double what their own
/// column has, not the file's before it; a block is counted before it is taken
/// ([`Arena::take`]).
#[derive(Default)]
struct Arena<'a> {
    bytes: Vec<u8>,
    /// Where the column's own bytes start.
    from: usize,
    limit: Option<Limit<'a>>,
}

/// What the decode a column belongs to may hold, and what it holds beside the
/// column's arena.
struct Limit<'a> {
    room: &'a super::Room,
    path: &'a str,
    /// From here to the end of the join: the file's field words, and its
    /// arena where the column has one of its own.
    held: u64,
    /// While the column is read: its fields, its dictionary's, and the page.
    beside: u64,
}

impl Limit<'_> {
    /// How many bytes an arena of `len` may have.
    fn most(&self, len: usize) -> usize {
        let held = self.held.saturating_add(len as u64);
        let left = self.room.left(held, self.beside);
        len.saturating_add(usize::try_from(left).unwrap_or(usize::MAX))
    }
}

impl Arena<'_> {
    /// Room for `extra` more bytes, as [`alloc::room`] makes it.
    #[inline]
    fn room(&mut self, extra: usize) -> Result<()> {
        if self.bytes.capacity() - self.bytes.len() >= extra {
            return Ok(());
        }
        self.more(extra)
    }

    #[cold]
    #[inline(never)]
    fn more(&mut self, extra: usize) -> Result<()> {
        let len = self.bytes.len();
        let Some(limit) = &self.limit else {
            return alloc::room(&mut self.bytes, extra, ARENA);
        };
        let held = limit.held.saturating_add(len.saturating_add(extra) as u64);
        limit.room.check(limit.path, held, limit.beside)?;
        // A column's first values do not move all the file has before it.
        let double = (len - self.from).max(64 << 10);
        let double = double.min(limit.most(len) - len);
        alloc::grow(&mut self.bytes, extra.max(double), ARENA)
    }

    /// Room for `text` bytes, or for as many of them as the budget leaves.
    /// Where a heap limit under the budget has less, the arena grows as it
    /// fills: the text may be less.
    fn ahead(&mut self, text: u64) -> Result<()> {
        let len = self.bytes.len();
        let Some(limit) = &self.limit else {
            return Ok(());
        };
        let left = limit.most(len) - len;
        let text = usize::try_from(text).unwrap_or(usize::MAX).min(left);
        let held = limit.held.saturating_add((len + text) as u64);
        limit.room.check(limit.path, held, limit.beside)?;
        let had = || self.bytes.try_reserve_exact(text).is_ok();
        crate::memory::beside_promises(len + text, had);
        Ok(())
    }

    /// Counts a block of `count` of `size` bytes about to be taken beside the
    /// arena, which gives back room ahead of its text that is needed for it.
    fn take(&mut self, count: usize, size: usize) -> Result<()> {
        let len = self.bytes.len();
        if let Some(limit) = &mut self.limit {
            let block = (count as u64).saturating_mul(size as u64);
            limit.beside = limit.beside.saturating_add(block);
            let held = limit.held.saturating_add(len as u64);
            limit.room.check(limit.path, held, limit.beside)?;
            let most = limit.most(len);
            if self.bytes.capacity() > most {
                self.bytes.shrink_to(most);
            }
        }
        Ok(())
    }

    /// Takes, counted ([`Arena::take`]), what `page` expands to.
    fn expand<'p>(
        &mut self,
        codec: Codec,
        page: &'p [u8],
        expanded: usize,
    ) -> Result<Cow<'p, [u8]>> {
        if codec != Codec::None {
            self.take(expanded, 1)?;
        }
        decompress(codec, page, expanded)
    }

    /// What is counted beside the arena, to go back to once a page is read
    /// ([`Arena::back_to`]).
    fn beside(&self) -> u64 {
        self.limit.as_ref().map_or(0, |limit| limit.beside)
    }

    fn back_to(&mut self, beside: u64) {
        if let Some(limit) = &mut self.limit {
            limit.beside = beside;
        }
    }
}

/// A field word.
const FIELD_BYTES: u64 = size_of::<Field>() as u64;

/// The widest text a typed value is written as, by what the footer tells of
/// its chunk's; `None` for a value that is its bytes. Told wrong, the text is
/// longer than counted, and the decode is refused at the block that would take
/// it past the budget ([`Arena::take`]).
fn widest(info: &ColumnInfo, span: Span) -> Option<u64> {
    let any = match info.render {
        Render::Text => return None,
        Render::Bool => 5,
        Render::Int { .. } => match info.physical {
            Physical::Int32 => 11,
            _ => 20,
        },
        // Shortest round-trip digits, up to 21 of them written out before
        // the point.
        Render::Float => 24,
        Render::Double => 26,
        Render::Decimal { scale } => {
            let digits = match info.physical {
                Physical::Int32 => 10,
                Physical::Int64 => 19,
                Physical::FixedLen if info.type_length <= 16 => 39,
                _ => 78,
            };
            digits + 3 + u64::from(scale.unsigned_abs())
        }
        Render::Date => match info.physical {
            Physical::Int32 => 16,
            _ => 26,
        },
        Render::Time { .. } => 18,
        Render::Timestamp { .. } => 40,
        Render::Uuid => UUID_TEXT as u64,
    };
    Some(span.widest(info.render).map_or(any, |told| told.min(any)))
}

/// [`Reader::add_chunk`]'s bound from the footer alone, for a chunk whose page
/// headers do not read: what its pages expand to for text, and every value
/// at its widest for a typed column, no more of them than PLAIN or a
/// dictionary has room for.
fn footer_bound(chunk: &Chunk, info: &ColumnInfo) -> u64 {
    let values = chunk.num_values.max(0) as u64;
    let expanded = chunk.total_uncompressed_size.max(0) as u64;
    let Some(widest) = widest(info, chunk.span) else {
        return expanded;
    };
    // PLAIN, PLAIN_DICTIONARY, RLE and BIT_PACKED (levels, booleans) and
    // RLE_DICTIONARY store each value, or each dictionary entry, whole.
    let stored_whole = chunk.encodings & !(1 << 0 | 1 << 2 | 1 << 3 | 1 << 4 | 1 << 8) == 0;
    let width = match info.physical {
        Physical::Boolean => 0,
        Physical::Int32 | Physical::Float => 4,
        Physical::Int64 | Physical::Double => 8,
        Physical::Int96 => 12,
        Physical::FixedLen => info.type_length as u64,
        // A length before each value.
        Physical::ByteArray => 4,
    };
    let count = if stored_whole && width > 0 {
        values.min(expanded / width)
    } else {
        values
    };
    count.saturating_mul(widest)
}

impl Reader {
    /// Adds to `size` what a group's chunk of column `leaf` takes
    /// ([`Reader::need`]), from its page headers. Its values' text: a
    /// dictionary's entries once, nothing for a page of dictionary indices,
    /// and a page of values at what it expands to (text, less a length a value
    /// where every value is there) or its values at their widest (typed);
    /// certain are the pages whose size is their text's, a dictionary of text
    /// and a plain page of text with no nulls, and prefix-shared ones whose
    /// lengths were read. With `each`, a dictionary counts at its mean entry
    /// for every index instead ([`Reader::text`]). And the blocks a page of it
    /// is read with, as [`Reader::decode_column`] takes them.
    fn add_chunk(&self, size: &mut Size, group: &RowGroup, leaf: usize, each: bool, most: u64) {
        let chunk = &group.chunks[leaf];
        let info = &self.info(leaf, chunk);
        let data = self.slab.data();
        let start = match chunk.dictionary_page_offset {
            Some(dict) if dict.get() < chunk.data_page_offset => dict.get(),
            _ => chunk.data_page_offset,
        } as usize;
        let end = start
            .saturating_add(chunk.total_compressed_size.max(0) as usize)
            .min(data.len());
        let widest = widest(info, chunk.span);
        size.text |= widest.is_none();
        // The text a page of whole values holds: its size, less the length
        // before each value of a byte array.
        let lengths = info.physical == Physical::ByteArray;
        let text = |header: &PageHead| {
            let lengths = if lengths {
                4 * header.num_values as u64
            } else {
                0
            };
            (header.uncompressed as u64).saturating_sub(lengths)
        };
        let before = *size;
        let (mut at, mut seen) = (start, 0i64);
        let (mut entry, mut dictionary) = (0, 0u64);
        while at < end && seen < chunk.num_values {
            let Ok(header) = read_page_head(data, at, &self.path) else {
                size.bound = before.bound.saturating_add(footer_bound(chunk, info));
                size.exact = before.exact;
                return;
            };
            let body = header.after..header.after.saturating_add(header.compressed as usize);
            at = body.end;
            let values = header.num_values as u64;
            // What the page expands to, where it is compressed. The levels of
            // a version-2 page, and all of one its writer left as it was, are
            // the file's own bytes, so there none of it is certain.
            let expanded = match chunk.codec {
                Codec::None => 0,
                _ => header.uncompressed as u64,
            };
            let fields = values.saturating_mul(FIELD_BYTES);
            // Beside that, a flag a value, a field a value that is there, and
            // what a delta encoding is read by.
            let (mut most_beside, mut sure_beside) = (expanded, expanded);
            let (page, certain) = match header.ty {
                2 => {
                    most_beside = most_beside.saturating_add(fields);
                    sure_beside = most_beside;
                    dictionary = fields;
                    match widest {
                        // A dictionary has no nulls: every entry is there whole.
                        None => (text(&header), true),
                        Some(w) => (values.saturating_mul(w), false),
                    }
                }
                0 | 3 => {
                    seen += header.num_values as i64;
                    let whole = if header.ty == 3 { 0 } else { expanded };
                    sure_beside = whole.saturating_add(dictionary).saturating_add(values);
                    let read = values.saturating_mul(read_by(header.encoding) as u64);
                    most_beside = [dictionary, values, fields, read]
                        .into_iter()
                        .fold(expanded, u64::saturating_add);
                    match (header.encoding, widest) {
                        (2 | 8, _) => (values.saturating_mul(entry), true),
                        (_, Some(w)) => (values.saturating_mul(w), false),
                        // PLAIN text with no nulls: no levels, every value whole.
                        (0, None) if info.max_def_level == 0 => (text(&header), true),
                        (7, None) if most_beside <= most => {
                            match self.shared_text(&header, body, chunk, info) {
                                Ok((text, longest)) => {
                                    most_beside = most_beside.saturating_add(longest);
                                    (text, true)
                                }
                                // Decoded, it is refused as this was.
                                Err(_) => (header.uncompressed as u64, false),
                            }
                        }
                        (_, None) => (header.uncompressed as u64, false),
                    }
                }
                _ => (0, true),
            };
            if each && header.ty == 2 {
                entry = page.div_ceil(values.max(1));
                continue;
            }
            size.bound = size.bound.saturating_add(page);
            if certain {
                size.exact = size.exact.saturating_add(page);
            }
            size.page = size.page.max(most_beside);
            size.sure = size.sure.max(size.exact.saturating_add(sure_beside));
        }
    }

    /// How many bytes of text a page of prefix-shared values holds, and the
    /// longest value's: only its lengths are read.
    fn shared_text(
        &self,
        header: &PageHead,
        body: Range<usize>,
        chunk: &Chunk,
        info: &ColumnInfo,
    ) -> Result<(u64, u64)> {
        let body = self.slab.data().get(body).ok_or_else(page_past_end)?;
        let parts = header.parts(body, chunk.codec, &self.path)?;
        let page = decompress(parts.codec, parts.body, parts.expanded as usize)?;
        let (_, values) = levels_and_values(parts.levels, &page, info)?;
        if values.is_empty() {
            return Ok((0, 0));
        }
        let count = header.num_values as usize;
        let (prefixes, used) = delta_binary_packed(values, count)?;
        let (suffixes, used2) = delta_binary_packed(&values[used..], count)?;
        let rest = values.len().saturating_sub(used + used2);
        shared_lengths(&prefixes, &suffixes, rest)
    }
}

/// A page's definition levels and its values, `levels` being a version-2
/// page's, which are apart from the page.
fn levels_and_values<'p>(
    levels: Option<&'p [u8]>,
    page: &'p [u8],
    info: &ColumnInfo,
) -> Result<(&'p [u8], &'p [u8])> {
    Ok(match levels {
        Some(levels) => (levels, page),
        None if info.max_def_level == 0 => (&[], page),
        None => {
            // Version 1 prefixes its level data with a four-byte length.
            let levels = length_prefixed(page)
                .ok_or_else(|| Error::new("a Parquet page is shorter than its levels"))?;
            (levels, &page[4 + levels.len()..])
        }
    })
}

/// How many bytes of text the values of a prefix-shared page have, and the
/// longest value's: what each has of the one before it, and the rest, of which
/// the page holds `rest` bytes. Lengths that no page has are refused before
/// any of them is counted on: a damaged page would ask for a larger budget.
fn shared_lengths(prefixes: &[i64], suffixes: &[i64], mut rest: usize) -> Result<(u64, u64)> {
    let (mut text, mut longest, mut before) = (0u64, 0u64, 0u64);
    for (&prefix, &suffix) in prefixes.iter().zip(suffixes) {
        let (prefix, suffix) = (prefix.max(0) as u64, suffix.max(0) as u64);
        rest = usize::try_from(suffix)
            .ok()
            .and_then(|suffix| rest.checked_sub(suffix))
            .ok_or_else(|| Error::new("a delta-byte-array Parquet page ends mid-value"))?;
        if prefix > before {
            return Err(Error::new(
                "a delta-byte-array Parquet value shares a prefix longer than the value before it",
            ));
        }
        before = prefix + suffix;
        text = text.saturating_add(before);
        longest = longest.max(before);
    }
    Ok((text, longest))
}

/// What a value of a delta encoding takes until it is decoded: its number, its
/// length, or how much it shares with the one before it and the rest's length.
fn read_by(encoding: i64) -> usize {
    match encoding {
        5 | 6 => size_of::<i64>(),
        7 => 2 * size_of::<i64>(),
        _ => 0,
    }
}

fn page_past_end() -> Error {
    Error::new("a Parquet page runs past the end of the file")
}

/// One column's values: a field per row, and the bytes they point into.
struct Decoded {
    fields: Vec<Field>,
    arena: Vec<u8>,
}

// ---------------------------------------------------------------------------
// The footer
// ---------------------------------------------------------------------------

/// Reads the footer that is `at` this place in the file, `data`. What is kept
/// of it is as long as the footer makes it, so its lists are taken with
/// checks; those of the row groups, small ones that add up in a long footer,
/// have room asked for a block at a time ([`Small`]), as the columnar path
/// takes them.
fn read_metadata(data: &[u8], at: Range<usize>) -> Result<(Vec<ColumnInfo>, Vec<RowGroup>, usize)> {
    let mut room = (at.len() > Small::BLOCK / 4).then(|| Small::new(LISTED));
    let mut row_groups: Vec<RowGroup> = Vec::new();
    let (schema, rows) = read_footer(data, at, &mut room, |_, group| {
        alloc::push(&mut row_groups, group, LISTED)
    })?;
    let mut columns = leaf_columns(&schema, data)?;
    for group in &row_groups {
        group.fits(&mut columns, data)?;
    }
    let held = (row_groups.iter()).fold(0usize, |sum, g| sum.saturating_add(g.num_rows));
    rows_agree(rows, held)?;
    Ok((columns, row_groups, rows))
}

/// Reads the schema and the row count of the footer `at` its place in `data`,
/// and hands each row group to `each` with the schema read before it. `room`
/// is for the groups' lists, where they are kept.
fn read_footer(
    data: &[u8],
    at: Range<usize>,
    room: &mut Option<Small>,
    mut each: impl FnMut(&[SchemaElement], RowGroup) -> Result<()>,
) -> Result<(Vec<SchemaElement>, usize)> {
    let mut r = thrift::Reader::within(data, at);
    let mut schema: Vec<SchemaElement> = Vec::new();
    let mut rows = 0usize;
    r.read_fields(&FILE_FIELDS, |r, f| match f.id {
        2 => {
            schema = read_schema(r)?;
            Ok(true)
        }
        3 => {
            rows = r.i64()?.max(0) as usize;
            Ok(true)
        }
        4 => {
            for _ in 0..r.structs()? {
                let group = read_row_group(r, schema.len().saturating_sub(1), room)?;
                each(&schema, group)?;
            }
            Ok(true)
        }
        _ => Ok(false),
    })?;
    Ok((schema, rows))
}

/// The schema of a footer, which `r` has come to.
fn read_schema(r: &mut thrift::Reader) -> Result<Vec<SchemaElement>> {
    let mut schema = Vec::new();
    for _ in 0..r.structs()? {
        let element = read_schema_element(r)?;
        alloc::push(&mut schema, element, LISTED)?;
    }
    Ok(schema)
}

impl RowGroup {
    /// Whether it has a chunk of each column, of the type that the schema gives
    /// or the file it came from. A column with a chunk of another kind is told
    /// of it.
    fn fits(&self, columns: &mut [ColumnInfo], data: &[u8]) -> Result<()> {
        if self.chunks.len() != columns.len() {
            return Err(Error::new(
                "this Parquet file has a row group with a different column count from its schema",
            ));
        }
        for (chunk, column) in self.chunks.iter().zip(columns) {
            let physical = chunk.own.map_or(column.physical, |own| own.physical);
            if chunk.physical != Some(physical) {
                return Err(Error::new(format!(
                    "column {}: its type in a row group is not the one the schema gives",
                    shown_name(&data[column.name.clone()], false)
                )));
            }
            if let Some(own) = chunk.own {
                column.mixed |= own.kind() != column.own().kind();
            }
            column.bytes |= physical == Physical::ByteArray && chunk.span == Span::BYTES;
        }
        Ok(())
    }
}

/// The footer's own row count is the one every reader trusts; one that is not
/// what its row groups hold means the file is not what it says it is.
fn rows_agree(rows: usize, held: usize) -> Result<()> {
    if held != rows {
        return Err(Error::new(format!(
            "this Parquet file says it has {rows} rows and its row groups hold {held}"
        )));
    }
    Ok(())
}

struct SchemaElement {
    physical: Option<i32>,
    type_length: i32,
    repetition: i32,
    /// Where the file has it.
    name: Range<usize>,
    num_children: i32,
    converted: Option<i32>,
    scale: i32,
    logical: Option<Render>,
}

/// A stored name as an error shows it ([`crate::columns::shown_name`]), a long
/// one cut short before a copy of it is made.
fn shown_name(stored: &[u8], quoted: bool) -> String {
    let start = String::from_utf8_lossy(&stored[..stored.len().min(SHOWN_NAME)]);
    if stored.len() <= SHOWN_NAME {
        return crate::columns::shown_name(&start, quoted);
    }
    // The cut may leave the first bytes of a character.
    let start = start.trim_end_matches(char::REPLACEMENT_CHARACTER);
    format!(
        "{}… ({} bytes)",
        crate::columns::shown_name(start, quoted),
        stored.len()
    )
}

fn read_schema_element(r: &mut thrift::Reader) -> Result<SchemaElement> {
    let mut out = SchemaElement {
        physical: None,
        type_length: 0,
        repetition: 0,
        name: 0..0,
        num_children: 0,
        converted: None,
        scale: 0,
        logical: None,
    };
    let mut decimal_scale = None;
    r.read_fields(&SCHEMA_FIELDS, |r, f| match f.id {
        1 => {
            out.physical = Some(r.i32()?);
            Ok(true)
        }
        2 => {
            out.type_length = r.i32()?;
            Ok(true)
        }
        3 => {
            out.repetition = r.i32()?;
            Ok(true)
        }
        4 => {
            out.name = r.span()?;
            Ok(true)
        }
        5 => {
            out.num_children = r.i32()?;
            Ok(true)
        }
        6 => {
            out.converted = Some(r.i32()?);
            Ok(true)
        }
        7 => {
            decimal_scale = Some(r.i32()?);
            Ok(true)
        }
        10 => {
            out.logical = read_logical_type(r)?;
            Ok(true)
        }
        _ => Ok(false),
    })?;
    out.scale = decimal_scale.unwrap_or(0);
    // A DECIMAL written the old way carries its scale in the schema element
    // rather than in the logical type.
    if out.logical.is_none() && out.converted == Some(5) {
        out.logical = Some(Render::Decimal { scale: out.scale });
    }
    Ok(out)
}

/// The logical type union, of which this reader needs the ones that change how
/// a value reads as text.
fn read_logical_type(r: &mut thrift::Reader) -> Result<Option<Render>> {
    let mut out = None;
    r.read_fields(&LOGICAL_FIELDS, |r, f| match f.id {
        1 | 12 | 13 => {
            // STRING, JSON, BSON: all of them are their bytes.
            r.skip(f.kind)?;
            out = Some(Render::Text);
            Ok(true)
        }
        14 => {
            r.skip(f.kind)?;
            out = Some(Render::Uuid);
            Ok(true)
        }
        15 => {
            r.skip(f.kind)?;
            out = Some(Render::Float);
            Ok(true)
        }
        5 => {
            let mut scale = 0;
            r.read_fields(&DECIMAL_FIELDS, |r, g| match g.id {
                1 => {
                    scale = r.i32()?;
                    Ok(true)
                }
                _ => Ok(false),
            })?;
            out = Some(Render::Decimal { scale });
            Ok(true)
        }
        6 => {
            r.skip(f.kind)?;
            out = Some(Render::Date);
            Ok(true)
        }
        7 => {
            let (_, unit) = read_time_type(r)?;
            out = Some(Render::Time { unit });
            Ok(true)
        }
        8 => {
            let (utc, unit) = read_time_type(r)?;
            out = Some(Render::Timestamp { unit, utc });
            Ok(true)
        }
        10 => {
            let mut signed = true;
            r.read_fields(&INTEGER_FIELDS, |_, g| match g.id {
                2 => {
                    signed = matches!(g.kind, kind::TRUE);
                    Ok(true)
                }
                _ => Ok(false),
            })?;
            out = Some(Render::Int { signed });
            Ok(true)
        }
        _ => Ok(false),
    })?;
    Ok(out)
}

/// The `isAdjustedToUTC` flag and the unit shared by TIME and TIMESTAMP.
fn read_time_type(r: &mut thrift::Reader) -> Result<(bool, Unit)> {
    let mut utc = false;
    let mut unit = Unit::Millis;
    r.read_fields(&TIME_FIELDS, |r, f| match f.id {
        1 => {
            // A compact-protocol bool is in the field header itself.
            utc = matches!(f.kind, kind::TRUE);
            Ok(true)
        }
        2 => {
            r.read_struct(|r, g| {
                unit = match g.id {
                    1 => Unit::Millis,
                    2 => Unit::Micros,
                    _ => Unit::Nanos,
                };
                r.skip(g.kind)?;
                Ok(true)
            })?;
            Ok(true)
        }
        _ => Ok(false),
    })?;
    Ok((utc, unit))
}

/// The schema's leaves, refusing anything that is not a flat table.
fn leaf_columns(schema: &[SchemaElement], data: &[u8]) -> Result<Vec<ColumnInfo>> {
    if schema.is_empty() {
        return Err(Error::new("this Parquet file has no schema"));
    }
    let mut out = alloc::sized(schema.len() - 1, LISTED)?;
    for element in &schema[1..] {
        let shown = || shown_name(&data[element.name.clone()], false);
        if element.num_children > 0 {
            return Err(Error::new(format!(
                "this Parquet file nests a group under {}; a comparison needs a flat table of cells",
                shown()
            )));
        }
        if element.repetition == 2 {
            return Err(Error::new(format!(
                "this Parquet file repeats {}; a comparison needs one value per row",
                shown()
            )));
        }
        let physical = Physical::from_id(element.physical.unwrap_or(-1))?;
        let render = render_for(physical, element);
        // Written out in full, a scale is that many digits a value.
        if let Render::Decimal { scale } = render
            && scale.unsigned_abs() > DECIMAL_DIGITS
        {
            return Err(Error::new(format!(
                "{} is of decimals of scale {scale}, and compara reads a scale of up to \
                 {DECIMAL_DIGITS}",
                shown()
            )));
        }
        if physical == Physical::FixedLen && element.type_length <= 0 {
            return Err(Error::new(format!(
                "{} is of fixed-length values, and the parquet schema gives it no length",
                shown()
            )));
        }
        out.push(ColumnInfo {
            name: element.name.clone(),
            physical,
            render,
            mixed: false,
            bytes: false,
            type_length: match physical {
                Physical::FixedLen => element.type_length.max(0) as usize,
                // It says nothing of any other type, whose kinds are compared
                // with it all the same: fastparquet gives its integers one.
                _ => 0,
            },
            max_def_level: u8::from(element.repetition == 1),
        });
    }
    if out.is_empty() {
        return Err(Error::new("this Parquet file has no columns"));
    }
    Ok(out)
}

/// What a value of this column reads as, from its logical type where it has one
/// and from the physical type where it does not.
fn render_for(physical: Physical, element: &SchemaElement) -> Render {
    if let Some(render) = element.logical {
        // An INTEGER logical type still renders as an integer; the rest say
        // something the physical type does not. A UUID or a FLOAT16 of
        // another size than the format gives them is its bytes.
        let holds = match render {
            Render::Int { .. } => physical != Physical::ByteArray,
            Render::Uuid => physical == Physical::FixedLen && element.type_length == 16,
            Render::Float => physical == Physical::FixedLen && element.type_length == 2,
            _ => true,
        };
        if holds {
            return render;
        }
    }
    match element.converted {
        Some(0) | Some(4) | Some(19) | Some(20) => return Render::Text, // UTF8, ENUM, JSON, BSON
        Some(6) => return Render::Date,
        Some(7) => return Render::Time { unit: Unit::Millis },
        Some(8) => return Render::Time { unit: Unit::Micros },
        Some(9) => {
            return Render::Timestamp {
                unit: Unit::Millis,
                utc: true,
            };
        }
        Some(10) => {
            return Render::Timestamp {
                unit: Unit::Micros,
                utc: true,
            };
        }
        Some(11) | Some(12) | Some(13) | Some(14) => return Render::Int { signed: false },
        _ => {}
    }
    match physical {
        Physical::Boolean => Render::Bool,
        Physical::Int32 | Physical::Int64 => Render::Int { signed: true },
        Physical::Int96 => Render::Timestamp {
            unit: Unit::Nanos,
            utc: false,
        },
        Physical::Float => Render::Float,
        Physical::Double => Render::Double,
        Physical::ByteArray | Physical::FixedLen => Render::Text,
    }
}

/// Reads one row group of a table of `columns` columns.
fn read_row_group(
    r: &mut thrift::Reader,
    columns: usize,
    room: &mut Option<Small>,
) -> Result<RowGroup> {
    let mut chunks = Vec::new();
    let mut num_rows = 0usize;
    let mut decoded = 0u64;
    r.read_fields(&GROUP_FIELDS, |r, f| match f.id {
        1 => {
            let n = r.structs()?;
            // A chunk a column, and no more room than that on the word of a
            // count that says otherwise.
            let sound = n.min(columns);
            if let Some(room) = room {
                room.take(sound * size_of::<Chunk>())?;
            }
            chunks = alloc::sized(sound, LISTED)?;
            for _ in 0..n {
                let (chunk, text) = read_column_chunk(r)?;
                // DELTA_BYTE_ARRAY.
                let text = if chunk.encodings & 1 << 7 != 0 {
                    text
                } else {
                    0
                };
                let bytes = chunk.total_uncompressed_size.max(text).max(0) as u64;
                decoded = decoded.saturating_add(bytes);
                alloc::push(&mut chunks, chunk, LISTED)?;
            }
            Ok(true)
        }
        3 => {
            num_rows = r.i64()?.max(0) as usize;
            Ok(true)
        }
        _ => Ok(false),
    })?;
    Ok(RowGroup {
        num_rows,
        decoded,
        chunks,
    })
}

/// A chunk, and the bytes of its values, unencoded, where the footer says so,
/// else 0.
fn read_column_chunk(r: &mut thrift::Reader) -> Result<(Chunk, i64)> {
    let mut chunk = Chunk {
        physical: None,
        own: None,
        codec: Codec::None,
        num_values: 0,
        data_page_offset: 0,
        dictionary_page_offset: None,
        total_compressed_size: 0,
        total_uncompressed_size: 0,
        encodings: 0,
        span: Span::default(),
    };
    let mut external = false;
    let mut text = 0;
    // The least and the greatest value, and what older writers had for them,
    // which told bytes apart in another order.
    let (mut ends, mut old) = ([None; 2], [None; 2]);
    r.read_fields(&CHUNK_FIELDS, |r, f| match f.id {
        1 => {
            external = !r.binary()?.is_empty();
            Ok(true)
        }
        3 => {
            r.read_fields(&COLUMN_FIELDS, |r, g| match g.id {
                1 => {
                    chunk.physical = Physical::from_id(r.i32()?).ok();
                    Ok(true)
                }
                2 => {
                    let (n, element) = r.list_begin()?;
                    for _ in 0..n {
                        let bit = if element == kind::I32 {
                            r.i32()?.clamp(0, 31)
                        } else {
                            r.skip(element)?;
                            31
                        };
                        chunk.encodings |= 1 << bit;
                    }
                    Ok(true)
                }
                4 => {
                    chunk.codec = Codec::from_id(r.i32()?)?;
                    Ok(true)
                }
                5 => {
                    chunk.num_values = r.i64()?;
                    Ok(true)
                }
                6 => {
                    chunk.total_uncompressed_size = r.i64()?;
                    Ok(true)
                }
                7 => {
                    chunk.total_compressed_size = r.i64()?;
                    Ok(true)
                }
                9 => {
                    chunk.data_page_offset = r.i64()?.max(0) as u64;
                    Ok(true)
                }
                11 => {
                    let at = r.i64()?;
                    chunk.dictionary_page_offset = NonZeroU64::new(at.max(0) as u64);
                    Ok(true)
                }
                16 if g.kind == kind::STRUCT => {
                    r.read_struct(|r, h| {
                        let said = h.id == 1 && h.kind == kind::I64;
                        if said {
                            text = r.i64()?;
                        }
                        Ok(said)
                    })?;
                    Ok(true)
                }
                12 if g.kind == kind::STRUCT => {
                    r.read_struct(|r, h| {
                        let slot = match h.id {
                            _ if h.kind != kind::BINARY => return Ok(false),
                            1 => &mut old[1],
                            2 => &mut old[0],
                            5 => &mut ends[1],
                            6 => &mut ends[0],
                            _ => return Ok(false),
                        };
                        *slot = Some(r.binary()?);
                        Ok(true)
                    })?;
                    Ok(true)
                }
                _ => Ok(false),
            })?;
            Ok(true)
        }
        CHUNK_MARK if f.kind == kind::BINARY => {
            chunk.own = Own::marked(r.binary()?);
            Ok(true)
        }
        _ => Ok(false),
    })?;
    if external {
        return Err(Error::new(
            "this Parquet file keeps a column in another file, which this reader does not follow",
        ));
    }
    if let Some(physical) = chunk.physical {
        let ends = match physical {
            Physical::Int32 | Physical::Int64 if ends == [None; 2] => old,
            _ => ends,
        };
        if let [Some(least), Some(greatest)] = ends {
            chunk.span = Span::of(physical, least, greatest);
        }
    }
    Ok((chunk, text))
}

// ---------------------------------------------------------------------------
// The pages
// ---------------------------------------------------------------------------

impl Reader {
    /// Decodes one column across every row group into a field per row, and
    /// its values into `arena`; under a budget, `text` is at most what they
    /// take there.
    fn decode_column(
        &self,
        leaf: usize,
        limit: usize,
        text: u64,
        arena: &mut Arena,
    ) -> Result<Vec<Field>> {
        let data = self.slab.data();
        // A field per row, sized from the footer's row count: the one
        // allocation per column that is known up front, and the one a heap
        // limit meets first.
        let rows = self.rows.min(limit);
        arena.take(rows, size_of::<Field>())?;
        let mut out: Vec<Field> = alloc::sized(rows, FIELDS)?;
        arena.ahead(text)?;
        let column = arena.beside();
        let mut scratch: Vec<u8> = Vec::with_capacity(64);

        for group in &self.row_groups {
            if out.len() >= limit {
                break;
            }
            // Set when the page loop stopped for the limit rather than for the
            // end of the chunk: the row-count check below is only meaningful
            // for a group that was decoded whole.
            let mut truncated = false;
            let chunk = &group.chunks[leaf];
            let info = &self.info(leaf, chunk);
            let start = match chunk.dictionary_page_offset {
                Some(dict) if dict.get() < chunk.data_page_offset => dict.get(),
                _ => chunk.data_page_offset,
            } as usize;
            let end = start
                .saturating_add(chunk.total_compressed_size.max(0) as usize)
                .min(data.len());
            let mut chunk_end = ChunkEnd::new(end);
            let mut at = start;
            // A dictionary belongs to one column chunk, so it is decoded once
            // per row group and every row of that group points into it.
            let mut dictionary: Vec<Field> = Vec::new();
            let mut seen = 0i64;
            let group_from = out.len();
            // The only input error a page can give is a value too long to
            // pack, and only here are the file and the column known.
            let said = |e: Error| {
                if e.is_input() {
                    e.context(format!(
                        "{}: column {}: ",
                        self.path,
                        shown_name(self.stored_name(info), true)
                    ))
                } else {
                    e
                }
            };

            while at < end && seen < chunk.num_values {
                let header = read_page_head(data, at, &self.path)?;
                let next = header.after.saturating_add(header.compressed as usize);
                let body = data.get(header.after..next).ok_or_else(page_past_end)?;
                chunk_end.hold(&header, at, &self.path)?;
                at = next;
                // The page before it is given back, and what is left is the
                // column's fields and its dictionary's.
                arena.back_to(column);
                arena.take(dictionary.capacity(), size_of::<Field>())?;

                match header.ty {
                    2 => {
                        let count = header.num_values as usize;
                        let page = arena.expand(chunk.codec, body, header.uncompressed as usize)?;
                        arena.take(count, size_of::<Field>())?;
                        dictionary = decode_dictionary(&page, count, info, arena, &mut scratch)
                            .map_err(said)?;
                    }
                    0 | 3 => {
                        seen += header.num_values as i64;
                        self.decode_data_page(
                            &header,
                            body,
                            chunk,
                            info,
                            &dictionary,
                            &mut out,
                            arena,
                            &mut scratch,
                        )
                        .map_err(said)?;
                    }
                    // An index page carries no values; anything else is a page
                    // type that did not exist when this was written.
                    _ => {}
                }
                if out.len() >= limit {
                    truncated = true;
                    break;
                }
            }

            let got = out.len() - group_from;
            if !truncated && got != group.num_rows {
                return Err(Error::new(format!(
                    "column {} yielded {got} values for a row group of {} rows",
                    shown_name(self.stored_name(info), false),
                    group.num_rows
                )));
            }
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn decode_data_page(
        &self,
        header: &PageHead,
        body: &[u8],
        chunk: &Chunk,
        info: &ColumnInfo,
        dictionary: &[Field],
        out: &mut Vec<Field>,
        arena: &mut Arena,
        scratch: &mut Vec<u8>,
    ) -> Result<()> {
        // Version 2 keeps the levels outside the compressed part, so only the
        // values are decompressed; version 1 compresses the whole page. The
        // levels and values are slices of the page: an uncompressed page is
        // the file's own bytes, and neither part is copied out of it.
        let parts = header.parts(body, chunk.codec, &self.path)?;
        let page = arena.expand(parts.codec, parts.body, parts.expanded as usize)?;
        let (levels, values) = levels_and_values(parts.levels, &page, info)?;

        // Which rows have a value at all, and how many values the page holds.
        let count = header.num_values as usize;
        arena.take(count, size_of::<bool>())?;
        let mut present = alloc::filled(true, count, "the page's null flags")?;
        let mut wanted = count;
        if info.max_def_level > 0 {
            let mut hybrid = Hybrid::new(levels, bit_width(info.max_def_level as u32));
            wanted = 0;
            for slot in present.iter_mut() {
                *slot = hybrid.next()? >= info.max_def_level as u32;
                wanted += usize::from(*slot);
            }
        }

        arena.take(wanted, size_of::<Field>() + read_by(header.encoding))?;
        let values = decode_values(
            values,
            header.encoding,
            wanted,
            info,
            dictionary,
            arena,
            scratch,
        )?;
        let values = values.get(..wanted).ok_or_else(|| {
            Error::new("a Parquet page holds fewer values than its levels promise")
        })?;
        // Sized from the footer's row count, so this only grows for a file
        // whose pages hold more values than its row groups say.
        alloc::room(out, count, FIELDS)?;
        if wanted == count {
            // No nulls, as in most pages: a field a row as they are.
            out.extend_from_slice(values);
        } else {
            let mut values = values.iter();
            let field = |slot| if slot { values.next() } else { None };
            out.extend(
                present
                    .into_iter()
                    .map(field)
                    .map(|f| f.copied().unwrap_or(ABSENT)),
            );
        }
        Ok(())
    }
}

/// The dictionary page: plain-encoded values, decoded once into the arena.
fn decode_dictionary(
    page: &[u8],
    count: usize,
    info: &ColumnInfo,
    arena: &mut Arena,
    scratch: &mut Vec<u8>,
) -> Result<Vec<Field>> {
    plain(page, count, info, arena, scratch)
}

/// One data page's values, in whichever encoding it was written in.
#[allow(clippy::too_many_arguments)]
fn decode_values(
    data: &[u8],
    encoding: i64,
    count: usize,
    info: &ColumnInfo,
    dictionary: &[Field],
    arena: &mut Arena,
    scratch: &mut Vec<u8>,
) -> Result<Vec<Field>> {
    // A page of nulls alone has no values, and a writer may store nothing for
    // them: arrow-rs leaves out even the header a delta encoding opens with.
    if count == 0 {
        return Ok(Vec::new());
    }
    match encoding {
        0 => plain(data, count, info, arena, scratch),
        2 | 8 => {
            // Dictionary indices: a bit width, then the hybrid encoding.
            if dictionary.is_empty() {
                return Err(Error::new(
                    "a Parquet page is dictionary-encoded but its column chunk has no dictionary",
                ));
            }
            let width = *data
                .first()
                .ok_or_else(|| Error::new("a dictionary-encoded Parquet page is empty"))?;
            let mut hybrid = Hybrid::new(&data[1..], width);
            let mut out = alloc::sized(count, "the values of a Parquet page")?;
            for _ in 0..count {
                let at = hybrid.next()? as usize;
                out.push(*dictionary.get(at).ok_or_else(|| {
                    Error::new("a Parquet page indexes past the end of its dictionary")
                })?);
            }
            Ok(out)
        }
        3 if info.physical == Physical::Boolean => {
            // RLE, which in a data page means booleans, behind their length.
            let runs = length_prefixed(data)
                .ok_or_else(|| Error::new("a Parquet page is shorter than its booleans"))?;
            let mut hybrid = Hybrid::new(runs, 1);
            let mut out = alloc::sized(count, "the values of a Parquet page")?;
            for _ in 0..count {
                out.push(push_bool(arena, hybrid.next()? != 0)?);
            }
            Ok(out)
        }
        5 => {
            let (ints, _) = delta_binary_packed(data, count)?;
            let mut out = alloc::sized(count, "the values of a Parquet page")?;
            for &v in ints.iter().take(count) {
                // The deltas of an INT32 wrap at its 32 bits: what is summed
                // here in 64 is the value in the low half alone.
                let v = match info.physical {
                    Physical::Int32 => int32(v as i32, info.render),
                    _ => v,
                };
                out.push(push_number(arena, scratch, v, info)?);
            }
            Ok(out)
        }
        6 => {
            let (lengths, used) = delta_binary_packed(data, count)?;
            let mut at = used;
            let mut out = alloc::sized(count, "the values of a Parquet page")?;
            for &len in lengths.iter().take(count) {
                let len = len.max(0) as usize;
                let bytes = data
                    .get(at..at + len)
                    .ok_or_else(|| Error::new("a delta-length Parquet page ends mid-value"))?;
                at += len;
                out.push(push_scalar(arena, scratch, bytes, info)?);
            }
            Ok(out)
        }
        7 => {
            // Prefix lengths, suffix lengths, then the suffixes: each value
            // shares a prefix with the one before it.
            let (prefixes, used) = delta_binary_packed(data, count)?;
            let (suffixes, used2) = delta_binary_packed(&data[used..], count)?;
            let mut at = used + used2;
            // A longer value than a field may be is refused as it is met.
            let rest = data.len().saturating_sub(at);
            let (_, longest) = shared_lengths(&prefixes, &suffixes, rest)?;
            let longest = longest.min(MAX_FIELD_LEN) as usize;
            arena.take(longest, 1)?;
            let mut previous: Vec<u8> = alloc::sized(longest, "a value of a Parquet page")?;
            let mut out = alloc::sized(count, "the values of a Parquet page")?;
            for i in 0..count.min(prefixes.len()).min(suffixes.len()) {
                let prefix = prefixes[i].max(0) as usize;
                let len = suffixes[i].max(0) as usize;
                previous.truncate(prefix);
                previous.extend_from_slice(&data[at..at + len]);
                at += len;
                out.push(push_scalar(arena, scratch, &previous, info)?);
            }
            Ok(out)
        }
        other => Err(Error::new(format!(
            "this Parquet file uses encoding {other}, which this reader does not decode; \
             rewrite it with PLAIN or dictionary encoding"
        ))),
    }
}

/// Plain-encoded values: the physical layout, one after another.
fn plain(
    data: &[u8],
    count: usize,
    info: &ColumnInfo,
    arena: &mut Arena,
    scratch: &mut Vec<u8>,
) -> Result<Vec<Field>> {
    let mut out = alloc::sized(count, "the values of a Parquet page")?;
    let mut at = 0usize;
    let short = || Error::new("a plain-encoded Parquet page ends mid-value");
    // Under a budget room is taken for the whole column ([`Arena::ahead`]).
    // Without one a page's text, all of it but the length before each value,
    // is taken at once: grown value by value it was moved, or not, some six
    // times in a page of 50.
    if arena.limit.is_none()
        && matches!(info.physical, Physical::ByteArray)
        && matches!(info.render, Render::Text)
    {
        arena.room(data.len().saturating_sub(count.saturating_mul(4)))?;
    }
    for i in 0..count {
        match info.physical {
            Physical::Boolean => {
                let byte = *data.get(i / 8).ok_or_else(short)?;
                out.push(push_bool(arena, byte >> (i % 8) & 1 == 1)?);
            }
            Physical::ByteArray => {
                let head = data.get(at..at + 4).ok_or_else(short)?;
                let len = u32::from_le_bytes(head.try_into().expect("four bytes")) as usize;
                at += 4;
                let bytes = data.get(at..at + len).ok_or_else(short)?;
                at += len;
                out.push(push_scalar(arena, scratch, bytes, info)?);
            }
            Physical::FixedLen => {
                let len = info.type_length;
                let bytes = data.get(at..at + len).ok_or_else(short)?;
                at += len;
                out.push(push_scalar(arena, scratch, bytes, info)?);
            }
            Physical::Int32 => {
                let bytes = data.get(at..at + 4).ok_or_else(short)?;
                at += 4;
                let v = i32::from_le_bytes(bytes.try_into().expect("four bytes"));
                out.push(match info.render {
                    Render::Date => push_date(arena, scratch, v as i64)?,
                    render => push_number(arena, scratch, int32(v, render), info)?,
                });
            }
            Physical::Int64 => {
                let bytes = data.get(at..at + 8).ok_or_else(short)?;
                at += 8;
                let v = i64::from_le_bytes(bytes.try_into().expect("eight bytes"));
                out.push(push_number(arena, scratch, v, info)?);
            }
            Physical::Int96 => {
                let bytes = data.get(at..at + 12).ok_or_else(short)?;
                at += 12;
                out.push(push_int96(arena, scratch, exactly(bytes)?)?);
            }
            Physical::Float => {
                let bytes = data.get(at..at + 4).ok_or_else(short)?;
                at += 4;
                let v = f32::from_le_bytes(bytes.try_into().expect("four bytes"));
                scratch.clear();
                write_float(scratch, v);
                out.push(push_bytes(arena, scratch)?);
            }
            Physical::Double => {
                let bytes = data.get(at..at + 8).ok_or_else(short)?;
                at += 8;
                let v = f64::from_le_bytes(bytes.try_into().expect("eight bytes"));
                scratch.clear();
                write_float(scratch, v);
                out.push(push_bytes(arena, scratch)?);
            }
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Values as text
// ---------------------------------------------------------------------------

// The columnar reader's longest value is this reader's longest field: the
// refusal above names one limit for both.
const _: () = assert!(crate::parquet::Slice::MAX_LENGTH as u64 == MAX_FIELD_LEN);

/// What a column's fields and its arena are called when they do not fit.
const FIELDS: &str = "one field per row of a Parquet column";
const ARENA: &str = "the decoded values of a Parquet column";

/// A value's bytes, appended to the column's arena. The arena grows with the
/// column, doubling, so its growth is checked: the last doubling of a long text
/// column is the largest single allocation the reader makes.
///
/// A value longer than a field's length is refused, not packed: packed, it is
/// [`TOO_LONG`], which the join reads as no value, and two different values
/// of nine megabytes compared as equal. The test is the one `pack` makes.
#[inline]
fn push_bytes(arena: &mut Arena, bytes: &[u8]) -> Result<Field> {
    let field = pack(arena.bytes.len() as u64, bytes.len() as u64, false);
    if field == TOO_LONG {
        return Err(too_long(bytes.len()));
    }
    arena.room(bytes.len())?;
    arena.bytes.extend_from_slice(bytes);
    Ok(field)
}

/// The refusal of a value [`push_bytes`] cannot pack; the column and the file
/// are named where they are known ([`Reader::decode_column`]). The columnar
/// reader refuses the same value with this same refusal, so no engine here
/// reads it and every engine says so in the same words.
#[cold]
#[inline(never)]
pub(crate) fn too_long(len: usize) -> Error {
    Error::input(format!(
        "a value of {len} bytes is longer than compara reads in one field \
         ({MAX_FIELD_LEN} bytes)"
    ))
    .with_hint(
        "; no engine reads a longer Parquet value: leave the column out of the comparison \
         (--ignore), or write it shorter",
    )
}

fn push_bool(arena: &mut Arena, value: bool) -> Result<Field> {
    push_bytes(arena, if value { b"true" } else { b"false" })
}

/// A byte-array or fixed-length value, which is its bytes unless the column says
/// those bytes are something else ([`push_rendered`]).
///
/// Inlined into [`plain`]'s loop, which calls it once per value: with the
/// checks [`push_bytes`] makes, it is past what the compiler inlines unasked.
#[inline(always)]
fn push_scalar(
    arena: &mut Arena,
    scratch: &mut Vec<u8>,
    bytes: &[u8],
    info: &ColumnInfo,
) -> Result<Field> {
    match info.render {
        Render::Text => push_bytes(arena, bytes),
        _ => push_rendered(arena, scratch, bytes, info),
    }
}

/// A byte-array or fixed-length value that is a decimal, a UUID or a
/// half-precision float, written out. Out of line: in [`plain`]'s loop these
/// took five instructions more for every value of text.
#[inline(never)]
fn push_rendered(
    arena: &mut Arena,
    scratch: &mut Vec<u8>,
    bytes: &[u8],
    info: &ColumnInfo,
) -> Result<Field> {
    match info.render {
        Render::Decimal { scale } => {
            scratch.clear();
            write_long_decimal(scratch, bytes, scale)?;
            push_bytes(arena, scratch)
        }
        Render::Uuid => {
            scratch.clear();
            write_uuid(scratch, exactly(bytes)?);
            push_bytes(arena, scratch)
        }
        Render::Float => {
            scratch.clear();
            write_float(scratch, half(*exactly(bytes)?));
            push_bytes(arena, scratch)
        }
        _ => push_bytes(arena, bytes),
    }
}

/// An INT96 time: the nanoseconds within the day, then a Julian day. Each is
/// written out as it is: the nanoseconds since 1970 fit no `i64` before 1677 or
/// after 2262, and 9999-12-31 is how many tables say that a row has no last day.
/// Out of line, as [`push_rendered`] is: in [`plain`]'s loop it took four
/// instructions more for every value of text.
#[inline(never)]
fn push_int96(arena: &mut Arena, scratch: &mut Vec<u8>, bytes: &[u8; 12]) -> Result<Field> {
    let nanos = i64::from_le_bytes(bytes[..8].try_into().expect("eight bytes"));
    let julian = u32::from_le_bytes(bytes[8..].try_into().expect("four bytes"));
    let days = nanos.div_euclid(DAY_NANOS);
    scratch.clear();
    write_date(scratch, i64::from(julian) - 2_440_588 + days);
    scratch.push(b'T');
    write_time(scratch, nanos.rem_euclid(DAY_NANOS), Unit::Nanos);
    push_bytes(arena, scratch)
}

/// The bytes of a value whose column has them at a fixed length: a delta
/// encoding stores a length for each, and in a damaged file another one.
fn exactly<const N: usize>(bytes: &[u8]) -> Result<&[u8; N]> {
    bytes.try_into().map_err(|_| {
        Error::new(format!(
            "a Parquet page holds a value of {} bytes in a column of {N}",
            bytes.len()
        ))
    })
}

/// The number an INT32 holds: of an unsigned column, its bits as they are.
#[inline]
fn int32(v: i32, render: Render) -> i64 {
    match render {
        Render::Int { signed: false } => i64::from(v as u32),
        _ => i64::from(v),
    }
}

/// An integer value, rendered by whatever the column's logical type makes of it.
fn push_number(
    arena: &mut Arena,
    scratch: &mut Vec<u8>,
    value: i64,
    info: &ColumnInfo,
) -> Result<Field> {
    scratch.clear();
    write_number(scratch, value, info.render);
    push_bytes(arena, scratch)
}

fn write_number(out: &mut Vec<u8>, value: i64, render: Render) {
    match render {
        Render::Decimal { scale } => write_decimal(out, value as i128, scale),
        Render::Date => write_date(out, value),
        Render::Time { unit } => write_time(out, value, unit),
        Render::Timestamp { unit, utc } => write_timestamp(out, value, unit, utc),
        // Past 2^63 an unsigned value has the bits of a negative one.
        Render::Int { signed: false } => {
            out.extend_from_slice(Digits::of(value as u64).bytes());
        }
        _ => {
            if value < 0 {
                out.push(b'-');
            }
            out.extend_from_slice(Digits::of(value.unsigned_abs()).bytes());
        }
    }
}

fn push_date(arena: &mut Arena, scratch: &mut Vec<u8>, days: i64) -> Result<Field> {
    scratch.clear();
    write_date(scratch, days);
    push_bytes(arena, scratch)
}

/// The digits of a number, on the stack: a string for each was an allocation
/// a cell, and lanes that share an arena wait for each other at its lock.
struct Digits {
    /// They are written from the last to the first, and end where this does.
    text: [u8; Digits::MOST],
    from: usize,
}

/// `00` to `99`.
static PAIRS: [[u8; 2]; 100] = {
    let mut pairs = [[0; 2]; 100];
    let mut n = 0;
    while n < 100 {
        pairs[n] = [b'0' + n as u8 / 10, b'0' + n as u8 % 10];
        n += 1;
    }
    pairs
};

impl Digits {
    /// As many as a `u128` has.
    const MOST: usize = 39;

    #[inline]
    fn of(value: u64) -> Digits {
        let mut digits = Digits {
            text: [b'0'; Digits::MOST],
            from: Digits::MOST,
        };
        digits.before(value);
        digits
    }

    fn of_wide(mut value: u128) -> Digits {
        /// The most digits that every `u64` of so many holds.
        const AT_ONCE: usize = 19;
        const PART: u128 = 10u128.pow(AT_ONCE as u32);
        let mut digits = Digits {
            text: [b'0'; Digits::MOST],
            from: Digits::MOST,
        };
        while value > u128::from(u64::MAX) {
            let to = digits.from - AT_ONCE;
            digits.before((value % PART) as u64);
            // The noughts before it are there.
            digits.from = to;
            value /= PART;
        }
        digits.before(value as u64);
        digits
    }

    /// Writes `value` before what there is.
    #[inline]
    fn before(&mut self, mut value: u64) {
        while value >= 100 {
            self.from -= 2;
            self.text[self.from..][..2].copy_from_slice(&PAIRS[(value % 100) as usize]);
            value /= 100;
        }
        if value >= 10 {
            self.from -= 2;
            self.text[self.from..][..2].copy_from_slice(&PAIRS[value as usize]);
        } else {
            self.from -= 1;
            self.text[self.from] = b'0' + value as u8;
        }
    }

    #[inline]
    fn bytes(&self) -> &[u8] {
        &self.text[self.from..]
    }
}

/// A float as the shortest digits that read back as the same value, laid out the
/// way JavaScript's number-to-string does it.
///
/// "Shortest round trip" does not say whether `1e-10` is written out in full, and
/// two ports that answer that differently would report a column as changed when
/// it is not. So the layout is stated: plain decimal while the exponent is
/// between -6 and 21, scientific outside it. Every port implements this one rule.
///
/// An `f32` is written from its own digits rather than from the `f64` it widens
/// to, whose shortest ones are others: 0.1f32 would print as
/// 0.10000000149011612.
fn write_float<F: Copy + Into<f64> + LowerExp + FromStr + PartialEq>(out: &mut Vec<u8>, v: F) {
    let x: f64 = v.into();
    if x.is_nan() {
        out.extend_from_slice(b"NaN");
        return;
    }
    if x.is_infinite() {
        out.extend_from_slice(if x < 0.0 { b"-Infinity" } else { b"Infinity" });
        return;
    }
    if x == 0.0 {
        out.push(b'0');
        return;
    }
    // `{:e}` gives the shortest digits as `d.ddde±X`, so the value is those
    // digits with the point after position `n`.
    let mut sci = Short::default();
    let _ = write!(sci, "{v:e}");
    let mut parts = sci.bytes().split(|&b| b == b'e');
    let mut digits = Short::default();
    for &b in parts.next().unwrap_or_default() {
        if b.is_ascii_digit() {
            digits.push(b);
        }
    }
    let k = digits.len as i32;
    let n = exponent_of(parts.next().unwrap_or_default()) + 1;
    // Halfway between two last digits it gives the upper one, and every other
    // writer the even one, unless that does not read back: under a power of two
    // the floats are closer.
    if is_halfway(x, n - k)
        && let Some((last, digits)) = digits.text[..digits.len].split_last_mut()
    {
        let even = *last & !1;
        let mut text = Short::default();
        if x < 0.0 {
            text.push(b'-');
        }
        digits.iter().chain([&even]).for_each(|&b| text.push(b));
        let _ = write!(text, "e{}", n - k);
        let read = std::str::from_utf8(text.bytes()).map(str::parse);
        if read.is_ok_and(|read| read.is_ok_and(|e: F| e == v)) {
            *last = even;
        }
    }
    let digits = digits.bytes();
    if x < 0.0 {
        out.push(b'-');
    }
    if k <= n && n <= 21 {
        out.extend_from_slice(digits);
        out.extend(std::iter::repeat_n(b'0', (n - k) as usize));
    } else if n > 0 && n <= 21 {
        out.extend_from_slice(&digits[..n as usize]);
        out.push(b'.');
        out.extend_from_slice(&digits[n as usize..]);
    } else if n > -6 && n <= 0 {
        out.extend_from_slice(b"0.");
        out.extend(std::iter::repeat_n(b'0', (-n) as usize));
        out.extend_from_slice(digits);
    } else {
        out.push(digits[0]);
        if k > 1 {
            out.push(b'.');
            out.extend_from_slice(&digits[1..]);
        }
        out.push(b'e');
        out.push(if n > 0 { b'+' } else { b'-' });
        out.extend_from_slice(Digits::of((n - 1).unsigned_abs().into()).bytes());
    }
}

/// The number after the `e` of what `{:e}` writes.
fn exponent_of(text: &[u8]) -> i32 {
    let (sign, digits) = match text {
        [b'-', digits @ ..] => (-1, digits),
        digits => (1, digits),
    };
    let more = |n: i32, &b: &u8| n * 10 + i32::from(b - b'0');
    sign * digits.iter().fold(0, more)
}

/// A few bytes of text on the stack: a float as `{:e}` writes it takes 24.
#[derive(Default)]
struct Short {
    text: [u8; 32],
    len: usize,
}

impl Short {
    fn push(&mut self, b: u8) {
        self.text[self.len] = b;
        self.len += 1;
    }

    fn bytes(&self) -> &[u8] {
        &self.text[..self.len]
    }
}

impl std::fmt::Write for Short {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let to = self.text.get_mut(self.len..self.len + s.len());
        to.ok_or(std::fmt::Error)?.copy_from_slice(s.as_bytes());
        self.len += s.len();
        Ok(())
    }
}

/// Whether `x`, whose shortest digits end at `10^q`, lies halfway between two
/// multiples of `10^q`.
///
/// It is some odd number of `2^t`. An odd number of `2^(q-1)`, for a `q` under 0,
/// is a number of `10^(q-1)` that ends in a five, so halfway; and no other is.
/// With `q` at 0 or over, a tie would take floats further apart than the ones
/// around it are.
fn is_halfway(x: f64, q: i32) -> bool {
    let bits = x.to_bits();
    let (exponent, fraction) = ((bits >> 52 & 0x7FF) as i32, bits & ((1 << 52) - 1));
    let whole = if exponent == 0 {
        fraction
    } else {
        fraction | 1 << 52
    };
    q < 0 && exponent.max(1) - 1075 + whole.trailing_zeros() as i32 == q - 1
}

/// A half-precision float, which an `f32` holds whole. It is written as that
/// `f32`, as DuckDB and Polars write it, so it also reads as the same value a
/// FLOAT column has.
fn half(bytes: [u8; 2]) -> f32 {
    let bits = u32::from(u16::from_le_bytes(bytes));
    let (sign, rest) = ((bits & 0x8000) << 16, (bits & 0x7FFF) << 13);
    let magnitude = if bits & 0x7C00 == 0x7C00 {
        // Infinity and the NaNs.
        f32::from_bits(rest | 0x7F80_0000)
    } else {
        // The exponent's bias is 127 in place of 15; a product, so that the
        // values under the least normal one come out right too.
        f32::from_bits(rest) * f32::from_bits((127 + 112) << 23)
    };
    f32::from_bits(magnitude.to_bits() | sign)
}

/// How long a UUID's text is.
const UUID_TEXT: usize = 36;

/// A UUID's 16 bytes in lower-case hex, in groups of 8, 4, 4, 4 and 12 digits,
/// as every writer of its text has it.
fn write_uuid(out: &mut Vec<u8>, bytes: &[u8; 16]) {
    // By arithmetic, not a table, so that the sixteen go at once.
    let digit = |n: u8| n + b'0' + u8::from(n > 9) * (b'a' - b'0' - 10);
    let mut hex = [0u8; 32];
    for (two, &b) in hex.as_chunks_mut::<2>().0.iter_mut().zip(bytes) {
        *two = [digit(b >> 4), digit(b & 15)];
    }
    let mut text = [b'-'; UUID_TEXT];
    text[..8].copy_from_slice(&hex[..8]);
    text[9..13].copy_from_slice(&hex[8..12]);
    text[14..18].copy_from_slice(&hex[12..16]);
    text[19..23].copy_from_slice(&hex[16..20]);
    text[24..].copy_from_slice(&hex[20..]);
    out.extend_from_slice(&text);
}

/// An unscaled integer and a scale, written out in full: `12345` at scale 2 is
/// `123.45`, which is what a CSV of the same column holds.
fn write_decimal(out: &mut Vec<u8>, unscaled: i128, scale: i32) {
    let digits = Digits::of_wide(unscaled.unsigned_abs());
    write_scaled(out, unscaled < 0, digits.bytes(), scale);
}

/// [`write_decimal`] of a value stored as bytes: two's complement, its highest
/// byte first. Inlined, as the call took `turbo` twenty instructions a value.
#[inline(always)]
fn write_long_decimal(out: &mut Vec<u8>, bytes: &[u8], scale: i32) -> Result<()> {
    if bytes.len() > size_of::<i128>() {
        return write_wide_decimal(out, bytes, scale);
    }
    write_decimal(out, big_endian(bytes), scale);
    Ok(())
}

/// The number of up to sixteen bytes in two's complement, its highest first.
#[inline(always)]
fn big_endian(bytes: &[u8]) -> i128 {
    // Eight bytes at a time from the end, the first of them with the sign
    // before them.
    let word = |bytes: &[u8]| {
        let sign = bytes.first().map_or(0, |&b| i64::from(b as i8) >> 63);
        bytes.iter().fold(sign, |word, &b| word << 8 | i64::from(b))
    };
    match bytes.split_last_chunk() {
        Some((above, low)) if !above.is_empty() => {
            i128::from(word(above)) << 64 | i128::from(u64::from_be_bytes(*low))
        }
        _ => i128::from(word(bytes)),
    }
}

/// The most digits a decimal of `length` bytes has.
fn decimal_digits(length: usize) -> usize {
    // The digits of 2 to the power of its bits but the sign's.
    (length * 8 - 1) * 30_103 / 100_000 + 1
}

/// The most digits a decimal is read with, before its point or after it, and
/// the bytes they take: those of the widest decimals the readers of Parquet
/// have (256 bits).
const DECIMAL_DIGITS: u32 = 76;
const DECIMAL_BYTES: usize = 32;

/// [`write_decimal`] of a value stored in more bytes than an `i128` has:
/// two's complement, its highest byte first.
#[cold]
#[inline(never)]
fn write_wide_decimal(out: &mut Vec<u8>, bytes: &[u8], scale: i32) -> Result<()> {
    let negative = bytes[0] & 0x80 != 0;
    // The bytes before the value that only repeat its sign.
    let sign = if negative { 0xFF } else { 0 };
    let (above, bytes) = bytes.split_at(bytes.len().saturating_sub(DECIMAL_BYTES));
    if above.iter().any(|&b| b != sign) || (bytes[0] & 0x80 != 0) != negative {
        return Err(Error::input(format!(
            "a decimal of {} bytes is wider than compara reads ({DECIMAL_BYTES} bytes, \
             {DECIMAL_DIGITS} digits)",
            above.len() + bytes.len()
        ))
        .with_hint("; no engine reads it: leave the column out of the comparison (--ignore)"));
    }
    // Its magnitude, the lowest word first.
    let mut words = [0u32; DECIMAL_BYTES / 4];
    for (i, &b) in bytes.iter().rev().enumerate() {
        words[i / 4] |= u32::from(b ^ sign) << (i % 4 * 8);
    }
    if negative {
        for w in &mut words {
            let (more, carried) = w.overflowing_add(1);
            *w = more;
            if !carried {
                break;
            }
        }
    }
    // Nine digits at a time, the lowest first.
    let mut nines = Vec::with_capacity(9);
    while nines.is_empty() || words.iter().any(|&w| w != 0) {
        let rest = words.iter_mut().rev().fold(0u64, |rest, w| {
            let v = rest << 32 | u64::from(*w);
            *w = (v / 1_000_000_000) as u32;
            v % 1_000_000_000
        });
        nines.push(rest);
    }
    let mut digits = nines.pop().unwrap_or(0).to_string();
    for nine in nines.iter().rev() {
        digits.push_str(&format!("{nine:09}"));
    }
    write_scaled(out, negative, digits.as_bytes(), scale);
    Ok(())
}

/// `digits` with the decimal point `scale` places from their end.
fn write_scaled(out: &mut Vec<u8>, negative: bool, digits: &[u8], scale: i32) {
    if negative {
        out.push(b'-');
    }
    if scale <= 0 {
        out.extend_from_slice(digits);
        for _ in 0..-scale {
            out.push(b'0');
        }
        return;
    }
    let scale = scale as usize;
    if digits.len() > scale {
        out.extend_from_slice(&digits[..digits.len() - scale]);
        out.push(b'.');
        out.extend_from_slice(&digits[digits.len() - scale..]);
    } else {
        out.extend_from_slice(b"0.");
        for _ in 0..scale - digits.len() {
            out.push(b'0');
        }
        out.extend_from_slice(digits);
    }
}

/// The civil date `days` after 1970-01-01, by the shift-the-year-to-March
/// algorithm that makes the leap rule a division rather than a table.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days.wrapping_add(719_468);
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (year + i64::from(month <= 2), month, day)
}

fn two(out: &mut Vec<u8>, value: u32) {
    out.push(b'0' + (value / 10 % 10) as u8);
    out.push(b'0' + (value % 10) as u8);
}

fn write_date(out: &mut Vec<u8>, days: i64) {
    let (year, month, day) = civil_from_days(days);
    match year {
        0..=9999 => {
            two(out, year as u32 / 100);
            two(out, year as u32 % 100);
        }
        _ => out.extend_from_slice(format!("{year:04}").as_bytes()),
    }
    out.push(b'-');
    two(out, month);
    out.push(b'-');
    two(out, day);
}

const DAY_NANOS: i64 = 86_400_000_000_000;

fn per_second(unit: Unit) -> i64 {
    match unit {
        Unit::Millis => 1_000,
        Unit::Micros => 1_000_000,
        Unit::Nanos => 1_000_000_000,
    }
}

/// The fractional part, with the trailing zeros a whole second would leave
/// dropped: `12:00:00` rather than `12:00:00.000`.
fn write_fraction(out: &mut Vec<u8>, fraction: i64, unit: Unit) {
    if fraction == 0 {
        return;
    }
    let mut fraction = fraction as u64;
    let mut places = match unit {
        Unit::Millis => 3,
        Unit::Micros => 6,
        Unit::Nanos => 9,
    };
    while fraction % 10 == 0 {
        fraction /= 10;
        places -= 1;
    }
    let mut digits = Digits::of(fraction);
    // With the noughts before it, which are there.
    digits.from = Digits::MOST - places;
    out.push(b'.');
    out.extend_from_slice(digits.bytes());
}

fn write_time(out: &mut Vec<u8>, value: i64, unit: Unit) {
    let scale = per_second(unit);
    let seconds = value.div_euclid(scale);
    let fraction = value.rem_euclid(scale);
    two(out, (seconds / 3600 % 24) as u32);
    out.push(b':');
    two(out, (seconds / 60 % 60) as u32);
    out.push(b':');
    two(out, (seconds % 60) as u32);
    write_fraction(out, fraction, unit);
}

fn write_timestamp(out: &mut Vec<u8>, value: i64, unit: Unit, utc: bool) {
    let scale = per_second(unit);
    let seconds = value.div_euclid(scale);
    let fraction = value.rem_euclid(scale);
    write_date(out, seconds.div_euclid(86_400));
    out.push(b'T');
    let time = seconds.rem_euclid(86_400);
    two(out, (time / 3600) as u32);
    out.push(b':');
    two(out, (time / 60 % 60) as u32);
    out.push(b':');
    two(out, (time % 60) as u32);
    write_fraction(out, fraction, unit);
    if utc {
        out.push(b'Z');
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(f: impl Fn(&mut Vec<u8>)) -> String {
        let mut out = Vec::new();
        f(&mut out);
        String::from_utf8(out).expect("ascii")
    }

    /// The estimate is made from the footer by one reader and weighed by this
    /// one: both take the text of a column whose values are kept as what each
    /// adds to the one before, not the pages it is in, and only of such a one.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "the fixtures are read through a file-backed memory map, which Miri does not support"
    )]
    fn the_estimate_counts_front_coded_text_as_it_decodes() {
        let bytes = |path: &Path| {
            let first = crate::parquet::figures(path).unwrap().expanded;
            match Reader::open(path).unwrap().figures() {
                crate::memory::Input::Parquet { bytes, .. } => assert_eq!(bytes, first, "{path:?}"),
                _ => unreachable!(),
            }
            first
        };
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/formats");
        // Its pages expand to 6,013 bytes, those of four columns to less than
        // their text.
        let more = (1_812 - 639) + (1_732 - 1_620) + (1_968 - 975) + (493 - 487);
        assert_eq!(bytes(&root.join("b_dba_v1.parquet")), 6_013 + more);
        // The lists of encodings in its footer the other way about: RLE last.
        let mut file = std::fs::read(root.join("b_dba_v1.parquet")).unwrap();
        for at in 0..file.len() - 3 {
            if file[at..at + 3] == [0x25, 6, 14] {
                file[at + 1..at + 3].reverse();
            }
        }
        let name = format!("compara-front-coded-{}.parquet", std::process::id());
        let turned = std::env::temp_dir().join(name);
        std::fs::write(&turned, file).unwrap();
        assert_eq!(bytes(&turned), 6_013 + more);
        std::fs::remove_file(turned).unwrap();
        // Its text is less than its pages, or not told by the footer.
        assert_eq!(bytes(&root.join("half_delta.parquet")), 313);
        // Of two columns the text is more, but in a dictionary: held once.
        assert_eq!(bytes(&root.join("a_dict_snappy.parquet")), 10_757);
    }

    /// A name is looked up by the bytes it is shown as, not copied.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "safe code only: the native run covers it, and it takes minutes here"
    )]
    fn a_name_reads_as_the_column_is_called() {
        let mut state = 7u32;
        for len in (0..12).cycle().take(4_000) {
            let name: Vec<u8> = (0..len)
                .map(|_| {
                    state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                    *b"ab\xC3\xA9\xE2\x82\xAC\xFF\xF0\x9F"
                        .get((state >> 16) as usize % 10)
                        .expect("one of ten")
                })
                .collect();
            let read: Vec<u8> = Reader::read_as(&name).collect();
            let shown = schema_name(&name).expect("a short name");
            assert_eq!(read, shown.as_bytes(), "{name:?}");
            assert_eq!(shown, String::from_utf8_lossy(&name));
        }
    }

    /// No value from the least to the greatest a footer tells is written longer
    /// than they bound it, and the longest is written near that: numbers,
    /// decimals, dates and times, in every type that stores them.
    #[test]
    fn values_are_written_no_longer_than_their_chunk_s_ends_tell() {
        let mut renders = vec![
            Render::Int { signed: true },
            Render::Int { signed: false },
            Render::Date,
        ];
        renders.extend([-3, 0, 1, 2, 9, 25].map(|scale| Render::Decimal { scale }));
        for unit in [Unit::Millis, Unit::Micros, Unit::Nanos] {
            renders.extend([false, true].map(|utc| Render::Timestamp { unit, utc }));
        }
        let mut state = 9u64;
        let mut random = || {
            state = (state.wrapping_mul(6_364_136_223_846_793_005)).wrapping_add(1_442_695);
            (state >> 11) as i64
        };
        let stored = |physical, v: i64| match physical {
            Physical::Int32 => (v as i32).to_le_bytes().to_vec(),
            Physical::Int64 => v.to_le_bytes().to_vec(),
            _ => i128::from(v).to_be_bytes().to_vec(),
        };
        let (rounds, mut told) = (if cfg!(miri) { 8 } else { 4_000 }, 0);
        for physical in [Physical::Int32, Physical::Int64, Physical::FixedLen] {
            let bits = if physical == Physical::Int32 { 31 } else { 63 };
            for _ in 0..rounds {
                let mut end = || {
                    let v = random() << 1 >> (64 - bits + random() as u32 % bits);
                    if random() % 2 == 0 { v } else { !v }
                };
                let (one, other) = (end(), end());
                let (least, greatest) = (one.min(other), one.max(other));
                let span = Span::of(
                    physical,
                    &stored(physical, least),
                    &stored(physical, greatest),
                );
                let apart = greatest.abs_diff(least);
                for &render in &renders {
                    let Some(most) = span.widest(render) else {
                        continue;
                    };
                    told += 1;
                    for i in 0..12 {
                        let v = match i {
                            0 => least,
                            1 => greatest,
                            2 if least <= 0 && greatest >= 0 => 0,
                            3 if least <= -1 && greatest >= -1 => -1,
                            _ => least.wrapping_add_unsigned(random() as u64 % apart.max(1)),
                        };
                        let long = text(|out| write_number(out, v, render)).len() as u64;
                        assert!(long <= most, "{render:?} {least}..={greatest}: {v}, {most}");
                    }
                }
                let signed = Render::Int { signed: true };
                let [x, y] =
                    [least, greatest].map(|v| text(|out| write_number(out, v, signed)).len());
                let widest = span.widest(signed).unwrap();
                assert!(
                    widest <= x.max(y) as u64 + 1,
                    "{least}..={greatest}: {widest}"
                );
            }
        }
        assert!(told > rounds * 15, "{told}");
        // Told the wrong way round, not at all or of another type: nothing.
        let four = 7i32.to_le_bytes();
        for (physical, least, greatest) in [
            (Physical::Int32, &four[..], &(-7i32).to_le_bytes()[..]),
            (Physical::Int64, &four[..], &four[..]),
            (Physical::Int32, &[], &four[..]),
            (Physical::Double, &[0; 8], &[0; 8]),
            (Physical::FixedLen, &[0; 17], &[0; 17]),
        ] {
            assert_eq!(Span::of(physical, least, greatest), Span::default());
        }
        assert_eq!(Span::default().widest(Render::Date), None);
        // Of byte arrays, whether both are text, or the start of one.
        let bytes = |least: &[u8], greatest: &[u8]| Span::of(Physical::ByteArray, least, greatest);
        for text in ["", "z", "caf\u{e9}", "\u{1F980}"] {
            assert_eq!(bytes(b"", text.as_bytes()), Span::default(), "{text}");
        }
        assert_eq!(bytes(b"a", &"caf\u{e9}".as_bytes()[..4]), Span::default());
        for high in [&[0xFF, 0x01][..], b"caf\xE9 au lait"] {
            assert_eq!(bytes(b"a", high), Span::BYTES);
            assert_eq!(bytes(high, b"z"), Span::BYTES);
        }
        assert_eq!(Span::BYTES.widest(Render::Decimal { scale: 2 }), None);
        // The chunk of a wide file takes no more for it.
        assert!(size_of::<Chunk>() <= 64, "{}", size_of::<Chunk>());
    }

    /// Numbers, decimals, dates and times as the standard library's formatting
    /// has them, at every length and beside each power of ten, and floats that
    /// read back as themselves.
    #[test]
    fn typed_cells_are_written_as_the_standard_library_has_them() {
        let int = |signed| Render::Int { signed };
        let mut state = 5u64;
        let mut random = || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(0x9E37_79B9_7F4A_7C15);
            state ^ state >> 29
        };
        let mut values = vec![0, 1, u128::MAX, 1 << 127, u128::from(u64::MAX) + 1];
        for power in (0..39).map(|n| 10u128.pow(n)) {
            values.extend([power - 1, power, power + 1, power * 3]);
        }
        for i in 0..if cfg!(miri) { 40 } else { 20_000 } {
            values.push((u128::from(random()) << 64 | u128::from(random())) >> (i % 128));
        }
        for value in values {
            assert_eq!(Digits::of_wide(value).bytes(), value.to_string().as_bytes());
            let (word, wide) = (value as i64, value as i128);
            for word in [word, word.wrapping_neg()] {
                let signed = text(|o| write_number(o, word, int(true)));
                assert_eq!(signed, word.to_string());
                let unsigned = text(|o| write_number(o, word, int(false)));
                assert_eq!(unsigned, (word as u64).to_string());
            }
            for scale in [1usize, 4, 38, 45] {
                let sign = if wide < 0 { "-" } else { "" };
                let digits = format!("{:0>1$}", wide.unsigned_abs(), scale + 1);
                let (whole, rest) = digits.split_at(digits.len() - scale);
                let got = text(|o| write_decimal(o, wide, scale as i32));
                assert_eq!(got, format!("{sign}{whole}.{rest}"));
            }
            let days = word % 5_000_000;
            let (year, month, day) = civil_from_days(days);
            let date = format!("{year:04}-{month:02}-{day:02}");
            assert_eq!(text(|o| write_date(o, days)), date);
            for (unit, places) in [(Unit::Millis, 3), (Unit::Micros, 6), (Unit::Nanos, 9)] {
                let fraction = (word % per_second(unit)).abs();
                let want = format!(".{fraction:0places$}");
                let want = want.trim_end_matches('0').trim_end_matches('.');
                assert_eq!(text(|o| write_fraction(o, fraction, unit)), want);
            }
            let (double, single) = (f64::from_bits(word as u64), f32::from_bits(word as u32));
            if double.is_finite() && double != 0.0 {
                assert_eq!(text(|o| write_float(o, double)).parse(), Ok(double));
            }
            if single.is_finite() && single != 0.0 {
                assert_eq!(text(|o| write_float(o, single)).parse(), Ok(single));
            }
        }
    }

    /// A decimal of more bytes than an `i128` has: as the `i128` reads where it
    /// holds the value, the widest ones, and those that are too wide.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "safe code only: the native run covers it, and it outlasts the night's run here"
    )]
    fn a_wide_decimal_is_written_whole() {
        let wide = |bytes: &[u8], scale| text(|o| write_wide_decimal(o, bytes, scale).unwrap());
        let mut state = 9u64;
        for i in 0..4_000 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let value = ((i128::from(state as i64) << 64) | i128::from(state >> 3)) >> (i % 128);
            for value in [value, -value, i128::MIN, i128::MAX, 0] {
                let sign = if value < 0 { 0xFF } else { 0 };
                let bytes = [&[sign; 24][..1 + i % 24], &value.to_be_bytes()].concat();
                for scale in [0, 2, 40, -3] {
                    let want = text(|o| write_decimal(o, value, scale));
                    assert_eq!(wide(&bytes, scale), want, "{value} {scale}");
                }
            }
        }
        let most = "57896044618658097711785492504343953926634992332820282019728792003956564819967";
        let mut bytes = [0xFF; 32];
        bytes[0] = 0x7F;
        assert_eq!(wide(&bytes, 0), most);
        assert_eq!(wide(&[&[0; 9][..], &bytes].concat(), 0), most);
        bytes = [0; 32];
        bytes[0] = 0x80;
        assert_eq!(wide(&bytes, 0), format!("-{}8", &most[..76]));
        assert_eq!(
            wide(&bytes, 76),
            format!("-{}.{}8", &most[..1], &most[1..76])
        );
        for above in [0, 1, 0x7F, 0x80] {
            let said = write_wide_decimal(&mut Vec::new(), &[&[above][..], &bytes].concat(), 0);
            let said = said.unwrap_err().to_string();
            assert!(said.starts_with("a decimal of 33 bytes is wider"), "{said}");
        }
    }

    #[test]
    fn an_unsigned_number_is_written_without_a_sign() {
        let kind = |physical, signed| ValueKind {
            physical,
            render: Render::Int { signed },
            type_length: 0,
        };
        let written = |kind: ValueKind, raw: i64| text(|o| kind.write(&raw.to_le_bytes(), o));
        let of_64 = kind(Physical::Int64, false);
        assert_eq!(written(of_64, -1), "18446744073709551615");
        assert_eq!(written(of_64, i64::MIN), "9223372036854775808");
        assert_eq!(written(of_64, i64::MAX), "9223372036854775807");
        assert_eq!(written(kind(Physical::Int64, true), -1), "-1");
        assert_eq!(written(kind(Physical::Int32, false), -1), "4294967295");
    }

    /// No value of a word is written longer than [`ValueKind::written_most`].
    #[test]
    fn a_word_is_written_no_longer_than_its_kind_says() {
        let (utc, signed) = (true, true);
        let mut renders = vec![
            Render::Date,
            Render::Int { signed },
            Render::Int { signed: false },
        ];
        renders.extend([-76, -1, 0, 1, 18, 19, 76].map(|scale| Render::Decimal { scale }));
        for unit in [Unit::Millis, Unit::Micros, Unit::Nanos] {
            renders.extend([Render::Time { unit }, Render::Timestamp { unit, utc }]);
        }
        use Physical::{Boolean, Double, Float, Int32, Int64};
        let floats = [
            -1.234_567_890_123_456_7e-6,
            -1.797_693_134_862_315_7e308,
            -5e-324,
        ]
        .map(f64::to_bits);
        let words = [
            0,
            1,
            i64::MIN as u64,
            i64::MAX as u64,
            i64::MIN as u64 / 7 * 9,
            u64::MAX,
        ];
        for physical in [Boolean, Int32, Int64, Float, Double] {
            for &render in &renders {
                let kind = ValueKind {
                    physical,
                    render,
                    type_length: 0,
                };
                for word in words.into_iter().chain(floats) {
                    let long = text(|o| kind.write(&word.to_le_bytes(), o));
                    assert!(long.len() <= kind.written_most(), "{kind:?} {long}");
                }
            }
        }
    }

    /// The columnar path writes a long decimal from its bytes, in no more than
    /// it takes one to need, and leaves those that are not read to this reader.
    #[test]
    fn a_long_decimal_is_written_in_no_more_than_its_kind_needs() {
        for length in 9..=DECIMAL_BYTES {
            for scale in [0, 2, 38, 76, 90, -3] {
                let kind = ValueKind {
                    physical: Physical::FixedLen,
                    render: Render::Decimal { scale },
                    type_length: length,
                };
                assert!(kind.is_long_decimal() && !kind.is_text() && !kind.is_word());
                let mut longest = 0;
                for (first, rest) in [(0x80, 0), (0x7F, 0xFF), (0xFF, 0xFF), (0, 0), (0, 1)] {
                    let mut bytes = vec![rest; length];
                    bytes[0] = first;
                    let got = text(|o| kind.write(&bytes, o));
                    let want = text(|o| write_long_decimal(o, &bytes, scale).expect("read"));
                    assert_eq!(got, want);
                    longest = longest.max(got.len());
                }
                let most = kind.written_most();
                assert!(longest <= most, "{length} {scale}: {longest} of {most}");
                assert_eq!(kind.written_mostly(), most);
            }
        }
        let kind = |physical, render, type_length| ValueKind {
            physical,
            render,
            type_length,
        };
        let decimal = Render::Decimal { scale: 2 };
        assert!(!kind(Physical::FixedLen, decimal, DECIMAL_BYTES + 1).is_long_decimal());
        assert!(!kind(Physical::FixedLen, decimal, 8).is_long_decimal());
        assert!(!kind(Physical::ByteArray, decimal, 0).is_long_decimal());
        // Bytes of a fixed length are text, but those that would be read as a
        // word.
        assert!(kind(Physical::FixedLen, Render::Text, 9).is_text());
        assert!(!kind(Physical::FixedLen, Render::Text, 8).is_text());
        assert!(kind(Physical::ByteArray, Render::Text, 0).is_text());
    }

    /// Times and UUIDs are written as long as a budget takes them to be.
    #[test]
    fn a_time_or_a_uuid_is_written_as_long_as_its_kind_mostly_is() {
        let kind = |physical, render| ValueKind {
            physical,
            render,
            type_length: 16,
        };
        let long = |kind: ValueKind, stored: &[u8]| text(|o| kind.write(stored, o)).len();
        for unit in [Unit::Millis, Unit::Micros, Unit::Nanos] {
            // A second of 2026 and all of its fraction but one.
            let stamp = 1_798_416_000 * per_second(unit) - 1;
            for utc in [true, false] {
                let kind = kind(Physical::Int64, Render::Timestamp { unit, utc });
                assert_eq!(long(kind, &stamp.to_le_bytes()), kind.written_mostly());
            }
            let kind = kind(Physical::Int64, Render::Time { unit });
            let time = (stamp % (86_400 * per_second(unit))).to_le_bytes();
            assert_eq!(long(kind, &time), kind.written_mostly());
        }
        let uuid = kind(Physical::FixedLen, Render::Uuid);
        assert_eq!(long(uuid, &[0xA5; 16]), uuid.written_mostly());
        assert_eq!(kind(Physical::Int64, Render::Date).written_mostly(), 0);
        // Sixteen bytes of which half are no ASCII, each a character of three.
        let hash = kind(Physical::FixedLen, Render::Text);
        let half = b"\xFFa\xFEb\xFDc\xFCd\xFBe\xFAf\xF9g\xF8h";
        let shown = String::from_utf8_lossy(half).len();
        assert_eq!(shown, hash.written_mostly());
    }

    #[test]
    fn dates_are_written_the_way_a_csv_of_the_same_column_would() {
        assert_eq!(text(|o| write_date(o, 0)), "1970-01-01");
        assert_eq!(text(|o| write_date(o, 19_723)), "2024-01-01");
        assert_eq!(text(|o| write_date(o, -1)), "1969-12-31");
        assert_eq!(text(|o| write_date(o, 19_782)), "2024-02-29");
    }

    #[test]
    fn timestamps_drop_a_zero_fraction_and_keep_a_real_one() {
        assert_eq!(
            text(|o| write_timestamp(o, 1_704_067_200_000, Unit::Millis, true)),
            "2024-01-01T00:00:00Z"
        );
        assert_eq!(
            text(|o| write_timestamp(o, 1_704_067_200_500, Unit::Millis, false)),
            "2024-01-01T00:00:00.5"
        );
        assert_eq!(
            text(|o| write_timestamp(o, -1, Unit::Millis, false)),
            "1969-12-31T23:59:59.999"
        );
    }

    /// The bytes are pyarrow's. The first three times are more nanoseconds
    /// from 1970 than an i64 counts. The last is none a writer here gives: its
    /// nanoseconds are under zero, so before its day.
    #[test]
    fn an_int96_is_its_day_and_its_time_whatever_the_year() {
        let info = ColumnInfo {
            name: 0..0,
            physical: Physical::Int96,
            render: Render::Timestamp {
                unit: Unit::Nanos,
                utc: false,
            },
            mixed: false,
            bytes: false,
            type_length: 0,
            max_def_level: 0,
        };
        for (nanos, julian, want) in [
            (
                86_399_999_999_000i64,
                5_373_484u32,
                "9999-12-31T23:59:59.999999",
            ),
            (0, 1_721_426, "0001-01-01T00:00:00"),
            (0, 2_547_340, "2262-04-12T00:00:00"),
            (86_399_500_000_000, 2_440_587, "1969-12-31T23:59:59.5"),
            (11_045_000_000_000, 2_461_043, "2026-01-02T03:04:05"),
            (-1_000_000_000, 2_440_588, "1969-12-31T23:59:59"),
        ] {
            let mut page = nanos.to_le_bytes().to_vec();
            page.extend_from_slice(&julian.to_le_bytes());
            let mut arena = Arena::default();
            plain(&page, 1, &info, &mut arena, &mut Vec::new()).unwrap();
            assert_eq!(String::from_utf8(arena.bytes).unwrap(), want);
        }
    }

    #[test]
    fn floats_take_the_layout_every_port_agrees_on() {
        let f = |v: f64| text(|o| write_float(o, v));
        assert_eq!(f(0.0), "0");
        assert_eq!(f(3.0), "3");
        assert_eq!(f(0.5), "0.5");
        assert_eq!(f(-0.25), "-0.25");
        assert_eq!(f(1e10), "10000000000");
        assert_eq!(f(1e-10), "1e-10");
        assert_eq!(f(1.5e22), "1.5e+22");
        assert_eq!(f(0.000001), "0.000001");
        assert_eq!(f(f64::NAN), "NaN");
        assert_eq!(f(f64::NEG_INFINITY), "-Infinity");
        assert_eq!(text(|o| write_float(o, 0.1f32)), "0.1");
    }

    /// The upper of two last digits as near was written, and a CSV of the same
    /// numbers has the even one.
    #[test]
    fn a_float_halfway_between_two_spellings_takes_the_even_one() {
        let single = |v: f64| text(|o| write_float(o, v as f32));
        let double = |v: f64| text(|o| write_float(o, v));
        assert_eq!(single(324.328_125), "324.32812");
        assert_eq!(single(-2.457_031_25), "-2.4570312");
        assert_eq!(single(1_721_133.25), "1721133.2");
        assert_eq!(single(5.003_906_25), "5.0039062");
        assert_eq!(double(-4_729_343_230_341.0 / 64.0), "-73895987974.07812");
        assert_eq!(
            double(-4_694_777_949_325_041.0 / 4.0),
            "-1173694487331260.2"
        );
        // The upper one where it is the even one.
        assert_eq!(single(1_721_133.75), "1721133.8");
        // As a power of two is, whose even digit reads back as the float under it.
        let power = 1.0 / f64::from(1 << 24);
        assert_eq!(double(power), "5.960464477539063e-8");
        assert_eq!(double(-power), "-5.960464477539063e-8");
        // An odd last digit that is the nearest one stays.
        assert_eq!(single(324.328_16), "324.32816");
        assert_eq!(double(0.3), "0.3");
        assert_eq!(double(f64::from_bits(1)), "5e-324");
    }

    /// Every half-precision value against the arithmetic the format defines it
    /// by, and none written longer than its column counts.
    #[test]
    fn a_half_precision_float_is_the_number_its_bits_are() {
        // Not `powi`, which no platform has to get right to the last bit.
        let two_to = |n: i32| f64::from_bits(((1023 + n) as u64) << 52);
        for bits in (0..=u16::MAX).step_by(if cfg!(miri) { 251 } else { 1 }) {
            let (exponent, fraction) = (i32::from(bits >> 10 & 31), f64::from(bits & 1023));
            let magnitude = match exponent {
                0 => fraction * two_to(-24),
                31 if fraction == 0.0 => f64::INFINITY,
                31 => f64::NAN,
                _ => (1024.0 + fraction) * two_to(exponent - 25),
            };
            let want = if bits >> 15 == 1 {
                -magnitude
            } else {
                magnitude
            };
            let got = half(bits.to_le_bytes());
            if want.is_nan() {
                assert!(got.is_nan(), "{bits:#x}");
            } else {
                assert_eq!(f64::from(got).to_bits(), want.to_bits(), "{bits:#x}");
            }
            assert!(text(|o| write_float(o, got)).len() <= 24, "{bits:#x}");
        }
    }

    #[test]
    fn a_uuid_is_written_in_its_five_groups() {
        let uuid = |v: u128| text(|o| write_uuid(o, &v.to_be_bytes()));
        assert_eq!(uuid(0), "00000000-0000-0000-0000-000000000000");
        assert_eq!(
            uuid(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210),
            "01234567-89ab-cdef-fedc-ba9876543210"
        );
        assert_eq!(uuid(u128::MAX), "ffffffff-ffff-ffff-ffff-ffffffffffff");
    }

    /// The logical types of a length of their own, on a column of another
    /// type or length, say nothing of its values: they are what they are.
    #[test]
    fn a_uuid_or_a_float16_of_another_length_is_its_bytes() {
        let read = |physical, type_length, logical| {
            let element = SchemaElement {
                physical: None,
                type_length,
                repetition: 0,
                name: 0..0,
                num_children: 0,
                converted: None,
                scale: 0,
                logical: Some(logical),
            };
            render_for(physical, &element)
        };
        use Physical::{ByteArray, Double, FixedLen};
        assert_eq!(read(FixedLen, 16, Render::Uuid), Render::Uuid);
        assert_eq!(read(FixedLen, 2, Render::Float), Render::Float);
        assert_eq!(read(FixedLen, 8, Render::Uuid), Render::Text);
        assert_eq!(read(FixedLen, 16, Render::Float), Render::Text);
        assert_eq!(read(ByteArray, 16, Render::Uuid), Render::Text);
        assert_eq!(read(Double, 2, Render::Float), Render::Double);
        // A page of a delta encoding has a length for each value.
        assert_eq!(exactly::<2>(b"ab").unwrap(), b"ab");
        for wrong in [&b"a"[..], b"", b"abc"] {
            assert!(exactly::<2>(wrong).is_err());
        }
    }

    /// A mark is of one way to have a column, and is none without this process's
    /// secret, or of another length.
    #[test]
    fn a_mark_stands_for_one_way_to_have_a_column() {
        let every: Vec<Render> = (-1..200).filter_map(Render::numbered).collect();
        // Seventeen, and the decimals by their scale.
        assert_eq!(every.len(), 17 + 2 * DECIMAL_DIGITS as usize + 1);
        for (n, &render) in every.iter().enumerate() {
            assert_eq!(render.number(), n as i64, "{render:?}");
            for (id, type_length) in (0..8).zip([0, 1, 16, i32::MAX as u32].into_iter().cycle()) {
                let own = Own {
                    physical: Physical::from_id(id).unwrap(),
                    render,
                    type_length,
                    nullable: id % 2 == 0,
                };
                let mark = own.mark();
                assert_eq!(Own::marked(&mark), Some(own));
                let foreign = [&[0; 8], &mark[8..]].concat();
                for other in [&foreign[..], &mark[..15], &mark[8..], &[]] {
                    assert_eq!(Own::marked(other), None, "{own:?}");
                }
            }
        }
    }

    /// A file whose footer this reader refuses alone is refused as the first
    /// or a later one of a directory too, whose footers are joined by a reader
    /// of their own: every byte of one changed to each byte that ends a struct, has no
    /// type or starts a field, a string or a list.
    #[test]
    fn a_footer_refused_alone_is_refused_in_a_directory() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/formats/a_dict_snappy.parquet"
        );
        let mut file = std::fs::read(path).unwrap();
        let sound = file.clone();
        let end = file.len() - 8;
        let long = u32::from_le_bytes(file[end..end + 4].try_into().unwrap()) as usize;
        let (from, mut refused) = (end - long, 0);
        let sound = &sound[from..end];
        let mut read = Vec::new();
        // Miri takes half an hour over all of them.
        for at in (from..end).step_by(if cfg!(miri) { 131 } else { 1 }) {
            let was = file[at];
            for is in [0x00, 0x10, 0x15, 0x18, 0x19, 0x20, 0xF0] {
                file[at] = is;
                if let Err(e) = read_metadata(&file, from..end) {
                    refused += 1;
                    let (one, two) = (&file[from..end], sound);
                    for parts in [[(0, two), (0, one)], [(0, one), (0, two)]] {
                        let joined = crate::parquet::merge_footers(
                            &mut crate::parquet::Slices(parts.to_vec()),
                            &["one", "two"],
                            0,
                            None,
                        )
                        .and_then(|footer| read_metadata(&footer, 0..footer.len()));
                        if joined.is_ok() {
                            read.push(format!("byte {} is {is:#x}: {e}", at - from));
                        }
                    }
                }
            }
            file[at] = was;
        }
        assert!(read.is_empty(), "{} read: {read:#?}", read.len());
        assert!(cfg!(miri) || refused > long, "{refused} of {long} bytes");
    }

    /// Files that mean different things by the types they share, or store a
    /// column in other types, joined: each value reads as it does in its own
    /// file, no column of two kinds has one for the columnar path, and what
    /// reading it takes is counted by what each of its chunks is.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "the fixtures are read through a file-backed memory map, which Miri does not support"
    )]
    fn a_joined_file_s_chunks_read_as_their_own_file_has_them() {
        let formats = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/formats");
        for (files, alike) in [
            (&["kinds_1", "kinds_2"][..], &["id", "name"][..]),
            (&["kinds_2", "kinds_1"], &["id", "name"]),
            (
                &["stores_1", "stores_2", "stores_3"],
                &["i", "there", "name"],
            ),
            (
                &["stores_3", "stores_1", "stores_2"],
                &["i", "there", "name"],
            ),
            (
                &["stores_2", "stores_3", "stores_1"],
                &["i", "there", "name"],
            ),
        ] {
            let paths = files.iter().map(|n| format!("{formats}/{n}.parquet"));
            let paths: Vec<String> = paths.collect();
            let parts = paths.iter().map(|p| std::fs::read(p).expect("a fixture"));
            let parts: Vec<Vec<u8>> = parts.collect();
            let parts = parts.iter().zip(&paths);
            let parts: Vec<(&str, &[u8])> = parts.map(|(p, n)| (n.as_str(), &p[..])).collect();
            let whole = crate::parquet::joined_file(&parts);
            let stored = values(&whole).unwrap();
            let name = format!("compara-{}-{}", files.join("-"), std::process::id());
            let path = std::env::temp_dir().join(name);
            std::fs::write(&path, &whole).unwrap();
            let joined = Reader::open(&path).unwrap();
            let own = paths.iter().map(|p| Reader::open(Path::new(p)).unwrap());
            let own: Vec<Reader> = own.collect();
            for (leaf, name) in joined.column_names().unwrap().iter().enumerate() {
                let one_kind = alike.contains(&name.as_str());
                assert_eq!(stored[leaf].kind.is_some(), one_kind, "{name}");
                let read = |reader: &Reader| -> (Vec<Option<Vec<u8>>>, u64) {
                    let (fields, arena) = reader
                        .project(&[Some(name)], 1, usize::MAX, None)
                        .unwrap_or_else(|e| panic!("{name}: {e}"));
                    let text = |&f: &Field| {
                        let at = super::super::field::offset_of(f);
                        let len = super::super::field::len_of(f);
                        is_real(f).then(|| arena[at..at + len].to_vec())
                    };
                    let held = fields.len() as u64 * FIELD_BYTES + arena.len() as u64;
                    (fields.iter().map(text).collect(), held)
                };
                let (got, held) = read(&joined);
                let want: Vec<_> = own.iter().flat_map(|file| read(file).0).collect();
                assert_eq!(got, want, "{name}");
                let need = joined.need(&[Some(leaf)], u64::MAX).unwrap();
                assert!(
                    need.least <= held && held <= need.held,
                    "{name}: {need:?}, {held} held"
                );
                let text = got.iter().flatten().map(Vec::len).sum::<usize>() as u64;
                assert!(text <= joined.text(&[Some(leaf)], u64::MAX), "{name}");
            }
            // A file that is mapped cannot be removed on every system.
            drop(joined);
            std::fs::remove_file(&path).unwrap();
        }
    }

    #[test]
    fn a_decimal_is_written_out_in_full() {
        assert_eq!(text(|o| write_decimal(o, 12_345, 2)), "123.45");
        assert_eq!(text(|o| write_decimal(o, -5, 3)), "-0.005");
        assert_eq!(text(|o| write_decimal(o, 7, 0)), "7");
        assert_eq!(text(|o| write_decimal(o, 12, -2)), "1200");
    }

    /// A ULEB128 varint, and one of a zigzag-encoded value: the delta
    /// encodings' header fields.
    fn varint(mut n: u64, out: &mut Vec<u8>) {
        while n >= 0x80 {
            out.push(n as u8 | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
    }

    /// A DELTA_BINARY_PACKED run of one value: its header alone.
    fn one_delta(value: i64, out: &mut Vec<u8>) {
        for n in [128, 4, 1] {
            varint(n, out);
        }
        varint(((value << 1) ^ (value >> 63)) as u64, out);
    }

    /// Every Parquet file in the fixtures, `need` against what `project`
    /// holds: never under it, except for a prefix-shared byte array, whose
    /// values can be longer than its pages, which `project`'s room stops; and
    /// its certain part never over it, prefix-shared or not.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "the fixtures are read through a file-backed memory map, which Miri does not support"
    )]
    fn the_need_is_never_under_what_a_decode_holds() {
        let mut files = Vec::new();
        let mut dirs = vec![std::path::PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures"
        ))];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).expect("fixtures") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    dirs.push(path);
                } else if path.extension().is_some_and(|e| e == "parquet") {
                    files.push(path);
                }
            }
        }
        files.sort();
        assert!(files.len() > 20, "{} fixtures", files.len());
        // Files whose certain part is all they hold: their pages say it.
        let mut exact = 0;
        for path in files {
            let Ok(reader) = Reader::open(&path) else {
                continue;
            };
            let names = reader.column_names().unwrap();
            let wanted: Vec<Option<&str>> = names.iter().map(|n| Some(n.as_str())).collect();
            let leaves: Vec<Option<usize>> = (0..names.len()).map(Some).collect();
            let need = reader.need(&leaves, u64::MAX).unwrap();
            let Ok((fields, arena)) = reader.project(&wanted, 1, usize::MAX, None) else {
                continue;
            };
            let held = (fields.len() * 8 + arena.len()) as u64;
            assert!(
                need.least <= held,
                "{}: {need:?}, {held} held",
                path.display()
            );
            assert!(
                need.least + need.least_first <= need.held + need.first,
                "{}: {need:?}",
                path.display()
            );
            assert!(
                need.held >= held,
                "{}: {need:?}, {held} held",
                path.display()
            );
            exact += usize::from(need.least == held && !arena.is_empty());
            // Given what it needs, every way of decoding it answers, the
            // same; and given less than it needs for certain, none does.
            let room = |lanes: u64, less: u64| super::super::Room {
                most: need.held + need.beside(lanes) - less,
                later: 0,
                text: need.text.clone(),
                budget: need.held + need.beside(lanes) + (1 << 20),
                least: 0,
                smaller: None,
                flag: true,
                shared: None,
            };
            for lanes in [1, 3] {
                let (room, ways) = (room(lanes, 0), lanes as usize);
                let (f, bytes) = reader
                    .project(&wanted, ways, usize::MAX, Some(&room))
                    .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
                assert_eq!(f.len(), fields.len(), "{}", path.display());
                let value = |fields: &[Field], arena: &[u8], i: usize| {
                    is_real(fields[i]).then(|| {
                        let at = super::super::field::offset_of(fields[i]);
                        arena[at..at + super::super::field::len_of(fields[i])].to_vec()
                    })
                };
                for i in 0..f.len() {
                    let (x, y) = (value(&fields, &arena, i), value(&f, &bytes, i));
                    assert_eq!(x, y, "{}, cell {i}", path.display());
                }
            }
            let certain = need.least + need.least_first;
            let room = room(1, need.held + need.beside(1) + 1 - certain);
            let refused = reader.project(&wanted, 1, usize::MAX, Some(&room));
            assert!(refused.is_err(), "{}: {need:?}", path.display());
        }
        assert!(exact > 0, "no fixture's certain part was all it held");
    }

    /// A damaged page of prefix-shared text: its lengths are more than it
    /// holds, and counted they would ask for a budget to refuse it under.
    #[test]
    fn lengths_no_prefix_shared_page_has_are_refused_before_they_are_counted() {
        // "ab", "abcd", "d": 5 bytes of suffixes.
        assert_eq!(shared_lengths(&[0, 2, 0], &[2, 2, 1], 5).unwrap(), (7, 4));
        for (prefixes, suffixes, said) in [
            ([0, 2, 0], [2, 2, 2], "ends mid-value"),
            ([0, 2, 0], [2, i64::MAX, 1], "ends mid-value"),
            ([0, 3, 0], [2, 2, 1], "longer than the value before it"),
            (
                [0, i64::MAX, 0],
                [2, 2, 1],
                "longer than the value before it",
            ),
        ] {
            let e = shared_lengths(&prefixes, &suffixes, 5).expect_err(said);
            assert!(e.to_string().contains(said), "{e}");
        }
    }

    /// A budget may leave more than the process can have (`ulimit -d`, a
    /// container): the text may still fit, so the arena grows as it fills.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri stops at an allocation this large instead of failing it"
    )]
    fn room_ahead_of_text_that_is_not_to_be_had_is_done_without() {
        let room = super::super::Room {
            most: u64::MAX,
            later: 0,
            text: Vec::new(),
            budget: u64::MAX,
            least: 0,
            smaller: None,
            flag: true,
            shared: None,
        };
        let mut arena = Arena {
            limit: Some(Limit {
                room: &room,
                path: "a.parquet",
                held: 0,
                beside: 0,
            }),
            ..Default::default()
        };
        arena.ahead(1 << 60).unwrap();
        for _ in 0..3 {
            push_bytes(&mut arena, &[b'x'; 100_000]).unwrap();
        }
        assert_eq!(arena.bytes.len(), 300_000);
    }

    /// One value of `len` bytes, page by page as each encoding lays it out:
    /// plain, a dictionary page, delta-length, delta byte array, and a
    /// fixed-length column. A value one byte past a field is refused by each,
    /// as an input error that says its length; one that fits is read whole.
    #[test]
    fn a_value_longer_than_a_field_is_refused_in_every_encoding() {
        for len in [MAX_FIELD_LEN as usize, MAX_FIELD_LEN as usize + 1] {
            let value = vec![b'x'; len];
            let text = ColumnInfo {
                name: 0..0,
                physical: Physical::ByteArray,
                render: Render::Text,
                mixed: false,
                bytes: false,
                type_length: 0,
                max_def_level: 0,
            };
            let fixed = ColumnInfo {
                physical: Physical::FixedLen,
                type_length: len,
                ..text.clone()
            };
            let mut plain_page = (len as u32).to_le_bytes().to_vec();
            plain_page.extend_from_slice(&value);
            let mut delta_length = Vec::new();
            one_delta(len as i64, &mut delta_length);
            delta_length.extend_from_slice(&value);
            let mut delta_bytes = Vec::new();
            one_delta(0, &mut delta_bytes);
            one_delta(len as i64, &mut delta_bytes);
            delta_bytes.extend_from_slice(&value);

            let cases: [(&str, &ColumnInfo, &[u8], Option<i32>); 5] = [
                ("plain", &text, &plain_page, Some(0)),
                ("dictionary page", &text, &plain_page, None),
                ("delta-length", &text, &delta_length, Some(6)),
                ("delta byte array", &text, &delta_bytes, Some(7)),
                ("fixed-length", &fixed, &value, Some(0)),
            ];
            for (what, info, page, encoding) in cases {
                let (mut arena, mut scratch) = (Arena::default(), Vec::new());
                let got = match encoding {
                    Some(e) => {
                        decode_values(page, e.into(), 1, info, &[], &mut arena, &mut scratch)
                    }
                    None => decode_dictionary(page, 1, info, &mut arena, &mut scratch),
                };
                if len as u64 <= MAX_FIELD_LEN {
                    let fields = got.unwrap_or_else(|e| panic!("{what}, {len} bytes: {e}"));
                    assert_eq!(fields.len(), 1, "{what}");
                    assert_eq!(super::super::field::len_of(fields[0]), len, "{what}");
                    assert_eq!(arena.bytes, value, "{what}");
                } else {
                    let e = got.expect_err(&format!("{what}, {len} bytes"));
                    assert!(e.is_input(), "{what}: {e}");
                    assert!(
                        e.to_string().contains(&format!("{len} bytes")),
                        "{what}: {e}"
                    );
                    assert!(arena.bytes.is_empty(), "{what}: nothing is kept of it");
                }
            }
        }
    }
}
