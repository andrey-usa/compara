//! A Parquet reader shaped for comparing, not for querying.
//!
//! This is the Rust twin of `cpp/src/parquet.cpp`, and it makes the same
//! bargain: it reads exactly what this job needs and refuses the rest by name.
//! `BYTE_ARRAY` columns, the word-sized types (BOOLEAN, INT32, INT64, FLOAT,
//! DOUBLE, a decimal in up to eight fixed bytes) and longer fixed-length
//! values, PLAIN and dictionary encodings and booleans as runs, uncompressed,
//! snappy, gzip, zstd and LZ4 pages, data pages v1 and v2. That covers what
//! DuckDB, polars, pyarrow and this project's own generator write for string
//! and numeric columns by default, and it is the shape the comparison actually
//! meets.
//!
//! Two things it does that a general reader would not.
//!
//! It hands back *offsets into the mapped file* rather than strings. A PLAIN
//! byte array is a four-byte length followed by its bytes, already contiguous
//! and already in the mapping, so a value can stay an offset and a length --
//! the same representation the CSV and JSON paths use, and the reason nothing
//! here builds a string per cell.
//!
//! And it keeps dictionary columns encoded. Where a column is dictionary
//! encoded the rows are indices into a small table of distinct values, so two
//! files can be compared by mapping one dictionary onto the other once and then
//! comparing integers -- which is what makes the per-column diff a vector
//! operation instead of a string compare per row.

use std::borrow::Cow;
use std::mem::MaybeUninit;
use std::ops::Range;

use crate::alloc;
use crate::engine::turbo::codec::{Codec, decompress_into};
use crate::engine::turbo::parquet::{Own, owned};
use crate::error::{Error, Result};
use crate::parallel;

fn fail<T>(what: &str, path: &str) -> Result<T> {
    Err(Error::new(format!("{what}: {path}")))
}

/// The same, for the corners of the format this reader deliberately does not
/// cover. Marked so [`crate::engine`] can hand the pair to `turbo`, which reads
/// more of Parquet than the columnar path does, instead of refusing a file this
/// binary can in fact read.
fn unsupported<T>(what: &str, path: &str) -> Result<T> {
    Err(Error::unsupported(format!("{what}: {path}")))
}

// parquet.thrift, the handful of values this reader meets.
const TYPE_BOOLEAN: i64 = 0;
const TYPE_INT32: i64 = 1;
const TYPE_INT64: i64 = 2;
const TYPE_FLOAT: i64 = 4;
const TYPE_DOUBLE: i64 = 5;
const TYPE_BYTE_ARRAY: i64 = 6;
const TYPE_FIXED_LEN_BYTE_ARRAY: i64 = 7;
const ENC_PLAIN: i64 = 0;
const ENC_PLAIN_DICTIONARY: i64 = 2;
const ENC_RLE: i64 = 3;
const ENC_BIT_PACKED: i64 = 4;
const ENC_DELTA_BYTE_ARRAY: i64 = 7;
const ENC_RLE_DICTIONARY: i64 = 8;
/// Those of values that are read here, and those of levels alone, which a
/// column's footer lists with them.
const ENCODINGS_READ: [i64; 5] = [
    ENC_PLAIN,
    ENC_PLAIN_DICTIONARY,
    ENC_RLE,
    ENC_BIT_PACKED,
    ENC_RLE_DICTIONARY,
];
const ENCODING_UNREAD: &str = "only PLAIN and dictionary parquet encodings are read here";
const CODEC_UNCOMPRESSED: i32 = 0;
const PAGE_DATA: i64 = 0;
const PAGE_INDEX: i64 = 1;
const PAGE_DICTIONARY: i64 = 2;
const PAGE_DATA_V2: i64 = 3;

// Thrift compact protocol field types.
const T_STOP: u8 = 0;
const T_TRUE: u8 = 1;
const T_FALSE: u8 = 2;
const T_BYTE: u8 = 3;
const T_I16: u8 = 4;
const T_I32: u8 = 5;
const T_I64: u8 = 6;
const T_DOUBLE: u8 = 7;
const T_BINARY: u8 = 8;
const T_LIST: u8 = 9;
const T_SET: u8 = 10;
const T_MAP: u8 = 11;
const T_STRUCT: u8 = 12;

/// A value's bytes, as an offset and a length packed into one word: forty bits
/// of offset, twenty-three of length, and one to say the value is null.
///
/// That is the same layout the CSV engine packs a field into, for the same
/// reason -- eight bytes a value rather than sixteen is eighty megabytes less to
/// carry, and eighty megabytes less to stream past the CPU, on a ten-million-row
/// column. Forty bits of offset is a terabyte; twenty-three of length is eight
/// megabytes, and a longer value is refused by name rather than truncated.
///
/// The offset is into the mapped file where no page of the column is
/// compressed, and into the reader's own buffer where any is --
/// [`Column::owned`] says which.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Slice(u64);

impl Slice {
    pub const MAX_LENGTH: u32 = (1 << 23) - 1;
    const OFFSET_MASK: u64 = (1 << 40) - 1;
    const LENGTH_SHIFT: u32 = 40;
    const NULL_BIT: u64 = 1 << 63;

    pub fn at(offset: u64, length: u32) -> Self {
        Slice((offset & Self::OFFSET_MASK) | ((length as u64) << Self::LENGTH_SHIFT))
    }
    pub fn null() -> Self {
        Slice(Self::NULL_BIT)
    }
    pub fn is_null(self) -> bool {
        self.0 & Self::NULL_BIT != 0
    }
    pub fn offset(self) -> usize {
        (self.0 & Self::OFFSET_MASK) as usize
    }
    pub fn length(self) -> usize {
        ((self.0 >> Self::LENGTH_SHIFT) & Self::MAX_LENGTH as u64) as usize
    }
    /// The same value, its offset moved `by` bytes on; a null stays null.
    fn shifted(self, by: u64) -> Self {
        if self.is_null() || by == 0 {
            self
        } else {
            Slice::at(self.offset() as u64 + by, self.length() as u32)
        }
    }
}

impl Default for Slice {
    fn default() -> Self {
        Slice::null()
    }
}

/// One column of one file, decoded as far as it is useful to decode it.
///
/// A dictionary column keeps `dict` and `index`: `index[row]` selects a value,
/// or is [`Column::NULL`]. A plain column keeps `values`, one slice per row. The
/// comparison reads whichever is populated, and the dictionary form is the one
/// worth having.
#[derive(Default)]
pub struct Column {
    pub dictionary: bool,
    /// Dictionary form: the distinct values.
    pub dict: Vec<Slice>,
    /// Dictionary form: one per row.
    pub index: Vec<i32>,
    /// Plain form: one per row.
    pub values: Vec<Slice>,
    /// Decompressed pages, when any of the column's chunks is compressed
    /// ([`expands`]). A slice has no room to say what it points into, so a
    /// column has one base for all of them: `owned` when it is non-empty, the
    /// mapping when it is not. The values of an uncompressed chunk beside a
    /// compressed one are copied here to share it.
    pub owned: Vec<u8>,
    /// Word form, for a column of word-sized values; the fields above are then
    /// empty.
    pub words: Option<Words>,
}

/// A column of word-sized values: one canonical word per row, so that two
/// cells are the same value exactly when their words are equal. A float has
/// two zeros and many NaNs, each of which reads as one text, and each is
/// stored as one word; a null row is zero, with its bit set in `nulls`.
#[derive(Default)]
pub struct Words {
    /// Little-endian: an INT32 sign-extended, an INT64 as it is, a float as its
    /// bits, a boolean as 0 or 1, a fixed-length decimal as its unscaled value
    /// sign-extended.
    pub values: Vec<[u8; 8]>,
    /// One bit per row that is null, or empty when no row is.
    pub nulls: Vec<u64>,
}

impl Words {
    #[inline]
    pub fn is_null(&self, row: usize) -> bool {
        !self.nulls.is_empty() && self.nulls[row >> 6] >> (row & 63) & 1 != 0
    }
}

impl Column {
    pub const NULL: i32 = -1;

    pub fn rows(&self) -> usize {
        if let Some(words) = &self.words {
            words.values.len()
        } else if self.dictionary {
            self.index.len()
        } else {
            self.values.len()
        }
    }
}

/// What a file says about itself, before any column is read.
#[derive(Default)]
pub struct Meta<'f> {
    /// Leaf columns, in file order: the footer's own, not a copy of them.
    pub names: &'f [String],
    pub rows: i64,
    pub row_groups: usize,
    /// What the footer says each column's pages expand to, every row group
    /// together: the bytes a read of it decodes, so a measure of its work.
    pub expanded: Vec<u64>,
    /// What the lists read from the footer hold, this one among them: an
    /// entry or a few for each column, and one for each in every row group.
    pub listed: u64,
}

// ---------------------------------------------------------------------------
// Thrift compact protocol
// ---------------------------------------------------------------------------

/// How deep `skip` follows nested structs and lists. Parquet's metadata nests
/// a few levels; a footer nested thousands deep exists only to overflow the
/// stack of a reader that recurses.
const MAX_NESTING: u32 = 64;

struct Thrift<'a> {
    d: &'a [u8],
    at: usize,
    path: &'a str,
}

impl<'a> Thrift<'a> {
    fn new(d: &'a [u8], path: &'a str) -> Self {
        Thrift { d, at: 0, path }
    }

    fn byte(&mut self) -> Result<u8> {
        if self.at >= self.d.len() {
            return fail("parquet metadata ends early", self.path);
        }
        let b = self.d[self.at];
        self.at += 1;
        Ok(b)
    }

    fn varint(&mut self) -> Result<u64> {
        let mut out = 0u64;
        let mut shift = 0;
        loop {
            let b = self.byte()?;
            out |= ((b & 0x7F) as u64) << shift;
            if b & 0x80 == 0 {
                return Ok(out);
            }
            shift += 7;
            if shift > 63 {
                return fail("a varint in the metadata is malformed", self.path);
            }
        }
    }

    fn zigzag(&mut self) -> Result<i64> {
        let v = self.varint()?;
        Ok(((v >> 1) as i64) ^ -((v & 1) as i64))
    }

    fn binary(&mut self) -> Result<&'a [u8]> {
        let len = self.varint()?;
        if len > (self.d.len() - self.at) as u64 {
            return fail("a string in the metadata runs past the end", self.path);
        }
        let out = &self.d[self.at..self.at + len as usize];
        self.at += len as usize;
        Ok(out)
    }

    /// A container's element count, refused when the bytes left could not
    /// hold that many elements (every element, even a bool in a list, takes
    /// at least one), so a forged count can neither size an allocation nor
    /// spin a loop.
    fn count(&mut self, n: u64) -> Result<usize> {
        if n > (self.d.len() - self.at) as u64 {
            return fail(
                "a list in the parquet metadata is longer than the metadata",
                self.path,
            );
        }
        Ok(n as usize)
    }

    /// Reads a field header. Returns the type, or `T_STOP` at the end of a
    /// struct; `id` is set to the field number.
    #[inline(always)]
    fn field(&mut self, id: &mut i16, last: &mut i16) -> Result<u8> {
        let h = self.byte()?;
        let ty = h & 0x0F;
        if ty == T_STOP {
            // Only a byte of 0 ends a struct. With a field number beside it,
            // it is a field of no type, and what follows would be read as the
            // outer struct's: a footer with one damaged byte was read here,
            // in a directory, and refused as a file alone.
            if h != 0 {
                return fail("a field of no type in the parquet metadata", self.path);
            }
            return Ok(T_STOP);
        }
        let delta = (h & 0xF0) >> 4;
        *id = if delta == 0 {
            self.zigzag()? as i16
        } else {
            last.wrapping_add(delta as i16)
        };
        *last = *id;
        Ok(ty)
    }

    /// Reads a list header, returning the element type and the count.
    fn list(&mut self) -> Result<(u8, usize)> {
        let h = self.byte()?;
        let mut count = ((h & 0xF0) >> 4) as u64;
        if count == 15 {
            count = self.varint()?;
        }
        Ok((h & 0x0F, self.count(count)?))
    }

    /// [`Thrift::field`] of a struct held to `fields`.
    #[inline(always)]
    fn field_of(
        &mut self,
        fields: &Fields,
        seen: &mut u32,
        id: &mut i16,
        last: &mut i16,
    ) -> Result<u8> {
        let ty = self.field(id, last)?;
        if ty == T_STOP {
            if !fields.full(*seen) {
                return fail(&fields.lacks(*seen), self.path);
            }
        } else if !fields.holds(seen, *id, ty) {
            return fail(&fields.unheld(*id, ty), self.path);
        }
        Ok(ty)
    }

    /// The count of a list that the format says holds structs.
    fn structs(&mut self) -> Result<usize> {
        match self.list()? {
            (T_STRUCT, n) => Ok(n),
            // An empty list's element type says nothing.
            (_, 0) => Ok(0),
            _ => fail(
                "a list in the parquet metadata is not of structs",
                self.path,
            ),
        }
    }

    /// Steps over a value without interpreting it, so a struct can be read for
    /// the few fields that matter and the rest skipped.
    fn skip(&mut self, ty: u8) -> Result<()> {
        self.skip_nested(ty, 0, false)
    }

    /// `skip` at a nesting `depth`; an `element` sits in a list, set or map,
    /// where a bool takes a byte of its own instead of living in the field
    /// header.
    fn skip_nested(&mut self, ty: u8, depth: u32, element: bool) -> Result<()> {
        if depth > MAX_NESTING {
            return fail(
                "the parquet metadata nests deeper than any writer produces",
                self.path,
            );
        }
        match ty {
            T_TRUE | T_FALSE if element => {
                self.byte()?;
            }
            T_TRUE | T_FALSE => {}
            T_BYTE => {
                self.byte()?;
            }
            T_I16 | T_I32 | T_I64 => {
                self.zigzag()?;
            }
            T_DOUBLE => {
                for _ in 0..8 {
                    self.byte()?;
                }
            }
            T_BINARY => {
                self.binary()?;
            }
            T_LIST | T_SET => {
                let (elem, n) = self.list()?;
                for _ in 0..n {
                    self.skip_nested(elem, depth + 1, true)?;
                }
            }
            T_MAP => {
                let n = self.varint()?;
                let n = self.count(n)?;
                if n > 0 {
                    let kinds = self.byte()?;
                    for _ in 0..n {
                        self.skip_nested(kinds >> 4, depth + 1, true)?;
                        self.skip_nested(kinds & 0x0F, depth + 1, true)?;
                    }
                }
            }
            T_STRUCT => {
                let (mut id, mut last) = (0i16, 0i16);
                loop {
                    let t = self.field(&mut id, &mut last)?;
                    if t == T_STOP {
                        break;
                    }
                    self.skip_nested(t, depth + 1, false)?;
                }
            }
            _ => return fail("unknown type in the parquet metadata", self.path),
        }
        Ok(())
    }
}

/// A struct of the format as every reader here holds a file to it: the fields
/// they use, each with its Thrift type and its name, and those of them the
/// format requires. A required field that none of them uses is not listed.
///
/// One damaged byte in a field's header gives the field another number or
/// another type, and what follows is read out of step. Such a footer can still
/// parse, with a field missing: a row count or a name that was not there was
/// taken for 0 or for an empty name, and each reader made another table of
/// the same bytes. A field that is used is therefore of its type, there once,
/// and there at all where the format requires it.
pub(crate) struct Fields {
    what: &'static str,
    known: &'static [Known],
    /// The type of each field of `known` by its number, and 0, which is no
    /// type, for a number not listed. A table of many small files is mostly
    /// footers, and a search of the list for each field was a fifth of its run.
    types: [u8; 16],
    /// The fields the format requires, a bit a field.
    required: u32,
}

/// A field's number, Thrift type and name.
type Known = (i16, u8, &'static str);

impl Fields {
    const fn new(what: &'static str, known: &'static [Known], required: &[i16]) -> Fields {
        let mut types = [0; 16];
        let mut i = 0;
        while i < known.len() {
            types[known[i].0 as usize] = known[i].1;
            i += 1;
        }
        let mut bits = 0;
        i = 0;
        while i < required.len() {
            // One not listed would have no name to be refused by.
            assert!(types[required[i] as usize] != 0);
            bits |= 1 << required[i];
            i += 1;
        }
        Fields {
            what,
            known,
            types,
            required: bits,
        }
    }

    /// Whether field `id`, of Thrift type `ty`, is one the struct may have
    /// here, counted into `seen`, a bit a field. One not listed is, and is
    /// skipped.
    #[inline(always)]
    fn holds(&self, seen: &mut u32, id: i16, ty: u8) -> bool {
        let want = match self.types.get(id as u16 as usize) {
            Some(&want) if want != 0 => want,
            _ => return true,
        };
        let bit = 1 << id;
        let first = *seen & bit == 0;
        *seen |= bit;
        first && of_type(ty, want)
    }

    /// Whether a struct that ended has every field the format requires.
    #[inline(always)]
    fn full(&self, seen: u32) -> bool {
        self.required & !seen == 0
    }

    /// What is wrong with a field that [`Fields::holds`] does not hold.
    #[cold]
    fn unheld(&self, id: i16, ty: u8) -> String {
        let what = self.what;
        let name = self.name(|k| k.0 == id);
        if self.known.iter().any(|k| k.0 == id && of_type(ty, k.1)) {
            format!("{what} has two of {name}")
        } else {
            format!("{what} has a {name} of another type than the format's")
        }
    }

    /// What is wrong with a struct that is not [`Fields::full`].
    #[cold]
    fn lacks(&self, seen: u32) -> String {
        let missing = self.required & !seen;
        let name = self.name(|k| missing & (1 << k.0) != 0);
        format!("{} has no {name}", self.what)
    }

    /// Counts a field into `seen`, or refuses it.
    #[inline]
    pub(crate) fn meet(&self, seen: &mut u32, id: i16, ty: u8) -> std::result::Result<(), String> {
        if self.holds(seen, id, ty) {
            Ok(())
        } else {
            Err(self.unheld(id, ty))
        }
    }

    /// Refuses a struct that ended without a field the format requires.
    #[inline]
    pub(crate) fn whole(&self, seen: u32) -> std::result::Result<(), String> {
        if self.full(seen) {
            Ok(())
        } else {
            Err(self.lacks(seen))
        }
    }

    fn name(&self, is: impl Fn(&&Known) -> bool) -> &'static str {
        self.known.iter().find(is).map_or("", |k| k.2)
    }
}

/// Whether a field of Thrift type `ty` is of the type `want`. A boolean's
/// type is its value.
#[inline(always)]
fn of_type(ty: u8, want: u8) -> bool {
    ty == want || (ty == T_FALSE && want == T_TRUE)
}

pub(crate) const FILE_FIELDS: Fields = Fields::new(
    "the parquet footer",
    &[
        (2, T_LIST, "schema"),
        (3, T_I64, "num_rows"),
        (4, T_LIST, "row_groups"),
    ],
    &[2, 3, 4],
);
pub(crate) const SCHEMA_FIELDS: Fields = Fields::new(
    "an element of the parquet schema",
    &[
        (1, T_I32, "type"),
        (2, T_I32, "type_length"),
        (3, T_I32, "repetition_type"),
        (4, T_BINARY, "name"),
        (5, T_I32, "num_children"),
        (6, T_I32, "converted_type"),
        (7, T_I32, "scale"),
        (10, T_STRUCT, "logicalType"),
    ],
    &[4],
);
/// The union's members that change how a value reads.
pub(crate) const LOGICAL_FIELDS: Fields = Fields::new(
    "a logical type of the parquet schema",
    &[
        (1, T_STRUCT, "STRING"),
        (5, T_STRUCT, "DECIMAL"),
        (6, T_STRUCT, "DATE"),
        (7, T_STRUCT, "TIME"),
        (8, T_STRUCT, "TIMESTAMP"),
        (10, T_STRUCT, "INTEGER"),
        (12, T_STRUCT, "JSON"),
        (13, T_STRUCT, "BSON"),
        (14, T_STRUCT, "UUID"),
        (15, T_STRUCT, "FLOAT16"),
    ],
    &[],
);
pub(crate) const DECIMAL_FIELDS: Fields = Fields::new(
    "a DECIMAL of the parquet schema",
    &[(1, T_I32, "scale")],
    &[1],
);
pub(crate) const TIME_FIELDS: Fields = Fields::new(
    "a TIME or TIMESTAMP of the parquet schema",
    &[(1, T_TRUE, "isAdjustedToUTC"), (2, T_STRUCT, "unit")],
    &[1, 2],
);
pub(crate) const INTEGER_FIELDS: Fields = Fields::new(
    "an INTEGER of the parquet schema",
    &[(2, T_TRUE, "isSigned")],
    &[2],
);
pub(crate) const GROUP_FIELDS: Fields = Fields::new(
    "a row group of the parquet footer",
    &[(1, T_LIST, "columns"), (3, T_I64, "num_rows")],
    &[1, 3],
);
/// The format lets `meta_data` be left out where it is encrypted, which is
/// not a file these readers read.
pub(crate) const CHUNK_FIELDS: Fields = Fields::new(
    "a column chunk of the parquet footer",
    &[(1, T_BINARY, "file_path"), (3, T_STRUCT, "meta_data")],
    &[3],
);
/// The field, a BINARY, that a column chunk of a joined footer has where the
/// file it came from has the column in another way than the first file: of
/// another type, read by another rule, or nullable where that one's is not
/// ([`Own::mark`]). The format has no such field.
pub(crate) const CHUNK_MARK: i16 = 0x6370;
pub(crate) const COLUMN_FIELDS: Fields = Fields::new(
    "a column chunk of the parquet footer",
    &[
        (1, T_I32, "type"),
        (2, T_LIST, "encodings"),
        (4, T_I32, "codec"),
        (5, T_I64, "num_values"),
        (6, T_I64, "total_uncompressed_size"),
        (7, T_I64, "total_compressed_size"),
        (9, T_I64, "data_page_offset"),
        (11, T_I64, "dictionary_page_offset"),
    ],
    &[1, 2, 4, 5, 6, 7, 9],
);
const PAGE_FIELDS: Fields = Fields::new(
    "a parquet page header",
    &[
        (1, T_I32, "type"),
        (2, T_I32, "uncompressed_page_size"),
        (3, T_I32, "compressed_page_size"),
        (5, T_STRUCT, "data_page_header"),
        (7, T_STRUCT, "dictionary_page_header"),
        (8, T_STRUCT, "data_page_header_v2"),
    ],
    &[1, 2, 3],
);
const DATA_PAGE_FIELDS: Fields = Fields::new(
    "a parquet data page's header",
    &[
        (1, T_I32, "num_values"),
        (2, T_I32, "encoding"),
        (3, T_I32, "definition_level_encoding"),
    ],
    &[1, 2, 3],
);
/// `is_sorted` is used by nobody, but its type is its value: with another one
/// what follows it is out of step.
const DICTIONARY_FIELDS: Fields = Fields::new(
    "a parquet dictionary page's header",
    &[
        (1, T_I32, "num_values"),
        (2, T_I32, "encoding"),
        (3, T_TRUE, "is_sorted"),
    ],
    &[1, 2],
);
const DATA_PAGE_V2_FIELDS: Fields = Fields::new(
    "a parquet data page's header",
    &[
        (1, T_I32, "num_values"),
        (4, T_I32, "encoding"),
        (5, T_I32, "definition_levels_byte_length"),
        (6, T_I32, "repetition_levels_byte_length"),
        (7, T_TRUE, "is_compressed"),
    ],
    &[1, 4, 5, 6],
);

// ---------------------------------------------------------------------------
// The footer
// ---------------------------------------------------------------------------

#[derive(Default, Clone)]
struct ChunkMeta {
    ty: i64,
    /// The number the format has for it, -1 for one past an i32.
    codec: i32,
    /// Whether it names an encoding of values that is not read here.
    unread: bool,
    /// Whether the file it came from has the column nullable, where that file
    /// has it in another way than the schema does ([`CHUNK_MARK`]).
    optional: Option<bool>,
    num_values: i64,
    data_page_offset: i64,
    dictionary_page_offset: i64,
    total_compressed_size: i64,
    total_uncompressed_size: i64,
}

// Every compare holds one of these a chunk and counts them ([`listed_by`]), so a
// field more is a larger budget for all of them. What only the estimate goes by
// is noted as the footer is read ([`Notes`]).
const _: () = assert!(size_of::<ChunkMeta>() <= 56);

#[derive(Default, Clone)]
struct RowGroupMeta {
    columns: Vec<ChunkMeta>,
    rows: i64,
}

#[derive(Default)]
pub(crate) struct FileMeta {
    /// Where in the metadata the schema is.
    schema: Range<usize>,
    names: Vec<String>,
    /// 1 where the column may be null.
    optional: Vec<bool>,
    /// Bytes per value of a FIXED_LEN_BYTE_ARRAY column, 0 for any other.
    type_length: Vec<usize>,
    /// The physical type the schema gives each column, -1 for none.
    types: Vec<i64>,
    groups: Vec<RowGroupMeta>,
    rows: i64,
}

/// What the reading of a footer is asked to note besides what it keeps:
/// nothing, but where the footer is joined to others ([`Moved`]).
trait Notes {
    /// A chunk's place in the file, an i64 at `at` in the footer.
    fn offset(&mut self, _at: Range<usize>, _value: i64) -> Result<()> {
        Ok(())
    }
    /// A chunk that has just been read, all of it at `at`; `elsewhere`, that
    /// it names a file its data is in.
    fn chunk(&mut self, _at: Range<usize>, _elsewhere: bool) -> Result<()> {
        Ok(())
    }
    /// A chunk whose pages keep a value as what it adds to the one before
    /// (DELTA_BYTE_ARRAY) decodes to `_more` bytes of text than its pages have.
    fn front_coded(&mut self, _more: u64) {}
}

impl Notes for () {}

/// What the text of a file's front-coded chunks has past their pages, all of
/// them together: ten times the pages and more, in a column of paths. A sum, not
/// a figure in each [`ChunkMeta`], which every compare would hold and count.
struct FrontCoded(u64);

impl Notes for FrontCoded {
    fn front_coded(&mut self, more: u64) {
        self.0 = self.0.saturating_add(more);
    }
}

fn read_column_meta(t: &mut Thrift, out: &mut ChunkMeta, notes: &mut impl Notes) -> Result<()> {
    let (mut id, mut last, mut seen) = (0i16, 0i16, 0u32);
    let (mut fronts, mut text) = (false, 0i64);
    loop {
        let ty = t.field_of(&COLUMN_FIELDS, &mut seen, &mut id, &mut last)?;
        if ty == T_STOP {
            let more = text.saturating_sub(out.total_uncompressed_size.max(0));
            if fronts && more > 0 {
                notes.front_coded(more as u64);
            }
            return Ok(());
        }
        match id {
            1 => out.ty = t.zigzag()?,
            2 => {
                let (of, count) = t.list()?;
                for _ in 0..count {
                    if of != T_I32 {
                        t.skip_nested(of, 1, true)?;
                        continue;
                    }
                    let encoding = t.zigzag()?;
                    fronts |= encoding == ENC_DELTA_BYTE_ARRAY;
                    out.unread |= !ENCODINGS_READ.contains(&encoding);
                }
            }
            4 => out.codec = i32::try_from(t.zigzag()?).unwrap_or(-1),
            5 => out.num_values = t.zigzag()?,
            6 => out.total_uncompressed_size = t.zigzag()?,
            7 => out.total_compressed_size = t.zigzag()?,
            // Of the index page and the bloom filter: places too.
            9 | 10 | 11 | 14 if ty == T_I64 => {
                let from = t.at;
                let value = t.zigzag()?;
                notes.offset(from..t.at, value)?;
                match id {
                    9 => out.data_page_offset = value,
                    11 => out.dictionary_page_offset = value,
                    _ => {}
                }
            }
            16 if ty == T_STRUCT => text = read_text_bytes(t)?,
            _ => t.skip(ty)?,
        }
    }
}

/// The bytes of a chunk's values, unencoded, of its SizeStatistics; 0 where
/// they do not say.
fn read_text_bytes(t: &mut Thrift) -> Result<i64> {
    let (mut id, mut last, mut bytes) = (0i16, 0i16, 0);
    loop {
        match t.field(&mut id, &mut last)? {
            T_STOP => return Ok(bytes),
            T_I64 if id == 1 => bytes = t.zigzag()?,
            ty => t.skip(ty)?,
        }
    }
}

fn read_chunk(t: &mut Thrift, out: &mut ChunkMeta, notes: &mut impl Notes) -> Result<()> {
    let begin = t.at;
    let mut elsewhere = false;
    let (mut id, mut last, mut seen) = (0i16, 0i16, 0u32);
    loop {
        let ty = t.field_of(&CHUNK_FIELDS, &mut seen, &mut id, &mut last)?;
        if ty == T_STOP {
            return notes.chunk(begin..t.at, elsewhere);
        }
        match id {
            1 => {
                elsewhere = true;
                t.skip(ty)?;
            }
            // Of the chunk itself and its two indexes.
            2 | 4 | 6 if ty == T_I64 => {
                let from = t.at;
                let value = t.zigzag()?;
                notes.offset(from..t.at, value)?;
            }
            3 => read_column_meta(t, out, notes)?,
            CHUNK_MARK if ty == T_BINARY => {
                out.optional = Own::marked(t.binary()?).map(Own::nullable);
            }
            _ => t.skip(ty)?,
        }
    }
}

fn read_row_group(
    t: &mut Thrift,
    out: &mut RowGroupMeta,
    room: &mut Option<alloc::Small>,
    notes: &mut impl Notes,
) -> Result<()> {
    let (mut id, mut last, mut seen) = (0i16, 0i16, 0u32);
    loop {
        let ty = t.field_of(&GROUP_FIELDS, &mut seen, &mut id, &mut last)?;
        if ty == T_STOP {
            return Ok(());
        }
        match id {
            1 => {
                let n = t.structs()?;
                if let Some(room) = room {
                    room.take(n.saturating_mul(size_of::<ChunkMeta>()))?;
                }
                out.columns = alloc::sized(n, LISTED)?;
                for _ in 0..n {
                    let mut chunk = ChunkMeta::default();
                    read_chunk(t, &mut chunk, notes)?;
                    out.columns.push(chunk);
                }
            }
            3 => out.rows = t.zigzag()?,
            _ => t.skip(ty)?,
        }
    }
}

/// What a refused list out of a footer says it was for.
pub(crate) const LISTED: &str = "the list of a parquet footer's columns and row groups";

/// A name in the schema: [`String::from_utf8_lossy`], taken with a check.
pub(crate) fn schema_name(bytes: &[u8]) -> Result<String> {
    if let Ok(name) = std::str::from_utf8(bytes) {
        return alloc::string(name, LISTED);
    }
    let mut name = Vec::new();
    for chunk in bytes.utf8_chunks() {
        let valid = chunk.valid().as_bytes();
        alloc::room(&mut name, valid.len() + 3, LISTED)?;
        name.extend_from_slice(valid);
        if !chunk.invalid().is_empty() {
            name.extend_from_slice("\u{FFFD}".as_bytes());
        }
    }
    // Valid pieces and replacement characters only.
    Ok(String::from_utf8(name).unwrap_or_default())
}

pub(crate) fn read_file_meta(data: &[u8], path: &str) -> Result<FileMeta> {
    if data.len() < 12 || &data[..4] != b"PAR1" || &data[data.len() - 4..] != b"PAR1" {
        return fail("not a parquet file", path);
    }
    let meta_len =
        u32::from_le_bytes(data[data.len() - 8..data.len() - 4].try_into().unwrap()) as usize;
    if meta_len + 8 > data.len() {
        return fail("the parquet footer is longer than the file", path);
    }
    let start = data.len() - 8 - meta_len;
    read_footer(&data[start..start + meta_len], path)
}

/// [`read_file_meta`] of the file's metadata alone: what it has before the
/// metadata's length and the magic it ends with.
///
/// What it keeps is as long as the footer makes it, and is taken with checks.
/// The names and the row groups' lists are a small allocation each: in a long
/// footer, where they add up, room for them is asked for a block at a time
/// ([`alloc::Small`]).
fn read_footer(meta: &[u8], path: &str) -> Result<FileMeta> {
    read_footer_noting(meta, path, &mut ())
}

fn read_footer_noting(meta: &[u8], path: &str, notes: &mut impl Notes) -> Result<FileMeta> {
    let mut t = Thrift::new(meta, path);
    let mut room = (meta.len() > alloc::Small::BLOCK / 4).then(|| alloc::Small::new(LISTED));

    let mut out = FileMeta::default();
    let (mut id, mut last, mut seen) = (0i16, 0i16, 0u32);
    loop {
        let ty = t.field_of(&FILE_FIELDS, &mut seen, &mut id, &mut last)?;
        if ty == T_STOP {
            break;
        }
        match id {
            2 => {
                let from = t.at;
                let n = t.structs()?;
                out.names = alloc::sized(n, LISTED)?;
                out.optional = alloc::sized(n, LISTED)?;
                out.type_length = alloc::sized(n, LISTED)?;
                out.types = alloc::sized(n, LISTED)?;
                for i in 0..n {
                    // SchemaElement: type is 1, type_length 2, repetition_type 3,
                    // name 4, num_children 5.
                    let (mut sid, mut slast, mut held) = (0i16, 0i16, 0u32);
                    let mut name = String::new();
                    let (mut repetition, mut children, mut type_length) = (-1i64, 0i64, 0i64);
                    let mut physical = -1i64;
                    loop {
                        let st = t.field_of(&SCHEMA_FIELDS, &mut held, &mut sid, &mut slast)?;
                        if st == T_STOP {
                            break;
                        }
                        match sid {
                            1 => physical = t.zigzag()?,
                            2 => type_length = t.zigzag()?,
                            3 => repetition = t.zigzag()?,
                            4 => {
                                let bytes = t.binary()?;
                                if let Some(room) = &mut room {
                                    room.take(bytes.len())?;
                                }
                                name = schema_name(bytes)?;
                            }
                            5 => children = t.zigzag()?,
                            _ => t.skip(st)?,
                        }
                    }
                    // The first element is the root, and anything with children
                    // is a group rather than a column this reader can read.
                    if i == 0 {
                        continue;
                    }
                    if children > 0 {
                        return unsupported("nested parquet columns are not read here", path);
                    }
                    out.names.push(name);
                    out.optional.push(repetition == 1);
                    // On any other type it says nothing, and two files are
                    // not of different types for it: fastparquet writes one.
                    out.type_length
                        .push(if physical == TYPE_FIXED_LEN_BYTE_ARRAY {
                            type_length.clamp(0, i32::MAX as i64) as usize
                        } else {
                            0
                        });
                    out.types.push(physical);
                }
                out.schema = from..t.at;
            }
            3 => out.rows = t.zigzag()?,
            4 => {
                let n = t.structs()?;
                out.groups = alloc::sized(n, LISTED)?;
                for _ in 0..n {
                    let mut group = RowGroupMeta::default();
                    read_row_group(&mut t, &mut group, &mut room, notes)?;
                    out.groups.push(group);
                }
            }
            _ => t.skip(ty)?,
        }
    }
    if out.names.is_empty() {
        return fail("the parquet schema has no columns", path);
    }
    let held = (out.groups.iter()).fold(0i64, |sum, g| sum.saturating_add(g.rows));
    if held != out.rows {
        return fail(
            &format!(
                "the parquet footer says {} rows and its row groups hold {held}",
                out.rows
            ),
            path,
        );
    }
    // The pages are read by the chunk's type here and by the schema's in
    // `turbo`: where the two differ, one of them is damage, but for a chunk
    // that is marked with a type of its own, which `turbo` holds it to.
    for g in &out.groups {
        let other = |(c, &ty): (&ChunkMeta, &i64)| c.optional.is_none() && c.ty != ty;
        if g.columns.iter().zip(&out.types).any(other) {
            return fail(
                "a parquet column's type is not the one its schema gives",
                path,
            );
        }
    }
    Ok(out)
}

/// What a remote Parquet object must hold for the columns `want` to be read:
/// their column chunks in every row group, or in the first ones that have
/// `rows` rows, as byte ranges of the file, with the column names in file order.
/// `rows` is what it still wants then. `footer` is the file's metadata, without
/// the length and the magic after it, which is all of the file this needs.
///
/// A chunk is read from its first page, the dictionary's when there is one,
/// for its stored size. The two readers here disagree only on a dictionary
/// offset past the first data page, which one of them then starts at and the
/// other ignores; the range covers both. It takes in what a chunk's pages may
/// run past its stored size ([`ChunkEnd`]): what is not fetched reads as
/// zeros, which decode.
#[cfg_attr(not(feature = "cloud"), allow(dead_code))]
pub(crate) fn chunk_ranges(
    footer: &[u8],
    want: &dyn Fn(&str) -> bool,
    rows: &mut Option<usize>,
) -> Result<(Vec<String>, Vec<std::ops::Range<u64>>)> {
    let fm = read_footer(footer, "the remote parquet footer")?;
    let mut out = Vec::new();
    for g in &fm.groups {
        if *rows == Some(0) {
            break;
        }
        *rows = rows.map(|n| n.saturating_sub(usize::try_from(g.rows).unwrap_or(0)));
        for (i, name) in fm.names.iter().enumerate() {
            let Some(c) = g.columns.get(i) else {
                continue;
            };
            if !want(name) {
                continue;
            }
            let data = c.data_page_offset.max(0) as u64;
            let dict = (c.dictionary_page_offset > 0).then_some(c.dictionary_page_offset as u64);
            let first = dict.map_or(data, |d| d.min(data));
            let last = dict.map_or(data, |d| d.max(data));
            let size = c.total_compressed_size.max(0) as u64;
            // Not only where the footer places a dictionary: the writers that
            // leave out its header may not say there is one.
            let chunk = first..last.saturating_add(size + DICTIONARY_HEADER_MOST);
            alloc::push(&mut out, chunk, LISTED)?;
        }
    }
    Ok((fm.names, out))
}

// ---------------------------------------------------------------------------
// Pages
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Several files as one
// ---------------------------------------------------------------------------

/// Thrift compact encoding, for the parts of a footer `merge_footers` writes
/// itself rather than copies.
struct Out {
    b: Vec<u8>,
}

/// What a refusal calls the footer the parts' become.
const JOINED: &str = "the joined parquet footer";

impl Out {
    /// Room for `n` bytes and the few written beside them: a field's header,
    /// a number, the ends of what holds them. Everything that adds up with the
    /// parts or their columns asks here first: the footer of thousands of
    /// parts is megabytes, and one that grew unchecked ended the run at a heap
    /// limit.
    fn room(&mut self, n: usize) -> Result<()> {
        alloc::room(&mut self.b, n.saturating_add(64), JOINED)
    }

    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.b.push(v as u8 | 0x80);
            v >>= 7;
        }
        self.b.push(v as u8);
    }

    fn zigzag(&mut self, v: i64) {
        self.varint(((v << 1) ^ (v >> 63)) as u64);
    }

    fn field(&mut self, id: i16, last: &mut i16, ty: u8) {
        let delta = id.wrapping_sub(*last);
        if (1..=15).contains(&delta) {
            self.b.push(((delta as u8) << 4) | ty);
        } else {
            self.b.push(ty);
            self.zigzag(id as i64);
        }
        *last = id;
    }

    fn list(&mut self, elem: u8, n: usize) {
        if n < 15 {
            self.b.push(((n as u8) << 4) | elem);
        } else {
            self.b.push(0xF0 | elem);
            self.varint(n as u64);
        }
    }

    /// A field whose value is copied as it was: the header written here, the
    /// value's bytes from `t` (none for a bool, which lives in the header).
    fn copy(&mut self, t: &mut Thrift, id: i16, last: &mut i16, ty: u8) -> Result<()> {
        let from = t.at;
        t.skip(ty)?;
        self.room(t.at - from)?;
        self.field(id, last, ty);
        self.b.extend_from_slice(&t.d[from..t.at]);
        Ok(())
    }

    /// An i64 field that is a place in the file, [`moved`] by `base`.
    fn offset(&mut self, t: &mut Thrift, id: i16, last: &mut i16, ty: u8, base: u64) -> Result<()> {
        if ty != T_I64 {
            return self.copy(t, id, last, ty);
        }
        let v = t.zigzag()?;
        self.room(0)?;
        self.field(id, last, T_I64);
        self.zigzag(moved(v, base));
        Ok(())
    }

    /// A column chunk of the footer `meta`, its places moved by `base` and the
    /// rest copied as it is, with `mark` for one that is had in another way
    /// than the first file has it.
    fn chunk(
        &mut self,
        meta: &[u8],
        chunk: &Chunk,
        places: &[Offset],
        base: u64,
        mark: Option<Own>,
    ) -> Result<()> {
        // A place takes ten bytes at most, whatever it took.
        self.room(chunk.at.len() + 10 * places.len())?;
        let mut from = chunk.at.start;
        for place in places {
            self.b.extend_from_slice(&meta[from..place.at.start]);
            self.zigzag(moved(place.value, base));
            from = place.at.end;
        }
        // But for the byte that ends it.
        self.b.extend_from_slice(&meta[from..chunk.at.end - 1]);
        if let Some(own) = mark {
            let mark = own.mark();
            self.room(mark.len())?;
            // Too far from any field before it for a header of one byte.
            self.field(CHUNK_MARK, &mut 0, T_BINARY);
            self.varint(mark.len() as u64);
            self.b.extend_from_slice(&mark);
        }
        self.b.push(T_STOP);
        Ok(())
    }
}

/// A place in a file that is moved by `base`. Zero and below mean "none" to
/// every writer that writes them, and stay as they are.
fn moved(place: i64, base: u64) -> i64 {
    if place > 0 {
        place.saturating_add(base as i64)
    } else {
        place
    }
}

/// Where a footer has its column chunks and the places in them, noted as it is
/// read: the joined footer takes each chunk over as bytes. It was read again
/// for that, field by field, and a table of many small files is mostly
/// footers.
#[derive(Default)]
struct Moved {
    chunks: Vec<Chunk>,
    offsets: Vec<Offset>,
}

/// A column chunk: where it is in the footer, its closing byte with it, and
/// which of [`Moved::offsets`] are its own.
struct Chunk {
    at: Range<usize>,
    offsets: Range<usize>,
    elsewhere: bool,
}

struct Offset {
    at: Range<usize>,
    value: i64,
}

impl Notes for Moved {
    fn offset(&mut self, at: Range<usize>, value: i64) -> Result<()> {
        alloc::push(&mut self.offsets, Offset { at, value }, LISTED)
    }

    fn chunk(&mut self, at: Range<usize>, elsewhere: bool) -> Result<()> {
        let from = self.chunks.last().map_or(0, |c| c.offsets.end);
        let chunk = Chunk {
            at,
            offsets: from..self.offsets.len(),
            elsewhere,
        };
        alloc::push(&mut self.chunks, chunk, LISTED)
    }
}

/// How a part has the first file's columns, where that is not as the first
/// file does.
#[derive(Default)]
struct Unlike {
    /// Which of the part's columns each of the first file's is; empty where the
    /// two have them in one order.
    places: Vec<usize>,
    /// By the first file's columns, what marks the part's chunks of one that
    /// it has in another way ([`CHUNK_MARK`]).
    marks: Vec<Option<Own>>,
}

/// [`Unlike::places`], from the names of both; `None` where the part has other
/// columns, or one of these twice in another order, which no name tells apart.
fn places(first: &[String], part: &[String]) -> Result<Option<Vec<usize>>> {
    if first == part {
        return Ok(Some(Vec::new()));
    }
    if first.len() != part.len() {
        return Ok(None);
    }
    let mut at = std::collections::HashMap::new();
    alloc::map_room(&mut at, part.len(), alloc::COLUMN_LOOKUP)?;
    at.extend((part.iter().zip(0..)).map(|(name, i)| (name.as_str(), i)));
    let mut out = alloc::sized(first.len(), LISTED)?;
    // Taken out as it is found: a name met twice is not there again.
    out.extend(first.iter().map_while(|name| at.remove(name.as_str())));
    Ok((out.len() == first.len()).then_some(out))
}

/// [`Unlike::marks`], from both schemas, each with its file's name.
fn own_columns(
    first: (&[u8], &str),
    part: (&[u8], &str),
    places: &[usize],
) -> Result<Vec<Option<Own>>> {
    let (first, part) = (owned(first.0, first.1)?, owned(part.0, part.1)?);
    let mut own = alloc::sized(first.len(), LISTED)?;
    own.extend(first.iter().enumerate().map(|(c, first)| {
        let part = part.get(places.get(c).copied().unwrap_or(c))?;
        (part != first).then_some(*part)
    }));
    Ok(own)
}

/// Columns a table holds in its paths rather than in its files: Hive
/// partitions, `date=2026-10-01/`. `values` has, per part, a value per name.
pub(crate) struct Partitions<'a> {
    pub names: &'a [String],
    pub values: &'a [Vec<String>],
}

/// The files that are joined, and the one they are joined into.
pub(crate) trait Parts {
    /// Reads the metadata of file `part` into `meta`, and says where the file
    /// starts in the whole: the bytes before the metadata's length and the
    /// closing magic.
    fn footer(&mut self, part: usize, meta: &mut Vec<u8>) -> Result<u64>;
    /// Writes `bytes` to the whole, after what it has, and says where.
    fn place(&mut self, bytes: &[u8]) -> Result<u64>;
}

/// Footers in memory, each with where its file starts.
#[cfg(test)]
pub(crate) struct Slices<'a>(pub Vec<(u64, &'a [u8])>);

#[cfg(test)]
impl Parts for Slices<'_> {
    fn footer(&mut self, part: usize, meta: &mut Vec<u8>) -> Result<u64> {
        meta.clear();
        meta.extend_from_slice(self.0[part].1);
        Ok(self.0[part].0)
    }
    fn place(&mut self, _: &[u8]) -> Result<u64> {
        unreachable!("nothing to place")
    }
}

/// Whole files, each with its name, as the one they are joined into.
#[cfg(test)]
pub(crate) fn joined_file(files: &[(&str, &[u8])]) -> Vec<u8> {
    let (mut whole, mut metas) = (Vec::new(), Vec::new());
    for (_, data) in files {
        let end = data.len() - 8;
        let len = u32::from_le_bytes(data[end..end + 4].try_into().unwrap()) as usize;
        metas.push((whole.len() as u64, &data[end - len..end]));
        whole.extend_from_slice(data);
    }
    let names: Vec<&str> = files.iter().map(|f| f.0).collect();
    let footer = merge_footers(&mut Slices(metas), &names, 0, None).unwrap();
    whole.extend_from_slice(&footer);
    whole.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    whole.extend_from_slice(b"PAR1");
    whole
}

/// The footer of the file made by writing several Parquet files one after
/// another: the first file's schema and key-value metadata, every file's row
/// groups in order with each offset moved by where its file starts, and the
/// rows of all of them. `names` names each file for an error, and `long` is
/// how many bytes their footers have together.
///
/// The files must have the same columns, and the error says which file and
/// which columns differ. Their order is the first file's: the chunks of a file
/// that has another are listed by it, as other readers of such a table match
/// its columns by name. A column may be stored in another way
/// in each: whole numbers in one file and floats in the next, which is how a
/// column gets its first null from pandas, or timestamps of another unit, or
/// required and nullable. The chunks of a file that has it other than the
/// first are marked with how it does ([`CHUNK_MARK`]) and read by that.
///
/// For parts that carry `partitions` in their paths each partition column the
/// files do not already have is added to the schema as text, and to every row
/// group as a chunk of one dictionary value -- two pages of a few bytes, which
/// are placed in the whole. One the files have too is made the same text column
/// in their place, its chunks the path's value: a Hive table's partition value
/// is its directory's, as DuckDB and Polars read one, and as a CSV or JSON part
/// is given it.
///
/// One footer is held at a time, and what is written of it is written once: the
/// footers of thousands of files are most of what such a table holds.
pub(crate) fn merge_footers(
    parts: &mut dyn Parts,
    names: &[&str],
    long: usize,
    partitions: Option<&Partitions>,
) -> Result<Vec<u8>> {
    if names.is_empty() {
        return fail("no parquet files to read", "");
    }
    let mut meta = Vec::new();
    let mut notes = Moved::default();
    let mut base = parts.footer(0, &mut meta)?;
    let mut fm = read_footer_noting(&meta, names[0], &mut notes)?;
    let columns0 = std::mem::take(&mut fm.names);
    let mut first: Vec<u8> = alloc::sized(fm.schema.len(), JOINED)?;
    first.extend_from_slice(&meta[fm.schema.clone()]);
    // The partition columns the files do not have themselves, and those they
    // do, by their column's place.
    let extra: Vec<usize> = partitions.map_or(Vec::new(), |p| {
        (0..p.names.len())
            .filter(|&i| !columns0.contains(&p.names[i]))
            .collect()
    });
    let own: Vec<(usize, usize)> = partitions.map_or(Vec::new(), |p| {
        (0..p.names.len())
            .filter_map(|i| {
                let column = columns0.iter().position(|c| *c == p.names[i])?;
                Some((column, i))
            })
            .collect()
    });
    let kept = {
        let pt = |i: usize| partitions.map_or("", |p| p.names[i].as_str());
        let added: Vec<&str> = extra.iter().map(|&i| pt(i)).collect();
        let replaced: Vec<usize> = own.iter().map(|&(column, _)| column).collect();
        kept_fields(&meta, names[0], &added, &replaced)?
    };
    // The row groups go where they stay, after room for the fields before
    // them: how many there are and their rows is known last.
    let before = kept.iter().filter(|k| k.0 <= 4);
    let head = before.map(|k| k.2.len() + 4).sum::<usize>() + 32;
    let mut out = Out { b: Vec::new() };
    alloc::grow(&mut out.b, head + long, JOINED)?;
    out.b.resize(head, 0);
    let mut rows = 0i64;
    let mut group_count = 0usize;
    // The last schema met that is not the first to the byte, and what it has
    // in another way: a table has few, each in many of its files.
    let mut other: (Vec<u8>, Unlike) = (Vec::new(), Unlike::default());
    let alike = Unlike::default();
    for (p, &name) in names.iter().enumerate() {
        let mut unlike = &alike;
        if p > 0 {
            base = parts.footer(p, &mut meta)?;
            notes.chunks.clear();
            notes.offsets.clear();
            fm = read_footer_noting(&meta, name, &mut notes)?;
            let schema = &meta[fm.schema.clone()];
            if schema != first {
                if schema != other.0 {
                    let Some(places) = places(&columns0, &fm.names)? else {
                        return Err(names_differ(&columns0, &fm.names, names[0], name));
                    };
                    let marks = own_columns((&first, names[0]), (schema, name), &places)?;
                    let mut kept = alloc::sized(schema.len(), JOINED)?;
                    kept.extend_from_slice(schema);
                    other = (kept, Unlike { places, marks });
                }
                unlike = &other.1;
            }
        }
        let value = |i: usize| {
            let pt = partitions.expect("partition columns come from partitions");
            (pt.names[i].as_str(), pt.values[p][i].as_str())
        };
        let added: Vec<(&str, &str)> = extra.iter().map(|&i| value(i)).collect();
        let replaced: Vec<(usize, &str, &str)> = own
            .iter()
            .map(|&(column, i)| {
                let (n, v) = value(i);
                (column, n, v)
            })
            .collect();
        let part = PartGroups {
            meta: &meta,
            notes: &notes,
            base,
            name,
            added: &added,
            replaced: &replaced,
            unlike,
        };
        let mut t = Thrift::new(&meta, name);
        let (mut id, mut last) = (0i16, 0i16);
        loop {
            let ty = t.field(&mut id, &mut last)?;
            if ty == T_STOP {
                break;
            }
            match id {
                2 => t.at = fm.schema.end,
                3 => rows = rows.saturating_add(t.zigzag()?),
                4 => {
                    let (_, n) = t.list()?;
                    let mut chunks = &notes.chunks[..];
                    for group in &fm.groups {
                        let (own, rest) = chunks.split_at(group.columns.len());
                        merge_row_group(&mut t, &mut out, &part, own, group.rows, parts)?;
                        chunks = rest;
                    }
                    group_count += n;
                }
                8 | 9 => return unsupported("encrypted parquet files are not read here", name),
                _ => t.skip(ty)?,
            }
        }
    }
    let mut top = Out { b: Vec::new() };
    alloc::grow(&mut top.b, head, JOINED)?;
    let mut last = 0i16;
    let (before, after) = kept.split_at(kept.partition_point(|k| k.0 <= 4));
    for (id, ty, value) in before {
        top.field(*id, &mut last, *ty);
        top.b.extend_from_slice(value);
    }
    top.field(3, &mut last, T_I64);
    top.zigzag(rows);
    top.field(4, &mut last, T_LIST);
    top.list(T_STRUCT, group_count);
    let start = head - top.b.len();
    out.b[start..head].copy_from_slice(&top.b);
    for (id, ty, value) in after {
        out.room(value.len())?;
        out.field(*id, &mut last, *ty);
        out.b.extend_from_slice(value);
    }
    out.room(0)?;
    out.b.push(T_STOP);
    out.b.drain(..start);
    Ok(out.b)
}

/// The first file's fields other than the rows and row groups, by their
/// number, each with its type and its value as written. The schema has the
/// partition columns `added` after the file's own, and those of its own that
/// are `replaced` made text.
fn kept_fields(
    meta: &[u8],
    name: &str,
    added: &[&str],
    replaced: &[usize],
) -> Result<Vec<(i16, u8, Vec<u8>)>> {
    let columns_changed = !added.is_empty() || !replaced.is_empty();
    let mut kept = Vec::new();
    let mut t = Thrift::new(meta, name);
    let (mut id, mut last) = (0i16, 0i16);
    loop {
        let ty = t.field(&mut id, &mut last)?;
        if ty == T_STOP {
            break;
        }
        match id {
            2 if columns_changed => kept.push((id, ty, schema_with(&mut t, added, replaced)?)),
            3 | 4 => t.skip(ty)?,
            // Column orders name every column; with columns added they would
            // not, a replaced one's would be of its old type, and nothing here
            // reads them.
            7 if columns_changed => t.skip(ty)?,
            _ => {
                let from = t.at;
                t.skip(ty)?;
                let mut value = alloc::sized(t.at - from, JOINED)?;
                value.extend_from_slice(&t.d[from..t.at]);
                kept.push((id, ty, value));
            }
        }
    }
    kept.sort_by_key(|k| k.0);
    Ok(kept)
}

/// The schema list with `added` text columns after the file's own, the root's
/// child count raised to match, and the columns at the places `replaced`
/// holds made text columns of their own names.
fn schema_with(t: &mut Thrift, added: &[&str], replaced: &[usize]) -> Result<Vec<u8>> {
    let mut out = Out { b: Vec::new() };
    let (elem, n) = t.list()?;
    if n == 0 || elem != T_STRUCT {
        return fail("the parquet schema has no root", t.path);
    }
    out.list(T_STRUCT, n + added.len());
    // The root: every field as it was, but the number of children.
    let (mut id, mut last, mut olast) = (0i16, 0i16, 0i16);
    loop {
        let ty = t.field(&mut id, &mut last)?;
        if ty == T_STOP {
            out.b.push(T_STOP);
            break;
        }
        if id == 5 && ty == T_I32 {
            let children = t.zigzag()?;
            out.field(5, &mut olast, T_I32);
            out.zigzag(children + added.len() as i64);
        } else {
            out.copy(t, id, &mut olast, ty)?;
        }
    }
    // The columns: flat, as the reader takes them, so the column at place
    // `c` is the schema's element `c + 1`.
    for column in 0..n.saturating_sub(1) {
        let from = t.at;
        if replaced.contains(&column) {
            let name = element_name(t)?;
            out.room(name.len())?;
            text_element(&mut out, &name);
        } else {
            t.skip(T_STRUCT)?;
            out.room(t.at - from)?;
            out.b.extend_from_slice(&t.d[from..t.at]);
        }
    }
    for name in added {
        out.room(name.len())?;
        text_element(&mut out, name.as_bytes());
    }
    Ok(out.b)
}

/// A schema element's name, the element read past.
fn element_name(t: &mut Thrift) -> Result<Vec<u8>> {
    let (mut id, mut last) = (0i16, 0i16);
    let mut name = Vec::new();
    loop {
        let ty = t.field(&mut id, &mut last)?;
        if ty == T_STOP {
            return Ok(name);
        }
        if id == 4 && ty == T_BINARY {
            name = t.binary()?.to_vec();
        } else {
            t.skip(ty)?;
        }
    }
}

/// A schema element of a text column: type BYTE_ARRAY, REQUIRED, the name,
/// converted type UTF8.
fn text_element(out: &mut Out, name: &[u8]) {
    let mut last = 0i16;
    out.field(1, &mut last, T_I32);
    out.zigzag(TYPE_BYTE_ARRAY);
    out.field(3, &mut last, T_I32);
    out.zigzag(0);
    out.field(4, &mut last, T_BINARY);
    out.varint(name.len() as u64);
    out.b.extend_from_slice(name);
    out.field(6, &mut last, T_I32);
    out.zigzag(0);
    out.b.push(T_STOP);
}

/// One row group's chunk of a partition column: `rows` copies of `value`, as
/// a dictionary of one and a page of zeros pointing at it.
fn constant_chunk(
    out: &mut Out,
    name: &str,
    value: &str,
    rows: i64,
    parts: &mut dyn Parts,
) -> Result<()> {
    let mut dict_body = Out { b: Vec::new() };
    dict_body
        .b
        .extend_from_slice(&(value.len() as u32).to_le_bytes());
    dict_body.b.extend_from_slice(value.as_bytes());
    // Bit width 1, then one RLE run of `rows` zeros.
    let mut data_body = Out { b: vec![1] };
    data_body.varint((rows.max(0) as u64) << 1);
    data_body.b.push(0);
    let page = |kind: i64, body: &[u8], header_id: i16, header: &dyn Fn(&mut Out)| {
        let mut h = Out { b: Vec::new() };
        let mut last = 0i16;
        h.field(1, &mut last, T_I32);
        h.zigzag(kind);
        h.field(2, &mut last, T_I32);
        h.zigzag(body.len() as i64);
        h.field(3, &mut last, T_I32);
        h.zigzag(body.len() as i64);
        h.field(header_id, &mut last, T_STRUCT);
        header(&mut h);
        h.b.push(T_STOP);
        h.b.extend_from_slice(body);
        h.b
    };
    let dict = page(2, &dict_body.b, 7, &|h: &mut Out| {
        let mut last = 0i16;
        h.field(1, &mut last, T_I32);
        h.zigzag(1);
        h.field(2, &mut last, T_I32);
        h.zigzag(ENC_PLAIN_DICTIONARY);
        h.b.push(T_STOP);
    });
    let data = page(0, &data_body.b, 5, &|h: &mut Out| {
        let mut last = 0i16;
        h.field(1, &mut last, T_I32);
        h.zigzag(rows);
        h.field(2, &mut last, T_I32);
        h.zigzag(ENC_PLAIN_DICTIONARY);
        h.field(3, &mut last, T_I32);
        h.zigzag(ENC_RLE);
        h.field(4, &mut last, T_I32);
        h.zigzag(ENC_RLE);
        h.b.push(T_STOP);
    });
    let mut both = dict.clone();
    both.extend_from_slice(&data);
    let at = parts.place(&both)? as i64;
    let size = both.len() as i64;
    // ColumnChunk: file_offset, then the metadata: ten numbers, their headers
    // and the name.
    out.room(128 + name.len())?;
    let mut last = 0i16;
    out.field(2, &mut last, T_I64);
    out.zigzag(at);
    out.field(3, &mut last, T_STRUCT);
    let mut m = 0i16;
    out.field(1, &mut m, T_I32);
    out.zigzag(TYPE_BYTE_ARRAY);
    out.field(2, &mut m, T_LIST);
    out.list(T_I32, 3);
    for e in [ENC_PLAIN, ENC_RLE, ENC_PLAIN_DICTIONARY] {
        out.zigzag(e);
    }
    out.field(3, &mut m, T_LIST);
    out.list(T_BINARY, 1);
    out.varint(name.len() as u64);
    out.b.extend_from_slice(name.as_bytes());
    out.field(4, &mut m, T_I32);
    out.zigzag(0);
    out.field(5, &mut m, T_I64);
    out.zigzag(rows);
    out.field(6, &mut m, T_I64);
    out.zigzag(size);
    out.field(7, &mut m, T_I64);
    out.zigzag(size);
    out.field(9, &mut m, T_I64);
    out.zigzag(at + dict.len() as i64);
    out.field(11, &mut m, T_I64);
    out.zigzag(at);
    out.b.push(T_STOP);
    out.b.push(T_STOP);
    Ok(())
}

/// The row groups of one file, for the joined footer.
struct PartGroups<'a> {
    meta: &'a [u8],
    notes: &'a Moved,
    /// Where the file starts in the whole.
    base: u64,
    name: &'a str,
    /// The partition columns after the file's own, and those in the place of
    /// one of its own: each with its value.
    added: &'a [(&'a str, &'a str)],
    replaced: &'a [(usize, &'a str, &'a str)],
    unlike: &'a Unlike,
}

/// The row group of `rows` rows and `chunks` that `t` is at.
fn merge_row_group(
    t: &mut Thrift,
    out: &mut Out,
    part: &PartGroups,
    chunks: &[Chunk],
    rows: i64,
    parts: &mut dyn Parts,
) -> Result<()> {
    out.room(0)?;
    let (mut id, mut last, mut olast) = (0i16, 0i16, 0i16);
    loop {
        let ty = t.field(&mut id, &mut last)?;
        if ty == T_STOP {
            out.b.push(T_STOP);
            return Ok(());
        }
        match id {
            1 => {
                let (elem, n) = t.list()?;
                out.field(1, &mut olast, T_LIST);
                out.list(elem, n + part.added.len());
                let places = &part.unlike.places;
                if !places.is_empty() && places.len() != n {
                    return fail(
                        "a parquet row group has not a chunk for each column",
                        part.name,
                    );
                }
                for c in 0..n {
                    if let Some(&(_, column, value)) = part.replaced.iter().find(|r| r.0 == c) {
                        constant_chunk(out, column, value, rows, parts)?;
                        continue;
                    }
                    let chunk = &chunks[places.get(c).copied().unwrap_or(c)];
                    if chunk.elsewhere {
                        return unsupported(
                            "a parquet file whose column data lives in another file is not read \
                             here",
                            part.name,
                        );
                    }
                    let offsets = &part.notes.offsets[chunk.offsets.clone()];
                    let mark = part.unlike.marks.get(c).copied().flatten();
                    out.chunk(part.meta, chunk, offsets, part.base, mark)?;
                }
                if let Some(end) = chunks.last() {
                    t.at = end.at.end;
                }
                for (column, value) in part.added {
                    constant_chunk(out, column, value, rows, parts)?;
                }
            }
            5 => out.offset(t, id, &mut olast, ty, part.base)?,
            // The ordinal numbers a row group within its file, for decryption;
            // it would be wrong in the whole, and nothing here needs it.
            7 => t.skip(ty)?,
            _ => out.copy(t, id, &mut olast, ty)?,
        }
    }
}

/// What tells the names of two parts' columns apart, as an error naming both
/// files.
fn names_differ<'n>(a: &'n [String], b: &'n [String], a_name: &str, b_name: &str) -> Error {
    // Looked up, not searched for: two parts of a hundred thousand columns can
    // have no name in common.
    let only = |x: &[String], y: &[String]| {
        let y = alloc::set_of(y.iter().map(String::as_str), alloc::COLUMN_LOOKUP)?;
        Ok(crate::columns::first_names(
            (x.iter().map(String::as_str)).filter(|n| !y.contains(n)),
        ))
    };
    let (missing, extra) = match (only(a, b), only(b, a)) {
        (Ok(missing), Ok(extra)) => (missing, extra),
        (Err(e), _) | (_, Err(e)) => return e,
    };
    let what = match (missing.is_empty(), extra.is_empty()) {
        // Only a name that several columns have leaves the two unlike.
        (true, true) => {
            let mut met = std::collections::HashSet::new();
            let mut twice = |names: &'n [String]| {
                met.clear();
                names.iter().find(|n| !met.insert(n.as_str()))
            };
            let name = twice(b).or_else(|| twice(a)).map_or("", String::as_str);
            let name = crate::columns::shown_name(name, false);
            format!("its columns in another way, several of them called {name}")
        }
        (false, true) => format!("no {missing}"),
        (true, false) => format!("{extra} as well"),
        (false, false) => format!("{extra} instead of {missing}"),
    };
    Error::new(format!(
        "{b_name} has {what}; the files of one side are read as one table and must have the \
         columns of the first ({a_name})"
    ))
}

// ---------------------------------------------------------------------------
// Pages
// ---------------------------------------------------------------------------

/// One page's header, whichever reader asks: no size, count or level length in
/// it is negative.
pub(crate) struct PageHead {
    pub(crate) ty: i64,
    pub(crate) uncompressed: i64,
    pub(crate) compressed: i64,
    pub(crate) num_values: i32,
    pub(crate) encoding: i64,
    /// How a version-1 page's definition levels are stored. A version-2 page's
    /// are always RLE.
    def_encoding: i64,
    /// What a version-2 page's definition and repetition levels take, before
    /// its values and never compressed, and whether its values are.
    def_bytes: i64,
    rep_bytes: i64,
    values_compressed: bool,
    /// Offset of the page body.
    pub(crate) after: usize,
}

pub(crate) fn read_page_head(data: &[u8], at: usize, path: &str) -> Result<PageHead> {
    let mut t = Thrift::new(data, path);
    t.at = at;
    let mut num_values = 0i64;
    let mut out = PageHead {
        ty: 0,
        uncompressed: 0,
        compressed: 0,
        num_values: 0,
        encoding: 0,
        def_encoding: 0,
        def_bytes: 0,
        rep_bytes: 0,
        // What the format says of a header that leaves it out.
        values_compressed: true,
        after: 0,
    };
    let (mut id, mut last, mut seen) = (0i16, 0i16, 0u32);
    loop {
        let ty = t.field_of(&PAGE_FIELDS, &mut seen, &mut id, &mut last)?;
        if ty == T_STOP {
            break;
        }
        match id {
            1 => out.ty = t.zigzag()?,
            2 => out.uncompressed = t.zigzag()?,
            3 => out.compressed = t.zigzag()?,
            // The headers of a version-1 page, a dictionary and a version-2 page.
            5 | 7 | 8 => {
                let fields = match id {
                    5 => &DATA_PAGE_FIELDS,
                    7 => &DICTIONARY_FIELDS,
                    _ => &DATA_PAGE_V2_FIELDS,
                };
                let (mut hid, mut hlast, mut held) = (0i16, 0i16, 0u32);
                loop {
                    let ht = t.field_of(fields, &mut held, &mut hid, &mut hlast)?;
                    if ht == T_STOP {
                        break;
                    }
                    match (id, hid) {
                        (_, 1) => num_values = t.zigzag()?,
                        (5 | 7, 2) | (8, 4) => out.encoding = t.zigzag()?,
                        (5, 3) => out.def_encoding = t.zigzag()?,
                        (8, 5) => out.def_bytes = t.zigzag()?,
                        (8, 6) => out.rep_bytes = t.zigzag()?,
                        (8, 7) => out.values_compressed = ht == T_TRUE,
                        _ => t.skip(ht)?,
                    }
                }
            }
            _ => t.skip(ty)?,
        }
    }
    out.after = t.at;
    // A page's count and encoding come from the header of its own kind: read
    // from another's, or from none, they are another page's or 0.
    let own = match out.ty {
        PAGE_DATA => 1 << 5,
        PAGE_DICTIONARY => 1 << 7,
        PAGE_DATA_V2 => 1 << 8,
        _ => 0,
    };
    if seen & (1 << 5 | 1 << 7 | 1 << 8) != own {
        return fail("a parquet page's header is not of the page's type", path);
    }
    if num_values < 0 {
        return fail("a parquet page has a negative number of values", path);
    }
    if out.uncompressed < 0 || out.compressed < 0 {
        return fail("a parquet page has a negative size", path);
    }
    if out.def_bytes < 0 || out.rep_bytes < 0 {
        return fail("a parquet page has levels of a negative length", path);
    }
    if let Some(refusal) = crate::source::page_bomb(
        num_values as u64,
        out.uncompressed as u64,
        out.compressed as u64,
    ) {
        return Err(Error::new(format!("{refusal}: {path}")));
    }
    out.num_values = match i32::try_from(num_values) {
        Ok(n) => n,
        Err(_) => return fail("a parquet page has more than 2^31 - 1 values", path),
    };
    Ok(out)
}

/// More than the header of a dictionary's page takes: what Arrow allows for it.
const DICTIONARY_HEADER_MOST: u64 = 100;

/// Where a column chunk's pages stop, by the footer, for the readers to hold
/// each page to: its `total_compressed_size` counts them all, headers too. A
/// damaged header that moves its page's bytes along would otherwise be read
/// as other values wherever they still decode.
///
/// parquet-mr until 1.2.9 left the dictionary page's header out of that size,
/// so a chunk with a dictionary may stop exactly that far past it.
pub(crate) struct ChunkEnd {
    stop: usize,
    dictionary_header: usize,
}

impl ChunkEnd {
    pub(crate) fn new(stop: usize) -> Self {
        ChunkEnd {
            stop,
            dictionary_header: 0,
        }
    }

    /// Refuses the page `h`, whose header is at `at`, where it runs past.
    pub(crate) fn hold(&mut self, h: &PageHead, at: usize, path: &str) -> Result<()> {
        let header = h.after - at;
        if h.ty == PAGE_DICTIONARY && header as u64 <= DICTIONARY_HEADER_MOST {
            self.dictionary_header = header;
        }
        let past = (h.after as u64)
            .saturating_add(h.compressed as u64)
            .saturating_sub(self.stop as u64);
        if past != 0 && past != self.dictionary_header as u64 {
            return fail("a parquet page runs past its column chunk", path);
        }
        Ok(())
    }
}

/// A page taken apart ([`PageHead::parts`]).
pub(crate) struct PageParts<'a> {
    /// A version-2 page's definition levels, bare: no length before them.
    /// `None` for any other page, whose levels, if it has some, are in its body.
    pub(crate) levels: Option<&'a [u8]>,
    /// The body as it is stored, what it is compressed with, and what it
    /// expands to.
    pub(crate) body: &'a [u8],
    pub(crate) codec: Codec,
    pub(crate) expanded: i64,
}

impl PageHead {
    /// The parts of the page `stored` in a chunk of `codec`. All of a page is
    /// its body but for version 2, which is repetition levels, definition
    /// levels, then the values: those alone are compressed, and only where the
    /// header says so, as writers leave a page be that compressing gains
    /// nothing.
    ///
    /// The lengths are the file's word: levels longer than the page, or than
    /// the size it is said to expand to, are refused. Repetition levels are
    /// stepped over: the columns read here have none that say anything.
    pub(crate) fn parts<'a>(
        &self,
        stored: &'a [u8],
        codec: Codec,
        path: &str,
    ) -> Result<PageParts<'a>> {
        if self.ty != PAGE_DATA_V2 {
            return Ok(PageParts {
                levels: None,
                body: stored,
                codec,
                expanded: self.uncompressed,
            });
        }
        let before = self.rep_bytes.saturating_add(self.def_bytes);
        if before > stored.len() as i64 || before > self.uncompressed {
            return fail("a parquet page ends inside its levels", path);
        }
        let (levels, body) = stored.split_at(before as usize);
        let expanded = self.uncompressed - before;
        // A page of nulls alone has no values, and a writer may store nothing
        // for them, not even the codec's own empty stream.
        let bare = !self.values_compressed || (body.is_empty() && expanded == 0);
        Ok(PageParts {
            levels: Some(&levels[self.rep_bytes as usize..]),
            body,
            codec: if bare { Codec::None } else { codec },
            expanded,
        })
    }
}

/// What a four-byte length at the start of `page` counts: a version-1 page's
/// levels, or booleans stored as runs. `None` when the page ends first.
pub(crate) fn length_prefixed(page: &[u8]) -> Option<&[u8]> {
    let (len, rest) = page.split_first_chunk()?;
    rest.get(..u32::from_le_bytes(*len) as usize)
}

/// A version-1 page's definition levels.
fn prefixed_levels<'a>(h: &PageHead, body: &'a [u8], path: &str) -> Result<&'a [u8]> {
    if h.def_encoding != ENC_RLE {
        return fail("parquet definition levels are not RLE", path);
    }
    match length_prefixed(body) {
        Some(levels) => Ok(levels),
        None => fail("a parquet page ends inside its levels", path),
    }
}

// ---------------------------------------------------------------------------
// Compression
// ---------------------------------------------------------------------------

/// A column chunk's codec. One this reader does not decode is refused as
/// unsupported, which hands the pair to `turbo`: its reader names the codec it
/// cannot decode either, or reads the file.
///
/// Snappy alone used to be read here, and every other codec went to `turbo`,
/// which reads row by row. Polars writes zstd unless told otherwise, so a 2M-row
/// pair of its files took 1.14 s at two threads, and 0.39 s once read here --
/// what the same pair written with snappy takes.
fn codec_of(id: i32, path: &str) -> Result<Codec> {
    match Codec::from_id(id) {
        Ok(codec) => Ok(codec),
        _ => unsupported(
            &format!(
                "compression with {} is not read here",
                crate::engine::turbo::codec::unread_name(id.into())
            ),
            path,
        ),
    }
}

/// Every column chunk's codec, checked before anything else is read: a file
/// with one this reader does not decode is declined for that, by name, rather
/// than for the schema the footer reader then fails to make of it.
pub(crate) fn codecs_read(fm: &FileMeta, path: &str) -> Result<()> {
    for column in fm.groups.iter().flat_map(|g| &g.columns) {
        codec_of(column.codec, path)?;
    }
    Ok(())
}

/// Declines a file whose footer gives a column at `slots` an encoding that is
/// not read here, which reading it would meet at a page: asked before a budget
/// is refused, so that the one named is for the reader that takes the file. Not
/// asked of a run that may answer, as a page of nulls alone is read whatever
/// its encoding.
pub(crate) fn encodings_read(fm: &FileMeta, slots: &[usize], path: &str) -> Result<()> {
    let unread = |group: &RowGroupMeta| slots.iter().any(|&at| group.columns[at].unread);
    if fm.groups.iter().any(unread) {
        return unsupported(ENCODING_UNREAD, path);
    }
    Ok(())
}

/// Appends a compressed page to `out`, expanded where it stays: snappy by
/// [`snappy_append`], and gzip, zstd and LZ4 by the `turbo` reader's decoders,
/// which hold a page to the size its header gives.
fn expand_append(
    codec: Codec,
    stored: &[u8],
    expected: i64,
    out: &mut Vec<u8>,
    path: &str,
) -> Result<()> {
    let Ok(expected) = usize::try_from(expected) else {
        return fail("a parquet page has a negative size", path);
    };
    if codec == Codec::Snappy {
        // The stream opens with a length of its own, and that is the file's
        // word as much as the header's is: held to the header's here, which
        // `page_bomb` has bounded, before it sizes the room for the page.
        match snappy_length(stored) {
            Some((declared, _)) if declared != expected => {
                return Err(Error::new(format!(
                    "a snappy Parquet page declares {declared} bytes where its header says \
                     {expected}: {path}"
                )));
            }
            _ => {}
        }
        if !snappy_append(stored, out)? {
            return fail(
                "a snappy page in the parquet file will not decompress",
                path,
            );
        }
        return Ok(());
    }
    let from = out.len();
    alloc::room(out, expected, "the uncompressed column")?;
    out.resize(from + expected, 0);
    decompress_into(codec, stored, &mut out[from..]).map_err(|e| Error::new(format!("{e}: {path}")))
}

/// An uncompressed page, read where it is stored. It must be as long as its
/// header says it expands to, the check every codec's decoder makes: a footer
/// that calls gzip pages uncompressed had their bytes read as booleans.
fn as_stored<'a>(stored: &'a [u8], expected: i64, path: &str) -> Result<&'a [u8]> {
    if usize::try_from(expected) != Ok(stored.len()) {
        return Err(Error::new(format!(
            "an uncompressed Parquet page holds {} bytes where its header says {expected}: {path}",
            stored.len()
        )));
    }
    Ok(stored)
}

/// Snappy raw block format: a varint of the uncompressed length, then a stream
/// of literal and copy elements.
///
/// It appends to `out`, writing into room reserved past the page so that short
/// literals and back-references move as whole 8- or 16-byte words instead of
/// a `memcpy` call each. That matters more than it looks: this is the one loop
/// that touches every byte of a compressed file, and its elements are mostly a
/// few bytes long.
///
/// `Ok(false)` is a malformed stream; `Err` is the one allocation it makes --
/// the room for the expanded page -- refusing. The two are worth keeping apart:
/// the caller reports them differently, and calling a budget a corrupt file
/// sends the reader after the wrong bug.
fn snappy_append(input: &[u8], out: &mut Vec<u8>) -> Result<bool> {
    let Some((want, at)) = snappy_length(input) else {
        return Ok(false);
    };
    // A length the elements cannot reach is a malformed stream, and is said
    // to be before the room for it is asked for: 2.8 KB that opened with
    // "11.5 GB follow" had that much reserved, then turned out to be short
    // (found by fuzzing).
    if want > snappy_most(input.len() - at) {
        return Ok(false);
    }
    let base = out.len();
    // The room past the page lets a short literal or copy move as one or two
    // fixed-width words, spilling up to SNAPPY_SLACK - 1 bytes past its end:
    // what comes next writes over them, and the length set at the end cuts
    // them off. Most elements are a few bytes to a few dozen, and a `memcpy`
    // call per element was the loop's largest cost.
    alloc::grow(
        out,
        want.saturating_add(SNAPPY_SLACK),
        "the expanded snappy page",
    )?;
    // Safety: the reserve above made room for `base + want + SNAPPY_SLACK`
    // bytes, and everything below `base` is the vector's own.
    let (dst, ok) = unsafe { snappy_body(input, at, out.as_mut_ptr(), base, base + want) };
    // Safety: every byte below `dst` was written by `snappy_body`, and `dst`
    // never passes `base + want`, inside the room reserved above.
    unsafe { out.set_len(dst) };
    Ok(ok && dst == base + want)
}

/// The expanded length a snappy stream starts with, and where its elements
/// begin; `None` when the varint is cut short or runs past 64 bits.
fn snappy_length(input: &[u8]) -> Option<(usize, usize)> {
    let mut at = 0usize;
    let mut want = 0u64;
    let mut shift = 0;
    loop {
        let b = *input.get(at)?;
        at += 1;
        want |= ((b & 0x7F) as u64) << shift;
        if b & 0x80 == 0 {
            return Some((usize::try_from(want).ok()?, at));
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}

/// The most that `elements` bytes of a snappy stream can expand to. The
/// densest element is a copy of 64 bytes written in three (a tag and a
/// two-byte offset); a literal gives back less than it takes, and the other
/// two copies are 11 bytes from two and 64 from five.
fn snappy_most(elements: usize) -> usize {
    (elements / 3 + 1).saturating_mul(64)
}

/// Bytes `snappy_body` may write past the end of the page it is expanding.
const SNAPPY_SLACK: usize = 16;

/// The element loop of [`snappy_append`]: expands `input[at..]` to `ptr` from
/// `base` up to `end`, and returns how far it got and whether the stream was
/// well formed.
///
/// # Safety
///
/// `ptr` must be valid for writes of `end + SNAPPY_SLACK` bytes, and nothing
/// else may touch `ptr[base..end + SNAPPY_SLACK]` while it runs. What it reads
/// back through `ptr` is what it has written itself.
unsafe fn snappy_body(
    input: &[u8],
    mut at: usize,
    ptr: *mut u8,
    base: usize,
    end: usize,
) -> (usize, bool) {
    let n = input.len();
    let src = input.as_ptr();
    let mut dst = base;
    while at < n {
        let tag = input[at];
        at += 1;
        if tag & 0x03 == 0 {
            // literal
            let mut len = (tag >> 2) as usize + 1;
            if len > 60 {
                let extra = len - 60;
                if at + extra > n {
                    return (dst, false);
                }
                let mut v = 0usize;
                for i in 0..extra {
                    v |= (input[at + i] as usize) << (8 * i);
                }
                at += extra;
                len = v + 1;
            }
            if len > n - at || len > end - dst {
                return (dst, false);
            }
            // Safety: `at + len <= n` and `dst + len <= end` were checked; the
            // short form reads 16 bytes only where the input has them and
            // writes at most 15 past `end`, inside the slack.
            unsafe {
                if len <= 16 && at + 16 <= n {
                    std::ptr::copy_nonoverlapping(src.add(at), ptr.add(dst), 16);
                } else {
                    std::ptr::copy_nonoverlapping(src.add(at), ptr.add(dst), len);
                }
            }
            dst += len;
            at += len;
            continue;
        }
        let (len, offset) = match tag & 0x03 {
            1 => {
                if at >= n {
                    return (dst, false);
                }
                let o = (((tag >> 5) as usize) << 8) | input[at] as usize;
                at += 1;
                (((tag >> 2) & 0x07) as usize + 4, o)
            }
            2 => {
                if at + 2 > n {
                    return (dst, false);
                }
                let o = input[at] as usize | ((input[at + 1] as usize) << 8);
                at += 2;
                ((tag >> 2) as usize + 1, o)
            }
            _ => {
                if at + 4 > n {
                    return (dst, false);
                }
                let mut o = 0usize;
                for i in 0..4 {
                    o |= (input[at + i] as usize) << (8 * i);
                }
                at += 4;
                ((tag >> 2) as usize + 1, o)
            }
        };
        if offset == 0 || offset > dst - base || len > end - dst {
            return (dst, false);
        }
        let from = dst - offset;
        // Safety: the source starts inside what is already written (`offset`
        // was checked against it) and the copy ends by `end` (checked above);
        // the word-wide forms write at most 15 bytes past it, inside the
        // slack. Each word is read only after everything it covers was
        // written: a word of `w` bytes is taken from `w` or more bytes back.
        unsafe {
            if offset >= 16 {
                let mut i = 0;
                while i < len {
                    std::ptr::copy_nonoverlapping(ptr.add(from + i), ptr.add(dst + i), 16);
                    i += 16;
                }
            } else if offset >= 8 {
                let mut i = 0;
                while i < len {
                    std::ptr::copy_nonoverlapping(ptr.add(from + i), ptr.add(dst + i), 8);
                    i += 8;
                }
            } else {
                // A pattern shorter than a word repeats into itself.
                for i in 0..len {
                    *ptr.add(dst + i) = *ptr.add(from + i);
                }
            }
        }
        dst += len;
    }
    (dst, true)
}

/// At least `n` entries in `v`, growing it only when it is shorter. What is
/// already there is left as it is, for a caller that overwrites what it reads.
fn fit(v: &mut Vec<i32>, n: usize, what: &str) -> Result<()> {
    if v.len() < n {
        alloc::grow(v, n - v.len(), what)?;
        v.resize(n, 0);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// RLE / bit-packed hybrid
// ---------------------------------------------------------------------------

/// How many values a bit-packed run holds and how many bytes they take, from
/// the `groups` of eight its header names, `width` bits a value, and the bytes
/// `there` are after the header. `None` for a run those bytes cannot be.
///
/// A group is exactly `width` bytes, but some writers end a page's last group
/// after its last value (fastparquet before 2026.9.0, old Impala, Polars
/// 0.19), so such a run holds the values its bytes have whole, and asking for
/// more finds the page at its end. No writer leaves out a whole group: a run
/// that says so is damage, and what follows it is not its values.
#[inline]
pub(crate) fn packed_run(groups: usize, width: usize, there: usize) -> Option<(usize, usize)> {
    let values = groups.saturating_mul(8);
    let bytes = groups.saturating_mul(width);
    if bytes <= there {
        return Some((values, bytes));
    }
    let whole = (there as u64 * 8 / width as u64) as usize;
    (whole > values - 8).then_some((whole, there))
}

struct RleReader<'a> {
    d: &'a [u8],
    width: u32,
    mask: u64,
    at: usize,
    left: usize,
    bit: usize,
    packed: bool,
    value: i32,
}

impl<'a> RleReader<'a> {
    fn new(d: &'a [u8], width: u32) -> Self {
        RleReader {
            d,
            width,
            mask: if width >= 64 { !0 } else { (1u64 << width) - 1 },
            at: 0,
            left: 0,
            bit: 0,
            packed: false,
            value: 0,
        }
    }

    fn header(&mut self) -> bool {
        let mut h = 0u64;
        let mut shift = 0;
        loop {
            if self.at >= self.d.len() {
                return false;
            }
            let b = self.d[self.at];
            self.at += 1;
            h |= ((b & 0x7F) as u64) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 63 {
                return false;
            }
        }
        if h & 1 == 0 {
            // RLE run: a count and one value.
            self.packed = false;
            self.left = (h >> 1) as usize;
            let bytes = self.width.div_ceil(8) as usize;
            if self.at + bytes > self.d.len() {
                return false;
            }
            self.value = 0;
            for i in 0..bytes {
                self.value |= (self.d[self.at + i] as i32) << (8 * i);
            }
            self.at += bytes;
        } else {
            // Bit-packed run. Its length is known from its header, so `at`
            // can jump straight to the next one while `bit` walks inside it.
            self.packed = true;
            self.bit = self.at * 8;
            let there = self.d.len() - self.at;
            let Some((values, bytes)) = packed_run((h >> 1) as usize, self.width as usize, there)
            else {
                return false;
            };
            self.left = values;
            self.at += bytes;
        }
        self.left > 0
    }

    /// The next stretch of one value repeated: the value, and how many of
    /// them, `most` at most. An RLE run is one stretch however long it is, so
    /// a reader that keeps stretches holds and does what the bytes ask of it,
    /// not what the count does. `None` when the bytes end first, or when a
    /// value is wider than the 32 bits it is read into.
    fn stretch(&mut self, most: usize) -> Option<(u32, usize)> {
        if self.width > 32 || (self.left == 0 && !self.header()) {
            return None;
        }
        let most = most.min(self.left);
        if !self.packed || self.width == 0 {
            self.left -= most;
            return Some((if self.packed { 0 } else { self.value as u32 }, most));
        }
        let (d, width, mask) = (self.d, self.width as usize, self.mask);
        let value = |bit: usize| {
            // At most seven bits of misalignment and 32 of value: five bytes.
            let at = d.get(bit / 8..(bit + width).div_ceil(8))?;
            let word = at.iter().rev().fold(0u64, |w, &b| w << 8 | u64::from(b));
            Some((word >> (bit % 8) & mask) as u32)
        };
        let first = value(self.bit)?;
        let mut n = 1;
        while n < most && value(self.bit + n * width) == Some(first) {
            n += 1;
        }
        self.bit += n * width;
        self.left -= n;
        Some((first, n))
    }

    /// Fills `out`. Bulk rather than one at a time on purpose: an RLE run
    /// becomes a fill, and a bit-packed run becomes one 64-bit load, one shift
    /// and one mask per value.
    ///
    /// Values are packed end to end with no padding, so a value straddles bytes
    /// more often than not. Reading eight bytes around it and shifting picks
    /// any of them out without a loop -- the same "look at eight bytes at once"
    /// trick the CSV scanner uses to find a delimiter, here reading rather than
    /// searching. It is exact for every width Parquet allows: seven bits of
    /// misalignment plus thirty-two of value still fits in a word.
    fn fill(&mut self, out: &mut [i32]) -> bool {
        let want = out.len();
        let mut done = 0usize;
        while done < want {
            if self.left == 0 && !self.header() {
                return false;
            }
            let take = (want - done).min(self.left);
            if !self.packed {
                out[done..done + take].fill(self.value);
            } else if self.width == 0 {
                out[done..done + take].fill(0);
            } else {
                // Split once per run rather than tested once per value: the
                // values whose eight-byte window lies inside the buffer, which
                // is all but the last few of a page, and the tail that is read
                // a byte at a time. The position is a local, and the output is
                // walked rather than indexed.
                let (d, width, mask) = (self.d, self.width as usize, self.mask);
                let mut bit = self.bit;
                let dst = &mut out[done..done + take];
                let safe = if d.len() >= 8 {
                    let last = (d.len() - 8) * 8 + 7; // the last bit a whole window starts at
                    if bit > last {
                        0
                    } else {
                        ((last - bit) / width + 1).min(take)
                    }
                } else {
                    0
                };
                let (fast, slow) = dst.split_at_mut(safe);
                for o in fast {
                    let byte = bit >> 3;
                    // Safety: `safe` counted only values whose eight-byte
                    // window starts at or before the last one inside `d`.
                    let w = u64::from_le_bytes(
                        unsafe { d.get_unchecked(byte..byte + 8) }
                            .try_into()
                            .unwrap(),
                    );
                    *o = ((w >> (bit & 7)) & mask) as i32;
                    bit += width;
                }
                for o in slow {
                    let byte = bit >> 3;
                    let mut w = 0u64;
                    for k in 0..8 {
                        if byte + k < d.len() {
                            w |= (d[byte + k] as u64) << (8 * k);
                        }
                    }
                    *o = ((w >> (bit & 7)) & mask) as i32;
                    bit += width;
                }
                self.bit = bit;
            }
            self.left -= take;
            done += take;
        }
        true
    }
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/// PLAIN byte arrays: a four-byte little-endian length, then that many bytes,
/// repeated. The slices point straight at `base`, so nothing is copied.
fn plain_slices(
    page: &[u8],
    base: u64,
    count: i32,
    out: &mut Vec<Slice>,
    path: &str,
) -> Result<()> {
    // `room` and not `grow`: `got` is cleared before each data page, but `dict`
    // accumulates across row groups, and an *exact* reserve on a vector that is
    // still growing reallocates and copies the whole thing every time. The copying
    // goes as the square of the row-group count, so it is nothing at the two
    // groups a 2M-row file has and about 10 GB of handles at the fifty a 50M-row
    // file has -- which is the size this whole change is about.
    //
    // Not a measured win: A/B'd at 2M with the generator patched down to 100k
    // rows a group, twenty groups, nine rounds, and the two builds could not be
    // told apart. Twenty groups is too few for a quadratic to show. It stays on
    // the scaling argument, which costs nothing to take.
    // Every value takes a four-byte length, so a count the page cannot hold is
    // refused before it sizes anything.
    if count < 0 || count as usize > page.len() / 4 {
        return fail("a parquet page holds fewer values than it says", path);
    }
    alloc::room(out, count as usize, "one handle per value in the page")?;
    let mut at = 0usize;
    for _ in 0..count {
        if at + 4 > page.len() {
            return fail("a parquet page ends inside a value length", path);
        }
        let len = u32::from_le_bytes(page[at..at + 4].try_into().unwrap());
        at += 4;
        if at + len as usize > page.len() {
            return fail("a parquet value runs past its page", path);
        }
        if len > Slice::MAX_LENGTH {
            // An input refusal, said as `turbo` says it: the caller, which
            // knows the column, names it and the file.
            return Err(crate::engine::turbo::parquet::too_long(len as usize));
        }
        out.push(Slice::at(base + at as u64, len));
        at += len as usize;
    }
    Ok(())
}

/// [`plain_slices`] of fixed-length values, which are their bytes alone, of
/// `length` each.
fn fixed_slices(
    page: &[u8],
    base: u64,
    count: i32,
    length: usize,
    out: &mut Vec<Slice>,
    path: &str,
) -> Result<()> {
    if length > Slice::MAX_LENGTH as usize {
        return Err(crate::engine::turbo::parquet::too_long(length));
    }
    if count < 0 || count as usize > page.len() / length {
        return fail("a parquet page holds fewer values than it says", path);
    }
    alloc::room(out, count as usize, "one handle per value in the page")?;
    let at = |i: usize| Slice::at(base + (i * length) as u64, length as u32);
    out.extend((0..count as usize).map(at));
    Ok(())
}

// ---------------------------------------------------------------------------
// The two entry points
// ---------------------------------------------------------------------------

/// Builds the column table from an already-parsed footer.
pub(crate) fn read_meta(fm: &FileMeta) -> Result<Meta<'_>> {
    let columns = 0..fm.names.len();
    let mut expanded = alloc::sized(columns.len(), LISTED)?;
    expanded.extend(columns.map(|c| expanded_by(fm, c)));
    Ok(Meta {
        names: &fm.names,
        rows: fm.rows,
        row_groups: fm.groups.len(),
        expanded,
        listed: listed_by(fm),
    })
}

/// [`Meta::listed`].
fn listed_by(fm: &FileMeta) -> u64 {
    // `names`, `optional`, `type_length` and `types`, then `expanded`.
    let column = size_of::<(String, bool, usize, i64)>() + size_of::<u64>();
    let names = fm.names.iter().map(|n| column + alloc::block(n.len()));
    let groups = fm.groups.iter().map(|g| {
        size_of::<RowGroupMeta>() + alloc::block(g.columns.len() * size_of::<ChunkMeta>())
    });
    names.chain(groups).fold(0, |sum, n| sum + n as u64)
}

/// Whether column `which`, of physical type `ty`, is read as slices of its
/// bytes: byte arrays, and fixed-length values longer than a word. Any other
/// is read as words ([`read_words`]).
fn sliced(fm: &FileMeta, which: usize, ty: i64) -> bool {
    ty == TYPE_BYTE_ARRAY || fm.type_length[which] > size_of::<u64>()
}

/// What a column takes in memory ([`column_held`]).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ColumnHeld {
    /// Once it is read.
    pub(crate) read: u64,
    /// At most while it is.
    pub(crate) reading: u64,
    /// The values of its dictionary pages, every row group together: what
    /// [`Column::dict`] has. None for a column read as words, whatever its
    /// pages.
    pub(crate) dictionary: u64,
    /// About what one of its values takes as text.
    pub(crate) text: u64,
}

/// About what [`read_column`] holds for column `which`, read `ways` ways at
/// most.
///
/// Read, it is a word or a handle a row, a handle for each value of its
/// dictionaries, and its expanded pages, which are expanded once, where they
/// stay ([`owned_by`]). While it is, each way holds of a page the definition
/// levels, the dictionary's indices and the values, 16 bytes a value, and of
/// a column of words the page expanded and the dictionary's words. The
/// handles that several ways found are then joined, twice there for a moment,
/// and those of a column whose writer left its dictionary partway are made
/// beside its indices; words are written where they stay.
///
/// The footer says neither how long a page is nor what a dictionary holds, so
/// each chunk's first page headers are read: a header or two and no more,
/// from the mapping. A page is taken to be as long as its chunk's first, and
/// no shorter than [`PAGE_LEAST`]: of a chunk no longer than that, only the
/// header of a dictionary whose values stay is read, as a table of thousands
/// of columns has as many chunks. What is not read counts as the whole chunk.
pub(crate) fn column_held(
    data: &[u8],
    fm: &FileMeta,
    which: usize,
    path: &str,
    ways: usize,
) -> ColumnHeld {
    let handle = size_of::<Slice>() as u64;
    let rows = fm.rows.max(0) as u64;
    let chunks = || fm.groups.iter().filter_map(|g| g.columns.get(which));
    let (mut handles, mut dictionary, mut entries) = (false, 0u64, 0u64);
    // The most of any chunk: a page's values, and what the pages held whole
    // take, the dictionary's words among them.
    let (mut page, mut whole) = (0u64, 0u64);
    for c in chunks() {
        let every = c.num_values.max(0) as u64;
        let sliced = sliced(fm, which, c.ty);
        let first = first_pages(data, c, sliced, path);
        handles |= sliced;
        dictionary = dictionary.saturating_add(first.dictionary);
        entries = entries.saturating_add(first.entries);
        page = page.max(first.values.max(PAGE_LEAST).min(every));
        whole = whole.max(
            (first.expanded.min(c.total_uncompressed_size.max(0) as u64))
                .saturating_add(first.dictionary.saturating_mul(size_of::<u64>() as u64)),
        );
    }
    let ways = ways.clamp(1, fm.groups.len().max(1)) as u64;
    let words = rows.saturating_mul(size_of::<u64>() as u64);
    let pages = page.saturating_mul(16).saturating_mul(ways);
    // An entry of a dictionary, or a value of the pages; a word is as many
    // characters as its type may take, a number seldom more than twenty.
    let word = |c: &ChunkMeta| match c.ty {
        TYPE_BOOLEAN => 5,
        TYPE_INT32 => 11,
        _ => 20,
    };
    let text = match (handles, dictionary) {
        (false, _) => chunks().map(word).max().unwrap_or(0),
        (true, 0) => expanded_by(fm, which).div_ceil(rows.max(1)),
        (true, values) => entries.div_ceil(values),
    };
    if handles {
        let found = words.saturating_add(dictionary.saturating_mul(handle));
        let read = found.saturating_add(owned_by(fm, which));
        let joined = if ways > 1 { found } else { 0 };
        // The indices of a column whose writer left its dictionary partway,
        // while the handles are made of them.
        let left = match dictionary {
            0 => 0,
            _ => (rows.saturating_mul(4)).saturating_add(pages / 2),
        };
        ColumnHeld {
            read,
            reading: read.saturating_add(pages.max(joined).max(left)),
            dictionary,
            text,
        }
    } else {
        // And a bit a row, where one is null.
        let read = words.saturating_add(rows.div_ceil(64) * 8);
        ColumnHeld {
            read,
            reading: read
                .saturating_add(pages)
                .saturating_add(whole.saturating_mul(ways)),
            dictionary: 0,
            text,
        }
    }
}

/// The fewest values [`column_held`] takes a page to have: a page of plain
/// values holds about a megabyte of them, and one of a dictionary's indices as
/// many rows as a writer cares to put in it.
const PAGE_LEAST: u64 = 1 << 17;

/// What the first pages of a chunk say of it ([`first_pages`]).
struct FirstPages {
    /// The values of its dictionary page and the bytes they take, 0 without
    /// one.
    dictionary: u64,
    entries: u64,
    /// The values of its first data page.
    values: u64,
    /// What the larger of the two expands to; 0 where neither is compressed.
    expanded: u64,
}

/// The first page headers of chunk `c`, whose values are handles where it is
/// `sliced`: a dictionary page's where it has one, and its first data page's.
fn first_pages(data: &[u8], c: &ChunkMeta, sliced: bool, path: &str) -> FirstPages {
    let every = c.num_values.max(0) as u64;
    let head = |at: usize| read_page_head(data, at, path).ok();
    let values = |h: &PageHead| (h.num_values.max(0) as u64).min(every);
    let expanded = |h: &PageHead| match c.codec {
        CODEC_UNCOMPRESSED => 0,
        _ => h.uncompressed.max(0) as u64,
    };
    // Where `read_column` starts: some writers leave the offset of the
    // dictionary page unset and write it first all the same.
    let at = if c.dictionary_page_offset > 0 {
        c.dictionary_page_offset
    } else {
        c.data_page_offset
    };
    let unread = |dictionary, entries| FirstPages {
        dictionary,
        entries,
        values: every,
        expanded: match c.codec {
            CODEC_UNCOMPRESSED => 0,
            _ => u64::MAX,
        },
    };
    let short = every <= PAGE_LEAST;
    if short && !sliced {
        return unread(every, 0);
    }
    let Some(first) = usize::try_from(at).ok().and_then(head) else {
        return unread(every, 0);
    };
    if first.ty != PAGE_DICTIONARY {
        return FirstPages {
            dictionary: 0,
            entries: 0,
            values: values(&first),
            expanded: expanded(&first),
        };
    }
    let next = (first.after).saturating_add(usize::try_from(first.compressed).unwrap_or(0));
    let entries = first.uncompressed.max(0) as u64;
    let data_page = if short { None } else { head(next) };
    match data_page {
        Some(h) => FirstPages {
            dictionary: values(&first),
            entries,
            values: values(&h),
            expanded: expanded(&first).max(expanded(&h)),
        },
        None => unread(values(&first), entries),
    }
}

/// What the expanded pages of column `which` that its values point into come
/// to ([`Column::owned`]).
fn owned_by(fm: &FileMeta, which: usize) -> u64 {
    if !expands(fm, which) {
        return 0;
    }
    fm.groups
        .iter()
        .filter_map(|g| g.columns.get(which))
        .filter(|m| sliced(fm, which, m.ty))
        .map(|m| m.total_uncompressed_size.max(0) as u64)
        .fold(0u64, u64::saturating_add)
}

/// [`Meta::expanded`] of column `which`.
fn expanded_by(fm: &FileMeta, which: usize) -> u64 {
    fm.groups
        .iter()
        .filter_map(|g| g.columns.get(which))
        .map(|m| m.total_uncompressed_size.max(0) as u64)
        .fold(0u64, u64::saturating_add)
}

/// Whether any chunk of column `which` is compressed. Its values are then read
/// from [`Column::owned`], every chunk's: the files of a table a writer
/// compacted hold snappy chunks beside zstd ones, or beside plain ones.
fn expands(fm: &FileMeta, which: usize) -> bool {
    fm.groups
        .iter()
        .filter_map(|g| g.columns.get(which))
        .any(|c| c.codec != CODEC_UNCOMPRESSED)
}

/// Reads one column across every row group. `which` indexes into [`Meta::names`];
/// `fm` is the file's footer, parsed once by the caller.
///
/// It takes up to `ways` threads: the row groups are split into that many runs
/// of about equal size, and each run is decoded on a thread of its own into its
/// own stretch of the column's buffers.
///
/// The answer is the one a single pass gives, value for value; only where an
/// expanded page sits in [`Column::owned`] differs. Anything a run cannot be
/// sure of on its own -- an error, a page that expands past what the footer
/// said its chunk holds, chunks whose counts do not add up -- sends the
/// column back through the single pass, which decides it the way it always
/// has. On a file that is well formed, that never happens.
pub(crate) fn read_column(
    data: &[u8],
    fm: &FileMeta,
    which: usize,
    path: &str,
    ways: usize,
) -> Result<Column> {
    if which >= fm.names.len() {
        return fail("no such column in the parquet file", path);
    }
    let ty = fm
        .groups
        .first()
        .and_then(|g| g.columns.get(which))
        .map_or(TYPE_BYTE_ARRAY, |c| c.ty);
    if !sliced(fm, which, ty) {
        return read_words(data, fm, which, ty, path, ways);
    }

    let expands = expands(fm, which);
    let mut uncompressed = 0usize;
    for rg in &fm.groups {
        let Some(c) = rg.columns.get(which) else {
            return fail("a row group is missing a column", path);
        };
        if expands {
            // The sizes of an uncompressed column size nothing.
            let Ok(bytes) = usize::try_from(c.total_uncompressed_size) else {
                return fail("a parquet column chunk has a negative size", path);
            };
            uncompressed = uncompressed.saturating_add(bytes);
        }
    }

    if let Some(runs) = runs(fm, which, ways)
        && let Some(col) = bytes_in_runs(data, fm, which, &runs, path)
    {
        return Ok(col);
    }

    let mut owned: Vec<u8> = Vec::new();
    let Some(run) = byte_run(
        data,
        fm,
        which,
        0..fm.groups.len(),
        fm.rows as usize,
        uncompressed,
        &mut owned,
        path,
    )?
    else {
        return fail("a parquet page did not fit the column's buffer", path);
    };
    let mut col = Column {
        dictionary: run.dictionary,
        dict: run.dict,
        index: run.index,
        values: run.values,
        owned,
        words: None,
    };
    // A column that never met a page at all is plain and empty, not dictionary.
    if col.dictionary && col.index.is_empty() && col.dict.is_empty() {
        col.dictionary = false;
    }
    Ok(col)
}

/// A run of consecutive row groups, decoded by one thread when a column is
/// read several ways at once.
struct Run {
    groups: std::ops::Range<usize>,
    /// Values, nulls included, that the run's chunks say they hold: its rows.
    rows: usize,
    /// What the run's chunks say they expand to, page headers included, which
    /// bounds what their pages expand to.
    bytes: usize,
}

/// The row groups cut into up to `ways` runs of about equal expanded size, or
/// `None` when the column is read in one pass: one way asked for, one row
/// group, or chunk counts that do not add up to the file's rows. A run has to
/// know where its rows start, and the counts are what says so.
fn runs(fm: &FileMeta, which: usize, ways: usize) -> Option<Vec<Run>> {
    let ways = ways.min(fm.groups.len());
    if ways < 2 {
        return None;
    }
    let (mut rows, mut bytes) = (0u64, 0u64);
    for g in &fm.groups {
        let c = g.columns.get(which)?;
        rows = rows.checked_add(u64::try_from(c.num_values).ok()?)?;
        bytes = bytes.checked_add(u64::try_from(c.total_uncompressed_size).ok()?)?;
    }
    if rows != u64::try_from(fm.rows).ok()? {
        return None;
    }
    let mut out: Vec<Run> = Vec::with_capacity(ways);
    let mut start = 0usize;
    let (mut run_rows, mut run_bytes, mut seen) = (0usize, 0usize, 0u64);
    for (i, g) in fm.groups.iter().enumerate() {
        let c = &g.columns[which];
        run_rows += c.num_values as usize;
        run_bytes += c.total_uncompressed_size as usize;
        seen += c.total_uncompressed_size as u64;
        // Cut where the bytes so far reach the next share of the whole.
        let share = bytes * (out.len() as u64 + 1) / ways as u64;
        if seen >= share && i + 1 < fm.groups.len() && out.len() + 1 < ways {
            out.push(Run {
                groups: start..i + 1,
                rows: run_rows,
                bytes: run_bytes,
            });
            start = i + 1;
            (run_rows, run_bytes) = (0, 0);
        }
    }
    out.push(Run {
        groups: start..fm.groups.len(),
        rows: run_rows,
        bytes: run_bytes,
    });
    (out.len() > 1).then_some(out)
}

/// Where a run of row groups puts the pages it has to expand. A growable
/// vector for the single pass; a fixed stretch of a shared buffer for a run,
/// which says so when a page does not fit rather than spilling into the next.
trait Arena {
    fn reserve(&mut self, bytes: usize) -> Result<()>;
    fn len(&self) -> usize;
    /// Appends the page, expanded. `Ok(false)` when it does not fit.
    fn expand(&mut self, codec: Codec, stored: &[u8], expected: i64, path: &str) -> Result<bool>;
    fn bytes(&self, from: usize, to: usize) -> &[u8];
}

impl Arena for Vec<u8> {
    fn reserve(&mut self, bytes: usize) -> Result<()> {
        alloc::grow(self, bytes, "the uncompressed column")
    }
    fn len(&self) -> usize {
        Vec::len(self)
    }
    fn expand(&mut self, codec: Codec, stored: &[u8], expected: i64, path: &str) -> Result<bool> {
        expand_append(codec, stored, expected, self, path)?;
        Ok(true)
    }
    fn bytes(&self, from: usize, to: usize) -> &[u8] {
        &self[from..to]
    }
}

/// One run's stretch of a column's buffer: what the footer says the run's
/// chunks expand to, and [`SNAPPY_SLACK`] past it.
struct Region<'a> {
    buf: &'a mut [MaybeUninit<u8>],
    len: usize,
}

impl Arena for Region<'_> {
    fn reserve(&mut self, _: usize) -> Result<()> {
        Ok(())
    }
    fn len(&self) -> usize {
        self.len
    }
    fn expand(&mut self, codec: Codec, stored: &[u8], expected: i64, path: &str) -> Result<bool> {
        let room = self.buf.len() - self.len;
        if codec == Codec::Snappy {
            let Some((want, at)) = snappy_length(stored) else {
                return fail(
                    "a snappy page in the parquet file will not decompress",
                    path,
                );
            };
            if want > room.saturating_sub(SNAPPY_SLACK) {
                return Ok(false);
            }
            let (base, end) = (self.len, self.len + want);
            // Safety: `end + SNAPPY_SLACK` is within the region, checked
            // above, and the region is this run's alone.
            let (dst, ok) =
                unsafe { snappy_body(stored, at, self.buf.as_mut_ptr().cast(), base, end) };
            if !ok || dst != end {
                return fail(
                    "a snappy page in the parquet file will not decompress",
                    path,
                );
            }
            self.len = end;
            return Ok(true);
        }
        let Ok(expected) = usize::try_from(expected) else {
            return fail("a parquet page has a negative size", path);
        };
        if expected > room {
            return Ok(false);
        }
        let page = &mut self.buf[self.len..][..expected];
        page.fill(MaybeUninit::new(0));
        // Safety: every byte of it was written just above.
        let page = unsafe { &mut *(std::ptr::from_mut(page) as *mut [u8]) };
        decompress_into(codec, stored, page).map_err(|e| Error::new(format!("{e}: {path}")))?;
        self.len += expected;
        Ok(true)
    }
    fn bytes(&self, from: usize, to: usize) -> &[u8] {
        assert!(from <= to && to <= self.len);
        // Safety: everything below `self.len` has been written.
        unsafe { std::slice::from_raw_parts(self.buf.as_ptr().add(from).cast(), to - from) }
    }
}

/// What a run of row groups decoded to; the fields are [`Column`]'s. A slice
/// into an expanded page counts from the start of the run's own arena.
struct ByteRun {
    dictionary: bool,
    dict: Vec<Slice>,
    index: Vec<i32>,
    values: Vec<Slice>,
}

/// The page walk of a [`sliced`] column over `groups`, expanding compressed
/// pages into `owned`, and copying there the uncompressed ones that hold
/// values when any chunk of the column, in `groups` or not, is compressed
/// ([`expands`]). `rows` sizes the per-row vectors and `uncompressed`
/// the arena, both up front. `Ok(None)` when `owned` is a region a page does
/// not fit.
#[allow(clippy::too_many_arguments)]
fn byte_run<A: Arena>(
    data: &[u8],
    fm: &FileMeta,
    which: usize,
    groups: std::ops::Range<usize>,
    rows: usize,
    uncompressed: usize,
    owned: &mut A,
    path: &str,
) -> Result<Option<ByteRun>> {
    let slices = |page: &[u8], base, count, out: &mut Vec<Slice>| match fm.type_length[which] {
        0 => plain_slices(page, base, count, out, path),
        length => fixed_slices(page, base, count, length, out, path),
    };
    // A value too long for a field is the one input refusal a page gives, and
    // only here is the column known: named as `turbo` names it.
    let said = |e: Error| {
        if e.is_input() {
            e.context(format!(
                "{path}: column {}: ",
                crate::columns::shown_name(&fm.names[which], true)
            ))
        } else {
            e
        }
    };
    // The column's parts are held as locals rather than in a `Column`, because
    // a page is read *out of* `owned` while its values are pushed *into* `dict`
    // or `values`, and those are only disjoint borrows if they are separate
    // bindings. They become a `Column` at the end.
    let mut dict: Vec<Slice> = Vec::new();
    let mut index: Vec<i32> = Vec::new();
    let mut values: Vec<Slice> = Vec::new();
    let expands = expands(fm, which);
    if expands {
        // The slack is what the snappy decoder may spill past the last page;
        // without it, the last page's reserve would move the whole column.
        owned.reserve(uncompressed.saturating_add(SNAPPY_SLACK))?;
    }

    // Reused across pages so the per-page work allocates nothing, and sized
    // once from the footer's row count so appending a page never has to move
    // eighty megabytes of what is already decoded.
    let mut defs: Vec<i32> = Vec::new();
    let mut idx: Vec<i32> = Vec::new();
    let mut got: Vec<Slice> = Vec::new();
    alloc::grow(&mut index, rows, "one dictionary index per row")?;

    // The column starts out held as dictionary indices and stays that way only
    // if every page cooperates. A writer that gives up on the dictionary
    // partway -- DuckDB does, once a column's distinct values outgrow its
    // budget, which at ten million rows is most of them -- forces the whole
    // column into the plain form. Expanding what has been read costs no bytes:
    // a dictionary entry is already a slice.
    let mut dictionary = true;

    for rg in &fm.groups[groups] {
        let c = &rg.columns[which];
        if !sliced(fm, which, c.ty) {
            return fail("a parquet column changes type between row groups", path);
        }
        let optional = c.optional.unwrap_or(fm.optional[which]);
        let chunk_codec = codec_of(c.codec, path)?;
        let mut at = if c.dictionary_page_offset > 0 {
            c.dictionary_page_offset as usize
        } else {
            c.data_page_offset as usize
        };
        let stop = at.saturating_add(c.total_compressed_size.max(0) as usize);
        let mut chunk_end = ChunkEnd::new(stop);
        let mut seen = 0i64;
        let dict_base = dict.len();

        while at < stop && at < data.len() && seen < c.num_values {
            let h = read_page_head(data, at, path)?;
            if h.compressed as u64 > (data.len() - h.after) as u64 {
                return fail("a parquet page runs past the file", path);
            }
            chunk_end.hold(&h, at, path)?;
            let body_len = h.compressed as usize;

            // Where the page's bytes live, and what a slice into them counts
            // from. Every slice of a column that expands counts from `owned`,
            // so an uncompressed page is copied there when slices will point
            // into it: a dictionary, or plain values. A page of dictionary
            // indices is read in place, and so are the levels of a version-2
            // page.
            let end = h.after + body_len;
            let parts = h.parts(&data[h.after..end], chunk_codec, path)?;
            let in_owned = parts.codec != Codec::None
                || (expands && (h.ty == PAGE_DICTIONARY || h.encoding == ENC_PLAIN));
            let (body, page_base): (&[u8], u64) = if in_owned {
                let was = owned.len();
                if !owned.expand(parts.codec, parts.body, parts.expanded, path)? {
                    return Ok(None);
                }
                (owned.bytes(was, owned.len()), was as u64)
            } else {
                (
                    as_stored(parts.body, parts.expanded, path)?,
                    (end - parts.body.len()) as u64,
                )
            };
            let page_len = body.len();

            if h.ty == PAGE_DICTIONARY {
                if h.encoding != ENC_PLAIN && h.encoding != ENC_PLAIN_DICTIONARY {
                    return unsupported("only PLAIN parquet dictionaries are read here", path);
                }
                slices(body, page_base, h.num_values, &mut dict).map_err(said)?;
            } else if h.ty == PAGE_DATA || h.ty == PAGE_DATA_V2 {
                let n_vals = h.num_values as usize;
                let mut vat = 0usize;
                let mut real = n_vals;
                if optional {
                    let levels = match parts.levels {
                        Some(levels) => levels,
                        None => {
                            let levels = prefixed_levels(&h, body, path)?;
                            vat = 4 + levels.len();
                            levels
                        }
                    };
                    // Grown when a page is longer than any before it, and not
                    // cleared: `fill` writes every entry it is given, so only
                    // the first `n_vals` are read, and zeroing them first was
                    // most of the 0.24B instructions of memset this function
                    // spent on the 2M pair. The same for `idx` below.
                    fit(&mut defs, n_vals, "definition levels for the page")?;
                    if !RleReader::new(levels, 1).fill(&mut defs[..n_vals]) {
                        return fail("a parquet page ran out of definition levels", path);
                    }
                    real = defs[..n_vals].iter().filter(|&&d| d != 0).count();
                }
                let here = |i: usize| !optional || defs[i] != 0;

                if real == 0 {
                    // A page of nulls alone has no values to read, whatever
                    // its encoding: a writer may store not one byte for them.
                    if dictionary {
                        index.extend(std::iter::repeat_n(Column::NULL, n_vals));
                    } else {
                        values.extend(std::iter::repeat_n(Slice::null(), n_vals));
                    }
                } else if h.encoding == ENC_PLAIN_DICTIONARY || h.encoding == ENC_RLE_DICTIONARY {
                    if dict.is_empty() {
                        return fail(
                            "a parquet data page wants a dictionary there is none of",
                            path,
                        );
                    }
                    if vat + 1 > page_len {
                        return fail("a parquet page has no bit width", path);
                    }
                    let width = body[vat] as u32;
                    if width > 32 {
                        return fail("a parquet dictionary index is wider than 32 bits", path);
                    }
                    fit(&mut idx, real, "dictionary indices for the page")?;
                    let idx = &mut idx[..real];
                    if !RleReader::new(&body[vat + 1..], width).fill(idx) {
                        return fail("a parquet page ran out of dictionary indices", path);
                    }
                    // The OR of the folded indices stays under the
                    // dictionary's length exactly when no index could reach
                    // it, which is every page of a valid file; only a page
                    // that fails the guard is walked again to find the value.
                    let mut or = 0usize;
                    for v in idx.iter_mut() {
                        let k = dict_base + *v as usize;
                        or |= k;
                        *v = k as i32;
                    }
                    if or >= dict.len() && idx.iter().any(|&v| v as usize >= dict.len()) {
                        return fail("a parquet dictionary index is out of range", path);
                    }
                    // A page with no nulls, still in dictionary form, is its
                    // indices as they are: one copy rather than a push, a
                    // capacity check and two branches per value. It is every
                    // page of a REQUIRED column and most of an OPTIONAL one.
                    if dictionary && real == n_vals {
                        index.extend_from_slice(idx);
                    } else {
                        let mut k = 0usize;
                        for i in 0..n_vals {
                            if !here(i) {
                                if dictionary {
                                    index.push(Column::NULL);
                                } else {
                                    values.push(Slice::null());
                                }
                                continue;
                            }
                            let v = idx[k];
                            k += 1;
                            if dictionary {
                                index.push(v);
                            } else {
                                values.push(dict[v as usize]);
                            }
                        }
                    }
                } else if h.encoding == ENC_PLAIN {
                    if dictionary {
                        // Fold what has been read into the plain form. This
                        // copies eight-byte handles, not values.
                        alloc::grow(&mut values, rows, "one handle per row")?;
                        for &k in &index {
                            values.push(if k >= 0 {
                                dict[k as usize]
                            } else {
                                Slice::null()
                            });
                        }
                        index = Vec::new();
                        dictionary = false;
                    }
                    let base = page_base + vat as u64;
                    if real == n_vals {
                        slices(&body[vat..], base, real as i32, &mut values).map_err(said)?;
                    } else {
                        got.clear();
                        slices(&body[vat..], base, real as i32, &mut got).map_err(said)?;
                        let mut k = 0usize;
                        for i in 0..n_vals {
                            values.push(if here(i) {
                                let v = got[k];
                                k += 1;
                                v
                            } else {
                                Slice::null()
                            });
                        }
                    }
                } else {
                    // The delta byte array encodings among them, which `turbo`
                    // reads: declined, so `auto` hands the pair to it.
                    return unsupported(ENCODING_UNREAD, path);
                }
                seen += h.num_values as i64;
            } else if h.ty != PAGE_INDEX {
                return fail("unknown parquet page type", path);
            }
            at = h.after + body_len;
        }
    }
    Ok(Some(ByteRun {
        dictionary,
        dict,
        index,
        values,
    }))
}

/// A [`sliced`] column read as `runs`, one thread each, or `None` for the
/// single pass to read it instead (see [`read_column`]).
fn bytes_in_runs(
    data: &[u8],
    fm: &FileMeta,
    which: usize,
    runs: &[Run],
    path: &str,
) -> Option<Column> {
    // One buffer for every run's expanded pages, each run writing its own
    // stretch of it, so the pages are expanded once, where they stay -- not
    // into a buffer per run and then copied together, which would hold the
    // column twice.
    let compressed = expands(fm, which);
    let mut starts = Vec::with_capacity(runs.len());
    let mut total = 0usize;
    for r in runs {
        starts.push(total);
        if compressed {
            total = total.checked_add(r.bytes.checked_add(SNAPPY_SLACK)?)?;
        }
    }
    // Taken beside the room promised to other work
    // ([`crate::memory::beside_promises`]), as every checked allocation of
    // 64 KB or more is.
    let mut owned: Vec<u8> = Vec::new();
    if !crate::memory::beside_promises(total, || owned.try_reserve_exact(total).is_ok()) {
        return None;
    }

    let decoded: Vec<Option<(ByteRun, usize)>> = {
        let mut rest = &mut owned.spare_capacity_mut()[..total];
        let mut regions = Vec::with_capacity(runs.len());
        for r in runs {
            let take = if compressed {
                r.bytes + SNAPPY_SLACK
            } else {
                0
            };
            let (mine, after) = rest.split_at_mut(take);
            regions.push(parallel::Once::new(Region { buf: mine, len: 0 }));
            rest = after;
        }
        let one = |k: usize| -> Option<(ByteRun, usize)> {
            let mut region = regions[k].take()?;
            let r = &runs[k];
            let run = byte_run(
                data,
                fm,
                which,
                r.groups.clone(),
                r.rows,
                0,
                &mut region,
                path,
            )
            .ok()??;
            let rows = if run.dictionary {
                run.index.len()
            } else {
                run.values.len()
            };
            (rows == r.rows).then_some((run, region.len))
        };
        std::thread::scope(|scope| {
            let others: Vec<_> = (1..runs.len())
                .map(|k| parallel::spawn_at(scope, &one, k))
                .collect();
            let mut all = vec![one(0)];
            all.extend(others.into_iter().map(|h| h.join().ok().flatten()));
            all
        })
    };
    let decoded: Vec<(ByteRun, usize)> = decoded.into_iter().collect::<Option<_>>()?;

    // Every byte below the buffer's length has to be written: the stretches
    // the runs left unused are zeroed, though nothing points into them.
    if compressed {
        let spare = owned.spare_capacity_mut();
        for (k, (_, used)) in decoded.iter().enumerate() {
            let to = starts.get(k + 1).copied().unwrap_or(total);
            spare[starts[k] + used..to].fill(MaybeUninit::new(0));
        }
        // Safety: each run wrote `starts[k]..starts[k] + used`, and the rest
        // of `..total` was zeroed just above.
        unsafe { owned.set_len(total) };
    }

    // A run counted its slices from its own start, and its dictionary
    // indices from its own first dictionary page.
    let shift = |k: usize| if compressed { starts[k] as u64 } else { 0 };
    let rows: usize = runs.iter().map(|r| r.rows).sum();
    let dictionary = decoded.iter().all(|(run, _)| run.dictionary);
    let mut dict: Vec<Slice> =
        alloc::sized(decoded.iter().map(|(run, _)| run.dict.len()).sum(), "").ok()?;
    let mut dict_at = Vec::with_capacity(decoded.len());
    for (k, (run, _)) in decoded.iter().enumerate() {
        dict_at.push(dict.len());
        dict.extend(run.dict.iter().map(|s| s.shifted(shift(k))));
    }
    let mut index: Vec<i32> = Vec::new();
    let mut values: Vec<Slice> = Vec::new();
    if dictionary {
        index = alloc::sized(rows, "").ok()?;
        for (k, (run, _)) in decoded.into_iter().enumerate() {
            let off = i32::try_from(dict_at[k]).ok()?;
            index.extend(run.index.iter().map(|&v| if v < 0 { v } else { v + off }));
        }
    } else {
        values = alloc::sized(rows, "").ok()?;
        for (k, (run, _)) in decoded.into_iter().enumerate() {
            if run.dictionary {
                values.extend(run.index.iter().map(|&v| {
                    if v < 0 {
                        Slice::null()
                    } else {
                        dict[dict_at[k] + v as usize]
                    }
                }));
            } else {
                values.extend(run.values.iter().map(|s| s.shifted(shift(k))));
            }
        }
    }
    let mut col = Column {
        dictionary,
        dict,
        index,
        values,
        owned,
        words: None,
    };
    if col.dictionary && col.index.is_empty() && col.dict.is_empty() {
        col.dictionary = false;
    }
    Some(col)
}

/// Reads a column of word-sized values across every row group, into
/// [`Column::words`]. The page walk is [`read_column`]'s; what differs is that
/// a value is decoded into its word as it is read, so a dictionary page is
/// decoded once and its entries copied per row.
fn read_words(
    data: &[u8],
    fm: &FileMeta,
    which: usize,
    ty: i64,
    path: &str,
    ways: usize,
) -> Result<Column> {
    let width = match ty {
        TYPE_BOOLEAN => 0,
        TYPE_INT32 | TYPE_FLOAT => 4,
        TYPE_INT64 | TYPE_DOUBLE => 8,
        TYPE_FIXED_LEN_BYTE_ARRAY if (1..=8).contains(&fm.type_length[which]) => {
            fm.type_length[which]
        }
        _ => {
            return unsupported(
                "only byte-array and word-sized parquet columns are read here",
                path,
            );
        }
    };
    if let Some(runs) = runs(fm, which, ways)
        && let Some(col) = words_in_runs(data, fm, which, ty, width, &runs, path)
    {
        return Ok(col);
    }

    let rows = fm.rows.max(0) as usize;
    let mut values: Vec<[u8; 8]> = alloc::sized(rows, "one value per row")?;
    let (n, nulls) = match words_run(
        data,
        fm,
        which,
        ty,
        width,
        0..fm.groups.len(),
        &mut values.spare_capacity_mut()[..rows],
        true,
        path,
    )? {
        Some(done) => done,
        None => {
            return fail(
                "a parquet column holds more values than the file has rows",
                path,
            );
        }
    };
    // Safety: `words_run` wrote the first `n`.
    unsafe { values.set_len(n) };
    Ok(Column {
        words: Some(Words { values, nulls }),
        ..Column::default()
    })
}

/// A word column read as `runs`, one thread each, or `None` for the single
/// pass to read it instead (see [`read_column`]).
fn words_in_runs(
    data: &[u8],
    fm: &FileMeta,
    which: usize,
    ty: i64,
    width: usize,
    runs: &[Run],
    path: &str,
) -> Option<Column> {
    let rows: usize = runs.iter().map(|r| r.rows).sum();
    let mut values: Vec<[u8; 8]> = alloc::sized(rows, "").ok()?;
    // Each run writes its own rows of `values`, where they stay.
    let decoded: Vec<Option<Vec<u64>>> = {
        let mut rest = &mut values.spare_capacity_mut()[..rows];
        let mut slots = Vec::with_capacity(runs.len());
        for r in runs {
            let (mine, after) = rest.split_at_mut(r.rows);
            slots.push(parallel::Once::new(mine));
            rest = after;
        }
        let one = |k: usize| -> Option<Vec<u64>> {
            let out = slots[k].take()?;
            let want = out.len();
            let (n, nulls) = words_run(
                data,
                fm,
                which,
                ty,
                width,
                runs[k].groups.clone(),
                out,
                false,
                path,
            )
            .ok()??;
            (n == want).then_some(nulls)
        };
        std::thread::scope(|scope| {
            let others: Vec<_> = (1..runs.len())
                .map(|k| parallel::spawn_at(scope, &one, k))
                .collect();
            let mut all = vec![one(0)];
            all.extend(others.into_iter().map(|h| h.join().ok().flatten()));
            all
        })
    };
    let each: Vec<Vec<u64>> = decoded.into_iter().collect::<Option<_>>()?;
    // Safety: the runs cover `..rows` between them, and each wrote every one
    // of its rows -- `n == want` above.
    unsafe { values.set_len(rows) };
    let mut nulls: Vec<u64> = Vec::new();
    if each.iter().any(|n| !n.is_empty()) {
        nulls = alloc::filled(0u64, rows.div_ceil(64), "").ok()?;
        let mut at = 0usize;
        for (r, bits) in runs.iter().zip(&each) {
            or_bits(&mut nulls, at, bits);
            at += r.rows;
        }
    }
    Some(Column {
        words: Some(Words { values, nulls }),
        ..Column::default()
    })
}

/// ORs `src`, a bitmap of rows counted from zero, into `dst` from row `at` on.
fn or_bits(dst: &mut [u64], at: usize, src: &[u64]) {
    let shift = at % 64;
    for (i, &w) in src.iter().enumerate() {
        if w == 0 {
            continue;
        }
        let q = at / 64 + i;
        dst[q] |= w << shift;
        if shift != 0 && q + 1 < dst.len() {
            dst[q + 1] |= w >> (64 - shift);
        }
    }
}

/// The page walk of a word column over `groups`, writing a word per row into
/// `out` and returning how many it wrote and a bitmap of the null ones, counted
/// from `out`'s start (empty when none is). More values than `out` holds is an
/// error when `whole` -- `out` is then every row the file has -- and `Ok(None)`
/// for a run, which leaves the call to the single pass.
#[allow(clippy::too_many_arguments)]
fn words_run(
    data: &[u8],
    fm: &FileMeta,
    which: usize,
    ty: i64,
    width: usize,
    groups: std::ops::Range<usize>,
    out: &mut [MaybeUninit<[u8; 8]>],
    whole: bool,
    path: &str,
) -> Result<Option<(usize, Vec<u64>)>> {
    let rows = out.len();
    let mut len = 0usize;
    let mut nulls: Vec<u64> = Vec::new();
    let mut dict: Vec<[u8; 8]> = Vec::new();
    let mut page: Vec<u8> = Vec::new();
    let mut defs: Vec<i32> = Vec::new();
    let mut idx: Vec<i32> = Vec::new();
    let mut got: Vec<[u8; 8]> = Vec::new();

    for rg in &fm.groups[groups] {
        let Some(c) = rg.columns.get(which) else {
            return fail("a row group is missing a column", path);
        };
        if c.ty != ty {
            return fail("a parquet column changes type between row groups", path);
        }
        let optional = c.optional.unwrap_or(fm.optional[which]);
        let chunk_codec = codec_of(c.codec, path)?;
        dict.clear();
        let mut at = if c.dictionary_page_offset > 0 {
            c.dictionary_page_offset as usize
        } else {
            c.data_page_offset as usize
        };
        let stop = at.saturating_add(c.total_compressed_size.max(0) as usize);
        let mut chunk_end = ChunkEnd::new(stop);
        let mut seen = 0i64;

        while at < stop && at < data.len() && seen < c.num_values {
            let h = read_page_head(data, at, path)?;
            if h.compressed as u64 > (data.len() - h.after) as u64 {
                return fail("a parquet page runs past the file", path);
            }
            chunk_end.hold(&h, at, path)?;
            let stored = &data[h.after..h.after + h.compressed as usize];
            let parts = h.parts(stored, chunk_codec, path)?;
            let body: &[u8] = if parts.codec != Codec::None {
                page.clear();
                expand_append(parts.codec, parts.body, parts.expanded, &mut page, path)?;
                &page
            } else {
                as_stored(parts.body, parts.expanded, path)?
            };
            let n_vals = h.num_values as usize;

            if h.ty == PAGE_DICTIONARY {
                if h.encoding != ENC_PLAIN && h.encoding != ENC_PLAIN_DICTIONARY {
                    return unsupported("only PLAIN parquet dictionaries are read here", path);
                }
                if !plain_words(body, n_vals, ty, width, &mut dict)? {
                    return fail("a parquet page holds fewer values than it says", path);
                }
            } else if h.ty == PAGE_DATA || h.ty == PAGE_DATA_V2 {
                if n_vals > rows - len {
                    if !whole {
                        return Ok(None);
                    }
                    return fail(
                        "a parquet column holds more values than the file has rows",
                        path,
                    );
                }
                let mut vat = 0usize;
                let mut real = n_vals;
                if optional {
                    let levels = match parts.levels {
                        Some(levels) => levels,
                        None => {
                            let levels = prefixed_levels(&h, body, path)?;
                            vat = 4 + levels.len();
                            levels
                        }
                    };
                    fit(&mut defs, n_vals, "definition levels for the page")?;
                    if !RleReader::new(levels, 1).fill(&mut defs[..n_vals]) {
                        return fail("a parquet page ran out of definition levels", path);
                    }
                    real = defs[..n_vals].iter().filter(|&&d| d != 0).count();
                }

                got.clear();
                if real == 0 {
                    // Nulls alone: no values to read, whatever the encoding.
                } else if h.encoding == ENC_PLAIN {
                    if !plain_words(&body[vat..], real, ty, width, &mut got)? {
                        return fail("a parquet page holds fewer values than it says", path);
                    }
                } else if h.encoding == ENC_PLAIN_DICTIONARY || h.encoding == ENC_RLE_DICTIONARY {
                    if dict.is_empty() {
                        return fail(
                            "a parquet data page wants a dictionary there is none of",
                            path,
                        );
                    }
                    let Some(&bits) = body.get(vat) else {
                        return fail("a parquet page has no bit width", path);
                    };
                    if bits > 32 {
                        return fail("a parquet dictionary index is wider than 32 bits", path);
                    }
                    fit(&mut idx, real, "dictionary indices for the page")?;
                    if !RleReader::new(&body[vat + 1..], bits as u32).fill(&mut idx[..real]) {
                        return fail("a parquet page ran out of dictionary indices", path);
                    }
                    alloc::room(&mut got, real, "the values of a parquet page")?;
                    for &k in &idx[..real] {
                        let Some(&word) = dict.get(k as u32 as usize) else {
                            return fail("a parquet dictionary index is out of range", path);
                        };
                        got.push(word);
                    }
                } else if h.encoding == ENC_RLE && ty == TYPE_BOOLEAN {
                    // Booleans as runs, which is how Arrow stores them on a
                    // version-2 page.
                    fit(&mut idx, real, "the booleans of a parquet page")?;
                    if !length_prefixed(&body[vat..])
                        .is_some_and(|runs| RleReader::new(runs, 1).fill(&mut idx[..real]))
                    {
                        return fail("a parquet page ran out of booleans", path);
                    }
                    alloc::room(&mut got, real, "the values of a parquet page")?;
                    got.extend(idx[..real].iter().map(|&v| u64::from(v != 0).to_le_bytes()));
                } else {
                    return unsupported(ENCODING_UNREAD, path);
                }

                if real == n_vals {
                    for (slot, &w) in out[len..len + real].iter_mut().zip(&got) {
                        slot.write(w);
                    }
                    len += real;
                } else {
                    if nulls.is_empty() {
                        nulls = alloc::filled(0u64, rows.div_ceil(64), "a null flag per row")?;
                    }
                    let mut k = 0usize;
                    for &d in &defs[..n_vals] {
                        if d != 0 {
                            out[len].write(got[k]);
                            k += 1;
                        } else {
                            nulls[len >> 6] |= 1u64 << (len & 63);
                            out[len].write([0; 8]);
                        }
                        len += 1;
                    }
                }
                seen += n_vals as i64;
            } else if h.ty != PAGE_INDEX {
                return fail("unknown parquet page type", path);
            }
            at = h.after + h.compressed as usize;
        }
    }
    Ok(Some((len, nulls)))
}

/// PLAIN values of a word-sized type, appended to `out` as their words.
/// `false` when the page is too short to hold `count` of them.
fn plain_words(
    page: &[u8],
    count: usize,
    ty: i64,
    width: usize,
    out: &mut Vec<[u8; 8]>,
) -> Result<bool> {
    const WHAT: &str = "the values of a parquet page";
    if ty == TYPE_BOOLEAN {
        if count.div_ceil(8) > page.len() {
            return Ok(false);
        }
        alloc::room(out, count, WHAT)?;
        out.extend((0..count).map(|i| [(page[i / 8] >> (i % 8)) & 1, 0, 0, 0, 0, 0, 0, 0]));
        return Ok(true);
    }
    let Some(len) = count.checked_mul(width).filter(|&n| n <= page.len()) else {
        return Ok(false);
    };
    alloc::room(out, count, WHAT)?;
    out.extend(page[..len].chunks_exact(width).map(|v| word(ty, v)));
    Ok(true)
}

/// One stored value as its word: see [`Words::values`].
#[inline]
fn word(ty: i64, v: &[u8]) -> [u8; 8] {
    let w = match ty {
        TYPE_INT32 => i32::from_le_bytes(v.try_into().unwrap()) as i64 as u64,
        TYPE_INT64 => u64::from_le_bytes(v.try_into().unwrap()),
        TYPE_FLOAT => {
            let f = f32::from_le_bytes(v.try_into().unwrap());
            let f = if f == 0.0 {
                0.0
            } else if f.is_nan() {
                f32::NAN
            } else {
                f
            };
            f.to_bits() as u64
        }
        TYPE_DOUBLE => {
            let f = f64::from_le_bytes(v.try_into().unwrap());
            let f = if f == 0.0 {
                0.0
            } else if f.is_nan() {
                f64::NAN
            } else {
                f
            };
            f.to_bits()
        }
        // A decimal: big-endian two's complement.
        _ => {
            let mut w: i64 = if v[0] & 0x80 != 0 { -1 } else { 0 };
            for &b in v {
                w = (w << 8) | b as i64;
            }
            w as u64
        }
    };
    w.to_le_bytes()
}

// ---------------------------------------------------------------------------
// Nested string leaves, for a Delta Lake checkpoint
// ---------------------------------------------------------------------------

/// The most names a path in a nested schema may have. A Delta checkpoint of
/// a table compara reads nests four (`add.stats_parsed.minValues.<column>`,
/// its data files being flat), and the log's JSON commits are held to 128
/// (serde_json's recursion limit), so its checkpoints are held to the same.
const MAX_SCHEMA_DEPTH: usize = 128;

/// A leaf of a nested schema: its index among the leaves, which is its column
/// in each row group, and the definition and repetition levels it can reach.
#[derive(Clone, Copy)]
struct NestedLeaf {
    index: usize,
    max_def: u32,
    max_rep: u32,
}

/// The leaf each of `paths` names in a schema list, which holds a tree in
/// depth-first order: `None` for a path that names no leaf. The walk keeps
/// its own stack of open groups, one per level, so a schema nested past any
/// writer costs a refusal at `MAX_SCHEMA_DEPTH`, not the thread's stack; and
/// it matches each leaf as it passes, so no leaf's path is copied.
fn nested_leaves(
    elements: &[(Cow<str>, i64, i64)],
    paths: &[&[&str]],
    name: &str,
) -> Result<Vec<Option<NestedLeaf>>> {
    let mut found = vec![None; paths.len()];
    let mut leaves = 0usize;
    // Per open group, the root's first: the children it has still to give,
    // and the levels its path reaches. `names` is the path to the element.
    let root_children = elements.first().map_or(0, |e| e.2);
    let mut open: Vec<(i64, u32, u32)> = vec![(root_children, 0, 0)];
    let mut names: Vec<&str> = Vec::new();
    let mut at = 1usize;
    while let Some(group) = open.last_mut() {
        if group.0 <= 0 {
            open.pop();
            if !open.is_empty() {
                names.pop();
            }
            continue;
        }
        group.0 -= 1;
        let Some((element, repetition, children)) = elements.get(at) else {
            return fail(
                "the parquet schema lists fewer elements than its groups say they hold",
                name,
            );
        };
        at += 1;
        if names.len() == MAX_SCHEMA_DEPTH {
            return fail(
                &format!(
                    "the parquet schema nests deeper than {MAX_SCHEMA_DEPTH} levels, past any \
                     Delta checkpoint of a table compara reads"
                ),
                name,
            );
        }
        let def = group.1 + u32::from(*repetition == 1 || *repetition == 2);
        let rep = group.2 + u32::from(*repetition == 2);
        names.push(element);
        if *children > 0 {
            open.push((*children, def, rep));
            continue;
        }
        for (slot, want) in found.iter_mut().zip(paths) {
            if slot.is_none() && want.iter().copied().eq(names.iter().copied()) {
                *slot = Some(NestedLeaf {
                    index: leaves,
                    max_def: def,
                    max_rep: rep,
                });
            }
        }
        leaves += 1;
        names.pop();
    }
    Ok(found)
}

/// A column chunk as the nested reader needs it: codec, values, dictionary
/// offset, data offset, stored size.
type NestedChunk = (i32, i64, i64, i64, i64);

/// What a refused list of the checkpoint reader's says it was for.
const CHECKPOINT: &str = "a column of a Delta checkpoint";

/// A string leaf of a nested schema, read whole: the values it holds, and the
/// rows that hold one.
///
/// Not an entry a row. A checkpoint is mostly nulls, and a run of nulls, or of
/// one dictionary value, is a few bytes of the file whatever its length: a
/// list of rows could be made to outgrow any memory by a file of 200 bytes
/// that is no less valid for it. What is kept here is what the pages' own
/// bytes hold: a value where it is stored, a range where a run starts.
#[derive(Default)]
pub(crate) struct NestedColumn {
    /// The values end to end, and where each ends.
    text: Vec<u8>,
    ends: Vec<usize>,
    /// The rows that are not null, in order, no two ranges touching.
    rows: Vec<Range<usize>>,
}

impl NestedColumn {
    /// The values that are not null, in no particular order. One that a
    /// chunk's dictionary holds is given once for the chunk, however many of
    /// its rows have it.
    pub(crate) fn values(&self) -> impl Iterator<Item = Cow<'_, str>> {
        let starts = std::iter::once(0).chain(self.ends.iter().copied());
        starts
            .zip(&self.ends)
            .map(|(from, &to)| String::from_utf8_lossy(&self.text[from..to]))
    }

    /// Whether some row has a value both here and in `other`.
    pub(crate) fn meets(&self, other: &NestedColumn) -> bool {
        let (mut a, mut b) = (self.rows.iter().peekable(), other.rows.iter().peekable());
        while let (Some(x), Some(y)) = (a.peek(), b.peek()) {
            if x.end <= y.start {
                a.next();
            } else if y.end <= x.start {
                b.next();
            } else {
                return true;
            }
        }
        false
    }

    fn value(&mut self, value: &[u8]) -> Result<()> {
        alloc::room(&mut self.text, value.len(), CHECKPOINT)?;
        self.text.extend_from_slice(value);
        alloc::push(&mut self.ends, self.text.len(), CHECKPOINT)
    }

    fn hold(&mut self, rows: Range<usize>) -> Result<()> {
        match self.rows.last_mut() {
            Some(last) if last.end == rows.start => last.end = rows.end,
            _ => alloc::push(&mut self.rows, rows, CHECKPOINT)?,
        }
        Ok(())
    }
}

/// The bits a level up to `max` takes.
fn level_width(max: u32) -> u32 {
    32 - max.leading_zeros()
}

/// The values of the string leaves at `paths` -- each a path of names from
/// the root, `["add", "path"]` -- in a Parquet file with nested columns, as a
/// Delta Lake checkpoint is. A row where the leaf or a struct above it is null
/// has no value. A leaf under a repeated field (a list, a map) is refused; a
/// path that names no leaf has no values.
///
/// Nothing here is sized from a count in the file: the lists grow as the bytes
/// read fill them. And the chunks read are together no longer than the file,
/// which chunks that do not overlap never are, so a footer that names one
/// chunk a million times does not read it a million times.
pub(crate) fn nested_strings<const N: usize>(
    data: &[u8],
    paths: [&[&str]; N],
    name: &str,
) -> Result<[NestedColumn; N]> {
    if data.len() < 12 || &data[..4] != b"PAR1" || &data[data.len() - 4..] != b"PAR1" {
        return fail("not a parquet file", name);
    }
    let meta_len =
        u32::from_le_bytes(data[data.len() - 8..data.len() - 4].try_into().unwrap()) as usize;
    if meta_len + 12 > data.len() {
        return fail("the parquet footer is longer than the file", name);
    }
    let meta = &data[data.len() - 8 - meta_len..data.len() - 8];
    let mut t = Thrift::new(meta, name);
    // (name, repetition, children) per schema element; per row group, its rows
    // and its chunks, one a leaf.
    let mut elements: Vec<(Cow<str>, i64, i64)> = Vec::new();
    let mut groups: Vec<(i64, Vec<NestedChunk>)> = Vec::new();
    let (mut id, mut last, mut seen) = (0i16, 0i16, 0u32);
    loop {
        let ty = t.field_of(&FILE_FIELDS, &mut seen, &mut id, &mut last)?;
        if ty == T_STOP {
            break;
        }
        match id {
            2 => {
                for _ in 0..t.structs()? {
                    let (mut sid, mut slast, mut held) = (0i16, 0i16, 0u32);
                    let (mut nm, mut repetition, mut children) = (Cow::Borrowed(""), 0i64, 0i64);
                    loop {
                        let st = t.field_of(&SCHEMA_FIELDS, &mut held, &mut sid, &mut slast)?;
                        if st == T_STOP {
                            break;
                        }
                        match sid {
                            3 => repetition = t.zigzag()?,
                            4 => nm = String::from_utf8_lossy(t.binary()?),
                            5 => children = t.zigzag()?,
                            _ => t.skip(st)?,
                        }
                    }
                    alloc::push(&mut elements, (nm, repetition, children), CHECKPOINT)?;
                }
            }
            4 => {
                for _ in 0..t.structs()? {
                    let (mut rows, mut chunks) = (-1i64, Vec::new());
                    let (mut gid, mut glast, mut held) = (0i16, 0i16, 0u32);
                    loop {
                        let gt = t.field_of(&GROUP_FIELDS, &mut held, &mut gid, &mut glast)?;
                        if gt == T_STOP {
                            break;
                        }
                        if gid == 3 {
                            rows = t.zigzag()?;
                            continue;
                        }
                        if gid != 1 {
                            t.skip(gt)?;
                            continue;
                        }
                        for _ in 0..t.structs()? {
                            let mut c = ChunkMeta::default();
                            read_chunk(&mut t, &mut c, &mut ())?;
                            let chunk = (
                                c.codec,
                                c.num_values,
                                c.dictionary_page_offset,
                                c.data_page_offset,
                                c.total_compressed_size,
                            );
                            alloc::push(&mut chunks, chunk, CHECKPOINT)?;
                        }
                    }
                    alloc::push(&mut groups, (rows, chunks), CHECKPOINT)?;
                }
            }
            _ => t.skip(ty)?,
        }
    }
    let leaves = nested_leaves(&elements, &paths, name)?;
    if leaves.iter().flatten().any(|leaf| leaf.max_rep > 0) {
        return unsupported("a repeated nested column is not read here", name);
    }
    let mut out = std::array::from_fn(|_| NestedColumn::default());
    let (mut first_row, mut unread) = (0usize, data.len());
    for (rows, chunks) in &groups {
        let mut held = 0;
        for (leaf, column) in leaves.iter().zip(&mut out) {
            let Some(leaf) = leaf else {
                continue;
            };
            let Some(&(codec, count, dict_at, data_at, size)) = chunks.get(leaf.index) else {
                return fail("a row group is missing a column", name);
            };
            let start = if dict_at > 0 {
                dict_at.min(data_at)
            } else {
                data_at
            };
            let start = usize::try_from(start).unwrap_or(usize::MAX).min(data.len());
            let size = usize::try_from(size).unwrap_or(0).min(data.len() - start);
            let Some(rest) = unread.checked_sub(size) else {
                return fail(
                    "the column chunks of a parquet file overlap: together they are longer than it",
                    name,
                );
            };
            unread = rest;
            held = nested_chunk(
                &data[..start + size],
                start,
                // Below zero: every page, to be refused by what they hold.
                usize::try_from(count).unwrap_or(usize::MAX),
                codec_of(codec, name)?,
                leaf.max_def,
                name,
                first_row,
                column,
            )?;
            // Every row of a group has a value or a null in each of its
            // columns, so an honest file's pages hold the footer's count
            // exactly, however few bytes they are: `turbo`'s check too.
            if i64::try_from(held).ok() != Some(*rows) {
                return Err(Error::new(format!(
                    "a column of {name} holds {held} values where its footer says {rows}: the \
                     file is damaged, and the table's log cannot be read here: compare an export \
                     of the table"
                )));
            }
        }
        first_row = first_row.saturating_add(held);
    }
    Ok(out)
}

/// One column chunk of a nested string leaf, the pages from `at` to the end of
/// `data` or to the one with the last of `count` rows: its values and the rows
/// that hold them, counted from `first_row`, are added to `out`. Returns the
/// rows the pages hold, the null ones too.
#[allow(clippy::too_many_arguments)]
fn nested_chunk(
    data: &[u8],
    mut at: usize,
    count: usize,
    codec: Codec,
    max_def: u32,
    name: &str,
    first_row: usize,
    out: &mut NestedColumn,
) -> Result<usize> {
    // The dictionary's page, and where each value lies in it and whether a row
    // has it.
    let mut dictionary: Vec<u8> = Vec::new();
    let mut entries: Vec<(Range<usize>, bool)> = Vec::new();
    let mut page: Vec<u8> = Vec::new();
    let mut done = 0usize;
    let width = level_width(max_def);
    while done < count && at < data.len() {
        let h = read_page_head(data, at, name)?;
        let n = h.num_values as usize;
        let body_end = h.after.saturating_add(h.compressed as usize);
        if body_end > data.len() {
            return fail("a parquet page runs past its column chunk", name);
        }
        let body = &data[h.after..body_end];
        at = body_end;
        match h.ty {
            PAGE_DICTIONARY => {
                if !dictionary.is_empty() || !entries.is_empty() {
                    return fail("a parquet column chunk has two dictionary pages", name);
                }
                expand_append(codec, body, h.uncompressed, &mut dictionary, name)?;
                let mut from = 0;
                for _ in 0..n {
                    let Some(value) = plain_value(&dictionary, from) else {
                        return fail("a dictionary page ends early", name);
                    };
                    from = value.end;
                    alloc::push(&mut entries, (value, false), CHECKPOINT)?;
                }
            }
            PAGE_DATA | PAGE_DATA_V2 => {
                let rows = n;
                page.clear();
                // The levels, then the values: v1 has all of it compressed and
                // the levels length-prefixed; v2 has the levels first,
                // uncompressed, with their lengths in the header.
                let parts = h.parts(body, codec, name)?;
                let values: &[u8] = if parts.codec != Codec::None {
                    expand_append(parts.codec, parts.body, parts.expanded, &mut page, name)?;
                    &page
                } else {
                    as_stored(parts.body, parts.expanded, name)?
                };
                let (levels, values): (&[u8], &[u8]) = match parts.levels {
                    Some(levels) => (levels, values),
                    None if max_def > 0 => {
                        let Some(run) = plain_value(values, 0) else {
                            return fail("a data page ends early", name);
                        };
                        (&values[run.clone()], &values[run.end..])
                    }
                    None => (&[], values),
                };
                // A leaf that cannot be null has no levels: all of it is there.
                let mut present = 0usize;
                if max_def == 0 && rows > 0 {
                    present = rows;
                    let from = first_row.saturating_add(done);
                    out.hold(from..from.saturating_add(rows))?;
                } else {
                    let mut runs = RleReader::new(levels, width);
                    let mut row = 0;
                    while row < rows {
                        let Some((level, n)) = runs.stretch(rows - row) else {
                            return fail("the definition levels of a page will not decode", name);
                        };
                        if level == max_def {
                            present += n;
                            let from = first_row.saturating_add(done + row);
                            out.hold(from..from.saturating_add(n))?;
                        }
                        row += n;
                    }
                }
                done = done.saturating_add(rows);
                match h.encoding {
                    // Nulls alone: no values to read, whatever the encoding.
                    _ if present == 0 => {}
                    ENC_PLAIN => {
                        let mut from = 0;
                        for _ in 0..present {
                            let Some(value) = plain_value(values, from) else {
                                return fail("a data page ends early", name);
                            };
                            from = value.end;
                            out.value(&values[value])?;
                        }
                    }
                    ENC_PLAIN_DICTIONARY | ENC_RLE_DICTIONARY => {
                        let Some((&bits, indices)) = values.split_first() else {
                            return fail("a data page ends early", name);
                        };
                        let mut runs = RleReader::new(indices, u32::from(bits));
                        let mut left = present;
                        while left > 0 {
                            let Some((index, n)) = runs.stretch(left) else {
                                return fail(
                                    "the dictionary indices of a page will not decode",
                                    name,
                                );
                            };
                            let Some(entry) = entries.get_mut(index as usize) else {
                                return fail("a dictionary index past the dictionary", name);
                            };
                            entry.1 = true;
                            left -= n;
                        }
                    }
                    _ => return unsupported("this parquet string encoding is not read here", name),
                }
            }
            _ => {}
        }
    }
    for (value, _) in entries.into_iter().filter(|(_, used)| *used) {
        out.value(&dictionary[value])?;
    }
    Ok(done)
}

/// Where the PLAIN value whose four-byte length is at `at` lies in `page`;
/// `None` when the page ends first.
fn plain_value(page: &[u8], at: usize) -> Option<Range<usize>> {
    let from = at.checked_add(4)?;
    let len = u32::from_le_bytes(page.get(at..from)?.try_into().ok()?) as usize;
    let to = from.checked_add(len)?;
    (to <= page.len()).then_some(from..to)
}

/// True when the file begins with Parquet's `PAR1` magic. Cheap: four bytes.
pub fn is_parquet(path: &std::path::Path) -> bool {
    use std::io::Read;
    let mut magic = [0u8; 4];
    match crate::source::open_input(path) {
        Ok(mut f) => f.read_exact(&mut magic).is_ok() && &magic == b"PAR1",
        Err(_) => false,
    }
}

/// What a Parquet file's footer says of the heap a comparison of it takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Figures {
    pub rows: u64,
    pub columns: u64,
    /// About what [`read_column`] holds for every column together: a word or a
    /// handle a row, and the expanded pages the handles point into.
    pub held: u64,
    /// What every column's pages expand to together ([`Meta::expanded`]), or
    /// the text they decode to where that is more ([`FrontCoded`]).
    pub expanded: u64,
}

/// The [`Figures`] of the Parquet file at `path`, from its footer alone: the
/// file's last bytes, read rather than mapped. `None` for a file this reader
/// would refuse, or whose footer is past [`FIGURES_FOOTER_MAX`].
pub fn figures(path: &std::path::Path) -> Option<Figures> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = std::fs::File::open(path).ok()?;
    let size = f.metadata().ok()?.len();
    let mut tail = [0u8; 8];
    f.seek(SeekFrom::Start(size.checked_sub(8)?)).ok()?;
    f.read_exact(&mut tail).ok()?;
    if &tail[4..] != b"PAR1" {
        return None;
    }
    let len = u64::from(u32::from_le_bytes(tail[..4].try_into().ok()?));
    if len > FIGURES_FOOTER_MAX || len + 12 > size {
        return None;
    }
    // Taken with a check, and without one an estimate goes without: a
    // footer that said 12 MB aborted the process here, under heap limits of
    // 4-12 MB, before anything was compared. A plain `try_reserve`, since a
    // refusal through [`alloc`] gives up the room kept for saying what ran
    // out, and nothing is refused here. Beside what is promised, as any
    // checked allocation of its size ([`crate::memory::beside_promises`]).
    let mut footer = Vec::new();
    let want = len as usize;
    if !crate::memory::beside_promises(want, || footer.try_reserve_exact(want).is_ok()) {
        return None;
    }
    footer.resize(want, 0u8);
    f.seek(SeekFrom::Start(size - 8 - len)).ok()?;
    f.read_exact(&mut footer).ok()?;
    let mut front_coded = FrontCoded(0);
    let fm = match read_footer_noting(&footer, &path.to_string_lossy(), &mut front_coded) {
        Ok(fm) => fm,
        Err(e) => {
            // The run goes on without the estimate, and what a refusal gave
            // up of the reserve is put back for it, once there is room.
            drop(footer);
            if e.is_out_of_memory() {
                drop(e);
                alloc::hold_reserve();
            }
            return None;
        }
    };
    let over = |of: fn(&FileMeta, usize) -> u64| {
        (0..fm.names.len()).fold(0u64, |sum, c| sum.saturating_add(of(&fm, c)))
    };
    let words = |fm: &FileMeta, _: usize| (fm.rows.max(0) as u64).saturating_mul(8);
    Some(Figures {
        rows: fm.rows.max(0) as u64,
        columns: fm.names.len() as u64,
        held: over(words).saturating_add(over(owned_by)),
        expanded: over(expanded_by).saturating_add(front_coded.0),
    })
}

/// The longest footer [`figures`] reads: an estimate is not worth more heap
/// than this before the comparison starts.
pub const FIGURES_FOOTER_MAX: u64 = 16 << 20;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::guarded::{every, rounds};

    /// A literal of `lit`, then one two-byte-offset copy of `len` at `offset`.
    fn stream(lit: &[u8], offset: usize, len: usize) -> Vec<u8> {
        let mut s = vec![(lit.len() + len) as u8]; // fits one varint byte here
        s.push(((lit.len() - 1) << 2) as u8);
        s.extend_from_slice(lit);
        s.push((((len - 1) << 2) | 2) as u8);
        s.push(offset as u8);
        s.push((offset >> 8) as u8);
        s
    }

    fn naive(lit: &[u8], offset: usize, len: usize) -> Vec<u8> {
        let mut v = lit.to_vec();
        for _ in 0..len {
            v.push(v[v.len() - offset]);
        }
        v
    }

    /// The table and the mask a struct's fields are held to, against a search
    /// of the lists they are made from.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "safe code only: the native run covers it, and it outlasts the night's run here"
    )]
    fn a_field_is_held_as_a_search_of_the_list_holds_it() {
        fn meet(f: &Fields, seen: &mut u32, id: i16, ty: u8) -> std::result::Result<(), String> {
            let Some(&(_, want, name)) = f.known.iter().find(|k| k.0 == id) else {
                return Ok(());
            };
            let ty = if ty == T_FALSE { T_TRUE } else { ty };
            if ty != want {
                return Err(format!(
                    "{} has a {name} of another type than the format's",
                    f.what
                ));
            }
            if *seen & (1 << id) != 0 {
                return Err(format!("{} has two of {name}", f.what));
            }
            *seen |= 1 << id;
            Ok(())
        }
        let all: [(&Fields, &[i16]); 13] = [
            (&FILE_FIELDS, &[2, 3, 4]),
            (&SCHEMA_FIELDS, &[4]),
            (&LOGICAL_FIELDS, &[]),
            (&DECIMAL_FIELDS, &[1]),
            (&TIME_FIELDS, &[1, 2]),
            (&INTEGER_FIELDS, &[2]),
            (&GROUP_FIELDS, &[1, 3]),
            (&CHUNK_FIELDS, &[3]),
            (&COLUMN_FIELDS, &[1, 2, 4, 5, 6, 7, 9]),
            (&PAGE_FIELDS, &[1, 2, 3]),
            (&DATA_PAGE_FIELDS, &[1, 2, 3]),
            (&DICTIONARY_FIELDS, &[1, 2]),
            (&DATA_PAGE_V2_FIELDS, &[1, 4, 5, 6]),
        ];
        for (f, required) in all {
            for id in (-40..=40).chain([i16::MIN, i16::MIN + 1, 257, i16::MAX]) {
                for ty in 0..=u8::MAX {
                    for before in [0, u32::MAX] {
                        let (mut seen, mut want_seen) = (before, before);
                        let want = meet(f, &mut want_seen, id, ty);
                        assert_eq!(f.meet(&mut seen, id, ty), want, "{id} {ty} {before}");
                        // After a refusal nothing more is read.
                        if want.is_ok() {
                            assert_eq!(seen, want_seen, "{id} {ty} {before}");
                        }
                    }
                }
            }
            for seen in 0..1 << 16 {
                let missing = |k: &&Known| required.contains(&k.0) && seen & (1 << k.0) == 0;
                let want = match f.known.iter().find(missing) {
                    None => Ok(()),
                    Some((_, _, name)) => Err(format!("{} has no {name}", f.what)),
                };
                assert_eq!(f.whole(seen), want, "{seen:b}");
            }
        }
    }

    #[test]
    fn snappy_copies_that_overlap_themselves() {
        let lit = b"abcdefghij";
        for offset in 1..=lit.len() {
            for len in 1..=60 {
                let mut out = b"prefix".to_vec();
                assert!(snappy_append(&stream(lit, offset, len), &mut out).unwrap());
                let mut want = b"prefix".to_vec();
                want.extend(naive(lit, offset, len));
                assert_eq!(out, want, "offset {offset} len {len}");
            }
        }
    }

    /// One bit-packed run of `vals` at `width`, as the hybrid encoding writes it.
    fn packed(vals: &[u32], width: u32) -> Vec<u8> {
        let groups = vals.len().div_ceil(8);
        let mut out = vec![((groups << 1) | 1) as u8]; // fits one varint byte here
        let mut bits = vec![0u8; groups * width as usize];
        for (i, &v) in vals.iter().enumerate() {
            for b in 0..width as usize {
                if v >> b & 1 == 1 {
                    let at = i * width as usize + b;
                    bits[at / 8] |= 1 << (at % 8);
                }
            }
        }
        out.extend(bits);
        out
    }

    #[test]
    fn rle_unpacks_every_width_to_the_last_value() {
        let mut seed = 0x9e37_79b9_u64;
        for width in 1..=32u32 {
            for n in [1usize, 7, 8, 9, 63, 64, 120] {
                let mask = if width == 32 {
                    u32::MAX
                } else {
                    (1 << width) - 1
                };
                let vals: Vec<u32> = (0..n)
                    .map(|_| {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        (seed >> 32) as u32 & mask
                    })
                    .collect();
                // Against an unreadable page: a window read past the run faults.
                let bytes = crate::guarded::Guarded::ending(&packed(&vals, width));
                let mut got = vec![0i32; n];
                assert!(
                    RleReader::new(&bytes, width).fill(&mut got),
                    "width {width} n {n}"
                );
                let want: Vec<i32> = vals.iter().map(|&v| v as i32).collect();
                assert_eq!(got, want, "width {width} n {n}");
                assert_eq!(
                    stretched(&bytes, width, n),
                    Some(vals),
                    "width {width} n {n}"
                );
            }
        }
    }

    /// A run's bytes cut at every length, at every width: what is still whole
    /// is read, by a fill and in stretches, and a value past it is refused,
    /// not read as zeros. A run cut by a whole group is refused altogether.
    #[test]
    fn a_run_is_read_as_far_as_its_bytes_go() {
        let mut rng = Rng(11);
        for width in 1..=32u32 {
            for groups in 1..=3usize {
                let vals: Vec<u32> = (0..groups * 8)
                    .map(|_| (rng.next() as u32) << 1 >> (32 - width) | 1)
                    .collect();
                let run = packed(&vals, width);
                for cut in (0..groups * width as usize).step_by(every(7)) {
                    // A run of one value first, so that the cut run is not
                    // where the bytes begin.
                    let mut bytes = vec![5 << 1];
                    bytes.extend_from_slice(&vals[0].to_le_bytes()[..width.div_ceil(8) as usize]);
                    bytes.extend_from_slice(&run[..1 + cut]);
                    let bytes = crate::guarded::Guarded::ending(&bytes);
                    let whole = cut * 8 / width as usize;
                    let holds = if whole > (groups - 1) * 8 { whole } else { 0 };
                    let mut want = vec![vals[0]; 5];
                    want.extend_from_slice(&vals[..holds]);
                    let case = format!("width {width}, {groups} groups, {cut} bytes");
                    let mut got = vec![0i32; want.len()];
                    assert!(RleReader::new(&bytes, width).fill(&mut got), "{case}");
                    let got: Vec<u32> = got.iter().map(|&v| v as u32).collect();
                    assert_eq!(got, want, "{case}");
                    assert_eq!(
                        stretched(&bytes, width, want.len()).as_ref(),
                        Some(&want),
                        "{case}"
                    );
                    let mut past = vec![0i32; want.len() + 1];
                    assert!(!RleReader::new(&bytes, width).fill(&mut past), "{case}");
                    assert_eq!(stretched(&bytes, width, past.len()), None, "{case}");
                }
            }
            // A run of one value whose value is cut.
            for cut in 0..width.div_ceil(8) as usize {
                let bytes = [2, 1, 1, 1, 1];
                let mut reader = RleReader::new(&bytes[..1 + cut], width);
                assert!(!reader.fill(&mut [0]), "width {width}, {cut} bytes");
                assert_eq!(stretched(&bytes[..1 + cut], width, 1), None);
            }
        }
        // No bits take no bytes; more groups than can be counted are not there.
        assert_eq!(packed_run(usize::MAX, 0, 0), Some((usize::MAX, 0)));
        assert_eq!(packed_run(usize::MAX, 32, 1 << 20), None);
        assert_eq!(packed_run(0, 5, 0), Some((0, 0)));
    }

    /// `n` values read as stretches, each written out in full.
    fn stretched(bytes: &[u8], width: u32, n: usize) -> Option<Vec<u32>> {
        let mut runs = RleReader::new(bytes, width);
        let mut out = Vec::new();
        while out.len() < n {
            let (value, times) = runs.stretch(n - out.len())?;
            assert!(times > 0);
            out.extend(std::iter::repeat_n(value, times));
        }
        Some(out)
    }

    #[test]
    fn stretches_are_what_a_fill_writes_out() {
        let mut rng = Rng(5);
        for round in 0..2000 {
            // Runs of both kinds, packed ones with repeats in them.
            let width = 1 + rng.below(8) as u32;
            let (mut bytes, mut n) = (Vec::new(), 0);
            for _ in 0..1 + rng.below(6) {
                let value = |rng: &mut Rng| rng.next() as u32 & ((1 << width) - 1);
                if rng.below(2) == 0 {
                    let times = 1 + rng.below(63);
                    bytes.extend([(times << 1) as u8, value(&mut rng) as u8]);
                    n += times;
                } else {
                    let mut vals = vec![value(&mut rng); 8 * (1 + rng.below(4))];
                    for _ in 0..rng.below(6) {
                        let at = rng.below(vals.len());
                        vals[at] = value(&mut rng);
                    }
                    bytes.extend(packed(&vals, width));
                    n += vals.len();
                }
            }
            n -= rng.below(8).min(n - 1);
            let mut filled = vec![0i32; n];
            assert!(RleReader::new(&bytes, width).fill(&mut filled));
            let filled: Vec<u32> = filled.iter().map(|&v| v as u32).collect();
            assert_eq!(stretched(&bytes, width, n), Some(filled), "round {round}");
        }
        // A run is one stretch however long, and one of no bits has no bytes.
        let mut long = RleReader::new(&[0x80, 0x80, 0x80, 0x80, 0x20, 1], 1);
        assert_eq!(long.stretch(1 << 31), Some((1, 1 << 32 >> 1)));
        assert_eq!(RleReader::new(&[0xFF, 1], 0).stretch(9), Some((0, 9)));
        // Values past the bytes there are, or wider than 32 bits, are none.
        assert_eq!(stretched(&[(9 << 1) | 1, 0xFF], 1, 9), None);
        assert_eq!(RleReader::new(&[2, 0, 0, 0, 0, 0], 33).stretch(1), None);
    }

    /// A checkpoint of a table of four appends and a delete, and a file of a
    /// checkpoint's shape that names two files in its first and last rows of
    /// five million and two: other writers' files, both read whole.
    #[test]
    fn checkpoints_other_writers_wrote_are_read_whole() {
        let read = |name: &str| {
            let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/delta")
                .join(name);
            let paths: [&[&str]; 4] = [
                &["add", "path"],
                &["add", "deletionVector", "storageType"],
                &["metaData", "schemaString"],
                &["remove", "path"],
            ];
            nested_strings(&std::fs::read(path).unwrap(), paths, name).unwrap()
        };
        let [add, vectors, schema, remove] = read("checkpoint.parquet");
        assert_eq!(add.rows, [1..3, 5..6]);
        let kept: Vec<_> = add.values().collect();
        assert!(kept.iter().all(|p| p.ends_with(".snappy.parquet")));
        let days = |start: &str| kept.iter().filter(|p| p.starts_with(start)).count();
        assert_eq!(
            (kept.len(), days("p=0/part-"), days("p=1/part-")),
            (3, 1, 2)
        );
        assert_eq!((vectors.rows.len(), vectors.values().count()), (0, 0));
        let rows = |c: &NestedColumn| c.rows.iter().map(|r| (r.start, r.end)).collect::<Vec<_>>();
        assert_eq!((rows(&schema), rows(&remove)), (vec![(4, 5)], vec![(0, 1)]));

        let [add, vectors, schema, _] = read("mostly_null.parquet");
        assert_eq!(add.rows, [0..1, 5_000_001..5_000_002]);
        assert_eq!(add.values().collect::<Vec<_>>(), ["first", "last"]);
        assert!(!add.meets(&vectors) && schema.values().next().is_none());
    }

    #[test]
    fn columns_meet_where_a_row_has_a_value_in_both() {
        let column = |rows: &[(usize, usize)]| {
            let mut c = NestedColumn::default();
            for &(from, to) in rows {
                c.hold(from..to).unwrap();
            }
            c
        };
        let a = column(&[(0, 2), (2, 5), (9, 10), (20, 21)]);
        assert_eq!(a.rows, [0..5, 9..10, 20..21]);
        for (other, meets) in [
            (vec![], false),
            (vec![(5, 9), (10, 20), (21, 99)], false),
            (vec![(4, 6)], true),
            (vec![(5, 9), (20, 30)], true),
            (vec![(0, 99)], true),
        ] {
            let b = column(&other);
            assert_eq!(a.meets(&b), meets, "{other:?}");
            assert_eq!(b.meets(&a), meets, "{other:?}");
        }
    }

    /// Every value of a column as the bytes it reads as, `None` for a null,
    /// whichever form the reader kept it in.
    fn cells(data: &[u8], col: &Column) -> Vec<Option<Vec<u8>>> {
        if let Some(w) = &col.words {
            return w
                .values
                .iter()
                .enumerate()
                .map(|(r, v)| (!w.is_null(r)).then(|| v.to_vec()))
                .collect();
        }
        let base: &[u8] = if col.owned.is_empty() {
            data
        } else {
            &col.owned
        };
        let get =
            |s: Slice| (!s.is_null()).then(|| base[s.offset()..s.offset() + s.length()].to_vec());
        if col.dictionary {
            col.index
                .iter()
                .map(|&k| {
                    if k < 0 {
                        None
                    } else {
                        get(col.dict[k as usize])
                    }
                })
                .collect()
        } else {
            col.values.iter().map(|&s| get(s)).collect()
        }
    }

    fn fixtures() -> Vec<(String, Vec<u8>)> {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/formats");
        let mut out: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
            .map(|p| (p.display().to_string(), std::fs::read(&p).unwrap()))
            .collect();
        out.sort();
        out
    }

    /// A chunk's pages may run past the size its footer gives, by the header
    /// of a dictionary the footer does not place ([`ChunkEnd`]). A remote file
    /// of such chunks was fetched to that size, and the last values of a
    /// column, never fetched, were read as zeros.
    #[test]
    fn a_remote_chunk_is_fetched_as_far_as_its_pages_may_run() {
        for (path, data) in fixtures() {
            let fm = read_file_meta(&data, &path).unwrap();
            let end = data.len() - 8;
            let len = u32::from_le_bytes(data[end..end + 4].try_into().unwrap()) as usize;
            let (_, ranges) = chunk_ranges(&data[end - len..end], &|_| true, &mut None).unwrap();
            let chunks: Vec<&ChunkMeta> = fm.groups.iter().flat_map(|g| &g.columns).collect();
            assert_eq!(ranges.len(), chunks.len(), "{path}");
            for (range, c) in ranges.iter().zip(chunks) {
                let first = match c.dictionary_page_offset {
                    0 => c.data_page_offset,
                    at => at.min(c.data_page_offset),
                };
                assert_eq!(range.start, first as u64, "{path}");
                let stop = (first + c.total_compressed_size) as u64;
                assert!(range.end >= stop + DICTIONARY_HEADER_MOST, "{path}");
            }
        }
    }

    /// A footer of two columns and as many row groups as `bases`, with every
    /// field that is a place in the file, each moved by its group's base; one
    /// of them is 0, for none. `alone` numbers the row groups, as a file of its
    /// own does; `path` is of another file, for the last chunk.
    fn placed(bases: &[i64], alone: bool, path: Option<&str>) -> Vec<u8> {
        let mut out = Out { b: Vec::new() };
        let mut last = 0;
        out.field(1, &mut last, T_I32);
        out.zigzag(2);
        out.field(2, &mut last, T_LIST);
        out.list(T_STRUCT, 3);
        for (name, children) in [("root", 2), ("id", 0), ("v", 0)] {
            let mut last = 0;
            if children == 0 {
                out.field(1, &mut last, T_I32);
                out.zigzag(2);
            }
            out.field(4, &mut last, T_BINARY);
            out.varint(name.len() as u64);
            out.b.extend_from_slice(name.as_bytes());
            if children > 0 {
                out.field(5, &mut last, T_I32);
                out.zigzag(children);
            }
            out.b.push(T_STOP);
        }
        out.field(3, &mut last, T_I64);
        out.zigzag(7 * bases.len() as i64);
        out.field(4, &mut last, T_LIST);
        out.list(T_STRUCT, bases.len());
        for (g, base) in bases.iter().enumerate() {
            let mut last = 0;
            out.field(1, &mut last, T_LIST);
            out.list(T_STRUCT, 2);
            for c in 0..2 {
                let at = 1000 * (c + 1);
                let mut last = 0;
                if let Some(path) = path.filter(|_| c == 1 && g + 1 == bases.len()) {
                    out.field(1, &mut last, T_BINARY);
                    out.varint(path.len() as u64);
                    out.b.extend_from_slice(path.as_bytes());
                }
                out.field(2, &mut last, T_I64);
                out.zigzag(at + 1 + base);
                out.field(3, &mut last, T_STRUCT);
                let mut meta = 0;
                out.field(1, &mut meta, T_I32);
                out.zigzag(2);
                out.field(2, &mut meta, T_LIST);
                out.list(T_I32, 1);
                out.zigzag(0);
                for (id, ty, value) in [
                    (4, T_I32, 0),
                    (5, T_I64, 7),
                    (6, T_I64, 70),
                    (7, T_I64, 60),
                    (9, T_I64, at + 2 + base),
                    (10, T_I64, at + 3 + base),
                    // The second column has no dictionary, and says so by 0.
                    (11, T_I64, if c == 0 { at + 4 + base } else { 0 }),
                    (14, T_I64, at + 5 + base),
                    (15, T_I32, 32),
                ] {
                    out.field(id, &mut meta, ty);
                    out.zigzag(value);
                }
                out.b.push(T_STOP);
                for (id, ty, value) in [
                    (4, T_I64, at + 6 + base),
                    (5, T_I32, 9),
                    (6, T_I64, at + 7 + base),
                    (7, T_I32, 9),
                ] {
                    out.field(id, &mut last, ty);
                    out.zigzag(value);
                }
                out.b.push(T_STOP);
            }
            for (id, value) in [(2, 140), (3, 7), (5, 900 + base), (6, 120)] {
                out.field(id, &mut last, T_I64);
                out.zigzag(value);
            }
            if alone {
                out.field(7, &mut last, T_I16);
                out.zigzag(g as i64);
            }
            out.b.push(T_STOP);
        }
        out.field(6, &mut last, T_BINARY);
        out.varint(2);
        out.b.extend_from_slice(b"by");
        out.b.push(T_STOP);
        out.b
    }

    /// The joined footer has every place in a file moved by where the file
    /// starts, and nothing else of it changed: those that no reader here uses
    /// too, of a bloom filter, an index page and the page indexes.
    #[test]
    fn a_joined_footer_moves_every_place_and_copies_the_rest() {
        let (one, two) = (placed(&[0], true, None), placed(&[0, 5000], true, None));
        let of = |parts: &[(u64, &[u8])], long| {
            let names = ["one", "two", "three"];
            merge_footers(
                &mut Slices(parts.to_vec()),
                &names[..parts.len()],
                long,
                None,
            )
        };
        // More room than it takes, and less.
        for long in [0, 100_000] {
            let whole = of(&[(0, &one), (1 << 33, &two), (300, &one)], long).unwrap();
            let want = placed(&[0, 1 << 33, (1 << 33) + 5000, 300], false, None);
            assert_eq!(whole, want, "{long}");
        }
        let away = placed(&[0, 5000], true, Some("elsewhere.parquet"));
        let said = of(&[(0, &one), (9, &away)], 0).unwrap_err().to_string();
        assert!(
            said.contains("two") && said.contains("in another file"),
            "{said}"
        );
    }

    /// A footer that names a cipher, or the key it is signed with, is of an
    /// encrypted file, and no folder with one is read.
    #[test]
    fn a_folder_with_an_encrypted_file_is_refused() {
        let plain = placed(&[0], true, None);
        for id in [8, 9] {
            let mut out = Out { b: plain.clone() };
            assert_eq!(out.b.pop(), Some(T_STOP));
            // A field's head in the long form: its type, then its number.
            out.b.push(T_BINARY);
            out.zigzag(id);
            out.b.extend_from_slice(&[1, b'k', T_STOP]);
            for files in [[&plain, &out.b], [&out.b, &plain]] {
                let parts = vec![(0, &files[0][..]), (5000, &files[1][..])];
                let said = merge_footers(&mut Slices(parts), &["one", "two"], 0, None)
                    .unwrap_err()
                    .to_string();
                assert!(said.contains("encrypted parquet files"), "{id}: {said}");
            }
        }
    }

    /// A file with its columns in another order than the first has a chunk for
    /// each in every row group, or is refused: the chunks are found by place.
    #[test]
    fn a_row_group_short_of_a_chunk_is_refused_where_the_columns_are_reordered() {
        let first = placed(&[0], true, None);
        // The same length of names, so the file is as sound as it was.
        let named = |of: &[u8], from: &[u8], to: &[u8]| {
            let at = of.windows(from.len()).position(|w| w == from).unwrap();
            [&of[..at], to, &of[at + from.len()..]].concat()
        };
        // `id` and `v`, each with the byte of its length before it.
        let schema = |of: &[u8]| {
            let of = named(of, b"\x02id", b"\x02??");
            let of = named(&of, b"\x01v", b"\x02id");
            named(&of, b"\x02??", b"\x01v")
        };
        let other = schema(&first);
        let of = |two: &[u8]| {
            let parts = vec![(0, &first[..]), (5000, two)];
            merge_footers(&mut Slices(parts), &["one", "two"], 0, None)
        };
        let whole = of(&other).unwrap();
        assert_eq!(read_footer(&whole, "whole").unwrap().names, ["id", "v"]);
        // The list of two chunks, made one of one by leaving out the second.
        let mut notes = Moved::default();
        read_footer_noting(&other, "two", &mut notes).unwrap();
        let (one, two) = (&notes.chunks[0].at, &notes.chunks[1].at);
        let mut short = other.clone();
        assert_eq!(short[one.start - 1], 2 << 4 | T_STRUCT);
        short[one.start - 1] = 1 << 4 | T_STRUCT;
        short.drain(two.clone());
        let said = of(&short).unwrap_err().to_string();
        assert!(said.contains("not a chunk for each column"), "{said}");
    }

    /// Fixtures that differ in page compression, as one file: their bytes one
    /// after another, and a footer of every row group.
    fn joined() -> Vec<(Vec<String>, Vec<u8>)> {
        let all = fixtures();
        [
            &["mix_none", "mix_zstd", "mix_snappy", "mix_gzip"][..],
            &["mix_gzip", "mix_none"],
            &["a_plain_none", "a_dict_snappy", "a_plain_lz4"],
            &["a_dict_row_groups", "a_plain_none"],
            &["rg_snappy", "rg_zstd"],
        ]
        .iter()
        .map(|names| {
            let parts: Vec<(&str, &[u8])> = names
                .iter()
                .map(|n| {
                    let file = format!("{n}.parquet");
                    let part = all.iter().find(|(name, _)| name.ends_with(&file)).unwrap();
                    (part.0.as_str(), part.1.as_slice())
                })
                .collect();
            let whole = joined_file(&parts);
            (parts.iter().map(|p| p.0.to_string()).collect(), whole)
        })
        .collect()
    }

    /// A column whose chunks differ in page compression is its chunks' values
    /// one after another, in the room its footer's sizes were counted for; and
    /// where those sizes are too small, it is still that.
    #[test]
    #[cfg_attr(miri, ignore = "zstd decodes in C, which Miri cannot call")]
    fn a_column_of_several_codecs_is_each_chunk_s_values() {
        for (files, data) in joined() {
            let name = files.join(" + ");
            let fm = read_file_meta(&data, &name).unwrap();
            for which in 0..fm.names.len() {
                let what = format!("{name} {}", fm.names[which]);
                let want: Vec<_> = files
                    .iter()
                    .flat_map(|file| {
                        let part = std::fs::read(file).unwrap();
                        let meta = read_file_meta(&part, file).unwrap();
                        cells(&part, &read_column(&part, &meta, which, file, 1).unwrap())
                    })
                    .collect();
                let col = read_column(&data, &fm, which, &name, 1).unwrap();
                assert_eq!(cells(&data, &col), want, "{what}");
                let held = column_held(&data, &fm, which, &name, 1);
                assert!(room(&col) <= held.read, "{what}");

                let mut small = read_file_meta(&data, &name).unwrap();
                for g in small.groups.iter_mut() {
                    g.columns[which].total_uncompressed_size = 1;
                }
                for ways in [1, 3] {
                    let got = read_column(&data, &small, which, &name, ways).unwrap();
                    assert_eq!(cells(&data, &got), want, "{what} undersold, {ways} ways");
                }
            }
        }
    }

    /// A column that is required in one file and nullable in the next has the
    /// nulls of each file, in one pass and in runs.
    #[test]
    fn a_column_is_nullable_where_its_own_file_says_so() {
        let all = fixtures();
        let file = |n: &usize| {
            let end = format!("stores_{n}.parquet");
            let found = all.iter().find(|(name, _)| name.ends_with(&end)).unwrap();
            (found.0.as_str(), found.1.as_slice())
        };
        for order in [[1, 2, 3], [3, 2, 1], [2, 1, 3]] {
            let files: Vec<(&str, &[u8])> = order.iter().map(file).collect();
            let data = joined_file(&files);
            let fm = read_file_meta(&data, "joined").unwrap();
            for name in ["i", "there", "name"] {
                let which = fm.names.iter().position(|n| n == name).unwrap();
                let want: Vec<_> = (files.iter())
                    .flat_map(|(file, part)| {
                        let meta = read_file_meta(part, file).unwrap();
                        cells(part, &read_column(part, &meta, which, file, 1).unwrap())
                    })
                    .collect();
                assert_eq!(want.len(), 12);
                assert_eq!(want.contains(&None), name != "i", "{name}");
                for ways in [1, 3] {
                    let got = read_column(&data, &fm, which, "joined", ways).unwrap();
                    assert_eq!(cells(&data, &got), want, "{order:?} {name}, {ways} ways");
                }
            }
        }
    }

    /// Reads every column of every fixture in one pass and in two to five
    /// runs, and holds the runs to the pass: the same form, the same
    /// dictionary, the same value in every row.
    #[test]
    fn a_column_read_in_runs_is_the_column_read_in_one_pass() {
        let mut split = 0;
        // Under Miri, the smallest fixture of several row groups alone: its
        // five columns are compressed and read in runs, byte arrays and words
        // both, which is every `set_len` here; the larger ones take minutes
        // each there.
        let small = |name: &str| !cfg!(miri) || name.ends_with("a_dict_row_groups.parquet");
        let joined = if cfg!(miri) { Vec::new() } else { joined() };
        let together = joined
            .into_iter()
            .map(|(files, data)| (files.join(" + "), data));
        for (name, data) in fixtures()
            .into_iter()
            .chain(together)
            .filter(|(name, _)| small(name))
        {
            let Ok(fm) = read_file_meta(&data, &name) else {
                continue;
            };
            for which in 0..fm.names.len() {
                let col = &fm.names[which];
                let one = match read_column(&data, &fm, which, &name, 1) {
                    Ok(one) => one,
                    Err(e) => {
                        for ways in 2..=5 {
                            let many = read_column(&data, &fm, which, &name, ways);
                            assert!(many.is_err(), "{name} {col}: {e} in one pass only");
                        }
                        continue;
                    }
                };
                let want = cells(&data, &one);
                let ty = fm.groups[0].columns[which].ty;
                for ways in 2..=5 {
                    let many = read_column(&data, &fm, which, &name, ways).unwrap();
                    assert_eq!(many.dictionary, one.dictionary, "{name} {col} {ways} ways");
                    assert_eq!(cells(&data, &many), want, "{name} {col} {ways} ways");
                    let dict = |c: &Column| -> Vec<Vec<u8>> {
                        let base: &[u8] = if c.owned.is_empty() { &data } else { &c.owned };
                        c.dict
                            .iter()
                            .map(|s| base[s.offset()..s.offset() + s.length()].to_vec())
                            .collect()
                    };
                    assert_eq!(dict(&many), dict(&one), "{name} {col} {ways} ways");
                    // And it was the runs that read it, not the single pass
                    // standing in for them.
                    let Some(runs) = runs(&fm, which, ways) else {
                        continue;
                    };
                    let by_runs = if sliced(&fm, which, ty) {
                        bytes_in_runs(&data, &fm, which, &runs, &name)
                    } else {
                        let width = match ty {
                            TYPE_BOOLEAN => 0,
                            TYPE_INT32 | TYPE_FLOAT => 4,
                            TYPE_FIXED_LEN_BYTE_ARRAY => fm.type_length[which],
                            _ => 8,
                        };
                        words_in_runs(&data, &fm, which, ty, width, &runs, &name)
                    };
                    let by_runs = by_runs.unwrap_or_else(|| panic!("{name} {col}: runs gave up"));
                    assert_eq!(cells(&data, &by_runs), want, "{name} {col} {ways} ways");
                    split += 1;
                }
            }
        }
        // The row-group fixtures alone have eleven columns read four ways, the
        // smallest five.
        let want = if cfg!(miri) { 20 } else { 40 };
        assert!(split >= want, "only {split} columns were read in runs");
    }

    /// What `col` holds.
    fn room(col: &Column) -> u64 {
        let words = col.words.as_ref();
        let words = words.map_or(0, |w| 8 * (w.values.len() + w.nulls.len()));
        let handles = 8 * (col.dict.len() + col.values.len()) + 4 * col.index.len();
        (words + handles + col.owned.len()) as u64
    }

    #[test]
    fn the_dictionary_values_counted_are_the_ones_a_read_finds() {
        let mut counted = 0;
        for (name, data) in fixtures() {
            let Ok(fm) = read_file_meta(&data, &name) else {
                continue;
            };
            for which in 0..fm.names.len() {
                // zstd decodes in C, which Miri cannot call; every other
                // codec's pages reach the same reads, so under Miri the
                // columns a zstd chunk holds are left to the ordinary runs.
                if cfg!(miri)
                    && fm.groups.iter().any(|g| {
                        g.columns
                            .get(which)
                            .is_some_and(|c| codec_of(c.codec, &name).ok() == Some(Codec::Zstd))
                    })
                {
                    continue;
                }
                let held = column_held(&data, &fm, which, &name, 1);
                let got = held.dictionary;
                if fm
                    .groups
                    .iter()
                    .any(|g| !sliced(&fm, which, g.columns[which].ty))
                {
                    assert_eq!(got, 0, "{name} {}", fm.names[which]);
                    continue;
                }
                let Ok(col) = read_column(&data, &fm, which, &name, 1) else {
                    continue;
                };
                assert!(room(&col) <= held.read, "{name} {}", fm.names[which]);
                if col.dictionary {
                    assert_eq!(got, col.dict.len() as u64, "{name} {}", fm.names[which]);
                    counted += 1;
                }
            }
        }
        assert!(counted > 0, "no fixture has a dictionary column");
    }

    #[test]
    fn runs_cover_every_row_group_once_in_order() {
        for (name, data) in fixtures() {
            let fm = read_file_meta(&data, &name).unwrap();
            for ways in 2..=9 {
                let Some(runs) = runs(&fm, 0, ways) else {
                    continue;
                };
                assert!(runs.len() >= 2 && runs.len() <= ways.min(fm.groups.len()));
                assert_eq!(runs[0].groups.start, 0);
                assert_eq!(runs.last().unwrap().groups.end, fm.groups.len());
                for w in runs.windows(2) {
                    assert_eq!(w[0].groups.end, w[1].groups.start);
                }
                assert!(runs.iter().all(|r| !r.groups.is_empty()));
                assert_eq!(runs.iter().map(|r| r.rows).sum::<usize>(), fm.rows as usize);
            }
        }
    }

    /// A footer that undersells its chunks, or whose counts do not add up,
    /// leaves the reading to the single pass, which reads it as before.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "its three fixtures take many minutes under Miri; the runs' reads are \
                  a_column_read_in_runs_is_the_column_read_in_one_pass's there"
    )]
    fn a_footer_the_runs_cannot_trust_is_read_in_one_pass() {
        for file in ["rg_snappy.parquet", "rg_zstd.parquet", "rg_none.parquet"] {
            let (name, data) = fixtures()
                .into_iter()
                .find(|(n, _)| n.ends_with(file))
                .unwrap();
            let fm = read_file_meta(&data, &name).unwrap();
            for which in 0..fm.names.len() {
                let want = cells(&data, &read_column(&data, &fm, which, &name, 1).unwrap());

                let mut small = read_file_meta(&data, &name).unwrap();
                for g in small.groups.iter_mut() {
                    g.columns[which].total_uncompressed_size = 1;
                }
                if file != "rg_none.parquet" && fm.groups[0].columns[which].ty == TYPE_BYTE_ARRAY {
                    let runs = runs(&small, which, 4).unwrap();
                    assert!(bytes_in_runs(&data, &small, which, &runs, &name).is_none());
                }
                let got = read_column(&data, &small, which, &name, 4).unwrap();
                assert_eq!(cells(&data, &got), want, "{name} undersold");

                let mut off = read_file_meta(&data, &name).unwrap();
                off.groups[1].columns[which].num_values += 1;
                assert!(runs(&off, which, 4).is_none());
            }
        }
    }

    #[test]
    fn or_bits_lands_each_bit_on_its_row() {
        let mut seed = 7u64;
        for at in [0usize, 1, 63, 64, 65, 100, 128, 191] {
            for n in [1usize, 5, 64, 65, 130] {
                let rows = at + n + 3;
                let mut src = vec![0u64; n.div_ceil(64)];
                let mut want = vec![false; rows];
                for r in 0..n {
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                    if seed >> 62 == 0 {
                        src[r / 64] |= 1 << (r % 64);
                        want[at + r] = true;
                    }
                }
                let mut dst = vec![0u64; rows.div_ceil(64)];
                or_bits(&mut dst, at, &src);
                let got: Vec<bool> = (0..rows)
                    .map(|r| dst[r / 64] >> (r % 64) & 1 == 1)
                    .collect();
                assert_eq!(got, want, "at {at} n {n}");
            }
        }
    }

    /// The varint a stream opens with.
    fn length_prefix(mut n: u64) -> Vec<u8> {
        let mut s = Vec::new();
        while n >= 0x80 {
            s.push((n as u8) | 0x80);
            n >>= 7;
        }
        s.push(n as u8);
        s
    }

    #[test]
    fn snappy_refuses_a_length_its_elements_cannot_reach_before_sizing_anything() {
        // The fuzzer's file in small: a few bytes that open with "11.5 GB
        // follow". The room for that was reserved before the stream was read.
        let mut s = length_prefix(11_542_724_607);
        s.extend_from_slice(&[0x00, b'a', 0xFE, 0x01, 0x00]);
        let mut out = Vec::new();
        assert!(!snappy_append(&s, &mut out).unwrap());
        assert_eq!(
            out.capacity(),
            0,
            "room was reserved for a length never checked"
        );
        // A length one byte more than these elements write is inside the
        // bound: there the element loop is what says no.
        let mut s = length_prefix(1 + 64 + 1);
        s.extend_from_slice(&[0x00, b'a', 0xFE, 0x01, 0x00]);
        assert!(!snappy_append(&s, &mut out).unwrap());
    }

    #[test]
    fn snappy_expands_the_densest_stream_there_is() {
        // One literal byte, then copies of 64 from one byte back, three bytes
        // each: the bound on a stream's length must not refuse a real one.
        // (Under Miri, 500 copies stand in for the 5,000.)
        let long = if cfg!(miri) { 500 } else { 5000 };
        for copies in [1usize, 2, 3, 100, long] {
            let mut s = length_prefix(1 + 64 * copies as u64);
            s.extend_from_slice(&[0x00, b'a']);
            for _ in 0..copies {
                s.extend_from_slice(&[0xFE, 0x01, 0x00]);
            }
            let mut out = Vec::new();
            assert!(snappy_append(&s, &mut out).unwrap(), "{copies} copies");
            assert_eq!(out, vec![b'a'; 1 + 64 * copies], "{copies} copies");
            assert_eq!(reference(&s).as_deref(), Some(&out[..]));
        }
    }

    #[test]
    fn snappy_refuses_a_copy_from_before_the_page() {
        let mut out = b"prefix".to_vec();
        assert!(!snappy_append(&stream(b"ab", 3, 4), &mut out).unwrap());
    }

    /// The format read one byte at a time: `None` where [`snappy_append`] must
    /// say `Ok(false)`.
    fn reference(input: &[u8]) -> Option<Vec<u8>> {
        let (mut want, mut shift, mut at) = (0u64, 0, 0);
        loop {
            let b = *input.get(at)?;
            at += 1;
            want |= ((b & 0x7F) as u64) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 63 {
                return None;
            }
        }
        let mut v: Vec<u8> = Vec::new();
        let byte = |at: usize| input.get(at).map(|&b| b as usize);
        while at < input.len() {
            let tag = input[at];
            at += 1;
            let (len, offset) = match tag & 3 {
                0 => {
                    let mut len = (tag >> 2) as usize + 1;
                    if len > 60 {
                        let mut x = 0;
                        for i in 0..len - 60 {
                            x |= byte(at + i)? << (8 * i);
                        }
                        at += len - 60;
                        len = x + 1;
                    }
                    if v.len() + len > want as usize {
                        return None;
                    }
                    v.extend_from_slice(input.get(at..at.checked_add(len)?)?);
                    at += len;
                    continue;
                }
                1 => {
                    let o = (((tag >> 5) as usize) << 8) | byte(at)?;
                    at += 1;
                    (((tag >> 2) & 7) as usize + 4, o)
                }
                2 => {
                    let o = byte(at)? | byte(at + 1)? << 8;
                    at += 2;
                    ((tag >> 2) as usize + 1, o)
                }
                _ => {
                    let mut o = 0;
                    for i in 0..4 {
                        o |= byte(at + i)? << (8 * i);
                    }
                    at += 4;
                    ((tag >> 2) as usize + 1, o)
                }
            };
            if offset == 0 || offset > v.len() || v.len() + len > want as usize {
                return None;
            }
            for _ in 0..len {
                v.push(v[v.len() - offset]);
            }
        }
        (v.len() as u64 == want).then_some(v)
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    /// A well-formed stream of every element form: literals short and with one
    /// to four length bytes, and copies with one-, two- and four-byte offsets,
    /// many of them short, close and overlapping, the cases the word-wide
    /// copies cut corners on. Returns the stream and what it expands to.
    fn random_stream(rng: &mut Rng, elements: usize) -> (Vec<u8>, Vec<u8>) {
        let mut body = Vec::new();
        let mut plain: Vec<u8> = Vec::new();
        for _ in 0..elements {
            let pick = rng.below(10);
            if plain.is_empty() || pick < 4 {
                let len = match rng.below(4) {
                    0 => 1 + rng.below(16),
                    1 => 1 + rng.below(60),
                    2 => 61 + rng.below(300),
                    _ => 1 + rng.below(3),
                };
                if len <= 60 {
                    body.push(((len - 1) << 2) as u8);
                } else {
                    // A length form is free to use more bytes than it needs.
                    let extra = 1 + rng.below(4).max(((len - 1) > 255) as usize);
                    body.push(((59 + extra) << 2) as u8);
                    for i in 0..extra {
                        body.push(((len - 1) >> (8 * i)) as u8);
                    }
                }
                let alphabet = 1 + rng.below(4);
                for _ in 0..len {
                    let b = b'a' + rng.below(alphabet) as u8;
                    body.push(b);
                    plain.push(b);
                }
                continue;
            }
            let offset = match rng.below(4) {
                0 => 1 + rng.below(plain.len().min(8)),
                1 => 1 + rng.below(plain.len().min(20)),
                _ => 1 + rng.below(plain.len()),
            };
            let form = rng.below(3);
            let len = match form {
                0 if offset < 2048 => 4 + rng.below(8),
                _ => {
                    let reach = if rng.below(2) == 0 { 20 } else { 64 };
                    1 + rng.below(reach)
                }
            };
            if form == 0 && offset < 2048 {
                body.push((((offset >> 8) << 5) | ((len - 4) << 2) | 1) as u8);
                body.push(offset as u8);
            } else if form != 2 && offset < 65536 {
                body.push((((len - 1) << 2) | 2) as u8);
                body.extend_from_slice(&(offset as u16).to_le_bytes());
            } else {
                body.push((((len - 1) << 2) | 3) as u8);
                body.extend_from_slice(&(offset as u32).to_le_bytes());
            }
            for _ in 0..len {
                plain.push(plain[plain.len() - offset]);
            }
        }
        let mut s = Vec::new();
        let mut n = plain.len();
        while n >= 0x80 {
            s.push((n as u8) | 0x80);
            n >>= 7;
        }
        s.push(n as u8);
        s.extend(body);
        (s, plain)
    }

    #[test]
    fn snappy_expands_random_streams_of_every_element_form() {
        let mut rng = Rng(0x5eed);
        for round in 0..rounds(3000) {
            let elements = 1 + rng.below(80);
            let (stream, plain) = random_stream(&mut rng, elements);
            assert_eq!(reference(&stream).as_deref(), Some(&plain[..]));
            // Pages land one after another in a column's buffer: what one
            // spills past its end must not show in the next.
            let mut out = b"previous page".to_vec();
            assert!(snappy_append(&stream, &mut out).unwrap(), "round {round}");
            assert!(snappy_append(&stream, &mut out).unwrap(), "round {round}");
            let mut want = b"previous page".to_vec();
            want.extend_from_slice(&plain);
            want.extend_from_slice(&plain);
            assert_eq!(out, want, "round {round}");
        }
    }

    /// `snappy_body` writes nothing past `end + SNAPPY_SLACK` and reads
    /// nothing past its input, its unsafe block's promise: both are laid
    /// against unreadable pages, so a byte written or read past them faults,
    /// in every build. Whole and damaged streams, after a page already there.
    #[test]
    fn snappy_stays_inside_its_room_and_its_input() {
        use crate::guarded::Guarded;
        let mut rng = Rng(0x9a4d_5eed);
        let mut expanded = 0;
        for round in 0..rounds(20_000) {
            let elements = 1 + rng.below(40);
            let (mut stream, _) = random_stream(&mut rng, elements);
            if round % 2 == 1 {
                let i = rng.below(stream.len());
                stream[i] = rng.next() as u8;
            }
            let Some((want, at)) = snappy_length(&stream) else {
                continue;
            };
            if want > snappy_most(stream.len() - at) {
                continue;
            }
            let base = rng.below(20);
            let input = Guarded::ending(&stream);
            let mut room = Guarded::room(base + want + SNAPPY_SLACK);
            // Safety: `room` holds `base + want + SNAPPY_SLACK` bytes, this
            // test's alone.
            let (dst, ok) =
                unsafe { snappy_body(&input, at, room.as_mut_ptr(), base, base + want) };
            match reference(&stream) {
                Some(plain) => {
                    assert!(ok && dst == base + want, "round {round}");
                    assert_eq!(&room[base..dst], &plain[..], "round {round}");
                    expanded += 1;
                }
                None => assert!(!(ok && dst == base + want), "round {round}"),
            }
        }
        assert!(expanded > rounds(10_000), "{expanded}");
    }

    #[test]
    fn snappy_agrees_with_the_reference_on_damaged_streams() {
        let mut rng = Rng(0xbad5eed);
        for round in 0..rounds(20000) {
            let elements = 1 + rng.below(30);
            let (mut stream, _) = random_stream(&mut rng, elements);
            let head = stream.iter().position(|&b| b & 0x80 == 0).unwrap() + 1;
            match rng.below(4) {
                0 => stream.truncate(head + rng.below(stream.len() - head + 1)),
                // The length it opens with, replaced by one of any size up to
                // 2^63: what the elements cannot reach is refused before any
                // room is asked for, so this neither allocates nor aborts.
                3 => {
                    let mut n = rng.next() << rng.below(31);
                    let mut prefix = Vec::new();
                    while n >= 0x80 {
                        prefix.push((n as u8) | 0x80);
                        n >>= 7;
                    }
                    prefix.push(n as u8);
                    stream.splice(..head, prefix);
                }
                1 => {
                    for _ in 0..1 + rng.below(3) {
                        if stream.len() > head {
                            let i = head + rng.below(stream.len() - head);
                            stream[i] = rng.next() as u8;
                        }
                    }
                }
                _ => {
                    let i = head + rng.below(stream.len() - head + 1);
                    stream.insert(i, rng.next() as u8);
                }
            }
            let mut out = b"x".to_vec();
            let got = snappy_append(&stream, &mut out).unwrap();
            match reference(&stream) {
                Some(plain) => {
                    assert!(got, "round {round}");
                    assert_eq!(&out[1..], &plain[..], "round {round}");
                }
                None => assert!(!got, "round {round}"),
            }
        }
    }

    /// A schema list: the root, then `groups` optional groups each holding
    /// the next, then an optional leaf named `leaf`.
    fn chain(groups: usize) -> Vec<(Cow<'static, str>, i64, i64)> {
        let mut elements = vec![("schema".into(), 0, 1)];
        elements.extend((0..groups).map(|_| ("g".into(), 1, 1)));
        elements.push(("leaf".into(), 1, 0));
        elements
    }

    #[test]
    fn a_schema_at_the_depth_limit_is_walked_and_one_level_past_it_refused() {
        let mut path = vec!["g"; MAX_SCHEMA_DEPTH - 1];
        path.push("leaf");
        let found = nested_leaves(&chain(MAX_SCHEMA_DEPTH - 1), &[&path], "t").unwrap();
        let leaf = found[0].expect("the leaf at the limit");
        assert_eq!((leaf.index, leaf.max_def, leaf.max_rep), (0, 128, 0));
        for groups in [MAX_SCHEMA_DEPTH, 80_000] {
            let err = nested_leaves(&chain(groups), &[&path], "t")
                .err()
                .expect("refused");
            assert!(err.to_string().contains("deeper than 128"), "{err}");
        }
    }

    #[test]
    fn a_group_counting_more_children_than_the_schema_lists_is_refused_at_once() {
        // The root claims 2^62 children and the schema lists one: a walk that
        // counted the children rather than the elements would never end.
        let elements = vec![("schema".into(), 0, 1 << 62), ("leaf".into(), 1, 0)];
        let err = nested_leaves(&elements, &[&["leaf"]], "t")
            .err()
            .expect("refused");
        assert!(err.to_string().contains("fewer elements"), "{err}");
        let mut short = chain(3);
        short.pop();
        assert!(nested_leaves(&short, &[&["g"]], "t").is_err());
    }

    #[test]
    fn leaves_are_found_by_their_whole_path_with_their_column_and_levels() {
        // add {path, deletionVector {storageType}, tags (map)}, metaData
        // {schemaString}, in a checkpoint's shape.
        let e = |n: &'static str, r: i64, c: i64| (n.into(), r, c);
        let elements = vec![
            e("schema", 0, 2),
            e("add", 1, 3),
            e("path", 1, 0),
            e("deletionVector", 1, 1),
            e("storageType", 0, 0),
            e("tags", 1, 1),
            e("key_value", 2, 2),
            e("key", 0, 0),
            e("value", 1, 0),
            e("metaData", 1, 1),
            e("schemaString", 1, 0),
        ];
        let paths: [&[&str]; 7] = [
            &["add", "path"],
            &["add", "deletionVector", "storageType"],
            &["metaData", "schemaString"],
            &["add", "tags", "key_value", "value"],
            &["add"],
            &["path"],
            &["add", "path", "more"],
        ];
        let found = nested_leaves(&elements, &paths, "t").unwrap();
        let got: Vec<_> = found
            .iter()
            .map(|l| l.map(|l| (l.index, l.max_def, l.max_rep)))
            .collect();
        assert_eq!(
            got,
            [
                Some((0, 2, 0)),
                Some((1, 2, 0)),
                Some((4, 2, 0)),
                Some((3, 4, 1)),
                None,
                None,
                None,
            ]
        );
    }
}
