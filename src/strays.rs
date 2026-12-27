//! Two faults of a CSV's text that would move its rows without a word: a quote
//! that is never closed, and a carriage return that ends no line. Every engine
//! refuses both, with the line, in the same words.
//!
//! A quote never closed makes one value of every row after it. In a directory
//! read as one file the next part's first quote would close it, so a part's
//! end is looked at as the file's own is.
//!
//! A carriage return outside quotes with no line feed after it, in a file whose
//! header ends in one, is read in three ways: Python's `csv` and pandas end the
//! row there, Polars drops the byte, DuckDB refuses the file. A file whose
//! header ends in a carriage return alone ends all its lines so, and is read.

use std::path::Path;

use crate::Error;

/// Where in a row a byte stands, by the `csv` crate's rules: a quote opens a
/// value only as its first byte, and a quote inside quotes closes it unless
/// another follows.
#[derive(Clone, Copy, PartialEq)]
enum Place {
    Start,
    Plain,
    Quoted,
    /// After a quote inside quotes.
    Closed,
}

/// A walk of a row's bytes from its start, in as many pieces as it is read in.
pub(crate) struct Walk {
    delimiter: u8,
    place: Place,
    /// The offset of the next byte, and of the quote opened last.
    at: u64,
    opened: u64,
    /// Whether the last byte was a carriage return outside quotes, and the
    /// first such with a byte after it that is no line feed.
    returned: bool,
    alone: Option<u64>,
}

impl Walk {
    /// A walk from `at`, a row's start or an empty line before it.
    pub(crate) fn new(delimiter: u8, at: u64) -> Self {
        Walk {
            delimiter,
            place: Place::Start,
            at,
            opened: 0,
            returned: false,
            alone: None,
        }
    }

    pub(crate) fn feed(&mut self, bytes: &[u8]) {
        for &b in bytes {
            if self.returned && b != b'\n' && self.alone.is_none() {
                self.alone = Some(self.at - 1);
            }
            self.returned = b == b'\r' && self.place != Place::Quoted;
            self.place = match (self.place, b) {
                (Place::Quoted, b'"') => Place::Closed,
                (Place::Quoted, _) | (Place::Closed, b'"') => Place::Quoted,
                (Place::Start, b'"') => {
                    self.opened = self.at;
                    Place::Quoted
                }
                (_, b'\n' | b'\r') => Place::Start,
                (_, b) if b == self.delimiter => Place::Start,
                _ => Place::Plain,
            };
            self.at += 1;
        }
    }

    /// Where the quote opened that the walk ends inside.
    pub(crate) fn open(&self) -> Option<u64> {
        (self.place == Place::Quoted).then_some(self.opened)
    }

    /// The first carriage return outside quotes that no line feed follows. One
    /// that is the walk's last byte is not told.
    pub(crate) fn alone(&self) -> Option<u64> {
        self.alone
    }
}

/// What is said of a quote never closed, on line `line` of `path`.
pub(crate) fn open_quote(path: &Path, line: usize) -> Error {
    Error::input(format!(
        "{}: line {line} opens a quote that is never closed, so the rows after it would be read \
         as one value: close it, or put a value that holds a quote in quotes and double that \
         quote (\"5\"\" pipe\")",
        path.display()
    ))
}

/// What is said of a carriage return that ends no line, on line `line` of `path`.
pub(crate) fn lone_return(path: &Path, line: usize) -> Error {
    Error::input(format!(
        "{}: line {line} has a carriage return outside quotes with no line feed after it, where \
         some programs end the row and some drop the character: put the value in quotes, or take \
         the carriage returns out (tr -d '\\r' < file > copy)",
        path.display()
    ))
}
