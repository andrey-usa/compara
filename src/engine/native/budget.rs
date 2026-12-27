//! What `native` holds of a pair, counted before it stores a row.
//!
//! It keeps every row of both files, so a file's records and their text say
//! what that comes to. Under a stated budget both files are gone through for
//! them first, and each store is sized by them once
//! ([`crate::rowstore::RowStore::within`]): grown as the rows came, a buffer
//! doubled into up to twice what it held. A pair that does not fit is refused
//! there, with a budget that holds it. Nothing asked before a report's rows
//! were made: 200,000 rows a side were answered at `--memory 8M` holding
//! 121 MB.

use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use super::{Quoting, Scan};
use crate::alloc;
use crate::engine::Engine;
use crate::engine::room::{self, Base, List, ReportRoom, Unread};
use crate::error::{Error, Result};
use crate::memory;
use crate::options::Options;
use crate::rowstore::{self, Later, RowStore};

/// A file's records after its header, counted as the reader reads them.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct Counted {
    pub rows: u64,
    /// The text of the kept columns' cells.
    pub text: u64,
    /// The most text, and the most cells, of a record, the header's too.
    longest: u64,
    widest: u64,
}

/// The record being counted.
struct Counting<'k> {
    /// Which of the header's columns are stored.
    kept: &'k [bool],
    done: Counted,
    header: bool,
    /// Its cells so far, their text, that of the kept ones, and the last's.
    cells: u64,
    text: u64,
    stored: u64,
    cell: u64,
}

impl Counting<'_> {
    fn cell_ends(&mut self) {
        if self.kept.get(self.cells as usize) == Some(&true) {
            self.stored += self.cell;
        }
        self.cells += 1;
        self.text += std::mem::take(&mut self.cell);
    }

    fn record_ends(&mut self) {
        self.done.longest = self.done.longest.max(self.text);
        self.done.widest = self.done.widest.max(self.cells);
        if !std::mem::take(&mut self.header) {
            self.done.rows += 1;
            self.done.text += self.stored;
        }
        (self.cells, self.text, self.stored) = (0, 0, 0);
    }
}

const BOM: &[u8] = b"\xEF\xBB\xBF";

/// Whether these are the bytes of a letter whose small one takes a byte more:
/// U+0130, U+023A and U+023E are all there are.
fn grows(letter: [u8; 2]) -> bool {
    matches!(letter, [0xC4, 0xB0] | [0xC8, 0xBA | 0xBE])
}

impl Counted {
    /// Counts the records of `input`, whose cells are parted by `delimiter`,
    /// their text as `lower` case or as it is.
    fn of(
        mut input: impl Read,
        delimiter: u8,
        kept: &[bool],
        lower: bool,
    ) -> std::io::Result<Counted> {
        let mut scan = Scan::new(delimiter);
        let mut at = Counting {
            kept,
            done: Counted::default(),
            header: true,
            cells: 0,
            text: 0,
            stored: 0,
            cell: 0,
        };
        let mut buf = [0u8; 16 << 10];
        // The reader passes over a byte order mark, which would leave a quote
        // behind it inside a cell.
        let mut start = Vec::with_capacity(BOM.len());
        input
            .by_ref()
            .take(BOM.len() as u64)
            .read_to_end(&mut start)?;
        let start = if start == BOM { &[] } else { &start[..] };
        let mut input = start.chain(input);
        let mut last = 0;
        loop {
            let n = match input.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            for &c in &buf[..n] {
                // An empty line is no record, which the scan tells by what
                // it was told is written of this one.
                scan.ends = at.cells;
                let (of_cell, ends) = scan.byte(c, delimiter);
                at.cell += u64::from(of_cell) + u64::from(lower && grows([last, c]));
                last = c;
                if ends {
                    at.cell_ends();
                    if c == b'\n' || c == b'\r' {
                        at.record_ends();
                    }
                }
            }
        }
        // A last record with no line end.
        if scan.state != Quoting::Start || at.cells > 0 {
            at.cell_ends();
            at.record_ends();
        }
        Ok(at.done)
    }

    /// What the buffers of its reader's record hold: the text and the cells'
    /// ends, each doubled to, with the half it was moved from.
    fn record(&self) -> u64 {
        let ends = self.widest.next_power_of_two().saturating_mul(8);
        let text = self.longest.next_power_of_two();
        text.saturating_add(ends) / 2 * 3
    }
}

/// What the names of the files' columns hold, as many lists of them as there
/// are at once: each header's, twice more in the buffers its reader keeps it
/// in, and of the compared ones the two stores' and five of what was resolved
/// and tallied, and with an export its two headers. A column also has its
/// places in the files and its tallies.
fn names_held(headers: [&Vec<String>; 2], exporting: bool) -> u64 {
    let list = |header: &Vec<String>| {
        let of = |name: &String| size_of::<String>() as u64 + rowstore::block(name.len() as u64);
        header.iter().map(of).sum::<u64>()
    };
    let read = |header: &Vec<String>| {
        let text = header.iter().map(|name| name.len() as u64).sum::<u64>();
        let ends = (header.len() as u64).next_power_of_two() * 8;
        2 * (text.next_power_of_two() + ends)
    };
    let [a, b] = headers.map(list);
    let copies = if exporting { 10 } else { 7 };
    let columns = headers.map(|header| header.len() as u64);
    a + b
        + copies * a.min(b)
        + headers.map(read).iter().sum::<u64>()
        + 16 * (columns[0] + columns[1])
        + 96 * columns[0].min(columns[1])
}

/// The room both files' stores may take: what each was counted to hold, and
/// what the budget leaves for the rows of a repeated key.
pub(super) struct Room {
    counted: [Counted; 2],
    later: Arc<Later>,
}

impl Room {
    /// Sizes the store of file `side`.
    pub(super) fn size(&self, side: usize, store: &mut RowStore) {
        let Counted { rows, text, .. } = self.counted[side];
        store.within(rows as usize, text as usize, Arc::clone(&self.later));
    }
}

/// Counts both files where a budget is stated, and refuses a pair whose rows
/// it does not hold. `index` says where in each file's header the columns
/// stored are.
pub(super) fn room(
    paths: [&Path; 2],
    headers: [&Vec<String>; 2],
    index: &[Vec<Option<usize>>; 2],
    opt: &Options,
) -> Result<Option<Room>> {
    let Some(budget) = memory::stated(opt.memory) else {
        return Ok(None);
    };
    let at_once = opt.thread_budget() > 1;
    let count = |side: usize| {
        let mut kept = alloc::filled(false, headers[side].len(), alloc::COLUMN_LOOKUP)?;
        for &column in index[side].iter().flatten() {
            kept[column] = true;
        }
        let failed = |e| Error::new(format!("cannot read {}: {e}", paths[side].display()));
        let mut file = crate::source::open_input(paths[side]).map_err(failed)?;
        let delimiter = super::delimiter(&mut file, paths[side], opt)?;
        Counted::of(file, delimiter, &kept, opt.ignore_case).map_err(failed)
    };
    let of_b = || count(1);
    let counted = if at_once {
        std::thread::scope(|scope| {
            let b = crate::parallel::spawn(scope, &of_b);
            let a = count(0);
            let b = b.join();
            [
                a,
                b.unwrap_or_else(|_| Err(Error::new("counting the B file's rows panicked"))),
            ]
        })
    } else {
        [count(0), of_b()]
    };
    let [a, b] = counted;
    let counted = [a?, b?];
    let width = index[0].len() as u64;
    let sum = |of: &dyn Fn(&Counted) -> u64| {
        (counted.iter()).fold(0u64, |sum, side| sum.saturating_add(of(side)))
    };
    let rows = sum(&|side| side.rows);
    let input = |side: &Counted| memory::Input::Text {
        rows: side.rows,
        columns: width,
        bytes: side.text,
    };
    let names = names_held(headers, opt.export_dir.is_some());
    let base = |more: u64| {
        let held = sum(&|side| rowstore::stored(side.rows, side.text, width) + side.record());
        Base::of(rows, held.saturating_add(names).saturating_add(more))
            .planned(
                [input(&counted[0]), input(&counted[1])],
                Engine::Native,
                opt,
            )
            .joined(rowstore::joined(rows, opt.thread_budget()))
    };
    let threads = opt.thread_budget() as u64;
    let unread = opt.row_lists.then(|| {
        let few = |rows: u64| (rows / room::FEW).min((opt.max_rows as u64).saturating_add(1));
        let [a, b] = counted;
        // Its rows as the report's lists count them, `ends` bytes a cell.
        let list = |rows: u64, text: u64, longest: u64, ends: u64| List {
            rows: few(rows),
            row: text.saturating_add(width * ends + 8),
            longest: longest.saturating_add(width * ends + 8),
        };
        let text = |side: Counted| side.text / side.rows.max(1);
        let both = list(
            a.rows.min(b.rows),
            text(a).saturating_add(text(b)),
            a.longest.saturating_add(b.longest),
            20,
        );
        let [removed, added] = counted.map(|side| list(side.rows, text(side), side.longest, 4));
        let none = List::default();
        Unread {
            rows,
            every: 0,
            few: [(0, [both, none, none]), (0, [none, added, removed])],
        }
    });
    // Every row after its key's first is stored once more. How many those are
    // is known as they come, and all of them may be.
    let key = opt.key.len() as u64;
    let every = sum(&|side| {
        rowstore::later_most(side.rows, side.text, width).saturating_add(rowstore::listed_most(
            side.rows,
            side.text,
            key,
            opt.max_rows,
        ))
    });
    let least = |more: u64| {
        ReportRoom::before(opt, base(more), threads, 0).map_or(0, |room| {
            let floor = room.least(0, 0);
            room.named(opt, unread, floor).0
        })
    };
    let (once, repeated) = (least(0), least(every));
    let hint = |once: u64| {
        let once = Some((once, "no key is on two rows of a file".to_string()));
        // What a report lists of the rows is known once they are joined.
        let of = if opt.row_lists {
            room::budget_hint
        } else {
            room::budgets_hint
        };
        of(repeated, once, opt.memory.is_some())
    };
    let what = "every row of both files, their key indexes, and the program and its threads";
    let need = ReportRoom::floor(opt, base(0), threads, 0, "native", what, unread)
        .map_err(|e| e.with_hint(hint(once)))?;
    let said = format!(
        "comparing these files with the native engine needs up to {repeated} MB here ({what}, \
         and once more the rows of repeated keys, which are many), more than the {} budget",
        crate::source::human(budget)
    );
    let hint = hint(repeated);
    Ok(Some(Room {
        counted,
        later: Arc::new(Later::new(budget.saturating_sub(need), names, said, hint)),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the counting says of `text`, beside what the reader makes of it.
    fn both(text: &[u8], kept: &[bool], lower: bool) -> [Counted; 2] {
        let counted = Counted::of(text, b',', kept, lower).expect("counted");
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .flexible(true)
            .from_reader(text);
        let mut read = Counted::default();
        let records: Vec<_> = reader.records().map(|r| r.expect("a record")).collect();
        for (at, record) in records.iter().enumerate() {
            let cells = || record.iter().map(|cell| cell.to_string());
            read.longest = read.longest.max(cells().map(|c| c.len() as u64).sum());
            read.widest = read.widest.max(record.len() as u64);
            if at > 0 {
                read.rows += 1;
                let stored = cells().zip(kept).filter(|(_, kept)| **kept);
                let sized = |cell: String| if lower { cell.to_lowercase() } else { cell };
                read.text += stored.map(|(c, _)| sized(c).len() as u64).sum::<u64>();
            }
        }
        [counted, read]
    }

    #[test]
    fn the_records_counted_are_those_the_reader_reads() {
        let kept = [true, false, true];
        let headers = [
            "id,b,c\n",
            "\u{feff}\"id\nx\",b,c\r\n",
            "\n\r\n\"i,d\",b\"\",\"c\"\"\"\r",
        ];
        let rows = [
            "1,22,333\n",
            "1,22,333",
            "\n\n1,22,333\r\n\r\n",
            "\"1\n,\",\"2\"\"\",3\n\"\",,\n",
            ",,\n",
            "4\n",
            "4,",
            "1,2,3,4,5\n",
            "\"4\"x\"y,5\"6,7\r8,9,10\n",
            "\"\"",
            "",
        ];
        for header in headers {
            for first in rows {
                for second in rows {
                    let text = format!("{header}{first}{second}");
                    let [counted, read] = both(text.as_bytes(), &kept, false);
                    assert_eq!(counted, read, "{text:?}");
                }
            }
        }
    }

    #[test]
    fn no_letter_takes_more_in_lower_case_than_was_counted() {
        for letter in '\0'..=char::MAX {
            let mut raw = [0; 4];
            let raw = letter.encode_utf8(&mut raw).as_bytes();
            let more = raw.try_into().is_ok_and(grows);
            let lower: usize = letter.to_lowercase().map(char::len_utf8).sum();
            assert!(lower <= raw.len() + usize::from(more), "{letter:?}");
        }
        let text = "id\n\u{130}\u{23a}\u{23e}aA\n";
        let [counted, read] = both(text.as_bytes(), &[true], true);
        assert_eq!((counted.rows, counted.text), (read.rows, read.text));
    }
}
