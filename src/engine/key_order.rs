//! The order of an export's and a report's rows by their keys.

use std::cmp::Ordering;

use crate::error::{Error, Result};

/// A run of rows whose words tie is ordered by words of what follows in
/// their keys down to this many rows; fewer are compared key against key.
const FEW: usize = 8;

/// How many times over a run is ordered by words of what follows, at most:
/// keys made to split one row off at a time would be read as often as there
/// are rows. What still ties then is compared key against key.
const DEEPEST: usize = 16;

/// Rows in the order of their keys: per row, a word with its place among them
/// in the low `index` bits.
/// A place is the list a row is held in and, in the low `shift` bits, the row
/// it is there, so that finding a row's list is a shift and not a search.
#[derive(Debug)]
pub(crate) struct KeyOrder {
    words: Vec<u64>,
    /// The mask of a word's index bits.
    index: u64,
    shift: u32,
}

/// What [`KeyOrder::of`] orders the rows by: the key cell of a list's row and
/// a column, which of a word's bits are its place and which of those its row,
/// and how many columns.
struct Keys<F> {
    at: F,
    index: u64,
    shift: u32,
    key_size: usize,
}

/// The list and the row of the place `at`.
#[inline]
fn list_and_row(at: usize, shift: u32) -> (usize, usize) {
    (at >> shift, at & ((1 << shift) - 1))
}

impl KeyOrder {
    /// Orders the rows of lists read one after another, the first row of list
    /// `l` being row `starts[l]` of them all and the last of `starts` how many
    /// there are, by their keys, `key_at(list, row, column)`: an absent key
    /// last, rows with equal keys in the order they are read, which is
    /// `compare_keys`' order. `None` where they are in it already, as a file's
    /// rows often are: that takes a comparison a row, and stops at the first
    /// row out of order.
    ///
    /// Each row's word carries the eight bytes of its first key that follow
    /// what every first key starts with (gen-data's `ACC-00`), as much of them
    /// as the index leaves room for, big-endian, so a comparison of two words
    /// orders most rows as their keys would, in one instruction. The words are
    /// monotone in the key -- a key that sorts before another never has the
    /// greater word -- so the order is the one the keys alone give. Rows whose
    /// words tie are ordered the same way by what follows in their keys, or
    /// where they are few by comparing them. The sort of 200,000 rows by their
    /// keys compared in full was 0.41G instructions, on one thread.
    ///
    /// It holds eight bytes a row, all it asks the allocator for: `refusal`
    /// says what to return when there is no room for them.
    pub(crate) fn of<'k>(
        starts: &[usize],
        key_size: usize,
        key_at: impl Fn(usize, usize, usize) -> Option<&'k [u8]>,
        refusal: impl FnOnce(usize) -> Error,
    ) -> Result<Option<KeyOrder>> {
        let bits_of = |n: usize| usize::BITS - n.saturating_sub(1).leading_zeros();
        let lens = || starts.windows(2).map(|s| s[1] - s[0]);
        let (lists, rows) = (lens().count(), lens().sum::<usize>());
        let shift = bits_of(lens().max().unwrap_or(0)).max(1);
        let index = (1u64 << (shift + bits_of(lists))) - 1;
        let keys = Keys {
            at: key_at,
            index,
            shift,
            key_size,
        };
        let places = || {
            lens()
                .enumerate()
                .flat_map(|(list, rows)| (list << shift..).take(rows))
        };
        if places().is_sorted_by(|&p, &q| keys.compare(p, q, 0).is_lt()) {
            return Ok(None);
        }
        let mut words: Vec<u64> = Vec::new();
        words
            .try_reserve_exact(rows)
            .map_err(|_| refusal(rows.saturating_mul(size_of::<u64>())))?;
        words.extend(places().map(|place| place as u64));
        keys.order(&mut words, 0, DEEPEST);
        Ok(Some(KeyOrder {
            words,
            index,
            shift,
        }))
    }

    /// The row at `pos` in the order: its list, and which of its rows it is.
    #[inline]
    pub(crate) fn row(&self, pos: usize) -> (usize, usize) {
        list_and_row((self.words[pos] & self.index) as usize, self.shift)
    }

    /// The bytes it holds.
    pub(crate) fn held(&self) -> usize {
        self.words.capacity() * size_of::<u64>()
    }
}

impl<'k, F: Fn(usize, usize, usize) -> Option<&'k [u8]>> Keys<F> {
    /// The key cell of the row at `place` in column `col`.
    #[inline]
    fn cell(&self, place: usize, col: usize) -> Option<&'k [u8]> {
        let (list, row) = list_and_row(place, self.shift);
        (self.at)(list, row, col)
    }

    /// Orders the rows of `run`, which are in the order of their places and
    /// whose keys are equal in the columns before `col`.
    fn order(&self, run: &mut [u64], mut col: usize, deeper: usize) {
        if run.len() < 2 {
            return;
        }
        let index = self.index;
        let row = |word: u64| (word & index) as usize;
        // What every present cell starts with: its bytes tell no two apart.
        // A column whose cells are all equal tells no rows apart at all.
        let shared = loop {
            if col == self.key_size {
                return;
            }
            let first = self.cell(row(run[0]), col);
            let mut shared = first;
            let mut same = true;
            for &word in &run[1..] {
                let cell = self.cell(row(word), col);
                same = same && cell == first;
                shared = match (shared, cell) {
                    (Some(s), Some(c)) => {
                        let alike = s.iter().zip(c).take_while(|(x, y)| x == y).count();
                        Some(&s[..alike])
                    }
                    (one, other) => one.or(other),
                };
            }
            if !same {
                break shared.map_or(0, <[u8]>::len);
            }
            col += 1;
        };
        for word in run.iter_mut() {
            let lead = match self.cell(row(*word), col) {
                // Past every present cell's word, and tied with the greatest,
                // which the keys then order.
                None => u64::MAX,
                Some(cell) => {
                    let mut lead = [0u8; 8];
                    let tail = &cell[shared..];
                    let n = tail.len().min(8);
                    lead[..n].copy_from_slice(&tail[..n]);
                    u64::from_be_bytes(lead)
                }
            };
            *word = (lead & !index) | (*word & index);
        }
        // In place, without `sort_by`'s unchecked scratch copy of every word
        // (see `alloc::stable_order`); the index makes every word distinct.
        run.sort_unstable();
        let all = run.len();
        for tied in run.chunk_by_mut(|x, y| (x ^ y) & !index == 0) {
            if tied.len() == 1 {
                continue;
            }
            // Words that told none apart would tell none apart again: a cell
            // of zero bytes past the end of another, or no cell and `0xff`s.
            if tied.len() < FEW || tied.len() == all || deeper == 0 {
                tied.sort_unstable_by(|&x, &y| self.compare(row(x), row(y), col));
            } else {
                self.order(tied, col, deeper - 1);
            }
        }
    }

    /// The row at place `p` against the one at `q` by their key cells from
    /// `col` on, an absent cell last, then by place.
    fn compare(&self, p: usize, q: usize, col: usize) -> Ordering {
        for col in col..self.key_size {
            let ord = match (self.cell(p, col), self.cell(q, col)) {
                (None, None) => continue,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (Some(x), Some(y)) => x.cmp(y),
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        p.cmp(&q)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Key = Vec<Option<Vec<u8>>>;

    /// The order every key compared in full gives, by a stable sort: an absent
    /// cell last, equal keys in row order.
    fn by_keys(keys: &[Key]) -> Vec<usize> {
        let mut order: Vec<usize> = (0..keys.len()).collect();
        order.sort_by(|&p, &q| {
            let cells = keys[p].iter().zip(&keys[q]);
            cells.fold(Ordering::Equal, |ord, (x, y)| {
                ord.then_with(|| match (x, y) {
                    (Some(x), Some(y)) => x.cmp(y),
                    (x, y) => x.is_none().cmp(&y.is_none()),
                })
            })
        });
        order
    }

    /// Holds [`KeyOrder`] to [`by_keys`] on `keys` as they are, sorted, and
    /// reversed.
    fn check(mut keys: Vec<Key>, what: &str) {
        for given in ["as made", "sorted", "reversed"] {
            match given {
                "sorted" => keys = by_keys(&keys).iter().map(|&r| keys[r].clone()).collect(),
                "reversed" => keys.reverse(),
                _ => {}
            }
            let width = keys.first().map_or(1, Vec::len);
            let n = keys.len();
            let want = by_keys(&keys);
            // In one list, and in lists as long as each other, with none in
            // the first or the last, and of one row beside many.
            for starts in [
                vec![0, n],
                vec![0, n.div_ceil(3), (2 * n).div_ceil(3), n],
                vec![0, 0, n / 2, n / 2, n - n.min(1), n, n],
            ] {
                let at = |l: usize, r: usize, c: usize| {
                    assert!(r < starts[l + 1] - starts[l], "row {r} of list {l}");
                    keys[starts[l] + r][c].as_deref()
                };
                let refusal = |_| Error::new("no room");
                let order = KeyOrder::of(&starts, width, at, refusal).unwrap();
                let row = |pos| {
                    order.as_ref().map_or(pos, |order| {
                        let (list, row) = order.row(pos);
                        starts[list] + row
                    })
                };
                let rows: Vec<usize> = (0..n).map(row).collect();
                assert_eq!(rows, want, "{what}, {given}, {starts:?}");
                assert_eq!(order.is_none(), rows.is_sorted(), "{what}, {given}");
            }
        }
    }

    #[test]
    fn the_words_order_rows_as_their_keys_do() {
        // Keys that share long starts, end in zero bytes, run past the
        // word, repeat, are empty or absent, in one to three columns, at
        // row counts that leave the index one bit and many. The starts are
        // one for every row, or one of a few, so that many rows tie on them.
        let alphabet: &[&[u8]] = &[
            b"",
            b"\0",
            b"a",
            b"ab",
            b"ACC-0000",
            b"\xff",
            b"z",
            b"\xff\xff",
        ];
        let starts: [&[&[u8]]; 5] = [
            &[b""],
            &[b"ACC-00"],
            &[b"same start, longer than a word: "],
            &[b"north, ", b"south, ", b"south-east, "],
            &[
                b"\0\0\0\0\0\0\0\0\0",
                b"\0",
                b"\xff\xff\xff\xff\xff\xff\xff\xff\xff",
            ],
        ];
        let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
        let mut next = |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        for rows in [0, 1, 2, 3, 5, 64, 1000, 5000] {
            for width in [1, 2, 3] {
                for starts in starts {
                    for pieces in [1, 4, 9] {
                        let mut cell = || {
                            (next(9) > 0).then(|| {
                                let mut k = starts[next(starts.len())].to_vec();
                                for _ in 0..next(pieces) {
                                    k.extend_from_slice(alphabet[next(alphabet.len())]);
                                }
                                k
                            })
                        };
                        let keys = (0..rows)
                            .map(|_| (0..width).map(|_| cell()).collect())
                            .collect();
                        check(
                            keys,
                            &format!("{rows} rows, {width} columns, {starts:?}, {pieces}"),
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn columns_equal_in_every_row_are_passed_over() {
        // A first column of few values or none at all, and a last one that
        // alone tells the rows apart.
        for first in [
            vec![None],
            vec![Some(&b"x"[..])],
            vec![None, Some(b""), Some(b"west")],
        ] {
            let keys = (0..3000usize)
                .map(|r| {
                    let id = format!("{:07}", r * 7919 % 3001);
                    let first = first[r % first.len()].map(<[u8]>::to_vec);
                    vec![
                        first,
                        Some(b"the same".to_vec()),
                        None,
                        Some(id.into_bytes()),
                    ]
                })
                .collect();
            check(keys, &format!("{first:?}"));
        }
    }

    #[test]
    fn keys_that_split_a_row_off_at_a_time_are_compared() {
        // Every word tells the shortest key from the others and no more, for
        // more rows than the words are made again.
        let keys = (0..400usize)
            .map(|r| vec![Some([vec![b'a'; r * 7 % 400 * 8], vec![b'b']].concat())])
            .collect();
        check(keys, "a row at a time");
    }
}
