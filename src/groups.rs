//! The rows of a repeated key, compared as a group.
//!
//! A key met more than once in a file names no row, so its rows are compared
//! together: a key's rows in the two files are the same if they can be paired
//! off, one to one with none left, each pair equal on the compared columns
//! under the options. Their order never counts.
//!
//! An engine says how it reads its rows ([`Rows`]); [`settle`] tells one
//! group. Its answer turns on the rows alone, not on the engine, the threads
//! or the machine: every engine shows the same pair of a group that differs.

use crate::alloc;
use crate::error::{Error, Result};

/// What a refusal says the room was for.
pub(crate) const ROWS: &str = "the list of a repeated key's rows";

/// The two files' rows, as an engine holds them.
pub(crate) trait Rows {
    /// Whether A's row `a` and B's row `b` agree in every compared column: the
    /// test the engine's join makes.
    fn same(&mut self, a: u32, b: u32) -> bool;

    /// A hash of a row's compared cells that is the same for every two rows
    /// that are [`Rows::same`]. Rows that are not may share it too: a cell a
    /// tolerance applies to adds nothing but that.
    fn hash(&mut self, of_a: bool, row: u32) -> u64;

    /// Whether equality carries over: two rows of A that are the same as one
    /// of B are the same as all the others that it is the same as. Not under
    /// a tolerance.
    fn carries(&self) -> bool;

    /// The most two numbers may be apart; 0 for none.
    fn tolerance(&self) -> f64;

    /// The row's number in each compared column, where it has one the
    /// tolerance applies to, into `out`, which is empty.
    fn numbers(&mut self, of_a: bool, row: u32, out: &mut Vec<Option<f64>>) -> Result<()>;

    /// Told of rows of a long group that are read next, at most [`SOON`] of A or
    /// of B, for an engine that can start to fetch them all before it reads the
    /// first.
    fn soon(&mut self, _of_a: bool, _rows: &[u32]) {}

    /// Half the hash ([`half`]) of each of `rows`, at most [`SOON`], where the engine
    /// has noted them: 0 for one that it did not. `false` where it noted none.
    fn noted(&mut self, _of_a: bool, _rows: &[u32], _halves: &mut [u32]) -> bool {
        false
    }

    /// Told before the group's own lists take `bytes` in all, for an engine
    /// that counts them: an error stops there.
    fn holds(&mut self, _bytes: u64) -> Result<()> {
        Ok(())
    }
}

/// The rows of a file that [`Rows::soon`] is told of at once: more than a CPU
/// waits for at once, few enough to stay in its nearest cache. A list no longer
/// than this is not told of: its engine knows its rows when it lists them.
pub(crate) const SOON: usize = 32;

/// What became of a group. Rows are given by their place in the lists asked of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Settled {
    Same,
    /// The first row of each file that is left once equal rows are paired off,
    /// where one is.
    Differs(Option<usize>, Option<usize>),
    /// Neither shown within the comparisons a group may take ([`EACH`]).
    Undecided,
}

impl Settled {
    /// The rows a report shows of a group that differs: of each file the
    /// first that is left, or its first where none is. `None` for one that
    /// is the same. `key` is asked only for the refusal's words.
    pub(crate) fn pair(
        self,
        a: &[u32],
        b: &[u32],
        key: impl FnOnce() -> String,
    ) -> Result<Option<(u32, u32)>> {
        match self {
            Settled::Same => Ok(None),
            Settled::Differs(x, y) => Ok(Some((a[x.unwrap_or(0)], b[y.unwrap_or(0)]))),
            Settled::Undecided => Err(Error::input(format!(
                "the {} rows of A and {} of B with the key {} are too many and too alike to be \
                 paired off within --tolerance: give --key a column more that tells them apart, \
                 or compare without --tolerance",
                a.len(),
                b.len(),
                key()
            ))),
        }
    }
}

/// A key's values as a refusal names them, cut where they are long.
pub(crate) fn named<'a>(cells: impl Iterator<Item = Option<&'a str>>) -> String {
    let mut out = String::new();
    for cell in cells {
        if !out.is_empty() {
            out.push_str(", ");
        }
        let cell = cell.unwrap_or("");
        out.push('"');
        out.extend(cell.chars().take(40));
        out.push_str(if cell.chars().nth(40).is_some() {
            "…\""
        } else {
            "\""
        });
    }
    out
}

/// The comparisons that rows of one hash may take to be paired under a
/// tolerance, for each of them. A count and not a time, so that every machine
/// gives the same answer; in step with the rows, so that a run's time is too.
pub(crate) const EACH: u64 = 4096;

/// The comparisons that rows of one hash may take in all, however many they
/// are: past 16,384 rows less for each, or a key repeated a million times
/// over could take an hour to be called undecided.
const MOST: u64 = 1 << 26;

/// Compares a key's rows, `a` in the one file and `b` in the other, each in
/// file order.
pub(crate) fn settle(rows: &mut impl Rows, a: &[u32], b: &[u32]) -> Result<Settled> {
    settle_within(EACH, rows, a, b)
}

fn settle_within(each: u64, rows: &mut impl Rows, a: &[u32], b: &[u32]) -> Result<Settled> {
    // Most groups are the same rows in the same order, and end here.
    let mut equal = 0;
    for (x, y) in a.chunks(SOON).zip(b.chunks(SOON)) {
        for (of_a, list, next) in [(true, a, x), (false, b, y)] {
            if list.len() > SOON {
                rows.soon(of_a, next);
            }
        }
        let pairs = x.iter().zip(y);
        let same = pairs.take_while(|&(&x, &y)| rows.same(x, y)).count();
        equal += same;
        if same < SOON {
            break;
        }
    }
    if equal == a.len() && equal == b.len() {
        return Ok(Settled::Same);
    }
    // Rows that met their equal need not be looked at again, unless another
    // pairing could have used them better.
    let from = if rows.carries() { equal } else { 0 };
    let rest = [a.len() - from, b.len() - from];
    // Then one file has the other's rows, and more of them from here on.
    if rest.contains(&0) {
        let more = |list: &[u32]| (from < list.len()).then_some(from);
        return Ok(Settled::Differs(more(a), more(b)));
    }
    if rows.carries() {
        if rest[0].saturating_mul(rest[1]) <= FEW {
            return Ok(settle_few(rows, a, b, from));
        }
        if let Some(settled) = first_left(rows, a, b, from)? {
            return Ok(settled);
        }
    }
    let mut left = [None, None];
    let proved = pair_off(each, rows, (a, b), from, |of_a, at| {
        let least = &mut left[usize::from(!of_a)];
        *least = Some(least.map_or(at, |was: usize| was.min(at)));
        Ok(())
    })?;
    // One hash proved different settles the group, whatever the others are.
    Ok(match left {
        [None, None] if !proved => Settled::Undecided,
        [None, None] => Settled::Same,
        [x, y] => Settled::Differs(x, y),
    })
}

/// The pairs of rows that are compared one by one rather than by their hashes:
/// a key's two rows the other way round in the other file are told by three
/// comparisons, where the hashes alone read all four rows.
const FEW: usize = 4;

/// [`settle`] for a group with no more than [`FEW`] pairs of rows from `from`
/// on, of which the first is known to differ: each row of A with the first of
/// B's that is the same and still free. Only where equality carries over.
fn settle_few(rows: &mut impl Rows, a: &[u32], b: &[u32], from: usize) -> Settled {
    let (a, b) = (&a[from..], &b[from..]);
    let mut paired = [false; FEW];
    let mut left = None;
    for (i, &x) in a.iter().enumerate() {
        let free = (0..b.len()).find(|&j| !paired[j] && (i, j) != (0, 0) && rows.same(x, b[j]));
        match free {
            Some(j) => paired[j] = true,
            None => left = left.or(Some(from + i)),
        }
    }
    match (left, (0..b.len()).find(|&j| !paired[j])) {
        (None, None) => Settled::Same,
        (x, y) => Settled::Differs(x, y.map(|j| from + j)),
    }
}

/// A row of the shorter list as [`first_left`] finds it.
#[derive(Clone, Copy)]
struct Listed {
    /// Half of its hash ([`half`]).
    hash: u32,
    /// One more than the place of the next row that is looked for where this one
    /// is, and 0 after the last; once it has a partner, [`PAIRED`] and the
    /// partner's place.
    next: u32,
}

/// The mark of a row with a partner.
const PAIRED: u32 = 1 << 31;

/// [`settle`] for a group of any length, of which the rows from `from` on are
/// left, where equality carries over. `None` where that turns on two rows that
/// differ and share half a hash: [`pair_off`] tells those apart.
///
/// The shorter list's rows are found by their hashes, and the longer's looked up
/// in file order, each of which takes the first that is still free: one step a
/// row, and of rows that are all the same the last ones are left. A row that
/// finds no hash like its own has no partner, whatever the others are; that each
/// row before it has one is then seen by comparing those, and no others.
fn first_left(rows: &mut impl Rows, a: &[u32], b: &[u32], from: usize) -> Result<Option<Settled>> {
    let (a, b) = (&a[from..], &b[from..]);
    let of_a = a.len() <= b.len();
    let (list, other) = if of_a { (a, b) } else { (b, a) };
    if other.len() >= PAIRED as usize {
        return Ok(None);
    }
    // At most 16 bytes for each row of the shorter list: no more than `pair_off`
    // takes, which may have to follow.
    rows.holds(hashed_bytes(a.len() + b.len()))?;
    let mut listed: Vec<Listed> = alloc::sized(list.len(), ROWS)?;
    // Whether the rows were told without a look at them, those compared below too.
    let mut unread = false;
    for next in list.chunks(SOON) {
        let (hashes, noted) = halves(rows, of_a, next, list.len());
        unread |= noted;
        listed.extend(
            hashes[..next.len()]
                .iter()
                .map(|&hash| Listed { hash, next: 0 }),
        );
    }
    let mut heads = alloc::filled(0u32, list.len().next_power_of_two(), ROWS)?;
    let mask = heads.len() - 1;
    for (at, row) in listed.iter_mut().enumerate().rev() {
        let head = &mut heads[row.hash as usize & mask];
        row.next = std::mem::replace(head, at as u32 + 1);
    }

    let mut other_left = None;
    for (chunk, next) in other.chunks(SOON).enumerate() {
        let (hashes, noted) = halves(rows, !of_a, next, other.len());
        unread |= noted;
        for (i, &hash) in hashes[..next.len()].iter().enumerate() {
            let at = chunk * SOON + i;
            let head = &mut heads[hash as usize & mask];
            let (mut before, mut found) = (None, *head);
            while found != 0 && listed[found as usize - 1].hash != hash {
                before = Some(found as usize - 1);
                found = listed[found as usize - 1].next;
            }
            if found == 0 {
                other_left = other_left.or(Some(at));
                continue;
            }
            let after = std::mem::replace(&mut listed[found as usize - 1].next, PAIRED | at as u32);
            match before {
                None => *head = after,
                Some(before) => listed[before].next = after,
            }
        }
    }

    let list_left = listed.iter().position(|row| row.next < PAIRED);
    let [until, until_other] = [list_left, other_left].map(|left| left.unwrap_or(usize::MAX));
    for (chunk, next) in listed.chunks(SOON).enumerate() {
        let (mut pairs, mut n) = ([[0; SOON]; 2], 0);
        for (i, row) in next.iter().enumerate() {
            let at = chunk * SOON + i;
            let partner = (row.next & !PAIRED) as usize;
            if row.next >= PAIRED && (at < until || partner < until_other) {
                (pairs[usize::from(!of_a)][n], pairs[usize::from(of_a)][n]) =
                    (list[at], other[partner]);
                n += 1;
            }
        }
        let [x, y] = pairs.each_ref().map(|rows| &rows[..n]);
        if unread {
            rows.soon(true, x);
            rows.soon(false, y);
        }
        if !x.iter().zip(y).all(|(&x, &y)| rows.same(x, y)) {
            return Ok(None);
        }
    }
    let [list_left, other_left] = [list_left, other_left].map(|left| left.map(|at| from + at));
    Ok(Some(match (list_left, other_left) {
        (None, None) => Settled::Same,
        (x, y) if of_a => Settled::Differs(x, y),
        (y, x) => Settled::Differs(x, y),
    }))
}

/// Half a hash is enough: two rows that differ and share it are told apart as any
/// are.
pub(crate) fn half(hash: u64) -> u32 {
    ((hash ^ (hash << 32)) >> 32) as u32
}

/// [`half`] the hash of each of `next`, rows of a group of `len`, and whether the
/// engine had them without reading the rows.
fn halves(rows: &mut impl Rows, of_a: bool, next: &[u32], len: usize) -> ([u32; SOON], bool) {
    let mut halves = [0; SOON];
    let noted = rows.noted(of_a, next, &mut halves[..next.len()]);
    let (mut unknown, mut n) = ([0; SOON], 0);
    for (at, _) in halves[..next.len()]
        .iter()
        .enumerate()
        .filter(|&(_, &half)| half == 0)
    {
        unknown[n] = at;
        n += 1;
    }
    let unknown = &unknown[..n];
    if len > SOON && n > 0 {
        let mut ahead = [0; SOON];
        unknown
            .iter()
            .zip(&mut ahead)
            .for_each(|(&at, row)| *row = next[at]);
        rows.soon(of_a, &ahead[..n]);
    }
    for &at in unknown {
        halves[at] = half(rows.hash(of_a, next[at]));
    }
    (halves, noted && n < next.len())
}

/// Pairs equal rows of `a` and `b` off, those before `from` apart, and gives
/// `left` the place of each row that has no partner, A's or B's. Of rows that
/// are all the same the last ones are left. Whether that was shown for all of
/// them within the comparisons a group may take: a row that it was not shown
/// for is not given.
pub(crate) fn pair_off(
    each: u64,
    rows: &mut impl Rows,
    (a, b): (&[u32], &[u32]),
    from: usize,
    mut left: impl FnMut(bool, usize) -> Result<()>,
) -> Result<bool> {
    let n = a.len() + b.len() - 2 * from;
    let held = (HASHED * n) as u64;
    rows.holds(hashed_bytes(n))?;
    let ha = hashed(rows, true, a, from)?;
    let hb = hashed(rows, false, b, from)?;
    let mut proved = true;
    let (mut i, mut j) = (0, 0);
    while i < ha.len() || j < hb.len() {
        let hash = match (ha.get(i), hb.get(j)) {
            (Some(&x), Some(&y)) => hash_of(x.min(y)),
            (Some(&x), None) | (None, Some(&x)) => hash_of(x),
            (None, None) => break,
        };
        let class = |list: &[u64], from: usize| {
            from + list[from..]
                .iter()
                .take_while(|&&r| hash_of(r) == hash)
                .count()
        };
        let (to_i, to_j) = (class(&ha, i), class(&hb, j));
        let (ca, cb) = ((a, &ha[i..to_i]), (b, &hb[j..to_j]));
        proved &= pair_class(each, held, rows, ca, cb, &mut left)?;
        (i, j) = (to_i, to_j);
    }
    Ok(proved)
}

/// The rows of `list` from `from` on by hash, those of one hash in file order:
/// each a word, [`half`] of its hash over its place in `list`.
fn hashed(rows: &mut impl Rows, of_a: bool, list: &[u32], from: usize) -> Result<Vec<u64>> {
    let mut out = alloc::sized(list.len() - from, ROWS)?;
    for next in list[from..].chunks(SOON) {
        let (hashes, _) = halves(rows, of_a, next, list.len());
        for &hash in &hashes[..next.len()] {
            out.push(u64::from(hash) << 32 | (from + out.len()) as u64);
        }
    }
    out.sort_unstable();
    Ok(out)
}

/// The hash of a row [`hashed`] gave.
fn hash_of(row: u64) -> u32 {
    (row >> 32) as u32
}

/// Its place in the group.
fn place_of(row: u64) -> usize {
    row as u32 as usize
}

/// One file's rows of a class: the group's rows, and the class's as
/// [`hashed`] gave them.
type Class<'a> = (&'a [u32], &'a [u64]);

/// [`pair_off`] for the rows of one hash.
fn pair_class(
    each: u64,
    held: u64,
    rows: &mut impl Rows,
    (a, ca): Class,
    (b, cb): Class,
    left: &mut impl FnMut(bool, usize) -> Result<()>,
) -> Result<bool> {
    let paired = ca.len().min(cb.len());
    // One hash is nearly always one row, over and over.
    if paired == 0
        || rows.carries()
            && ca
                .iter()
                .zip(cb)
                .all(|(&x, &y)| rows.same(a[place_of(x)], b[place_of(y)]))
    {
        for (of_a, class) in [(true, ca), (false, cb)] {
            for &row in &class[paired..] {
                left(of_a, place_of(row))?;
            }
        }
        return Ok(true);
    }
    rows.holds(held + Matching::bytes(ca.len(), cb.len()))?;
    let mut matching = Matching::of(rows, (a, ca), (b, cb))?;
    matching.left = each.saturating_mul((ca.len() + cb.len()) as u64).min(MOST);
    matching.solve(rows, left)
}

/// No row.
const NONE: u32 = u32::MAX;

/// A row of a class, by the number its candidates are looked for by.
#[derive(Clone, Copy)]
struct Placed {
    number: f64,
    /// The row's place in its group, and the row.
    at: u32,
    row: u32,
}

/// The most pairs of equal rows a class has, found by augmenting paths.
///
/// Under a tolerance the i-th row in order need not be the partner of the
/// i-th, nor equal rows each other's: with a tolerance of 1, `0, 1` and `1, 2`
/// pair off as 0-1 and 1-2, and not if 1-1 is taken first. Rows lie in the
/// order of the number column that spreads the widest, so a row's candidates
/// lie together.
struct Matching {
    a: Vec<Placed>,
    b: Vec<Placed>,
    mate_a: Vec<u32>,
    mate_b: Vec<u32>,
    /// For each of B's rows the next that has no mate, itself if it has none,
    /// through others ([`Matching::free`]).
    next: Vec<u32>,
    tolerance: f64,
    /// The comparisons left ([`EACH`]).
    left: u64,
}

/// The bytes a row takes in the list of hashes a group is compared by
/// ([`hashed`]).
pub(crate) const HASHED: usize = size_of::<u64>();

/// What a class of a few rows takes to be paired, counted before any is met.
/// Two rows that differ and share half a hash make one, and whether two do goes
/// by the run's own keys ([`crate::keyhash::keys`]): counted as it comes, the
/// same files under the same budget would be told another figure in each run.
const MET_BY_CHANCE: u64 = Matching::bytes(8, 8);

/// What [`pair_off`] takes of `n` rows in both files together that their hashes
/// tell apart.
pub(crate) fn hashed_bytes(n: usize) -> u64 {
    (HASHED * n) as u64 + MET_BY_CHANCE
}

/// The most that rows which are not told apart by their hashes take to be
/// paired, `n` of them in both files together.
pub(crate) fn matching_bytes(n: usize) -> u64 {
    Matching::bytes(0, n)
}

impl Matching {
    /// What one of `n` rows and `m` takes: each row placed, its mate, B's next
    /// free ones, and the lists of [`Matching::augment`].
    const fn bytes(n: usize, m: usize) -> u64 {
        ((n + m) * (size_of::<Placed>() + 8) + m * 8) as u64
    }

    fn of(rows: &mut impl Rows, (a, ca): Class, (b, cb): Class) -> Result<Matching> {
        let column = widest(rows, [(a, ca), (b, cb)])?;
        let mut cells = Vec::new();
        let mut placed = |of_a: bool, list: &[u32], class: &[u64]| -> Result<Vec<Placed>> {
            let mut out: Vec<Placed> = alloc::sized(class.len(), ROWS)?;
            for &hashed in class {
                let at = place_of(hashed);
                let row = list[at];
                let mut number = 0.0;
                if let Some(column) = column {
                    cells.clear();
                    rows.numbers(of_a, row, &mut cells)?;
                    number = cells[column].unwrap_or(0.0);
                }
                let at = at as u32;
                out.push(Placed { number, at, row });
            }
            out.sort_unstable_by(|x, y| x.number.total_cmp(&y.number).then(x.at.cmp(&y.at)));
            Ok(out)
        };
        let (a, b) = (placed(true, a, ca)?, placed(false, b, cb)?);
        let mut next = alloc::sized(b.len() + 1, ROWS)?;
        next.extend(0..=b.len() as u32);
        Ok(Matching {
            mate_a: alloc::filled(NONE, a.len(), ROWS)?,
            mate_b: alloc::filled(NONE, b.len(), ROWS)?,
            next,
            tolerance: rows.tolerance(),
            left: u64::MAX,
            a,
            b,
        })
    }

    /// B's rows whose number is no further from that of A's row `i` than the
    /// tolerance: told as the cells are, so that rounding leaves none out.
    fn window(&self, i: usize) -> std::ops::Range<usize> {
        let x = self.a[i].number;
        let apart = |y: &Placed| (x - y.number).abs() > self.tolerance;
        let from = self.b.partition_point(|y| y.number < x && apart(y));
        let to = from + self.b[from..].partition_point(|y| y.number <= x || !apart(y));
        from..to
    }

    /// B's first row from `j` on that has no mate, or one past its last.
    fn free(&mut self, mut j: usize) -> usize {
        while self.next[j] as usize != j {
            let on = self.next[self.next[j] as usize];
            self.next[j] = on;
            j = on as usize;
        }
        j
    }

    /// Whether A's row `i` and B's row `j` are the same, off the limit.
    fn same(&mut self, rows: &mut impl Rows, i: usize, j: usize) -> bool {
        self.left = self.left.saturating_sub(1);
        rows.same(self.a[i].row, self.b[j].row)
    }

    fn pair(&mut self, i: usize, j: usize) {
        self.mate_a[i] = j as u32;
        self.mate_b[j] = i as u32;
        self.next[j] = j as u32 + 1;
    }

    fn solve(
        mut self,
        rows: &mut impl Rows,
        left: &mut impl FnMut(bool, usize) -> Result<()>,
    ) -> Result<bool> {
        // Each of A's rows with the first of B's still free. With one number
        // column that is the most pairs there are.
        for i in 0..self.a.len() {
            let window = self.window(i);
            let mut j = self.free(window.start);
            while j < window.end && self.left > 0 {
                if self.same(rows, i, j) {
                    self.pair(i, j);
                    break;
                }
                j = self.free(j + 1);
            }
        }
        let paired = self.mate_a.iter().filter(|&&m| m != NONE).count();
        let proved = paired == self.a.len().min(self.b.len()) || self.augment(rows)?;
        // Of two sides that are not as long, one has a row left whatever the
        // pairing is.
        if !proved && self.a.len() == self.b.len() {
            return Ok(false);
        }
        for (of_a, side, mates) in [
            (true, &self.a, &self.mate_a),
            (false, &self.b, &self.mate_b),
        ] {
            for (row, _) in side.iter().zip(mates).filter(|(_, mate)| **mate == NONE) {
                left(of_a, row.at as usize)?;
            }
        }
        Ok(true)
    }

    /// Looks for a way to pair each of A's rows left by moving others. Says
    /// whether that shows which rows are left: not where the limit was
    /// reached with no row of A's known to be left.
    fn augment(&mut self, rows: &mut impl Rows) -> Result<bool> {
        // By which of A's rows each of B's was reached. What a search that
        // finds no way has reached leads to no free row, then or later, so it
        // stays marked: all such searches together look at a pair once.
        let mut reached = alloc::filled(NONE, self.b.len(), ROWS)?;
        let mut queue: Vec<u32> = alloc::sized(self.a.len(), ROWS)?;
        let mut touched: Vec<u32> = alloc::sized(self.b.len(), ROWS)?;
        let mut left = false;
        for root in 0..self.a.len() {
            if self.mate_a[root] != NONE {
                continue;
            }
            queue.clear();
            touched.clear();
            queue.push(root as u32);
            let mut found = None;
            let mut head = 0;
            'search: while let Some(&i) = queue.get(head) {
                head += 1;
                for j in self.window(i as usize) {
                    if reached[j] != NONE {
                        continue;
                    }
                    if self.left == 0 {
                        return Ok(left);
                    }
                    if !self.same(rows, i as usize, j) {
                        continue;
                    }
                    reached[j] = i;
                    touched.push(j as u32);
                    match self.mate_b[j] {
                        NONE => {
                            found = Some(j);
                            break 'search;
                        }
                        mate => queue.push(mate),
                    }
                }
            }
            let Some(mut j) = found else {
                left = true;
                continue;
            };
            // Back along the path, each row to the one that reached it.
            loop {
                let i = reached[j] as usize;
                let was = self.mate_a[i];
                self.pair(i, j);
                if was == NONE {
                    break;
                }
                j = was as usize;
            }
            for &j in &touched {
                reached[j as usize] = NONE;
            }
        }
        Ok(true)
    }
}

/// The compared column whose numbers spread the widest over the class, of
/// those every row has one in; `None` without a tolerance or such a column.
fn widest(rows: &mut impl Rows, sides: [Class; 2]) -> Result<Option<usize>> {
    if rows.tolerance() <= 0.0 {
        return Ok(None);
    }
    let mut cells = Vec::new();
    // Each column's least and greatest number.
    let mut spans: Vec<Option<(f64, f64)>> = Vec::new();
    let mut first = true;
    for ((list, class), of_a) in sides.into_iter().zip([true, false]) {
        for &row in class {
            cells.clear();
            rows.numbers(of_a, list[place_of(row)], &mut cells)?;
            if std::mem::take(&mut first) {
                spans = alloc::sized(cells.len(), ROWS)?;
                spans.extend(cells.iter().map(|n| n.map(|n| (n, n))));
                continue;
            }
            for (span, n) in spans.iter_mut().zip(&cells) {
                *span = span.zip(*n).map(|((lo, hi), n)| (n.min(lo), n.max(hi)));
            }
        }
    }
    let spread = |span: &Option<(f64, f64)>| span.map_or(-1.0, |(lo, hi)| hi - lo);
    Ok((0..spans.len())
        .filter(|&c| spans[c].is_some())
        .max_by(|&x, &y| {
            spread(&spans[x])
                .total_cmp(&spread(&spans[y]))
                .then(y.cmp(&x))
        }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows of whole numbers, each column under a tolerance or none, with the
    /// comparisons counted.
    struct Table {
        a: Vec<Vec<i64>>,
        b: Vec<Vec<i64>>,
        tolerance: f64,
        /// What a hash is cut to: 1 has every row in one class.
        hashes: u64,
        /// Two values whose rows have one hash, though they differ.
        shared: Option<[i64; 2]>,
        asked: u64,
        /// The most bytes told of at once.
        held: u64,
    }

    impl Table {
        fn new(a: Vec<Vec<i64>>, b: Vec<Vec<i64>>, tolerance: f64) -> Table {
            Table {
                a,
                b,
                tolerance,
                hashes: u64::MAX,
                shared: None,
                asked: 0,
                held: 0,
            }
        }

        fn equal(&self, i: usize, j: usize) -> bool {
            let near = |(x, y): (&i64, &i64)| (*x as f64 - *y as f64).abs() <= self.tolerance;
            self.a[i].iter().zip(&self.b[j]).all(near)
        }

        fn settle(&mut self) -> Settled {
            let list = |n: usize| (0..n as u32).collect::<Vec<_>>();
            let (a, b) = (list(self.a.len()), list(self.b.len()));
            settle(self, &a, &b).unwrap()
        }

        /// The most pairs of equal rows, every pairing tried.
        fn most(&self, i: usize, used: u32) -> usize {
            if i == self.a.len() {
                return 0;
            }
            let with = (0..self.b.len())
                .filter(|&j| used & (1 << j) == 0 && self.equal(i, j))
                .map(|j| 1 + self.most(i + 1, used | (1 << j)))
                .max();
            with.unwrap_or(0).max(self.most(i + 1, used))
        }
    }

    impl Rows for Table {
        fn same(&mut self, a: u32, b: u32) -> bool {
            self.asked += 1;
            self.equal(a as usize, b as usize)
        }

        fn hash(&mut self, of_a: bool, row: u32) -> u64 {
            let row = &(if of_a { &self.a } else { &self.b })[row as usize];
            if self.tolerance > 0.0 || self.shared.is_some_and(|two| two.contains(&row[0])) {
                return 7;
            }
            let hash = row.iter().fold(17u64, |h, &v| {
                (h ^ v as u64)
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .rotate_left(29)
            });
            hash % self.hashes
        }

        fn carries(&self) -> bool {
            self.tolerance == 0.0
        }

        fn tolerance(&self) -> f64 {
            self.tolerance
        }

        fn numbers(&mut self, of_a: bool, row: u32, out: &mut Vec<Option<f64>>) -> Result<()> {
            let rows = if of_a { &self.a } else { &self.b };
            out.extend(rows[row as usize].iter().map(|&v| Some(v as f64)));
            Ok(())
        }

        fn holds(&mut self, bytes: u64) -> Result<()> {
            self.held = self.held.max(bytes);
            Ok(())
        }
    }

    struct Random(u64);

    impl Random {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 33) as usize % n
        }

        fn rows(&mut self, n: usize, columns: usize, values: usize) -> Vec<Vec<i64>> {
            let mut row = || (0..columns).map(|_| self.below(values) as i64).collect();
            (0..n).map(|_| row()).collect()
        }
    }

    fn one(values: &[i64]) -> Vec<Vec<i64>> {
        values.iter().map(|&v| vec![v]).collect()
    }

    /// The rows of a long group are met in chunks: one that differs is found in
    /// each place of each chunk, whatever equal rows come after it.
    #[test]
    fn a_long_group_in_order_differs_by_one_row_anywhere() {
        for n in [SOON, SOON + 1, 3 * SOON + 4] {
            let a: Vec<i64> = (0..n as i64).collect();
            assert_eq!(Table::new(one(&a), one(&a), 0.0).settle(), Settled::Same);
            for at in 0..n {
                let mut b = a.clone();
                b[at] = -1;
                let settled = Table::new(one(&a), one(&b), 0.0).settle();
                assert_ne!(settled, Settled::Same, "row {at} of {n}");
            }
        }
    }

    /// Every answer against every pairing tried, over groups of up to 6 rows a
    /// side, with few values so that rows repeat, and with hashes that tell
    /// nothing apart.
    #[test]
    fn a_group_is_the_same_where_some_pairing_leaves_no_row() {
        let rounds = if cfg!(miri) { 60 } else { 20_000 };
        let mut random = Random(0x5EED);
        let mut seen = [0; 2];
        for round in 0..rounds {
            let (n, columns, values) = (random.below(7), 1 + random.below(3), 2 + random.below(5));
            let m = if random.below(3) == 0 {
                random.below(7)
            } else {
                n
            };
            let a = random.rows(n, columns, values);
            // Often A's own rows in another order, some moved a little.
            let mut b = random.rows(m, columns, values);
            if random.below(2) == 0 {
                for (j, row) in b.iter_mut().enumerate().take(n) {
                    *row = a[(j + round) % n].clone();
                    if random.below(4) == 0 {
                        row[0] += random.below(3) as i64 - 1;
                    }
                }
            }
            let mut table = Table::new(a, b, random.below(3) as f64);
            table.hashes = [1, 2, u64::MAX][random.below(3)];
            let most = table.most(0, 0);
            let got = table.settle();
            let what = format!("{:?} {:?} within {}", table.a, table.b, table.tolerance);
            if most == n && most == m {
                seen[0] += 1;
                assert_eq!(got, Settled::Same, "{what}");
                continue;
            }
            seen[1] += 1;
            let Settled::Differs(x, y) = got else {
                panic!("{got:?}: {what}");
            };
            assert_eq!((x.is_some(), y.is_some()), (most < n, most < m), "{what}");
            if let (Some(x), Some(y)) = (x, y) {
                assert!(!table.equal(x, y), "two rows left are the same: {what}");
            }
            if table.tolerance == 0.0 {
                // Without a tolerance which row is left is told by counting:
                // the first that has as many equal ones before it in its own
                // file as the other file has in all.
                let left = |own: &[Vec<i64>], other: &[Vec<i64>]| {
                    let count = |rows: &[Vec<i64>], row| rows.iter().filter(|r| *r == row).count();
                    (0..own.len()).find(|&i| count(&own[..i], &own[i]) >= count(other, &own[i]))
                };
                let by_count = (left(&table.a, &table.b), left(&table.b, &table.a));
                assert_eq!((x, y), by_count, "{what}");
            }
        }
        let some = if cfg!(miri) { 1 } else { rounds / 10 };
        assert!(seen.iter().all(|&n| n >= some), "{seen:?}");
    }

    /// The two that a simpler rule gets wrong: pairing in sorted order, and
    /// pairing equal rows first.
    #[test]
    fn a_tolerance_pairs_rows_that_sorting_would_not() {
        let rows = |r: [[i64; 2]; 2]| r.map(|r| r.to_vec()).to_vec();
        let mut crossed = Table::new(rows([[100, 5], [101, 9]]), rows([[101, 5], [100, 9]]), 1.0);
        assert_eq!(crossed.settle(), Settled::Same);
        let mut chained = Table::new(one(&[1, 0]), one(&[1, 2]), 1.0);
        assert_eq!(chained.settle(), Settled::Same);
    }

    /// A key repeated in every row costs in step with its rows, whichever way
    /// they lie: here the comparisons, which no machine changes.
    #[test]
    fn a_large_group_is_told_in_a_few_comparisons_a_row() {
        let n: i64 = if cfg!(miri) { 200 } else { 100_000 };
        let up: Vec<i64> = (0..n).collect();
        let down: Vec<i64> = (0..n).rev().collect();
        let same = vec![3; n as usize];
        let mut short = down.clone();
        short.pop();
        for tolerance in [0.0, 0.5] {
            for (a, b, want) in [
                (&up, &down, Settled::Same),
                (&same, &same, Settled::Same),
                (&up, &short, Settled::Differs(Some(0), None)),
            ] {
                let mut table = Table::new(one(a), one(b), tolerance);
                assert_eq!(table.settle(), want);
                assert!(table.asked <= 4 * n as u64, "{} for {n}", table.asked);
            }
        }
    }

    /// The bytes counted go by the rows and not by which of them happen to
    /// share a hash, as that is another two in each run.
    #[test]
    fn rows_that_share_a_hash_by_chance_change_no_count() {
        let n: i64 = 100;
        let up: Vec<i64> = (0..n).collect();
        let down: Vec<i64> = (0..n).rev().collect();
        let counted = |shared: Option<[i64; 2]>| {
            let mut table = Table::new(one(&up), one(&down), 0.0);
            table.shared = shared;
            assert_eq!(table.settle(), Settled::Same);
            table.held
        };
        let apart = counted(None);
        assert!(apart >= (2 * n) as u64 * HASHED as u64, "{apart}");
        assert_eq!(counted(Some([10, 60])), apart);
    }

    /// Past the limit the answer is that there is none, not a guess. Each row
    /// has its one partner half the file on, and every row between lies as near
    /// in the widest column.
    #[test]
    fn a_group_past_its_limit_is_undecided_and_never_called_different() {
        let half: i64 = if cfg!(miri) { 40 } else { 300 };
        let row = |number: i64, kind: i64| {
            let far = |bit: i64| (kind >> bit & 1) * (half + 1);
            std::iter::once(number).chain((0..10).map(far)).collect()
        };
        let a: Vec<Vec<i64>> = (0..2 * half).map(|i| row(i, i)).collect();
        // The other way round, so that not even the first two agree.
        let b: Vec<Vec<i64>> = (0..2 * half)
            .rev()
            .map(|i| row((i + half) % (2 * half), i))
            .collect();
        let list: Vec<u32> = (0..2 * half as u32).collect();
        let mut table = Table::new(a, b, half as f64);
        let within = |table: &mut Table, each| settle_within(each, table, &list, &list).unwrap();
        assert_eq!(within(&mut table, EACH), Settled::Same);
        assert!(table.asked > 4 * half as u64 * 8, "{}", table.asked);
        table.asked = 0;
        assert_eq!(within(&mut table, 8), Settled::Undecided);
        assert!(table.asked <= 4 * half as u64 * 8 + 1, "{}", table.asked);

        // The run stops there, and says whose rows and what to do.
        let named = || named([Some("k"), None].into_iter());
        let refused = Settled::Undecided.pair(&list, &list[1..], named);
        let said = refused.unwrap_err().to_string();
        let n = list.len();
        let whose = format!(
            "the {n} rows of A and {} of B with the key \"k\", \"\" are",
            n - 1
        );
        assert!(said.contains(&whose), "{said}");
        assert!(said.contains("give --key a column more"), "{said}");

        // A row more on one side is a difference however the others pair.
        let fewer = settle_within(8, &mut table, &list[1..], &list).unwrap();
        assert!(matches!(fewer, Settled::Differs(_, Some(_))), "{fewer:?}");
    }
}
