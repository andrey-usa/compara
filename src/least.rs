//! Which rows a capped report section shows: the `cap` least by key, the
//! order every engine sorts a section in, whatever order the rows were found
//! in. An engine that sorts every row (native) or reads them in key order
//! (sortmerge) has them first; one that finds them in file order keeps the
//! least so far, in memory bounded by the cap rather than by the file, so
//! that which rows a report shows does not depend on `--engine`.
//!
//! A list holds up to twice what it keeps. When it fills, the `want` least
//! are found with a selection (linear, not a sort) and the rest dropped, and
//! the greatest key kept becomes a bound: a row at or past it can never be
//! shown, so it is turned away on one comparison. A row offered later than
//! another breaks a tie in the other's favour, as a row's place does in the
//! sorts.

use std::sync::{Condvar, Mutex, PoisonError};

use crate::alloc;
use crate::error::Result;

/// How many lists, of those kept on several threads at once, may hold their
/// keys at the same moment: each holds them only while it chooses among them
/// ([`Least::gated`]), and waits its turn for that. What the lists hold
/// together is then the most that many of them took, whichever they were,
/// rather than what as many as there are threads took, at moments that turn
/// on the threads.
pub struct Gate {
    width: usize,
    free: Mutex<usize>,
    freed: Condvar,
}

impl Gate {
    /// A gate that lets `n` lists, at least one, choose at once.
    pub fn new(n: usize) -> Gate {
        Gate {
            width: n.max(1),
            free: Mutex::new(n.max(1)),
            freed: Condvar::new(),
        }
    }

    /// How many lists may choose at once.
    pub fn width(&self) -> usize {
        self.width
    }

    /// Waits for a list's turn to choose, given back when the answer goes.
    pub fn enter(&self) -> Turn<'_> {
        let mut free = self.free.lock().unwrap_or_else(PoisonError::into_inner);
        while *free == 0 {
            free = self
                .freed
                .wait(free)
                .unwrap_or_else(PoisonError::into_inner);
        }
        *free -= 1;
        Turn(self)
    }
}

/// A list's turn to choose ([`Gate::enter`]).
pub struct Turn<'g>(&'g Gate);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        *self.0.free.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        self.0.freed.notify_one();
    }
}

/// Appends one key cell to `out`, encoded so that two keys' encodings, each
/// a run of cells, compare byte by byte as the report orders keys: cell by
/// cell, a value by its bytes, an absent value after every present one.
///
/// A present value is 1, its bytes with each 0 written as 0 255, then 0 0, so
/// that a value sorts before every longer value it begins; an absent one is 2.
#[inline]
pub fn encode_cell(out: &mut Vec<u8>, cell: Option<&[u8]>, what: &str) -> Result<()> {
    let Some(bytes) = cell else {
        return alloc::push(out, 2, what);
    };
    alloc::room(out, bytes.len() + 3, what)?;
    out.push(1);
    if bytes.contains(&0) {
        for &b in bytes {
            alloc::push(out, b, what)?;
            if b == 0 {
                alloc::push(out, 255, what)?;
            }
        }
    } else {
        out.extend_from_slice(bytes);
    }
    out.extend_from_slice(&[0, 0]);
    Ok(())
}

/// [`encode_cell`] of a present value known to hold no zero byte (ASCII
/// text from 1 to 127, say), without looking for one.
#[inline]
pub fn encode_plain(out: &mut Vec<u8>, bytes: &[u8], what: &str) -> Result<()> {
    debug_assert!(!bytes.contains(&0));
    alloc::room(out, bytes.len() + 3, what)?;
    out.push(1);
    out.extend_from_slice(bytes);
    out.extend_from_slice(&[0, 0]);
    Ok(())
}

/// Whether `bytes` are ASCII with no zero byte: text [`encode_plain`] takes
/// as it is, and that a cell's decoding leaves as it is.
///
/// Eight bytes at a time: a byte from 1 to 127 has its high bit clear both
/// as it is and less one, and every other byte has it set in one of the two.
/// A borrow out of a zero byte can set the bit of the byte above it too, but
/// that word is already refused for the zero.
#[inline]
pub fn plain_ascii(bytes: &[u8]) -> bool {
    const ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH: u64 = 0x8080_8080_8080_8080;
    let refused = |w: [u8; 8]| {
        let w = u64::from_le_bytes(w);
        (w.wrapping_sub(ONES) | w) & HIGH != 0
    };
    let n = bytes.len();
    if n < 8 {
        return bytes.iter().all(|&b| b.wrapping_sub(1) < 0x7f);
    }
    // Whole words, then the last eight bytes, which may go over some again.
    let (words, _) = bytes.as_chunks::<8>();
    !words.iter().any(|&w| refused(w)) && !refused(bytes[n - 8..].try_into().expect("eight bytes"))
}

/// [`encode_plain`] of each of `cells`, end to end, with one check for room.
pub fn encode_plains<'a>(
    out: &mut Vec<u8>,
    cells: impl Iterator<Item = &'a [u8]> + Clone,
    what: &str,
) -> Result<()> {
    let len: usize = cells.clone().map(|c| c.len() + 3).sum();
    alloc::room(out, len, what)?;
    for bytes in cells {
        debug_assert!(!bytes.contains(&0));
        out.push(1);
        out.extend_from_slice(bytes);
        out.extend_from_slice(&[0, 0]);
    }
    Ok(())
}

/// How many lists may choose their least keys at once under a stated budget,
/// each holding every item's key while it does: that many lists' most is
/// counted ([`most_at_once`]). On the 1M-row pair, every row changed, at 16
/// threads and `--max-rows` 20,000 (each list 62,500 rows, its keys 3.2 MB
/// while it chose): one at a time 59.8-60.1 MB at the peak, four 64.3-67.9,
/// sixteen (no gate) 76-92, turning on which lists chose together.
pub const CHOOSING_AT_ONCE: usize = 4;

/// The most `at_once` of `each` take together: what that many lists hold
/// at the same moment, whichever lists they are.
pub fn most_at_once(each: impl Iterator<Item = u64>, at_once: usize) -> u64 {
    let mut each: Vec<u64> = each.collect();
    each.sort_unstable_by(|x, y| y.cmp(x));
    each.iter().take(at_once.max(1)).sum()
}

/// The most a list holds before it is trimmed.
pub fn held_most(want: usize) -> usize {
    want.saturating_mul(2).max(2)
}

/// About the most that a list which chooses the `want` least of `n` items holds
/// while it does, their keys of `key` bytes each: the items and their keys, the
/// room those grew into, and what choosing takes ([`choosing`]).
pub fn most_choosing(want: usize, n: u64, key: u64) -> u64 {
    if n <= want as u64 {
        return 0;
    }
    let each = (key.saturating_mul(81) / 64)
        .saturating_add(2 * size_of::<usize>() as u64)
        .saturating_add((size_of::<u64>() + size_of::<u32>() + size_of::<bool>()) as u64)
        .saturating_add(size_of::<usize>() as u64);
    (n.min(held_most(want) as u64))
        .saturating_mul(each)
        .saturating_add(key)
}

/// The bytes of keys from which they grow by a quarter.
const BY_A_QUARTER: usize = 16 << 10;

/// Encoded keys end to end, one an item of a list.
#[derive(Default)]
pub struct Keys {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl Keys {
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    /// The bytes the keys take where they are held: their room, not only
    /// what is in it.
    pub fn held(&self) -> u64 {
        (self.bytes.capacity() + self.ends.capacity() * size_of::<usize>()) as u64
    }

    pub fn get(&self, i: usize) -> &[u8] {
        let from = if i == 0 { 0 } else { self.ends[i - 1] };
        &self.bytes[from..self.ends[i]]
    }

    /// Appends the key `encode` writes.
    pub fn push_with(
        &mut self,
        what: &str,
        encode: impl FnOnce(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        // By a quarter, not to twice as much: long keys are most of what a
        // list holds. Asked for while a key or more still has room, so that
        // the encoding, which would double it, seldom does.
        let len = self.bytes.len();
        if len >= BY_A_QUARTER && self.bytes.capacity() - len < len / 64 {
            alloc::grow(&mut self.bytes, len / 4, what)?;
        }
        encode(&mut self.bytes)?;
        alloc::push(&mut self.ends, self.bytes.len(), what)
    }

    /// Room for `more` keys, about as long as those there are.
    fn expect(&mut self, more: usize, what: &str) -> Result<()> {
        let each = self.bytes.len().div_ceil(self.ends.len().max(1));
        alloc::grow(&mut self.bytes, more.saturating_mul(each + each / 32), what)?;
        alloc::grow(&mut self.ends, more, what)
    }

    pub fn push(&mut self, key: &[u8], what: &str) -> Result<()> {
        self.push_with(what, |out| {
            alloc::room(out, key.len(), what)?;
            out.extend_from_slice(key);
            Ok(())
        })
    }

    /// Keeps the keys at `order` (ascending), in that order, in place.
    pub fn compact(&mut self, order: &[u32]) {
        let mut to = 0;
        for (j, &i) in order.iter().enumerate() {
            let i = i as usize;
            let from = if i == 0 { 0 } else { self.ends[i - 1] };
            let end = self.ends[i];
            // `order` ascends, so a key moves down over bytes already read.
            self.bytes.copy_within(from..end, to);
            to += end - from;
            self.ends[j] = to;
        }
        self.bytes.truncate(to);
        self.ends.truncate(order.len());
    }
}

/// What [`least_of`] takes beside the keys, choosing among `n` of them: a
/// word and a place an item, a mark each to put them back in order, and the
/// bound, which is a key.
pub fn choosing(n: usize, keys: &Keys) -> u64 {
    let longest = keys
        .ends
        .iter()
        .scan(0, |from, &end| {
            let len = end - *from;
            *from = end;
            Some(len)
        })
        .max()
        .unwrap_or(0);
    (n * (size_of::<u64>() + size_of::<u32>() + size_of::<bool>()) + longest) as u64
}

/// Which `want` of the items whose keys `keys` holds have the least keys, in
/// the order they were held, and the greatest key among them; `None` where
/// there are no more than `want`, so every item is kept.
pub fn least_of(keys: &Keys, want: usize, what: &str) -> Result<Option<(Vec<u32>, Vec<u8>)>> {
    let n = keys.len();
    if n <= want {
        return Ok(None);
    }
    debug_assert!(want >= 1 && n <= u32::MAX as usize);
    // Most comparisons are settled by the eight bytes after the ones every
    // key starts with (a key's first cell is often a code with a fixed
    // prefix), read as one big-endian word: the words are compared first,
    // and the keys past those bytes only where two words are equal.
    let first = keys.get(0);
    let mut skip = first.len();
    for i in 1..n {
        skip = skip.min(common_prefix(first, keys.get(i)));
        if skip == 0 {
            break;
        }
    }
    let mut words: Vec<u64> = alloc::sized(n, what)?;
    words.extend((0..n).map(|i| word_at(keys.get(i), skip)));
    let mut order: Vec<u32> = alloc::sized(n, what)?;
    order.extend(0..n as u32);
    // The place as the last key: no two compare equal, and a tie goes to the
    // item held first.
    let of = |i: u32| &keys.get(i as usize)[skip..];
    order.select_nth_unstable_by(want - 1, |&x, &y| {
        words[x as usize]
            .cmp(&words[y as usize])
            .then_with(|| of(x).cmp(of(y)))
            .then(x.cmp(&y))
    });
    drop(words);
    let greatest = keys.get(order[want - 1] as usize);
    let mut bound: Vec<u8> = alloc::sized(greatest.len(), what)?;
    bound.extend_from_slice(greatest);
    // Back in the order held: marked, then read off, rather than sorted.
    let mut kept = alloc::filled(false, n, what)?;
    for &i in &order[..want] {
        kept[i as usize] = true;
    }
    order.clear();
    order.extend((0..n as u32).filter(|&i| kept[i as usize]));
    Ok(Some((order, bound)))
}

/// How many bytes `a` and `b` start with in common.
fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let mut i = 0;
    while i + 8 <= n {
        let x = u64::from_le_bytes(a[i..i + 8].try_into().expect("eight bytes"));
        let y = u64::from_le_bytes(b[i..i + 8].try_into().expect("eight bytes"));
        if x != y {
            return i + ((x ^ y).trailing_zeros() / 8) as usize;
        }
        i += 8;
    }
    i + a[i..n]
        .iter()
        .zip(&b[i..n])
        .take_while(|(x, y)| x == y)
        .count()
}

/// The eight bytes of `key` from `at`, as a big-endian word, zeros past its
/// end: two keys' words order as the keys' bytes from `at` do, or are equal.
fn word_at(key: &[u8], at: usize) -> u64 {
    let rest = &key[at.min(key.len())..];
    if rest.len() >= 8 {
        return u64::from_be_bytes(rest[..8].try_into().expect("eight bytes"));
    }
    rest.iter()
        .enumerate()
        .fold(0, |w, (i, &b)| w | (b as u64) << (56 - 8 * i))
}

/// Keeps the items at `order` (ascending), in that order, in place.
pub fn compact<T: Copy>(items: &mut Vec<T>, order: &[u32]) {
    for (to, &from) in order.iter().enumerate() {
        items[to] = items[from as usize];
    }
    items.truncate(order.len());
}

/// A list that keeps the `want` items with the least keys of all it is
/// offered, holding no more than [`held_most`] at a time. An item's key is
/// encoded once: none is until the list first fills, and from then on each
/// item held keeps its key beside it, unless the list is [`Least::gated`].
pub struct Least<'g, T> {
    want: usize,
    items: Vec<T>,
    /// The keys of `items`, once the list has been trimmed; empty before.
    keys: Keys,
    /// The greatest key kept at the last trim: an item whose key is not less
    /// cannot be among the least.
    bound: Option<Vec<u8>>,
    /// The key of the item being offered, reused.
    key: Vec<u8>,
    /// The most the keys took at once, choosing included ([`Least::most`]).
    most: u64,
    /// Where the list waits its turn to choose, holding its keys only then.
    gate: Option<&'g Gate>,
    what: &'static str,
}

impl<'g, T: Copy> Least<'g, T> {
    pub fn new(want: usize, what: &'static str) -> Self {
        Least {
            want: want.max(1),
            items: Vec::new(),
            keys: Keys::default(),
            bound: None,
            key: Vec::new(),
            most: 0,
            gate: None,
            what,
        }
    }

    /// A list kept beside others on other threads, holding its keys only
    /// while it chooses among them, when `gate` gives it its turn: each
    /// choice encodes its items' keys again, rather than every item held
    /// keeping its own. Without a gate, [`Least::new`].
    pub fn gated(want: usize, what: &'static str, gate: Option<&'g Gate>) -> Self {
        Least {
            gate,
            ..Least::new(want, what)
        }
    }

    /// The most bytes the list's keys took at once, while it chose among them
    /// included: a count of what it held, the same on every run.
    pub fn most(&self) -> u64 {
        self.most.max(self.keys.held())
    }

    /// Offers `item`, whose encoded key `key` appends to a buffer.
    pub fn offer(
        &mut self,
        item: T,
        key: &mut impl FnMut(&T, &mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let most = held_most(self.want);
        if let Some(bound) = &self.bound {
            self.key.clear();
            key(&item, &mut self.key)?;
            if self.key >= *bound {
                return Ok(());
            }
            if self.gate.is_none() {
                self.keys.push(&self.key, self.what)?;
            }
        }
        alloc::push_upto(&mut self.items, item, most, self.what)?;
        if self.items.len() >= most {
            self.trim(key)?;
        }
        Ok(())
    }

    fn trim(&mut self, key: &mut impl FnMut(&T, &mut Vec<u8>) -> Result<()>) -> Result<()> {
        if self.items.len() <= self.want {
            return Ok(());
        }
        let _turn = self.gate.map(Gate::enter);
        // Every item's keys or none: an encoding refused room part way is
        // started again.
        if self.keys.len() != self.items.len() {
            self.keys = Keys::default();
            let n = self.items.len();
            for (i, item) in self.items.iter().enumerate() {
                if i > 0 && i == n / 8 {
                    self.keys.expect(n - i, self.what)?;
                }
                self.keys.push_with(self.what, |out| key(item, out))?;
            }
        }
        self.most = self
            .most
            .max(self.keys.held() + choosing(self.items.len(), &self.keys));
        if let Some((order, bound)) = least_of(&self.keys, self.want, self.what)? {
            compact(&mut self.items, &order);
            self.keys.compact(&order);
            self.bound = Some(bound);
        }
        if self.gate.is_some() {
            self.keys = Keys::default();
        }
        Ok(())
    }

    /// The `want` least items offered (all of them where there were no more),
    /// in the order they were offered.
    pub fn finish(self, key: &mut impl FnMut(&T, &mut Vec<u8>) -> Result<()>) -> Result<Vec<T>> {
        self.finish_counted(key).map(|(items, _)| items)
    }

    /// The bytes of the list itself, beside its keys.
    pub fn listed(&self) -> u64 {
        (self.items.capacity() * size_of::<T>()) as u64
    }

    /// [`Least::finish`], and the most its keys took ([`Least::most`]).
    pub fn finish_counted(
        mut self,
        key: &mut impl FnMut(&T, &mut Vec<u8>) -> Result<()>,
    ) -> Result<(Vec<T>, u64)> {
        self.trim(key)?;
        let most = self.most();
        Ok((self.items, most))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(cells: &[Option<&str>]) -> Vec<u8> {
        let mut out = Vec::new();
        for c in cells {
            encode_cell(&mut out, c.map(str::as_bytes), "test").unwrap();
        }
        out
    }

    /// What a list is reckoned to hold while it chooses is no less than it
    /// does, and not much more where its keys are long.
    #[test]
    fn a_list_holds_no_more_than_reckoned() {
        for (len, near) in [(1, 3.0), (9, 2.0), (40, 1.5), (200, 1.3), (3_000, 1.3)] {
            for (want, n) in [(300, 301), (300, 5_000), (3_000, 6_000), (3_000, 4_000)] {
                let text = "k".repeat(len);
                // In falling order, so that every item is taken in.
                let mut key = |&i: &usize, out: &mut Vec<u8>| {
                    encode_cell(out, Some(format!("{:07}{text}", n - i).as_bytes()), "test")
                };
                let mut least = Least::new(want, "test");
                for i in 0..n {
                    least.offer(i, &mut key).unwrap();
                }
                let listed = least.listed();
                let (items, keys) = least.finish_counted(&mut key).unwrap();
                assert_eq!(items.len(), want);
                let (held, most) = (
                    (listed + keys) as f64,
                    most_choosing(want, n as u64, (7 + len + 8) as u64) as f64,
                );
                // Lists of a few KB still double.
                let small = 2.0 * BY_A_QUARTER as f64;
                assert!(held <= most + small, "{len} {want} {n}: {held} of {most}");
                assert!(
                    most <= held * near + small,
                    "{len} {want} {n}: {held} of {most}"
                );
            }
        }
        assert_eq!(most_choosing(300, 300, 1_000), 0);
    }

    #[test]
    fn encoded_keys_order_as_the_report_does() {
        // Cell by cell, by bytes, a prefix first, an absent cell last.
        let ordered = [
            enc(&[Some(""), Some("b")]),
            enc(&[Some("a"), Some("z")]),
            enc(&[Some("a"), None]),
            enc(&[Some("a\0"), Some("a")]),
            enc(&[Some("a\0x"), Some("a")]),
            enc(&[Some("ab"), Some("")]),
            enc(&[Some("\u{ff}"), Some("")]),
            enc(&[None, Some("a")]),
            enc(&[None, None]),
        ];
        for w in ordered.windows(2) {
            assert!(w[0] < w[1], "{:?} < {:?}", w[0], w[1]);
        }
    }

    #[test]
    fn a_least_list_keeps_the_least_keys_in_the_order_offered() {
        // Every order of offer, at caps below, at and past the count.
        let keys: Vec<u32> = (0..200u32).map(|i| (i * 7919) % 200).collect();
        for want in [1, 2, 3, 7, 64, 199, 200, 300] {
            let mut least = Least::new(want, "test");
            let mut key = |k: &u32, out: &mut Vec<u8>| {
                encode_cell(out, Some(format!("{k:05}").as_bytes()), "test")
            };
            for &k in &keys {
                least.offer(k, &mut key).unwrap();
            }
            let got = least.finish(&mut key).unwrap();
            let mut want_keys: Vec<u32> = keys.clone();
            want_keys.sort_unstable();
            want_keys.truncate(want);
            let mut sorted = got.clone();
            sorted.sort_unstable();
            assert_eq!(sorted, want_keys, "want {want}");
            // The order they were offered in.
            let place = |k: &u32| keys.iter().position(|x| x == k).unwrap();
            assert!(
                got.windows(2).all(|w| place(&w[0]) < place(&w[1])),
                "want {want}"
            );
        }
    }

    #[test]
    fn a_gated_list_keeps_what_an_ungated_one_does_holding_no_keys_between_choices() {
        let keys: Vec<u32> = (0..500u32).map(|i| (i * 7919) % 500).collect();
        let gate = Gate::new(1);
        for want in [1, 2, 7, 64, 249, 250, 499, 500, 600] {
            let mut key = |k: &u32, out: &mut Vec<u8>| {
                encode_cell(out, Some(format!("{k:05}").as_bytes()), "test")
            };
            let mut plain = Least::new(want, "test");
            let mut gated = Least::gated(want, "test", Some(&gate));
            for &k in &keys {
                plain.offer(k, &mut key).unwrap();
                gated.offer(k, &mut key).unwrap();
                assert_eq!(gated.keys.len(), 0, "want {want}");
            }
            // Each choice counted at what it held: its keys while it chose.
            let chose = keys.len() >= held_most(want);
            assert_eq!(gated.most() > 0, chose, "want {want}");
            assert_eq!(
                plain.finish(&mut key).unwrap(),
                gated.finish(&mut key).unwrap(),
                "want {want}"
            );
        }
    }

    #[test]
    fn a_gate_lets_no_more_lists_choose_at_once_than_its_width() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let gate = Gate::new(3);
        let (now, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..20 {
                        let _turn = gate.enter();
                        let at = now.fetch_add(1, Ordering::SeqCst) + 1;
                        most.fetch_max(at, Ordering::SeqCst);
                        std::thread::yield_now();
                        now.fetch_sub(1, Ordering::SeqCst);
                    }
                });
            }
        });
        assert!(most.load(Ordering::SeqCst) <= gate.width());
        assert_eq!(now.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn plain_ascii_takes_bytes_from_1_to_127_alone() {
        let reference = |b: &[u8]| b.iter().all(|&c| (1..=127).contains(&c));
        let mut cases: Vec<Vec<u8>> = vec![Vec::new()];
        for len in 1..=20 {
            for at in 0..len {
                for bad in [0u8, 1, 127, 128, 255] {
                    let mut v = vec![b'a'; len];
                    v[at] = bad;
                    cases.push(v);
                }
            }
        }
        // A zero byte below a 1: the borrow out of the zero must not hide it.
        cases.push(b"abc\0\x01defgh".to_vec());
        for c in &cases {
            assert_eq!(plain_ascii(c), reference(c), "{c:?}");
        }
    }

    #[test]
    fn the_least_are_found_past_a_shared_prefix_and_its_word() {
        // Keys that share a long start, then differ in the word after it, past
        // it, or by one being the start of another; repeats too.
        let mut keys = Keys::default();
        let mut plain: Vec<Vec<u8>> = Vec::new();
        for i in 0..300u32 {
            let tail = match i % 5 {
                0 => format!("{:03}", i % 7),
                1 => format!("{:03}xxxxxxxxx{}", i % 3, i % 11),
                2 => format!("{:03}xxxxxxxx", i % 3),
                3 => String::new(),
                _ => format!("{}", i % 13),
            };
            let mut k = Vec::new();
            encode_cell(
                &mut k,
                Some(format!("SHARED-PREFIX-{tail}").as_bytes()),
                "test",
            )
            .unwrap();
            encode_cell(&mut k, (i % 4 != 0).then_some(b"b"), "test").unwrap();
            keys.push(&k, "test").unwrap();
            plain.push(k);
        }
        for want in [1, 2, 37, 150, 299] {
            let (order, bound) = least_of(&keys, want, "test").unwrap().unwrap();
            let mut by: Vec<u32> = (0..plain.len() as u32).collect();
            by.sort_by(|&x, &y| plain[x as usize].cmp(&plain[y as usize]).then(x.cmp(&y)));
            let mut expect = by[..want].to_vec();
            expect.sort_unstable();
            assert_eq!(order, expect, "want {want}");
            assert_eq!(bound, plain[by[want - 1] as usize], "want {want}");
        }
    }

    #[test]
    fn a_tie_goes_to_the_item_offered_first() {
        let mut least = Least::new(2, "test");
        let mut key = |_: &u32, out: &mut Vec<u8>| encode_cell(out, Some(b"same"), "test");
        for i in 0..10u32 {
            least.offer(i, &mut key).unwrap();
        }
        assert_eq!(least.finish(&mut key).unwrap(), vec![0, 1]);
    }
}
