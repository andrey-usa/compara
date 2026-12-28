//! Rows made on the threads and taken in order: how the export's files are
//! written.
//!
//! Each thread makes a run of rows at a time and the calling thread takes the
//! runs in the rows' order, making runs of its own while the next one to take
//! is not there yet. A run is started only where what is made and not yet
//! taken has room for it, in rows and in text, so what is held at once does
//! not grow with the rows, the threads or the rows' lengths.
//!
//! The threads are not joined between runs: made a megabyte at a time, the
//! rows of a block split over threads started for it, a file of a million rows
//! took a thousand threads and each block as long as its slowest thread, on a
//! busy machine longer than one thread writing alone.

use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Condvar, Mutex, MutexGuard};

use crate::alloc;
use crate::error::{Error, Result};
use crate::parallel;

/// The rows a run takes at least, unless their text ends it, and the text it
/// may take at least: handing a shorter run over costs a share of making it.
const RUN_ROWS: usize = 512;
const RUN_TEXT: usize = 64 << 10;

/// The most that is made and not yet taken: so many rows, and where their text
/// is bounded so many bytes of it. A row longer than that is made alone, by the
/// thread that takes it: made by any, each thread's arena kept the room of a
/// few such rows, 90 MB more at 16 threads for rows of 8 MB.
#[derive(Clone, Copy)]
pub(crate) struct Most {
    pub rows: usize,
    pub text: Option<usize>,
}

/// A run of rows: how many, and where their text is bounded what they take of
/// it and the longest of them, if anyone asks.
#[derive(Clone, Copy, Default)]
pub(crate) struct Run {
    pub rows: usize,
    pub text: usize,
    pub longest: usize,
}

/// Cuts a run from the rows given: as many as take no more than the text
/// given, and one at least, `text` saying what a row takes.
pub(crate) fn by_row(text: impl Fn(usize) -> usize) -> impl Fn(Range<usize>, usize) -> Run {
    move |rows, most| {
        let mut run = Run::default();
        for row in rows {
            let one = text(row);
            let with = run.text.saturating_add(one);
            if run.rows > 0 && with > most {
                break;
            }
            run = Run {
                rows: run.rows + 1,
                text: with,
                longest: run.longest.max(one),
            };
        }
        run
    }
}

struct Turns<T> {
    /// The first row no run has.
    next: usize,
    /// The run from there, once it is measured.
    ahead: Option<Run>,
    /// How many runs were started, and how many were taken.
    started: usize,
    taken: usize,
    /// The rows and text of the runs started and not yet taken.
    held: Run,
    /// Run `n` started and not yet taken is at `n % runs.len()`.
    runs: Vec<(Run, Option<Result<T>>)>,
    longest: usize,
    stop: bool,
}

struct Line<T> {
    at: Mutex<Turns<T>>,
    /// The next run to take is made.
    made: Condvar,
    /// A run was taken, or the line stopped.
    room: Condvar,
}

impl<T> Line<T> {
    // Nothing panics with the lock held but a row's measure, and then the
    // rows are not taken.
    fn lock(&self) -> MutexGuard<'_, Turns<T>> {
        self.at.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Run `n`, given to the thread that takes them.
    fn give(&self, n: usize, run: Result<T>) {
        let mut at = self.lock();
        let slot = n % at.runs.len();
        at.runs[slot].1 = Some(run);
        if n == at.taken {
            self.made.notify_one();
        }
    }

    /// Run `n`, the next to take, made by a thread or here; runs after it are
    /// made meanwhile. `None` where the rows end before it.
    fn wait_for(
        &self,
        n: usize,
        start: impl Fn(&mut Turns<T>, bool) -> Option<(usize, Range<usize>)>,
        make: impl Fn(Range<usize>) -> Result<T>,
    ) -> Option<Result<T>> {
        let mut at = self.lock();
        loop {
            let slot = n % at.runs.len();
            if let Some(run) = at.runs[slot].1.take() {
                return Some(run);
            }
            if let Some((own, run)) = start(&mut at, true) {
                drop(at);
                let run = make(run);
                if own == n {
                    return Some(run);
                }
                self.give(own, run);
                at = self.lock();
            } else if at.started == n {
                return None;
            } else {
                at = self.made.wait(at).unwrap_or_else(|e| e.into_inner());
            }
        }
    }
}

/// Has the threads end when the taking does, whichever way it does.
struct Stop<'l, T>(&'l Line<T>);

impl<T> Drop for Stop<'_, T> {
    fn drop(&mut self) {
        self.0.lock().stop = true;
        self.0.room.notify_all();
    }
}

/// Makes the rows `0..rows` on up to `threads` threads, this one among them:
/// `make` makes a run of them, and `take` is given the runs in the rows'
/// order, on this thread. The first refusal in that order is the one
/// returned. No more than `most` is held at once, where its text is bounded
/// by runs as `cut` cuts them ([`by_row`]); the longest row's text is returned,
/// 0 where it is not bounded.
pub(crate) fn made_in_order<T: Send>(
    rows: usize,
    most: Most,
    threads: usize,
    cut: impl Fn(Range<usize>, usize) -> Run + Sync,
    make: impl Fn(Range<usize>) -> Result<T> + Sync,
    mut take: impl FnMut(T) -> Result<()>,
) -> Result<usize> {
    if rows == 0 {
        return Ok(0);
    }
    // Two runs a thread, so one waits for each while the runs before it are
    // taken, and no more than hold their least; one thread makes and takes
    // the most at once.
    let window = if threads > 1 {
        let runs = most.text.map_or(usize::MAX, |t| t / RUN_TEXT);
        runs.min(most.rows / RUN_ROWS)
            .min(threads.saturating_mul(2))
            .max(1)
    } else {
        1
    };
    let run_rows = (most.rows / window).max(1);
    let run_text = most.text.map(|t| t / window);
    let measure = |from: usize| -> Run {
        let count = run_rows.min(rows - from);
        match run_text {
            Some(text) => cut(from..from + count, text),
            None => Run {
                rows: count,
                ..Run::default()
            },
        }
    };
    let first = measure(0);
    let mut runs = alloc::sized(window, "the runs of an export file's rows")?;
    runs.resize_with(window, || (Run::default(), None));
    let line = Line {
        at: Mutex::new(Turns {
            next: 0,
            ahead: Some(first),
            started: 0,
            taken: 0,
            held: Run::default(),
            runs,
            longest: first.longest,
            stop: false,
        }),
        made: Condvar::new(),
        room: Condvar::new(),
    };
    // The next run's number and rows, where there is one and room for it:
    // always, where nothing is held and the thread `takes` the runs.
    let start = |at: &mut Turns<T>, takes: bool| -> Option<(usize, Range<usize>)> {
        if at.stop || at.next == rows || at.started - at.taken == window {
            return None;
        }
        let run = match at.ahead {
            Some(run) => run,
            None => {
                let run = measure(at.next);
                at.longest = at.longest.max(run.longest);
                *at.ahead.insert(run)
            }
        };
        let held = Run {
            rows: at.held.rows + run.rows,
            text: at.held.text.saturating_add(run.text),
            ..at.held
        };
        let over = held.rows > most.rows || most.text.is_some_and(|t| held.text > t);
        if over && (at.started > at.taken || !takes) {
            return None;
        }
        let (n, from) = (at.started, at.next);
        at.runs[n % window].0 = run;
        (at.held, at.ahead) = (held, None);
        (at.started, at.next) = (n + 1, from + run.rows);
        Some((n, from..from + run.rows))
    };
    let make = |run: Range<usize>| {
        catch_unwind(AssertUnwindSafe(|| make(run)))
            .unwrap_or_else(|_| Err(Error::new("a comparison worker panicked")))
    };
    let lane = || loop {
        let mut at = line.lock();
        let (n, run) = loop {
            if at.stop || at.next == rows {
                return;
            }
            if let Some(run) = start(&mut at, false) {
                // A run taken wakes one thread; it wakes the next where
                // there may be room for both, not every thread for a run.
                if at.started - at.taken < window && at.next < rows {
                    line.room.notify_one();
                }
                break run;
            }
            at = line.room.wait(at).unwrap_or_else(|e| e.into_inner());
        };
        drop(at);
        line.give(n, make(run));
    };
    std::thread::scope(|scope| {
        let _stop = Stop(&line);
        // No more threads than runs. One that cannot be started is made up
        // for here.
        for _ in 1..threads.min(window).min(rows.div_ceil(first.rows)) {
            if parallel::spawn_scoped(scope, lane).is_err() {
                break;
            }
        }
        for n in 0.. {
            // The lock is let go of before the run is taken, which writes.
            let Some(run) = line.wait_for(n, start, make) else {
                return Ok(line.lock().longest);
            };
            take(run?)?;
            let mut at = line.lock();
            let done = at.runs[n % window].0;
            at.held.rows -= done.rows;
            at.held.text = at.held.text.saturating_sub(done.text);
            at.taken = n + 1;
            drop(at);
            line.room.notify_one();
        }
        unreachable!("the runs end before their numbers do")
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// Rows of 0 to 2,000 bytes, a few of 300,000, forty of those in a row,
    /// and one alone and three in a row longer than a mebibyte.
    fn length(row: usize) -> usize {
        let mixed = (row as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 40;
        match row {
            9_000 | 9_100..9_103 => 1_500_000,
            12_000..12_040 => 300_000,
            _ if mixed.is_multiple_of(997) => 300_000,
            _ => mixed as usize % 2_001,
        }
    }

    #[test]
    fn the_rows_come_in_order_and_no_more_are_held_than_the_most() {
        const PAST: usize = 10_200;
        for threads in [1, 2, 3, 4, 16] {
            for rows in [0, 1, 2, 511, 512, 513, 20_000] {
                for bound in [None, Some(100_000), Some(1 << 20)] {
                    let most = Most {
                        rows: 4_096,
                        text: bound,
                    };
                    let (held_rows, held_text) = (AtomicUsize::new(0), AtomicUsize::new(0));
                    // The last row another thread made.
                    let theirs = AtomicUsize::new(0);
                    let taker = std::thread::current().id();
                    let make = |run: Range<usize>| {
                        let text = run.clone().map(length).sum::<usize>();
                        let rows = held_rows.fetch_add(run.len(), Ordering::SeqCst) + run.len();
                        let text = held_text.fetch_add(text, Ordering::SeqCst) + text;
                        assert!(rows <= most.rows, "{rows} rows held");
                        let here = std::thread::current().id() == taker;
                        if let Some(t) = bound {
                            // Past the most only as one row alone, made here.
                            let alone = rows == 1 && here;
                            assert!(text <= t || alone, "{text} bytes in {rows} rows held");
                        }
                        if !here {
                            theirs.fetch_max(run.end, Ordering::SeqCst);
                        }
                        Ok(run)
                    };
                    let mut next = 0;
                    let longest = made_in_order(rows, most, threads, by_row(length), make, |run| {
                        assert_eq!(run.start, next);
                        assert!(!run.is_empty());
                        next = run.end;
                        // Room is given back: past half the rows the threads
                        // still make some, not the taker alone. Waited for
                        // where no run near is longer than its share, so the
                        // next one has room: among the rows of 300,000 the
                        // taker's own runs can fill it, and it would wait
                        // here for a run that waits for it.
                        if threads > 1 && bound != Some(100_000) && run.contains(&PAST) {
                            let since = std::time::Instant::now();
                            while theirs.load(Ordering::SeqCst) <= PAST {
                                assert!(since.elapsed().as_secs() < 20, "the taker makes all");
                                std::thread::sleep(std::time::Duration::from_micros(100));
                            }
                        }
                        // Slow here, so that the threads make all there is room for.
                        if (12_000..12_040).contains(&run.start) {
                            std::thread::sleep(std::time::Duration::from_micros(500));
                        }
                        held_rows.fetch_sub(run.len(), Ordering::SeqCst);
                        held_text.fetch_sub(run.map(length).sum(), Ordering::SeqCst);
                        Ok(())
                    })
                    .expect("made");
                    assert_eq!(next, rows, "{threads} threads");
                    let most_of = (0..rows).map(length).max().unwrap_or(0);
                    assert_eq!(longest, bound.map_or(0, |_| most_of));
                }
            }
        }
    }

    /// A row longer than the most is made by the thread that takes it, each
    /// time, also where another thread is there first.
    #[test]
    fn rows_longer_than_the_most_are_made_by_the_taker() {
        let most = Most {
            rows: 4_096,
            text: Some(1 << 20),
        };
        let taker = std::thread::current().id();
        for threads in [2, 4, 16] {
            for _ in 0..20 {
                let make = |run: Range<usize>| {
                    assert_eq!(std::thread::current().id(), taker, "row {}", run.start);
                    assert_eq!(run.len(), 1);
                    Ok(run)
                };
                let made = made_in_order(8, most, threads, by_row(|_| 1_500_000), make, |_| {
                    std::thread::sleep(std::time::Duration::from_micros(50));
                    Ok(())
                });
                assert_eq!(made.expect("made"), 1_500_000);
            }
        }
    }

    #[test]
    fn the_first_refusal_in_the_rows_order_is_the_one_returned() {
        let most = Most {
            rows: 4_096,
            text: None,
        };
        for threads in [1, 2, 4, 16] {
            let make = |run: Range<usize>| match run.clone().find(|r| *r >= 9_000) {
                Some(row) => Err(Error::new(format!("row {row}"))),
                None => Ok(run),
            };
            let mut taken = 0;
            let refused = made_in_order(20_000, most, threads, by_row(length), make, |run| {
                taken = run.end;
                Ok(())
            });
            assert_eq!(refused.expect_err("refused").to_string(), "row 9000");
            assert!(taken <= 9_000 && taken + 4_096 >= 9_000, "{taken}");
            // A refusal of what takes the rows ends the threads too.
            let refused = made_in_order(20_000, most, threads, by_row(length), Ok, |run| {
                if run.end > 5_000 {
                    Err(Error::new("full"))
                } else {
                    Ok(())
                }
            });
            assert_eq!(refused.expect_err("refused").to_string(), "full");
        }
    }

    #[test]
    fn a_panic_making_a_run_is_an_error_not_a_hang() {
        let most = Most {
            rows: 4_096,
            text: None,
        };
        for threads in [1, 4] {
            let make = |run: Range<usize>| {
                assert!(!run.contains(&9_000), "a panic this test makes");
                Ok(run)
            };
            let ended = made_in_order(20_000, most, threads, by_row(length), make, |_| Ok(()));
            assert_eq!(
                ended.expect_err("panicked").to_string(),
                "a comparison worker panicked"
            );
        }
    }
}
