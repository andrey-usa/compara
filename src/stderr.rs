//! What a run says on standard error, beside its answer: notes, progress,
//! timings and its error.
//!
//! A standard error that takes no more, a log on a full disk or past a file
//! size limit, loses what is said there and nothing else: the run goes on, and
//! ends in the exit code it had. `eprintln!` panics instead, which ended in
//! exit 101 a run whose answer was written.

use std::io::Write;

/// A line on standard error, as `eprintln!` takes it, dropped where it cannot
/// be written. Everything the program says there goes through here but a
/// panic's own line; clippy refuses an `eprintln!`.
#[macro_export]
macro_rules! tell {
    ($($line:tt)*) => {
        $crate::stderr::line(format_args!("{}\n", format_args!($($line)*)))
    };
}

/// Writes `line`, which ends in a line feed, or drops it. See [`tell!`].
pub fn line(line: std::fmt::Arguments) {
    let _ = std::io::stderr().lock().write_fmt(line);
}
