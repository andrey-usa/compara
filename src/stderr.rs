//! What a run says on standard error, beside its answer: notes, progress,
//! timings and its error.
//!
//! A standard error that takes no more, a log on a full disk or past a file
//! size limit, loses what is said there and nothing else: the run goes on, and
//! ends in the exit code it had. `eprintln!` panics instead, which ended in
//! exit 101 a run whose answer was written.

use std::fmt::Write as _;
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
///
/// A message names what a file or a listing calls its own: columns, objects,
/// files in a folder. A control character in such a name is written as its
/// escape, or a terminal would act on it. Nothing is allocated for that: a run
/// that is out of memory says so here.
pub fn line(line: std::fmt::Arguments) {
    let _ = Escaped(std::io::stderr().lock()).write_fmt(line);
}

/// Writes text to `W`, a control character but a line feed or a tab as its
/// escape.
struct Escaped<W>(W);

impl<W: Write> std::fmt::Write for Escaped<W> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        let acts = |c: char| c.is_control() && !matches!(c, '\n' | '\t');
        let mut from = 0;
        let mut put = || -> std::io::Result<()> {
            for (at, c) in text.char_indices().filter(|&(_, c)| acts(c)) {
                self.0.write_all(&text.as_bytes()[from..at])?;
                write!(self.0, "{}", c.escape_default())?;
                from = at + c.len_utf8();
            }
            self.0.write_all(&text.as_bytes()[from..])
        };
        put().map_err(|_| std::fmt::Error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_control_character_is_written_as_its_escape() {
        let mut out = Escaped(Vec::new());
        let name = "\u{1b}[2Jid\u{9b}é\r\u{7f}";
        writeln!(out, "note:\t{name}, x").unwrap();
        let said = String::from_utf8(out.0).unwrap();
        assert_eq!(said, "note:\t\\u{1b}[2Jid\\u{9b}é\\r\\u{7f}, x\n");
    }
}
