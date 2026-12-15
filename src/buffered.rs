//! A reader and a writer through a buffer taken with a check.
//!
//! `BufReader::with_capacity` and `BufWriter::with_capacity` take their
//! buffer with no failure path but the abort: under a heap limit (`ulimit -d`,
//! or a container's) a megabyte asked for when another thread had just taken
//! the heap ended the process on signal 6 ("memory allocation of 1048576
//! bytes failed") where a refusal says what to raise. These take theirs
//! through [`crate::alloc`], or from a caller that has its own refusal, and
//! otherwise do what the std types do.

use std::io::{BufRead, ErrorKind, Read, Write};

use crate::error::Result;

/// A reader through a buffer taken with a check, where a `BufReader`'s
/// allocation has no failure path but the abort.
pub(crate) struct Buffered<R> {
    inner: R,
    buf: Box<[u8]>,
    at: usize,
    end: usize,
}

impl<R: Read> Buffered<R> {
    /// `inner` read through `size` bytes, or the refusal naming `what`.
    pub(crate) fn new(inner: R, size: usize, what: &str) -> Result<Self> {
        let buf = crate::alloc::filled(0u8, size, what)?;
        Ok(Self::with_buffer(inner, buf.into_boxed_slice()))
    }

    /// `inner` read through `buf`, taken by the caller.
    pub(crate) fn with_buffer(inner: R, buf: Box<[u8]>) -> Self {
        Buffered {
            inner,
            buf,
            at: 0,
            end: 0,
        }
    }
}

impl<R: Read> Read for Buffered<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.at == self.end && out.len() >= self.buf.len() {
            return self.inner.read(out);
        }
        let have = self.fill_buf()?;
        let n = have.len().min(out.len());
        out[..n].copy_from_slice(&have[..n]);
        self.consume(n);
        Ok(n)
    }

    /// What the buffer holds already is copied without a call per piece: a
    /// sorted run's row is read as two of these.
    #[inline]
    fn read_exact(&mut self, mut out: &mut [u8]) -> std::io::Result<()> {
        if self.end - self.at >= out.len() {
            out.copy_from_slice(&self.buf[self.at..self.at + out.len()]);
            self.at += out.len();
            return Ok(());
        }
        while !out.is_empty() {
            match self.read(out) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(n) => out = &mut out[n..],
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

impl<R: Read> BufRead for Buffered<R> {
    #[inline]
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        if self.at >= self.end {
            self.end = loop {
                match self.inner.read(&mut self.buf) {
                    Ok(n) => break n,
                    Err(e) if e.kind() == ErrorKind::Interrupted => {}
                    Err(e) => return Err(e),
                }
            };
            self.at = 0;
        }
        Ok(&self.buf[self.at..self.end])
    }

    #[inline]
    fn consume(&mut self, n: usize) {
        self.at = (self.at + n).min(self.end);
    }
}

/// A writer through a buffer taken with a check, as [`Buffered`]'s is. The
/// buffer is a slice filled up to `len`: as a `Vec`, which checks its room
/// again on every write, a part whose column is replaced, written a field at
/// a time, took 3% more instructions to copy than through a `BufWriter`.
///
/// Nothing is written on drop: what the buffer holds goes out by
/// [`Write::flush`] or [`Flushed::into_inner`], whose errors are the
/// caller's to see.
pub(crate) struct Flushed<W: Write> {
    inner: W,
    buf: Box<[u8]>,
    len: usize,
}

impl<W: Write> Flushed<W> {
    /// `inner` written through `size` bytes, or the refusal naming `what`.
    pub(crate) fn new(inner: W, size: usize, what: &str) -> Result<Self> {
        let buf = crate::alloc::filled(0u8, size, what)?;
        Ok(Self::with_buffer(inner, buf.into_boxed_slice()))
    }

    /// `inner` written through `buf`, taken by the caller.
    pub(crate) fn with_buffer(inner: W, buf: Box<[u8]>) -> Self {
        Flushed { inner, buf, len: 0 }
    }

    /// The buffer written out, kept for what follows.
    fn drain(&mut self) -> std::io::Result<()> {
        self.inner.write_all(&self.buf[..self.len])?;
        self.len = 0;
        Ok(())
    }

    /// What the buffer holds written out, and the writer it went to.
    pub(crate) fn into_inner(mut self) -> std::io::Result<W> {
        self.drain()?;
        Ok(self.inner)
    }

    /// All of `from` copied through the buffer, read straight into its free
    /// room as `std::io::copy` reads into a `BufWriter`'s, so the bytes are
    /// not copied once more on the way; the bytes copied.
    pub(crate) fn copy_from<R: Read + ?Sized>(&mut self, from: &mut R) -> std::io::Result<u64> {
        if self.buf.is_empty() {
            return std::io::copy(from, &mut self.inner);
        }
        let mut copied = 0u64;
        loop {
            if self.len == self.buf.len() {
                self.drain()?;
            }
            match from.read(&mut self.buf[self.len..]) {
                Ok(0) => return Ok(copied),
                Ok(n) => {
                    self.len += n;
                    copied += n as u64;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }

    /// [`Write::write_all`] for what does not fit: the buffer is written
    /// out first, and what is as large as the buffer goes straight through.
    #[cold]
    #[inline(never)]
    fn write_all_past(&mut self, data: &[u8]) -> std::io::Result<()> {
        self.drain()?;
        if data.len() >= self.buf.len() {
            return self.inner.write_all(data);
        }
        self.buf[..data.len()].copy_from_slice(data);
        self.len = data.len();
        Ok(())
    }
}

impl<W: Write> Write for Flushed<W> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.write_all(data)?;
        Ok(data.len())
    }

    /// What fits is copied, as `BufWriter`'s does; what does not, by
    /// [`Flushed::write_all_past`].
    #[inline]
    fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        let end = self.len + data.len();
        if end > self.buf.len() {
            return self.write_all_past(data);
        }
        self.buf[self.len..end].copy_from_slice(data);
        self.len = end;
        Ok(())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.drain()?;
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reader that hands out at most `step` bytes a call, interrupted
    /// before every other one.
    struct Trickle<'a> {
        data: &'a [u8],
        step: usize,
        interrupt: bool,
    }

    impl Read for Trickle<'_> {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            self.interrupt = !self.interrupt;
            if self.interrupt {
                return Err(ErrorKind::Interrupted.into());
            }
            let n = self.step.min(out.len()).min(self.data.len());
            out[..n].copy_from_slice(&self.data[..n]);
            self.data = &self.data[n..];
            Ok(n)
        }
    }

    fn text(n: usize) -> Vec<u8> {
        (0..n).map(|i| (i * 31 % 251) as u8).collect()
    }

    #[test]
    fn a_read_through_the_buffer_gives_the_bytes_in_order() {
        let want = text(10_000);
        for capacity in [1, 7, 64, 4096, 20_000] {
            for step in [1, 3, 100, 5000] {
                for piece in [1, 5, 33, 4096, 30_000] {
                    let mut r = Buffered::new(
                        Trickle {
                            data: &want,
                            step,
                            interrupt: false,
                        },
                        capacity,
                        "a buffer",
                    )
                    .unwrap();
                    let mut got = Vec::new();
                    let mut out = vec![0u8; piece];
                    loop {
                        match r.read(&mut out) {
                            Ok(0) => break,
                            Ok(n) => got.extend_from_slice(&out[..n]),
                            Err(e) if e.kind() == ErrorKind::Interrupted => {}
                            Err(e) => panic!("{e}"),
                        }
                    }
                    assert_eq!(got, want, "capacity {capacity}, step {step}, piece {piece}");
                }
            }
        }
    }

    #[test]
    fn read_exact_crosses_refills_and_says_where_the_bytes_ran_out() {
        let want = text(1000);
        for capacity in [1, 9, 128, 2000] {
            let mut r = Buffered::new(
                Trickle {
                    data: &want,
                    step: 37,
                    interrupt: false,
                },
                capacity,
                "a buffer",
            )
            .unwrap();
            let mut got = vec![0u8; 999];
            r.read_exact(&mut got[..400]).unwrap();
            r.read_exact(&mut got[400..]).unwrap();
            assert_eq!(got, want[..999], "capacity {capacity}");
            let mut two = [0u8; 2];
            let err = r.read_exact(&mut two).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::UnexpectedEof, "capacity {capacity}");
        }
    }

    #[test]
    fn writes_through_the_buffer_give_the_bytes_in_order() {
        let want = text(10_000);
        for capacity in [0, 1, 7, 64, 4096, 20_000] {
            // Written in pieces of every size, some past the buffer.
            let mut w = Flushed::new(Vec::new(), capacity, "a buffer").unwrap();
            let mut at = 0;
            for piece in [1, 5000, 3, 63, 64, 65, 4000].iter().cycle() {
                if at == want.len() {
                    break;
                }
                let end = (at + piece).min(want.len());
                w.write_all(&want[at..end]).unwrap();
                at = end;
            }
            let got = w.into_inner().unwrap();
            assert_eq!(got, want, "capacity {capacity}");
        }
    }

    #[test]
    fn a_copy_through_the_buffer_gives_the_bytes_in_order() {
        let want = text(10_000);
        for capacity in [0, 1, 7, 64, 4096, 20_000] {
            // From a reader that trickles and is interrupted, after a write.
            for step in [1, 100, 5000] {
                let mut w = Flushed::new(Vec::new(), capacity, "a buffer").unwrap();
                w.write_all(&want[..10]).unwrap();
                let mut from = Trickle {
                    data: &want[10..],
                    step,
                    interrupt: false,
                };
                assert_eq!(w.copy_from(&mut from).unwrap(), (want.len() - 10) as u64);
                w.flush().unwrap();
                assert_eq!(w.inner, want, "capacity {capacity}, step {step}");
            }
        }
    }

    #[test]
    fn a_buffer_past_the_heap_is_refused_naming_it() {
        let err = Buffered::new(&b""[..], usize::MAX / 2, "the test's read buffer")
            .err()
            .expect("refused");
        assert!(err.to_string().contains("the test's read buffer"), "{err}");
        let err = Flushed::new(Vec::new(), usize::MAX / 2, "the test's write buffer")
            .err()
            .expect("refused");
        assert!(err.to_string().contains("the test's write buffer"), "{err}");
    }
}
