//! What a run's temporary files take of the temporary directory's room.
//!
//! Each was checked alone, against the free space of its moment, or not at
//! all: a directory's compressed parts, 3 MB of them, wrote until the disk
//! was full, and two inputs read at once passed it together. Every one now
//! has a [`Claim`] on the one [`Ledger`] of this process: what it is about to
//! write is taken there first, or refused, and given back when the file goes.

use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use super::{human, temp_full};
use crate::error::{Error, Result};

/// What the temporary files of this process have taken of the room the
/// temporary directory had when the first of them was made. Measured again
/// once none is left, so that a later run in the same process (a library
/// caller's) starts from the disk as it is then, and when a file would be
/// refused, for room something else has given back since. Where the platform
/// or the filesystem gives no free space, nothing is refused.
///
/// The downloads in flight have a smaller room of their own in it
/// ([`Ledger::download_room`]): they leave [`reserve`] free, for the run's
/// other files and for everything else that writes there. The other files
/// may take all there is.
pub(super) struct Ledger {
    files: Vec<Held>,
    /// The free bytes, where the platform says.
    free: Option<u64>,
    downloads: Downloads,
}

/// One temporary file's part of the [`Ledger`].
struct Held {
    id: u64,
    took: u64,
    /// Of `took`, what was not downloaded: written by the run itself.
    own: u64,
    /// Of `took`, what may not be on the disk yet.
    unwritten: u64,
}

/// The downloads in flight.
struct Downloads {
    in_flight: usize,
    /// The free bytes when the first of them began, with what the run's own
    /// files had written by then, and the part of them kept free, where the
    /// platform says.
    free: Option<(u64, u64)>,
    taken: u64,
}

static LEDGER: Mutex<Ledger> = Mutex::new(Ledger::new());

pub(super) fn ledger() -> MutexGuard<'static, Ledger> {
    // A panic while held leaves counts that are still counts.
    LEDGER.lock().unwrap_or_else(|e| e.into_inner())
}

/// The temporary directory's free and total bytes ([`super::disk_space`]),
/// or in the suite a disk of the test's choosing.
pub(super) fn temp_disk() -> Option<(u64, u64)> {
    #[cfg(test)]
    if let Some(disk) = tests::disk() {
        return Some(disk);
    }
    super::disk_space(&std::env::temp_dir())
}

/// The free space a download leaves on the temporary directory's
/// filesystem: 1 GiB or 5% of the filesystem, whichever is more, for the
/// rest of the run (a decompressed copy, `sortmerge`'s runs, the exports)
/// and for everything else that writes there, 5% being ext4's own reserve
/// and where disk monitoring commonly warns. At most half the free space,
/// so that a small or nearly full one (a container's tmpfs) still takes a
/// file of up to half of what it has.
fn reserve(free: u64, total: u64) -> u64 {
    (1u64 << 30).max(total / 20).min(free / 2)
}

impl Ledger {
    const fn new() -> Ledger {
        Ledger {
            files: Vec::new(),
            free: None,
            downloads: Downloads {
                in_flight: 0,
                free: None,
                taken: 0,
            },
        }
    }

    /// A temporary file is about to be made: the first measures the disk.
    fn open(&mut self, id: u64, disk: impl FnOnce() -> Option<(u64, u64)>) {
        if self.files.is_empty() {
            // A filesystem of no size is one that does not say.
            self.free = disk().filter(|&(_, total)| total > 0).map(|(free, _)| free);
        }
        self.files.push(Held {
            id,
            took: 0,
            own: 0,
            unwritten: 0,
        });
    }

    fn close(&mut self, id: u64) {
        self.files.retain(|f| f.id != id);
    }

    fn sum(&self, of: impl Fn(&Held) -> u64) -> u64 {
        self.files.iter().map(of).fold(0, u64::saturating_add)
    }

    /// What every temporary file has taken.
    fn taken(&self) -> u64 {
        self.sum(|f| f.took)
    }

    /// Takes `n` bytes more for the file `id`, all it took before being
    /// written by now; or, with no room for them, the bytes there were for
    /// every file and what they have taken of those.
    fn take(
        &mut self,
        id: u64,
        n: u64,
        downloaded: bool,
        disk: impl FnOnce() -> Option<(u64, u64)>,
    ) -> std::result::Result<(), (u64, u64)> {
        if let Some(file) = self.files.iter_mut().find(|f| f.id == id) {
            file.unwritten = 0;
        }
        let taken = self.taken();
        if let Some(free) = self.free
            && taken.saturating_add(n) > free
        {
            // Something else may have given room back since.
            let unwritten = self.sum(|f| f.unwritten);
            let now = disk().map_or(0, |(now, _)| {
                now.saturating_add(taken).saturating_sub(unwritten)
            });
            let free = free.max(now);
            self.free = Some(free);
            if taken.saturating_add(n) > free {
                return Err((free, taken));
            }
        }
        if let Some(file) = self.files.iter_mut().find(|f| f.id == id) {
            file.took = file.took.saturating_add(n);
            file.unwritten = n;
            if !downloaded {
                file.own = file.own.saturating_add(n);
            }
        }
        Ok(())
    }
}

/// The downloads' part, which [`super::remote`] keeps to.
#[cfg_attr(not(feature = "cloud"), allow(dead_code))]
impl Ledger {
    /// A download begins: the first in flight measures the disk.
    ///
    /// What the run's own files have written is counted as free: they draw
    /// on what is kept free ([`Ledger::left_free`]), and a download beside
    /// one would otherwise have less room the later it began, so that the
    /// same run was refused or not by which input came first.
    pub(super) fn join(&mut self, disk: impl FnOnce() -> Option<(u64, u64)>) {
        if self.downloads.in_flight == 0 {
            let own = self.sum(|f| f.own);
            let written = self.sum(|f| f.own.saturating_sub(f.unwritten));
            let downloaded = self.sum(|f| f.took.saturating_sub(f.own));
            let began = self.free.unwrap_or(0).saturating_sub(downloaded);
            self.downloads.free = disk().map(|(now, total)| {
                // How much of a write in hand is on the disk is not known:
                // the free bytes there were at first say.
                let free = began.clamp(now.saturating_add(written), now.saturating_add(own));
                (free, reserve(free, total))
            });
            self.downloads.taken = 0;
        }
        self.downloads.in_flight += 1;
    }

    /// A download is over, and `back` of what it took is not on the disk.
    pub(super) fn leave(&mut self, back: u64) {
        self.downloads.in_flight -= 1;
        self.downloads.taken -= back;
    }

    /// What the downloads may take together: `u64::MAX` where the platform
    /// gives no free space.
    pub(super) fn download_room(&self) -> u64 {
        self.downloads
            .free
            .map_or(u64::MAX, |(free, kept)| free - kept)
    }

    /// The free bytes when the downloads in flight began, the run's own
    /// files not counted, and the part of them kept free.
    pub(super) fn download_free(&self) -> Option<(u64, u64)> {
        self.downloads.free
    }

    /// What the downloads in flight have taken together.
    pub(super) fn downloaded(&self) -> u64 {
        self.downloads.taken
    }

    /// Takes `n` bytes for a download, if the downloads have room for them.
    pub(super) fn take_download(&mut self, n: u64) -> bool {
        match self.downloads.taken.checked_add(n) {
            Some(taken) if taken <= self.download_room() => {
                self.downloads.taken = taken;
                true
            }
            _ => false,
        }
    }

    /// The free bytes that are still to be there while downloads are in
    /// flight, unless something other than this run takes them: those kept
    /// free, less what the run's own files have taken, which is what they are
    /// kept for.
    pub(super) fn left_free(&self) -> Option<u64> {
        let (_, kept) = self.downloads.free?;
        Some(kept.saturating_sub(self.sum(|f| f.own)))
    }
}

/// One temporary file's claim on the [`Ledger`], from before it is made
/// until nothing holds the file open.
pub(crate) struct Claim(u64);

impl Claim {
    pub(super) fn new() -> Claim {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        ledger().open(id, temp_disk);
        Claim(id)
    }

    /// Takes the `n` bytes about to be written to the file, or refuses them:
    /// `what` is the input, or the part of one, they are of.
    pub(super) fn take(&self, n: u64, what: &str) -> Result<()> {
        self.ask(n, false, None, what)
    }

    /// [`Claim::take`] for all `n` bytes of a download, before they come.
    #[cfg_attr(not(feature = "cloud"), allow(dead_code))]
    pub(super) fn take_download(&self, n: u64, what: &str) -> Result<()> {
        self.ask(n, true, Some(n), what)
    }

    /// [`Claim::take`] for the next `n` bytes of a download of no known size.
    #[cfg_attr(not(feature = "cloud"), allow(dead_code))]
    pub(super) fn take_downloaded(&self, n: u64, what: &str) -> Result<()> {
        self.ask(n, true, None, what)
    }

    /// Takes `n` bytes; a refusal says that `what` needs `known` of them, or
    /// where that is not known more than are left.
    fn ask(&self, n: u64, downloaded: bool, known: Option<u64>, what: &str) -> Result<()> {
        let took = ledger().take(self.0, n, downloaded, temp_disk);
        took.map_err(|(free, taken)| {
            let needs = match known {
                Some(n) => human(n),
                None => format!("more than the {} left", human(free.saturating_sub(taken))),
            };
            no_room(what, &needs, free, taken)
        })
    }

    /// All that was taken is on the disk by now.
    #[cfg_attr(not(feature = "cloud"), allow(dead_code))]
    pub(super) fn written(&self) {
        if let Some(file) = ledger().files.iter_mut().find(|f| f.id == self.0) {
            file.unwritten = 0;
        }
    }

    /// Gives back `n` bytes of the last taken, which were not written.
    pub(super) fn give(&self, n: u64) {
        if let Some(file) = ledger().files.iter_mut().find(|f| f.id == self.0) {
            file.took = file.took.saturating_sub(n);
            file.own = file.own.saturating_sub(n);
            file.unwritten = file.unwritten.saturating_sub(n);
        }
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        ledger().close(self.0);
    }
}

fn no_room(what: &str, needs: &str, free: u64, taken: u64) -> Error {
    let held = if taken > 0 {
        format!(
            ", {} of it taken by this run's temporary files so far",
            human(taken)
        )
    } else {
        String::new()
    };
    Error::new(format!(
        "{what} needs {needs} in the temporary directory {} (TMPDIR), which had {} free{held}; \
         set TMPDIR to a larger disk (in Kubernetes, an emptyDir with room for it)",
        std::env::temp_dir().display(),
        human(free)
    ))
}

/// A failed write to a temporary file of what `what` names: no room for it, on
/// a disk something other than this run's files then filled or past the most
/// one file may hold, is said as that, and not as `what` being unreadable.
pub(super) fn write_failed(e: std::io::Error, what: &str) -> std::io::Error {
    if super::no_room(&e) {
        // One `what` is "standard input, decompressed,".
        let what = what.trim_end_matches(',');
        return std::io::Error::other(Error::new(format!("{what}: {}", temp_full(&e))));
    }
    e
}

/// A writer to a temporary file that takes each write from the file's claim
/// first. A refusal is the write's error ([`super::refusal_or`]).
pub(super) struct Claimed<W> {
    out: W,
    claim: std::sync::Arc<Claim>,
    what: String,
}

impl<W: Write> Claimed<W> {
    pub(super) fn new(out: W, claim: &std::sync::Arc<Claim>, what: &str) -> Claimed<W> {
        Claimed {
            out,
            claim: claim.clone(),
            what: what.to_string(),
        }
    }
}

impl<W: Write> Write for Claimed<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = buf.len() as u64;
        self.claim
            .take(n, &self.what)
            .map_err(std::io::Error::other)?;
        let wrote = self.out.write(buf);
        let short = n - wrote.as_ref().map_or(0, |&k| k as u64);
        if short > 0 {
            self.claim.give(short);
        }
        wrote.map_err(|e| write_failed(e, &self.what))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::{Source, Want};
    use super::*;
    use std::path::{Path, PathBuf};

    const M: u64 = 1 << 20;

    /// A disk of the test's choosing, its free and total bytes, for
    /// [`temp_disk`].
    pub(in super::super) static FAKE_DISK: Mutex<Option<(u64, u64)>> = Mutex::new(None);

    /// Held by each test that sets [`FAKE_DISK`]: the ledger is the process's.
    #[cfg_attr(not(feature = "cloud"), allow(dead_code))]
    pub(in super::super) static ONE_DISK: Mutex<()> = Mutex::new(());

    /// Where the files are that a disk of 32 MB holds ([`on_a_small_disk`]).
    static SMALL: Mutex<Option<PathBuf>> = Mutex::new(None);

    /// The bytes of the files in `dir`, asked of each file: on Windows the
    /// directory's own record of one still being written is behind.
    pub(in super::super) fn held_in(dir: &Path) -> u64 {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| std::fs::metadata(e.ok()?.path()).ok())
            .map(|m| m.len())
            .sum()
    }

    /// The disk a test chose, less what the files on it hold.
    pub(super) fn disk() -> Option<(u64, u64)> {
        let (free, total) = (*FAKE_DISK.lock().unwrap_or_else(|e| e.into_inner()))?;
        let held = SMALL.lock().unwrap().as_deref().map_or(0, held_in);
        Some((free.saturating_sub(held), total))
    }

    /// Runs `test`, the body of the test called `name`, where the temporary
    /// directory is on a disk of 32 MB with nothing on it: in a process of
    /// its own, for the ledger and TMPDIR are the process's. It is given a
    /// directory for its inputs, which is not on that disk.
    ///
    /// Passes if `test` does, the disk never held more than its size, and
    /// nothing is left there.
    pub(in super::super) fn on_a_small_disk(name: &str, test: impl FnOnce(&Path)) {
        const CHILD: &str = "COMPARA_TEST_SMALL_DISK";
        if let Some(scratch) = std::env::var_os(CHILD) {
            let scratch = PathBuf::from(scratch);
            let tmp = std::env::temp_dir();
            *SMALL.lock().unwrap() = Some(tmp.clone());
            *FAKE_DISK.lock().unwrap() = Some((32 * M, 32 * M));
            let over = std::sync::atomic::AtomicBool::new(false);
            let peak = std::thread::scope(|s| {
                let watch = s.spawn(|| {
                    let mut peak = 0;
                    while !over.load(Ordering::Relaxed) {
                        peak = held_in(&tmp).max(peak);
                        std::thread::yield_now();
                    }
                    peak
                });
                let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    test(&scratch);
                }));
                over.store(true, Ordering::Relaxed);
                let peak = watch.join().unwrap();
                done.unwrap_or_else(|e| std::panic::resume_unwind(e));
                peak
            });
            assert!(peak <= 32 * M, "{} on a disk of 32 MB", human(peak));
            assert_eq!(std::fs::read_dir(&tmp).unwrap().count(), 0, "files left");
            return;
        }
        let scratch = std::env::temp_dir().join(format!(
            "compara-small-disk-{}-{}",
            std::process::id(),
            name.rsplit("::").next().unwrap()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        let tmp = scratch.join("tmp");
        std::fs::create_dir_all(&tmp).unwrap();
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--test-threads=1", "--nocapture"])
            .env(CHILD, &scratch)
            .env("TMPDIR", &tmp)
            .env("TMP", &tmp)
            .env("TEMP", &tmp)
            .output()
            .unwrap();
        let _ = std::fs::remove_dir_all(&scratch);
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && said.contains("1 passed"),
            "{said}{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// `n` bytes of CSV rows, header and all.
    pub(in super::super) fn rows(n: u64) -> Vec<u8> {
        let mut text = b"id,v\n".to_vec();
        while (text.len() as u64) < n {
            text.extend_from_slice(b"1,0123456789abcdef0123456789\n");
        }
        text.truncate(n as usize - 1);
        text.push(b'\n');
        text
    }

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        e.write_all(bytes).unwrap();
        e.finish().unwrap()
    }

    fn put(dir: &Path, name: &str, bytes: &[u8]) {
        let path = dir.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }

    fn open(dir: &Path) -> Result<Source> {
        Source::open(dir.to_str().unwrap(), &Want::all())
    }

    /// The refusal of `input`, which is to name `part`, the room there was
    /// and where, and what to do.
    fn refused(input: Result<Source>, part: &str) -> String {
        let e = match input {
            Ok(source) => panic!("{part} was read: {:?}", source.steps()),
            Err(e) => e.to_string(),
        };
        for said in [
            part,
            " needs more than the ",
            std::env::temp_dir().to_str().unwrap(),
            "(TMPDIR), which had 32.0 MB free",
            "set TMPDIR to a larger disk",
        ] {
            assert!(e.contains(said), "no {said:?} in: {e}");
        }
        e
    }

    /// The parts of a directory, each small enough by itself, are held to
    /// the temporary directory's room together, by what they expand to: they
    /// had filled the disk, and then the part that met the end of it was
    /// said to be unreadable.
    #[test]
    fn a_directory_s_compressed_parts_stop_within_the_disk() {
        on_a_small_disk(
            "source::ledger::tests::a_directory_s_compressed_parts_stop_within_the_disk",
            |dir| {
                let part = gzip(&rows(12 * M));
                let table = dir.join("table");
                for name in ["1.csv.gz", "2.csv.gz"] {
                    put(&table, name, &part);
                }
                assert_eq!(open(&table).unwrap().stored_size(), 2 * part.len() as u64);
                put(&table, "3.csv.gz", &part);
                let e = refused(open(&table), "3.csv.gz");
                assert!(
                    e.contains("of it taken by this run's temporary files"),
                    "{e}"
                );
            },
        );
    }

    /// The values a path adds to each row are counted as they are written:
    /// 400 KB of short rows under a value of 200 characters are 20 MB.
    #[test]
    fn partition_values_added_to_rows_stop_within_the_disk() {
        on_a_small_disk(
            "source::ledger::tests::partition_values_added_to_rows_stop_within_the_disk",
            |dir| {
                let text = format!("id,v\n{}", "1,1\n".repeat(100 << 10));
                let of = |c: &str| format!("p={}/a.csv", c.repeat(200));
                let table = dir.join("table");
                put(&table, &of("x"), text.as_bytes());
                open(&table).unwrap();
                put(&table, &of("y"), text.as_bytes());
                refused(open(&table), &format!("p={}", "y".repeat(200)));
                // JSON rows, and a part that is compressed besides.
                let json = "{\"id\":1}\n".repeat(200 << 10);
                put(&dir.join("json"), &of("z"), &gzip(json.as_bytes()));
                refused(open(&dir.join("json")), &format!("p={}", "z".repeat(200)));
            },
        );
    }

    /// Standard input has no size to check first: it is refused as it passes
    /// the room, and not as unreadable once the disk is full.
    #[test]
    fn standard_input_stops_within_the_disk() {
        on_a_small_disk(
            "source::ledger::tests::standard_input_stops_within_the_disk",
            |_| {
                Source::spool(&mut &rows(32 * M)[..]).unwrap();
                let e = refused(Source::spool(&mut &rows(32 * M + 1)[..]), "standard input");
                assert!(!e.contains("cannot read"), "{e}");
            },
        );
    }

    /// One compressed input expanded to the temporary directory, as it is
    /// where there are no in-memory files or past the memory free.
    #[cfg(unix)]
    #[test]
    fn a_compressed_input_expanded_to_disk_stops_within_it() {
        on_a_small_disk(
            "source::ledger::tests::a_compressed_input_expanded_to_disk_stops_within_it",
            |dir| {
                super::super::tests::ON_DISK.set(true);
                put(dir, "a.csv.gz", &gzip(&rows(31 * M)));
                open(&dir.join("a.csv.gz")).unwrap();
                put(dir, "b.csv.gz", &gzip(&rows(33 * M)));
                let e = refused(open(&dir.join("b.csv.gz")), "b.csv.gz");
                assert!(!e.contains("decompress"), "{e}");
            },
        );
    }

    /// Both sides of a comparison are read at once and share the room: two
    /// tables that fit alone and not together are refused before the disk is
    /// full, and a table that fits beside another is read however often it
    /// is opened again, for what a file took is given back when it goes.
    #[test]
    fn two_tables_at_once_stop_within_the_disk() {
        on_a_small_disk(
            "source::ledger::tests::two_tables_at_once_stop_within_the_disk",
            |dir| {
                put(&dir.join("a"), "1.csv", &rows(14 * M));
                put(&dir.join("b"), "1.csv", &rows(18 * M));
                put(&dir.join("c"), "1.csv", &rows(18 * M + 1));
                let a = open(&dir.join("a")).unwrap();
                for _ in 0..3 {
                    open(&dir.join("b")).unwrap();
                }
                let e = open(&dir.join("c")).err().map(|e| e.to_string());
                let e = e.expect("read past the disk");
                assert!(e.contains("which has 18.0 MB free"), "{e}");
                drop(a);
                open(&dir.join("c")).unwrap();
                let (a, c) = std::thread::scope(|s| {
                    let a = s.spawn(|| open(&dir.join("a")));
                    let c = open(&dir.join("c"));
                    (a.join().unwrap(), c)
                });
                assert!(a.is_err() || c.is_err());
            },
        );
    }

    /// The reserve: 1 GiB or 5% of TMPDIR's filesystem kept free, at most
    /// half of what is free. The downloads in flight share what the first of
    /// them measured, and the disk is measured again once none is.
    #[test]
    fn the_download_cap_keeps_a_reserve_shared_by_the_downloads_in_flight() {
        const G: u64 = 1 << 30;
        assert_eq!(reserve(100 * G, 200 * G), 10 * G);
        assert_eq!(reserve(100 * G, 10 * G), G);
        assert_eq!(reserve(64 << 20, 64 << 20), 32 << 20);
        assert_eq!(reserve(0, 64 << 20), 0);
        let mut l = Ledger::new();
        l.join(|| Some((100 * G, 200 * G)));
        assert_eq!(l.download_room(), 90 * G);
        assert!(l.take_download(50 * G));
        l.join(|| unreachable!("measured while a download is in flight"));
        assert!(l.take_download(40 * G));
        assert!(!l.take_download(1));
        assert!(!l.take_download(u64::MAX));
        assert_eq!(l.downloaded(), 90 * G);
        // One that kept its file, one that gave 40 GB back.
        l.leave(0);
        assert_eq!(l.downloaded(), 90 * G);
        l.leave(40 * G);
        l.join(|| Some((10 * G, 200 * G)));
        assert_eq!((l.download_room(), l.downloaded()), (5 * G, 0));
        l.leave(0);
        l.join(|| None);
        assert_eq!(l.download_room(), u64::MAX);
        assert!(l.take_download(u64::MAX));
    }

    /// The run's own files may take all there is, downloads' share of it
    /// included, and what they take is not laid to another program.
    #[test]
    fn a_run_s_own_files_draw_on_what_downloads_keep_free() {
        let disk = |free| move || Some((free * M, 100 * M));
        let mut l = Ledger::new();
        l.open(1, disk(100));
        l.open(2, || unreachable!("measured while a file is there"));
        assert_eq!(l.take(1, 10 * M, false, || unreachable!()), Ok(()));
        // As much room as before the 10 were written.
        l.join(disk(90));
        assert_eq!((l.download_room(), l.left_free()), (50 * M, Some(40 * M)));
        assert_eq!(l.take(2, 40 * M, true, || unreachable!()), Ok(()));
        assert_eq!(l.left_free(), Some(40 * M));
        assert_eq!(l.take(1, 30 * M, false, || unreachable!()), Ok(()));
        assert_eq!(l.left_free(), Some(10 * M));
        assert_eq!(l.take(1, 20 * M, false, || unreachable!()), Ok(()));
        assert_eq!(l.left_free(), Some(0));
        // Not a byte past the disk, whichever file it is for.
        assert_eq!(l.take(1, 1, false, disk(0)), Err((100 * M, 100 * M)));
        assert_eq!(l.take(2, 1, true, disk(0)), Err((100 * M, 100 * M)));
        // A file that goes gives back what it took.
        l.close(1);
        assert_eq!(l.taken(), 40 * M);
        assert_eq!(l.take(2, 60 * M, true, || unreachable!()), Ok(()));
        // With none left the disk is measured again.
        l.close(2);
        l.open(3, disk(7));
        assert_eq!(l.take(3, 8 * M, false, disk(7)), Err((7 * M, 0)));
    }

    /// A download has the room it has whenever it begins, before the run's
    /// own files are written, after, or while one is; what an earlier
    /// download holds, or another program took, is not in it.
    #[test]
    fn a_download_s_room_is_the_same_whenever_it_begins() {
        for on_disk in [0, 5, 20] {
            let mut l = Ledger::new();
            l.open(1, || Some((32 * M, 32 * M)));
            assert_eq!(l.take(1, 20 * M, false, || unreachable!()), Ok(()));
            l.join(|| Some(((32 - on_disk) * M, 32 * M)));
            assert_eq!((l.download_room(), l.left_free()), (16 * M, Some(0)));
            l.leave(0);
            // With 8 MB downloaded before; then another program takes 4.
            l.files[0].unwritten = 0;
            l.open(2, || unreachable!());
            assert_eq!(l.take(2, 8 * M, true, || unreachable!()), Ok(()));
            l.join(|| Some((4 * M, 32 * M)));
            assert_eq!(l.download_room(), 12 * M);
            l.leave(0);
            l.join(|| Some((0, 32 * M)));
            assert_eq!(l.download_room(), 10 * M);
        }
    }

    /// Room something else gave back is found before a file is refused, and
    /// what is taken and not on the disk yet is not taken for such room.
    #[test]
    fn a_refusal_looks_at_the_disk_again_first() {
        let disk = |free| move || Some((free * M, 100 * M));
        let mut l = Ledger::new();
        l.open(1, disk(10));
        l.open(2, disk(10));
        assert_eq!(l.take(1, 6 * M, false, disk(10)), Ok(()));
        // None of the 6 written: 10 free are 4.
        assert_eq!(l.take(2, 5 * M, false, disk(10)), Err((10 * M, 6 * M)));
        // Written, and 3 MB given back by another program: 7 free.
        l.files[0].unwritten = 0;
        assert_eq!(l.take(2, 5 * M, false, disk(7)), Ok(()));
        assert_eq!(l.free, Some(13 * M));
        // Where the platform says nothing, nothing is refused.
        for silent in [None, Some((0, 0))] {
            let mut l = Ledger::new();
            l.open(1, || silent);
            assert_eq!(l.take(1, u64::MAX, false, || silent), Ok(()));
        }
    }

    /// A write that fails gives back what it did not write, and a full disk
    /// is said as that, by the part's name.
    #[test]
    fn a_write_that_fails_is_given_back() {
        struct Full(usize);
        impl Write for Full {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                match std::mem::take(&mut self.0).min(buf.len()) {
                    0 => Err(std::io::ErrorKind::StorageFull.into()),
                    n => Ok(n),
                }
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let claim = std::sync::Arc::new(Claim::new());
        let mut w = Claimed::new(Full(300), &claim, "part.gz");
        let e = w.write_all(&[0; 1000]).unwrap_err();
        let e = super::super::refusal_or(e, Error::from).to_string();
        assert!(
            e.starts_with("part.gz: no space left in the temporary directory"),
            "{e}"
        );
        let e = write_failed(std::io::ErrorKind::FileTooLarge.into(), "it, decompressed,");
        let e = super::super::refusal_or(e, Error::from).to_string();
        assert!(e.starts_with("it, decompressed: no room in the"), "{e}");
        let took = |c: &Claim| {
            let l = ledger();
            l.files.iter().find(|f| f.id == c.0).map(|f| f.took)
        };
        assert_eq!(took(&claim), Some(300));
        let gone = Claim(claim.0);
        drop(w);
        drop(claim);
        assert_eq!(took(&gone), None);
        std::mem::forget(gone);
    }
}
