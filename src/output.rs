//! The files a run is asked to write: the HTML report, the JSON summary and
//! the export CSVs.
//!
//! Each is written beside its name under a temporary one and moved onto the
//! name when complete. A run that fails, is stopped or fills the disk leaves
//! whatever was at the name before, never half a report, and nothing reading
//! the name sees one being written.
//!
//! A symbolic link at the name is refused, not followed. The name a run is
//! given is the one file it writes there: in a shared directory (`/tmp`, a CI
//! workspace) a link someone else left at `report.html` would otherwise turn
//! the report into an overwrite of whatever the link points to. A FIFO or a
//! device named directly (`/dev/null`, `NUL` on Windows) is written as it is,
//! since it cannot be replaced and writing into it is what was asked. A file
//! the user may write at a name that takes no new file is written in place
//! too, as it was before outputs landed in one step: in a directory they may
//! not add to, in a sticky one where the file is another user's, or where the
//! file is mounted at the name. There a failed run can leave it half written,
//! and the run's error names it ([`left_incomplete`]).

use std::fs::{self, File, OpenOptions, Permissions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::error::{Error, Result};
use crate::source::{Place, WorkDir, human, make_room, no_room, no_room_in_temp, room_had};

/// One output being written. `commit` puts it at its name; dropped without a
/// commit, it leaves nothing behind.
pub struct Output {
    dest: PathBuf,
    /// The temporary file `commit` moves onto `dest`, and the mode of the file
    /// it replaces; `None` when `dest` is written in place (a FIFO, a device).
    temp: Option<(PathBuf, Option<Permissions>)>,
    /// The file the check found at `dest`, if one was there: written in
    /// place when the name takes no rename.
    checked: Option<fs::Metadata>,
    /// Taken and closed by `commit` before the rename: Windows renames an
    /// open file only when every handle on it allows it.
    file: Option<File>,
    /// The file at `dest` was emptied to be written in place: dropped before
    /// `commit` finishes it, it is left incomplete.
    emptied: bool,
    /// Written in a directory of compara's own, held open: the temporary's
    /// name and the output's, in it.
    staged: Option<(Arc<WorkDir>, String, String)>,
    /// Where `commit` leaves the finished file to be landed with the rest of
    /// its run's outputs, rather than moving it onto its name now.
    held: Option<Arc<Held>>,
}

/// Files written in place whose run failed before they were complete.
static INCOMPLETE: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The files written in place that a failed run left incomplete, taken from
/// the list, for its error to name: the old content is gone and what is there
/// is a prefix of the new one, which can look whole.
pub fn left_incomplete() -> Vec<PathBuf> {
    INCOMPLETE
        .lock()
        .map(|mut v| std::mem::take(&mut *v))
        .unwrap_or_default()
}

/// What a failed run's error adds for the files it left incomplete, or
/// nothing.
pub fn incomplete_note() -> String {
    left_incomplete()
        .iter()
        .map(|p| {
            format!(
                "; {} is left incomplete (written in place, as its directory takes no new \
                 file): fix the error and run again, or name a file in a writable directory",
                p.display()
            )
        })
        .collect()
}

fn cannot(dest: &Path, e: &io::Error) -> Error {
    match e.get_ref().and_then(|e| e.downcast_ref::<Failed>()) {
        Some(Failed(said)) => Error::new(said.as_str()),
        None => Error::new(format!("cannot write {}: {e}", dest.display())),
    }
}

/// A write to an [`Output`] that failed, said whole: the file, why, and what
/// to do ([`Output::failed`]). Its own type, for [`cannot`] to know that the
/// file is named.
#[derive(Debug)]
struct Failed(String);

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Failed {}

/// The directory `dest` is in.
fn dir_of(dest: &Path) -> &Path {
    match dest.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

/// Windows' errors for a file another program holds open without sharing it
/// the way compara asks: a sharing or a lock violation.
fn held_open(e: &io::Error) -> bool {
    cfg!(windows) && matches!(e.raw_os_error(), Some(32 | 33))
}

/// A name Windows takes as a device, not a file (`NUL`, `CON`, `COM1`, in any
/// directory and any case): the system's own reading of the name, so every
/// spelling it treats as one is one here. Writing there is what was asked,
/// and nothing can be made beside it or renamed onto it.
#[cfg(windows)]
fn names_a_device(dest: &Path) -> bool {
    use std::path::{Component, Prefix};
    let Ok(full) = std::path::absolute(dest) else {
        return false;
    };
    let mut parts = full
        .components()
        .filter(|c| !matches!(c, Component::RootDir));
    // `\\.\NUL`, not `\\.\C:\dir\file`, which names a file the long way.
    matches!(
        parts.next(),
        Some(Component::Prefix(p)) if matches!(p.kind(), Prefix::DeviceNS(_))
    ) && parts.next().is_none()
}

/// Refuses a symbolic link at `path`, the name of a file or a directory a run
/// was told to write; anything else, or nothing there, passes. The check a
/// run makes before it reads its inputs, so a refusal costs no compare; the
/// write itself checks again.
pub fn refuse_link(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            let to = fs::read_link(path)
                .map(|t| format!(" (to {})", t.display()))
                .unwrap_or_default();
            Err(Error::new(format!(
                "{} is a symbolic link{to}; compara writes only the file it is given, \
                 never through a link: name the file itself, or remove the link",
                path.display()
            )))
        }
        _ => Ok(()),
    }
}

/// Refuses, before any input is read, an output that cannot be written: a
/// directory, a read-only file, a file another program holds open without
/// sharing it the way a write needs, or a name in a directory that takes no
/// new file and names no file yet. The write checks all of this again, so a
/// file that turns unwritable between the probe and the write still fails
/// there with the same message; the probe only spares a run that could never
/// have written the name the cost of a compare.
///
/// `dir_must_exist` is set for a plain output (`-o`, `--json`): a name whose
/// directory is missing is refused here. An export's directory is created
/// after this runs, so its files are probed only when they already exist.
pub fn probe(dest: &Path, dir_must_exist: bool) -> Result<()> {
    #[cfg(windows)]
    if names_a_device(dest) {
        return Ok(());
    }
    match fs::symlink_metadata(dest) {
        Ok(meta) if meta.is_dir() => Err(Error::new(format!(
            "cannot write {}: it is a directory; name a file",
            dest.display()
        ))),
        // A FIFO or a device named directly is written as it is; opening one
        // here could block, so the write is left to say if it cannot.
        Ok(meta) if !meta.is_file() => Ok(()),
        Ok(_) => {
            OpenOptions::new()
                .write(true)
                .open(dest)
                .map_err(|e| match e.kind() {
                    io::ErrorKind::PermissionDenied => Error::new(format!(
                        "cannot write {}: {e}; the file is write-protected, and compara \
                         replaces what is at the name: make it writable or name another file",
                        dest.display()
                    )),
                    _ if held_open(&e) => Error::new(format!(
                        "cannot write {}: {e}; another program has it open: close it there \
                         and run again, or name another file",
                        dest.display()
                    )),
                    _ => cannot(dest, &e),
                })?;
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if !dir_must_exist {
                return Ok(());
            }
            let dir = dir_of(dest);
            if !dir.is_dir() {
                return Err(Error::new(format!(
                    "cannot write {}: the directory {} does not exist; create it first",
                    dest.display(),
                    dir.display()
                )));
            }
            for n in 0..16 {
                let temp = dir.join(format!(".compara-probe-{}-{n}", std::process::id()));
                match OpenOptions::new().write(true).create_new(true).open(&temp) {
                    Ok(_) => {
                        let _ = fs::remove_file(&temp);
                        return Ok(());
                    }
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(e) => {
                        return Err(Error::new(format!(
                            "cannot write {}: cannot make a file beside it to write into ({e}); \
                             compara writes there and moves the file into place, so the directory \
                             must be writable",
                            dest.display()
                        )));
                    }
                }
            }
            Err(Error::new(format!(
                "cannot write {}: no free temporary name beside it",
                dest.display()
            )))
        }
        Err(e) => Err(cannot(dest, &e)),
    }
}

impl Output {
    /// Opens `dest` for writing, as described in the module comment.
    pub fn create(dest: &Path) -> Result<Output> {
        match Output::open_for(dest, true)? {
            Some(out) => Ok(out),
            None => Err(Error::new(format!(
                "cannot write {}: it takes no temporary file",
                dest.display()
            ))),
        }
    }

    /// Opens `dest` for writing only where it is written beside its name and
    /// moved onto it: `None`, with nothing opened and the file there as it
    /// was, where it would be written in place (a FIFO, a device, a name in a
    /// directory that takes no new file). For an output written as it is made,
    /// which can fail part way: in place, that would leave a file part
    /// written where the run found a whole one.
    pub fn create_staged(dest: &Path) -> Result<Option<Output>> {
        Output::open_for(dest, false)
    }

    fn open_for(dest: &Path, in_place: bool) -> Result<Option<Output>> {
        #[cfg(windows)]
        if names_a_device(dest) {
            if !in_place {
                return Ok(None);
            }
            let file = OpenOptions::new()
                .write(true)
                .open(dest)
                .map_err(|e| cannot(dest, &e))?;
            return Ok(Some(Output {
                dest: dest.to_path_buf(),
                temp: None,
                checked: None,
                file: Some(file),
                emptied: false,
                staged: None,
                held: None,
            }));
        }
        refuse_link(dest)?;
        let mut checked = None;
        let replaced = match fs::symlink_metadata(dest) {
            Ok(meta) if meta.is_dir() => {
                return Err(Error::new(format!(
                    "cannot write {}: it is a directory; name a file",
                    dest.display()
                )));
            }
            Ok(meta) if !meta.is_file() => {
                if !in_place {
                    return Ok(None);
                }
                let file = OpenOptions::new()
                    .write(true)
                    .open(dest)
                    .map_err(|e| cannot(dest, &e))?;
                #[cfg(unix)]
                is_the_checked_file(&file, &meta).map_err(|e| cannot(dest, &e))?;
                return Ok(Some(Output {
                    dest: dest.to_path_buf(),
                    temp: None,
                    checked: None,
                    file: Some(file),
                    emptied: false,
                    staged: None,
                    held: None,
                }));
            }
            Ok(meta) => {
                // A rename ignores the mode of the file it replaces; writing
                // to the name does not. Asking the system whether this user
                // may write it keeps a write-protected file protected.
                OpenOptions::new()
                    .write(true)
                    .open(dest)
                    .map_err(|e| match e.kind() {
                        io::ErrorKind::PermissionDenied => Error::new(format!(
                            "cannot write {}: {e}; the file is write-protected, and compara \
                             replaces what is at the name: make it writable or name another file",
                            dest.display()
                        )),
                        _ if held_open(&e) => Error::new(format!(
                            "cannot write {}: {e}; another program has it open: close it there \
                             and run again, or name another file",
                            dest.display()
                        )),
                        _ => cannot(dest, &e),
                    })?;
                let mode = meta.permissions();
                checked = Some(meta);
                Some(mode)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(cannot(dest, &e)),
        };
        if dest.file_name().is_none() {
            return Err(Error::new(format!(
                "cannot write {}: it names no file",
                dest.display()
            )));
        }
        let dir = dir_of(dest);
        for n in 0..16 {
            // A name of its own, not one built from the output's: a file name
            // can be 255 bytes long and the temporary has to fit beside it.
            let temp = dir.join(format!(".compara-{}-{n}.part", std::process::id()));
            let mut open = OpenOptions::new();
            // Only where nothing is, so a link or a file at the temporary name
            // is never opened either.
            open.write(true).create_new(true);
            // Private while it is written when what it replaces is private;
            // the mode of the replaced file is put on it just before the move.
            #[cfg(unix)]
            if replaced.is_some() {
                std::os::unix::fs::OpenOptionsExt::mode(&mut open, 0o600);
            }
            match open.open(&temp) {
                Ok(file) => {
                    return Ok(Some(Output {
                        dest: dest.to_path_buf(),
                        temp: Some((temp, replaced)),
                        checked,
                        file: Some(file),
                        emptied: false,
                        staged: None,
                        held: None,
                    }));
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied && checked.is_some() => {
                    // A directory this user may not add to, holding a file
                    // they may write: written in place, as before.
                    if !in_place {
                        return Ok(None);
                    }
                    let file = OpenOptions::new()
                        .write(true)
                        .open(dest)
                        .map_err(|e| cannot(dest, &e))?;
                    #[cfg(unix)]
                    if let Some(meta) = &checked {
                        is_the_checked_file(&file, meta).map_err(|e| cannot(dest, &e))?;
                    }
                    file.set_len(0).map_err(|e| cannot(dest, &e))?;
                    return Ok(Some(Output {
                        dest: dest.to_path_buf(),
                        temp: None,
                        checked: None,
                        file: Some(file),
                        emptied: true,
                        staged: None,
                        held: None,
                    }));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return Err(Error::new(format!(
                        "cannot write {}: the directory {} does not exist; create it first",
                        dest.display(),
                        dir.display()
                    )));
                }
                Err(e) => {
                    return Err(Error::new(format!(
                        "cannot write {}: cannot make a file beside it to write into ({e}); \
                         compara writes there and moves the file into place, so the directory \
                         must be writable",
                        dest.display()
                    )));
                }
            }
        }
        Err(Error::new(format!(
            "cannot write {}: no free temporary name beside it",
            dest.display()
        )))
    }

    /// Opens `name` in `dir`, a temporary directory of compara's own, for
    /// writing: made beside it under a temporary name and moved onto it, as
    /// [`Output::create`] does, all through the directory held open.
    pub fn create_in(dir: &Arc<WorkDir>, name: &str) -> Result<Output> {
        let dest = dir.path().join(name);
        for n in 0..16 {
            let temp = format!(".compara-{}-{n}.part", std::process::id());
            match dir.create(&temp) {
                Ok(file) => {
                    return Ok(Output {
                        dest,
                        temp: None,
                        checked: None,
                        file: Some(file),
                        emptied: false,
                        staged: Some((dir.clone(), temp, name.to_string())),
                        held: None,
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(cannot(&dest, &e)),
            }
        }
        Err(Error::new(format!(
            "cannot write {}: no free temporary name beside it",
            dest.display()
        )))
    }

    /// Has [`Output::commit`] leave this output, finished, with `held`, for
    /// [`Held::land`] to put at its name with the rest of the run's outputs;
    /// `None` changes nothing.
    pub fn held_by(mut self, held: Option<&Arc<Held>>) -> Output {
        self.held = held.cloned();
        self
    }

    /// Puts the written file at its name, in one step where the name takes a
    /// rename; or, for an output [held](Output::held_by), closes it and leaves
    /// it with its run's other outputs.
    pub fn commit(mut self) -> Result<()> {
        if let Some(held) = self.held.take() {
            return held.keep(self);
        }
        if let Some(mut file) = self.file.take() {
            file.flush().map_err(|e| cannot(&self.dest, &e))?;
        }
        self.emptied = false;
        if let Some((dir, temp, name)) = self.staged.take() {
            return dir.rename(&temp, &name).map_err(|e| {
                let _ = dir.remove(&temp);
                cannot(&self.dest, &e)
            });
        }
        if let Some((temp, mode)) = self.temp.take() {
            let moved = mode
                .map_or(Ok(()), |m| fs::set_permissions(&temp, m))
                .and_then(|()| fs::rename(&temp, &self.dest));
            let landed = match (moved, &self.checked) {
                (Ok(()), _) => return Ok(()),
                // The name takes no rename though the file at it may be
                // written: another user's file in a sticky directory (EPERM),
                // or a file mounted at the name (EBUSY). Written in place, as
                // before outputs landed in one step; only where the file opened
                // can be checked to be the one found (not on Windows).
                (Err(e), Some(meta))
                    if cfg!(unix)
                        && matches!(
                            e.kind(),
                            io::ErrorKind::PermissionDenied | io::ErrorKind::ResourceBusy
                        ) =>
                {
                    copy_in_place(&temp, &self.dest, meta)
                }
                (Err(e), _) => Err(Landed::Untouched(e)),
            };
            let _ = fs::remove_file(&temp);
            landed.map_err(|e| match e {
                Landed::Untouched(e)
                    if self.checked.is_some()
                        && (held_open(&e)
                            || cfg!(windows) && e.kind() == io::ErrorKind::PermissionDenied) =>
                {
                    Error::new(format!(
                        "cannot write {}: {e}; another program may have it open, so it cannot \
                         be replaced: close it there and run again, or name another file; the \
                         file there is as it was",
                        self.dest.display()
                    ))
                }
                Landed::Untouched(e) => cannot(&self.dest, &e),
                Landed::Incomplete(e) => Error::new(format!(
                    "cannot write {}: {e}; it is left incomplete (written in place, as the name \
                     takes no rename): fix the error and run again, or name a file in a directory \
                     of your own",
                    self.dest.display()
                )),
            })?;
        }
        Ok(())
    }
}

impl Output {
    fn open(&mut self) -> io::Result<&mut File> {
        self.file
            .as_mut()
            .ok_or_else(|| io::Error::other("the output is already committed"))
    }

    /// `e`, met writing this output, with the file named and, where it found
    /// no room, the room there was and what to do. Said here, where every
    /// engine's export is written: most passed on the system's bare "No space
    /// left on device", which names no file and no directory.
    #[cold]
    fn failed(&self, e: io::Error) -> io::Error {
        if e.kind() == io::ErrorKind::Interrupted {
            return e;
        }
        let dir = dir_of(&self.dest);
        let had = self.file.as_ref().and_then(|file| room_had(dir, file));
        let todo = make_room(e.kind(), Place::Named);
        let said = match (&self.staged, had) {
            (Some((_, _, name)), _) if no_room(&e) => {
                let what = format!("{name}, on its way to object storage,");
                no_room_in_temp(&e, e.kind(), &what, had).to_string()
            }
            // The room there does not explain a limit on one file's size.
            (None, _) if e.kind() == io::ErrorKind::FileTooLarge => {
                format!("{}{todo}", cannot(&self.dest, &e))
            }
            (None, Some(had)) if no_room(&e) => format!(
                "cannot write {}: no room for it in {}, which had {} free ({e}){todo}",
                self.dest.display(),
                dir.display(),
                human(had)
            ),
            _ => cannot(&self.dest, &e).to_string(),
        };
        io::Error::new(e.kind(), Failed(said))
    }
}

impl Write for Output {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.open()?.write(buf).map_err(|e| self.failed(e))
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.open()?.write_all(buf).map_err(|e| self.failed(e))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.open()?.flush()
    }
}

impl Drop for Output {
    fn drop(&mut self) {
        if self.emptied
            && let Ok(mut v) = INCOMPLETE.lock()
        {
            v.push(self.dest.clone());
        }
        if let Some((temp, _)) = self.temp.take() {
            drop(self.file.take());
            let _ = fs::remove_file(temp);
        }
        if let Some((dir, temp, _)) = self.staged.take() {
            drop(self.file.take());
            let _ = dir.remove(&temp);
        }
    }
}

/// The outputs of one run, each finished and held back from its name until
/// the run as a whole has succeeded.
///
/// An output can be complete before its run is: the export's changed rows are
/// written before a stated budget refuses the run for its report's rows, or
/// before the added rows run out of memory, and the report is written before
/// the summary. Moved onto its name as it finished, such a file outlived the
/// run's failure, and read after the exit it looked like that run's result.
/// Held, each stays under its temporary name beside its own, closed, until
/// [`Held::land`] moves them all; dropped instead, the holder removes them, and
/// every name is as the run found it. Nothing is copied or kept in memory for
/// this: landing is the rename each output ended with already.
#[derive(Default)]
pub struct Held {
    outputs: Mutex<Vec<Output>>,
}

impl Held {
    fn outputs(&self) -> std::sync::MutexGuard<'_, Vec<Output>> {
        self.outputs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Takes a finished output. One written in place (a FIFO, a device, a name
    /// that takes no new file) is already at its name, and is finished as it
    /// was before outputs were held.
    fn keep(&self, mut out: Output) -> Result<()> {
        if out.temp.is_none() && out.staged.is_none() {
            return out.commit();
        }
        // Closed now: a run holds a few of these, and Windows moves a file
        // only when every handle on it allows it.
        if let Some(mut file) = out.file.take() {
            file.flush().map_err(|e| cannot(&out.dest, &e))?;
        }
        self.outputs().push(out);
        Ok(())
    }

    /// Puts every held output at its name, in the order they finished.
    pub fn land(&self) -> Result<()> {
        let outputs = std::mem::take(&mut *self.outputs());
        for out in outputs {
            out.commit()?;
        }
        Ok(())
    }

    /// Removes every held output, leaving each name as it was: for a run that
    /// starts over and writes them again.
    pub fn discard(&self) {
        drop(std::mem::take(&mut *self.outputs()));
    }
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Held")
            .field("outputs", &self.outputs().len())
            .finish()
    }
}

/// The same holder, not two that hold the same files.
impl PartialEq for Held {
    fn eq(&self, other: &Held) -> bool {
        std::ptr::eq(self, other)
    }
}

/// A file opened by name is the one a check of the name looked at: the same
/// device and inode. Between the check and the open the name could be swapped
/// for a link to something else; the open does not truncate, so a mismatch
/// costs nothing but the refusal.
#[cfg(unix)]
fn is_the_checked_file(file: &File, checked: &fs::Metadata) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let opened = file.metadata()?;
    if opened.dev() == checked.dev() && opened.ino() == checked.ino() {
        Ok(())
    } else {
        Err(io::Error::other("it changed while it was being opened"))
    }
}

/// Why a finished output did not land at its name: the file there is as it
/// was, or it was emptied and is now part of the new one.
enum Landed {
    Untouched(io::Error),
    Incomplete(io::Error),
}

/// Writes the finished `temp` into the file at `dest`, the one the check
/// found, in place: for a name that takes no rename.
fn copy_in_place(
    temp: &Path,
    dest: &Path,
    checked: &fs::Metadata,
) -> std::result::Result<(), Landed> {
    let mut from = File::open(temp).map_err(Landed::Untouched)?;
    let mut to = OpenOptions::new()
        .write(true)
        .open(dest)
        .map_err(Landed::Untouched)?;
    #[cfg(unix)]
    is_the_checked_file(&to, checked).map_err(Landed::Untouched)?;
    #[cfg(not(unix))]
    let _ = checked;
    to.set_len(0).map_err(Landed::Untouched)?;
    io::copy(&mut from, &mut to)
        .and_then(|_| to.flush())
        .map_err(Landed::Incomplete)
}

/// The error a write to `dest` met, as [`write`] words it.
pub fn write_failed(dest: &Path, e: &io::Error) -> Error {
    cannot(dest, e)
}

/// Writes `bytes` to `dest` through an [`Output`].
pub fn write(dest: &Path, bytes: &[u8]) -> Result<()> {
    let mut out = Output::create(dest)?;
    out.write_all(bytes).map_err(|e| cannot(dest, &e))?;
    out.commit()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("compara-output-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn left_in(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn writes_a_new_file_and_replaces_an_old_one_leaving_nothing_else() {
        let dir = scratch("new");
        let dest = dir.join("report.html");
        write(&dest, b"one").unwrap();
        write(&dest, b"two").unwrap();
        assert_eq!(fs::read(&dest).unwrap(), b"two");
        assert_eq!(left_in(&dir), ["report.html"]);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_output_never_committed_leaves_the_old_file_as_it_was() {
        let dir = scratch("abandon");
        let dest = dir.join("summary.json");
        fs::write(&dest, b"before").unwrap();
        {
            let mut out = Output::create(&dest).unwrap();
            out.write_all(b"half of a").unwrap();
        }
        assert_eq!(fs::read(&dest).unwrap(), b"before");
        assert_eq!(left_in(&dir), ["summary.json"]);
        fs::remove_dir_all(dir).unwrap();
    }

    /// A full disk is said with the room there was; a limit on one file's
    /// size is not, for it is not that room that stopped the write.
    #[test]
    fn a_write_that_finds_no_room_says_what_would_make_some() {
        let dir = scratch("room");
        let out = Output::create(&dir.join("report.html")).unwrap();
        let said = |kind: io::ErrorKind| out.failed(kind.into()).to_string();
        for kind in [io::ErrorKind::StorageFull, io::ErrorKind::QuotaExceeded] {
            let e = said(kind);
            let todo = "; name a place that can hold it, or free some there";
            assert!(e.ends_with(todo), "{e}");
            // Where the platform tells the free room.
            assert!(!cfg!(unix) || e.contains(" free ("), "{e}");
        }
        let e = said(io::ErrorKind::FileTooLarge);
        assert!(e.contains("raise the file size limit"), "{e}");
        assert!(!e.contains(" free"), "{e}");
        drop(out);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn held_outputs_reach_their_names_only_when_landed_and_never_if_dropped() {
        let dir = scratch("held");
        let (one, two) = (dir.join("changed.csv"), dir.join("report.html"));
        fs::write(&one, b"before").unwrap();
        for land in [false, true] {
            let held = Arc::new(Held::default());
            for (dest, text) in [(&one, b"new one"), (&two, b"new two")] {
                let mut out = Output::create(dest).unwrap().held_by(Some(&held));
                out.write_all(text).unwrap();
                out.commit().unwrap();
            }
            // Finished, and still off their names.
            assert_eq!(fs::read(&one).unwrap(), b"before");
            assert!(!two.exists());
            if land {
                held.land().unwrap();
                assert_eq!(fs::read(&one).unwrap(), b"new one");
                assert_eq!(fs::read(&two).unwrap(), b"new two");
                assert_eq!(left_in(&dir), ["changed.csv", "report.html"]);
            } else {
                drop(held);
                assert_eq!(fs::read(&one).unwrap(), b"before");
                assert_eq!(left_in(&dir), ["changed.csv"]);
            }
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn discarded_outputs_leave_the_names_as_they_were() {
        let dir = scratch("discard");
        let dest = dir.join("added.csv");
        fs::write(&dest, b"before").unwrap();
        let held = Arc::new(Held::default());
        let mut out = Output::create(&dest).unwrap().held_by(Some(&held));
        out.write_all(b"from the engine that stopped").unwrap();
        out.commit().unwrap();
        held.discard();
        held.land().unwrap();
        assert_eq!(fs::read(&dest).unwrap(), b"before");
        assert_eq!(left_in(&dir), ["added.csv"]);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_directory_is_refused() {
        let dir = scratch("dir");
        let err = write(&dir, b"x").unwrap_err().to_string();
        assert!(err.contains("directory"), "{err}");
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_link_at_the_name_is_refused_and_its_target_left_alone() {
        let dir = scratch("link");
        let target = dir.join("precious");
        fs::write(&target, b"keep me").unwrap();
        let dest = dir.join("report.html");
        std::os::unix::fs::symlink(&target, &dest).unwrap();
        let err = write(&dest, b"report").unwrap_err().to_string();
        assert!(err.contains("symbolic link"), "{err}");
        assert_eq!(fs::read(&target).unwrap(), b"keep me");
        assert!(
            fs::symlink_metadata(&dest)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        // A dangling link too: following it would create the file it names.
        let gone = dir.join("summary.json");
        std::os::unix::fs::symlink(dir.join("nowhere"), &gone).unwrap();
        assert!(write(&gone, b"x").is_err());
        assert!(!dir.join("nowhere").exists());
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn the_replaced_file_keeps_its_mode() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("mode");
        let dest = dir.join("report.html");
        fs::write(&dest, b"old").unwrap();
        fs::set_permissions(&dest, Permissions::from_mode(0o600)).unwrap();
        write(&dest, b"new").unwrap();
        let mode = fs::metadata(&dest).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_device_is_written_in_place() {
        write(Path::new("/dev/null"), b"discarded").unwrap();
    }

    #[test]
    fn a_name_of_any_valid_length_gets_a_temporary_beside_it() {
        // 255 bytes is the longest name most file systems take; the temporary
        // name must not depend on the length of the one it stands for.
        let dir = scratch("long");
        let dest = dir.join(format!("{}.html", "x".repeat(250)));
        write(&dest, b"one").unwrap();
        write(&dest, b"two").unwrap();
        assert_eq!(fs::read(&dest).unwrap(), b"two");
        assert_eq!(left_in(&dir).len(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_missing_directory_is_named_as_missing() {
        let dir = scratch("missing");
        let err = write(&dir.join("nope").join("r.html"), b"x")
            .unwrap_err()
            .to_string();
        assert!(err.contains("does not exist"), "{err}");
        assert!(!err.contains("must be writable"), "{err}");
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn the_temporary_of_a_private_file_is_private_while_it_is_written() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("private");
        let dest = dir.join("report.html");
        fs::write(&dest, b"old").unwrap();
        fs::set_permissions(&dest, Permissions::from_mode(0o600)).unwrap();
        let out = Output::create(&dest).unwrap();
        let (temp, _) = out.temp.as_ref().unwrap();
        let mode = fs::metadata(temp).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "another user could read it before it is moved");
        drop(out);
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_write_protected_file_is_not_replaced() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("protected");
        let dest = dir.join("report.html");
        fs::write(&dest, b"old").unwrap();
        fs::set_permissions(&dest, Permissions::from_mode(0o444)).unwrap();
        // A user the modes do not bind (root) may write it; nothing to refuse.
        if OpenOptions::new().write(true).open(&dest).is_ok() {
            fs::remove_dir_all(dir).unwrap();
            return;
        }
        let err = write(&dest, b"new").unwrap_err().to_string();
        assert!(err.contains("write-protected"), "{err}");
        assert_eq!(fs::read(&dest).unwrap(), b"old");
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_writable_file_in_a_directory_that_takes_no_new_file_is_written_in_place() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("locked");
        let dest = dir.join("report.html");
        fs::write(&dest, b"the old report, longer than the new").unwrap();
        fs::set_permissions(&dir, Permissions::from_mode(0o555)).unwrap();
        // A user the modes do not bind (root) may add to it: nothing to show.
        let binds = fs::write(dir.join("probe"), b"").is_err();
        if binds {
            write(&dest, b"new").unwrap();
            assert_eq!(fs::read(&dest).unwrap(), b"new");
            assert_eq!(left_in(&dir), ["report.html"]);
        }
        fs::set_permissions(&dir, Permissions::from_mode(0o755)).unwrap();
        fs::remove_dir_all(dir).unwrap();
    }

    /// An output written as it is made is opened only beside its name: a
    /// name written in place is left as it is, unopened (a FIFO would wait
    /// for a reader), for the caller to write whole.
    #[cfg(unix)]
    #[test]
    fn only_a_name_written_beside_is_opened_staged() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("staged");
        let fifo = dir.join("pipe");
        let made = std::process::Command::new("mkfifo").arg(&fifo).status();
        if made.is_ok_and(|s| s.success()) {
            assert!(Output::create_staged(&fifo).unwrap().is_none());
            fs::remove_file(&fifo).unwrap();
        }
        let dest = dir.join("report.html");
        fs::write(&dest, b"the old report").unwrap();
        let mut out = Output::create_staged(&dest).unwrap().expect("staged");
        out.write_all(b"half of a").unwrap();
        drop(out);
        assert_eq!(fs::read(&dest).unwrap(), b"the old report");
        assert_eq!(left_in(&dir), ["report.html"]);
        fs::set_permissions(&dir, Permissions::from_mode(0o555)).unwrap();
        // A user the modes do not bind (root) may add to it: nothing to show.
        let binds = fs::write(dir.join("probe"), b"").is_err();
        if binds {
            assert!(Output::create_staged(&dest).unwrap().is_none());
            assert_eq!(fs::read(&dest).unwrap(), b"the old report");
        }
        fs::set_permissions(&dir, Permissions::from_mode(0o755)).unwrap();
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_file_written_in_place_and_cut_short_is_named_as_incomplete() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("cut");
        let (cut, whole) = (dir.join("changed.csv"), dir.join("added.csv"));
        fs::write(&cut, b"the old export").unwrap();
        fs::write(&whole, b"the old export").unwrap();
        fs::set_permissions(&dir, Permissions::from_mode(0o555)).unwrap();
        // A user the modes do not bind (root) may add to it: nothing to show.
        let binds = fs::write(dir.join("probe"), b"").is_err();
        if binds {
            let mut out = Output::create(&cut).unwrap();
            out.write_all(b"key,a,b\n1,").unwrap();
            drop(out);
            write(&whole, b"key\n").unwrap();
            let named = left_incomplete();
            assert!(named.contains(&cut), "{named:?}");
            assert!(!named.contains(&whole), "{named:?}");
        }
        fs::set_permissions(&dir, Permissions::from_mode(0o755)).unwrap();
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn the_names_windows_takes_as_devices_are_written_as_devices() {
        for name in ["NUL", "nul", "Con", "AUX", "sub\\NUL", "\\\\.\\NUL"] {
            assert!(names_a_device(Path::new(name)), "{name}");
        }
        for name in [
            "report.html",
            "nul-report.html",
            "NULL",
            "\\\\.\\C:\\dir\\r.html",
        ] {
            assert!(!names_a_device(Path::new(name)), "{name}");
        }
        write(Path::new("NUL"), b"discarded").unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_file_opened_in_place_must_be_the_one_that_was_checked() {
        let dir = scratch("swapped");
        let (a, b) = (dir.join("a"), dir.join("b"));
        fs::write(&a, b"a").unwrap();
        fs::write(&b, b"b").unwrap();
        let checked = fs::symlink_metadata(&a).unwrap();
        let other = OpenOptions::new().write(true).open(&b).unwrap();
        let same = OpenOptions::new().write(true).open(&a).unwrap();
        assert!(is_the_checked_file(&other, &checked).is_err());
        assert!(is_the_checked_file(&same, &checked).is_ok());
        fs::remove_dir_all(dir).unwrap();
    }
}
