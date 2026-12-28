//! Several files as one side: a directory, a glob, an object storage prefix.
//!
//! Tables in a data lake are directories of parts -- `part-00000.parquet`,
//! `date=2026-10-01/part-00003.csv.gz` -- and a side of a comparison can be
//! one: a local directory, a glob (`'exports/2026-10-*/*.parquet'`, quoted so
//! the shell leaves it), or an object storage prefix (`s3://bucket/orders/`).
//! The parts are read in path order as one table, so "the first occurrence
//! of a repeated key" means the first in that order.
//!
//! The engines read one file, so the parts become one, and nothing below them
//! changes:
//!
//! - CSV and TSV parts follow each other, every part's header checked against
//!   the first's and then blanked out with newlines -- a blank line is skipped
//!   by every reader here, so a part's header is overwritten in place rather
//!   than the part copied around it;
//! - newline-delimited JSON parts follow each other;
//! - Parquet parts follow each other, and a footer written after them names
//!   every part's row groups, their offsets moved to where each part now
//!   starts, and says where a part reads a column by another rule than the
//!   first ([`crate::parquet::merge_footers`]). From object storage only the
//!   chunks the comparison reads are fetched, as for one file.
//!
//! In a directory or under a prefix, names starting with `.` or `_` are passed
//! over, at any depth (`_SUCCESS`, `_delta_log/`, `.part-0.crc`), and so are
//! empty files. A Delta or Iceberg table is refused: its directory holds
//! files of versions that are no longer the table.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::ledger::{Claim, write_failed};
use super::{Expanded, First, GzipAgain, Temp, count, human, read_up_to, refusal_or, temp_file};
use crate::buffered::Buffered;
use crate::engine::turbo::{DELIMITERS, Scan, Wide, detect_delimiter, json_framed};
use crate::error::{Error, Result};

/// Whether `s` holds a glob character.
pub(crate) fn is_pattern(s: &str) -> bool {
    s.contains(['*', '?', '['])
}

/// One element of a pattern segment: a character, `?`, a class, or `*`.
enum Token {
    Char(char),
    One,
    /// `[abc]`, `[a-z]`, `[!a]`: whether negated, and what is between the
    /// brackets.
    Class(bool, Vec<char>),
    Star,
}

impl Token {
    /// Whether this token, one that is not `*`, matches the character `c`.
    fn hits(&self, c: char) -> bool {
        match self {
            Token::Char(x) => *x == c,
            Token::One => true,
            Token::Class(negate, class) => {
                let mut hit = false;
                let mut i = 0;
                while i < class.len() {
                    if i + 2 < class.len() && class[i + 1] == '-' {
                        hit |= class[i] <= c && c <= class[i + 2];
                        i += 3;
                    } else {
                        hit |= class[i] == c;
                        i += 1;
                    }
                }
                hit != *negate
            }
            Token::Star => false,
        }
    }
}

/// A pattern segment as tokens. A `[` with no `]` after the character that
/// follows it is a plain `[`; so a `]` right after `[` belongs to the class,
/// and `[!]` is an empty class negated, any character.
fn tokens(segment: &str) -> Vec<Token> {
    let p: Vec<char> = segment.chars().collect();
    let mut out = Vec::with_capacity(p.len());
    let mut i = 0;
    while i < p.len() {
        let (token, len) = match p[i] {
            '*' => (Token::Star, 1),
            '?' => (Token::One, 1),
            '[' => match p[i..].iter().skip(2).position(|&c| c == ']') {
                Some(at) => {
                    let close = i + 2 + at;
                    let class = match p[i + 1] {
                        '!' | '^' => Token::Class(true, p[i + 2..close].to_vec()),
                        _ => Token::Class(false, p[i + 1..close].to_vec()),
                    };
                    (class, close + 1 - i)
                }
                None => (Token::Char('['), 1),
            },
            c => (Token::Char(c), 1),
        };
        out.push(token);
        i += len;
    }
    out
}

/// Whether one path segment matches one pattern segment: `*` any run of
/// characters, `?` one, `[abc]`, `[a-z]` and `[!a]` a class. Neither `*` nor
/// `?` matches a leading `.`, as in a shell.
///
/// One star is remembered at a time: when what follows it stops matching,
/// the star takes one more character and the rest is tried again from there.
/// A later star never needs an earlier one to take more, since anything the
/// earlier could take the later can, so this is the whole search, in
/// O(pattern x name) steps; trying every split, star by star, took
/// exponential time (`*a*a*a*a*a*a*a*a*a*a*b*` against sixty `a`s did not
/// finish).
fn segment_matches(pattern: &[Token], name: &str) -> bool {
    if name.starts_with('.') && !matches!(pattern.first(), Some(Token::Char('.'))) {
        return false;
    }
    // Positions are byte offsets into `name`, always at a character's start.
    let (mut p, mut n) = (0, 0);
    // The pattern position after the last star seen, and where in the name
    // that star's run ends.
    let mut star: Option<(usize, usize)> = None;
    while let Some(c) = name[n..].chars().next() {
        match pattern.get(p) {
            Some(Token::Star) => {
                p += 1;
                star = Some((p, n));
                continue;
            }
            Some(t) if t.hits(c) => {
                p += 1;
                n += c.len_utf8();
                continue;
            }
            _ => {}
        }
        let Some((after, end)) = star else {
            return false;
        };
        let taken = name[end..].chars().next().map_or(1, char::len_utf8);
        p = after;
        n = end + taken;
        star = Some((after, n));
    }
    pattern[p..].iter().all(|t| matches!(t, Token::Star))
}

/// One segment of a compiled pattern.
enum Segment {
    /// `**`: any number of path segments, none included.
    AnyDepth,
    Name(Vec<Token>),
}

/// A glob pattern taken apart once, to be matched against many paths.
pub(crate) struct Glob(Vec<Segment>);

impl Glob {
    pub(crate) fn new(pattern: &str) -> Glob {
        Glob(
            pattern
                .split('/')
                .filter(|s| !s.is_empty())
                .map(|s| match s {
                    "**" => Segment::AnyDepth,
                    _ => Segment::Name(tokens(s)),
                })
                .collect(),
        )
    }

    /// Whether some path that begins with `names` could match: the walk
    /// descends only into a directory the pattern's segments can still match,
    /// so a link under a literal prefix the pattern can never reach is not
    /// followed. The same search as [`Glob::matches`] over segments, but the
    /// names may stop at any point: the segments left are matched by the rest
    /// of the path, and any name segment matches some name, so a prefix that
    /// can be consumed is a directory worth descending into. `**` matches any
    /// number of segments, so a pattern with one is never pruned.
    fn could_prefix(&self, names: &[&str]) -> bool {
        let (mut p, mut n) = (0, 0);
        // The segment after the last `**` seen, and how many names it has
        // taken so far.
        let mut star: Option<(usize, usize)> = None;
        while n < names.len() {
            match self.0.get(p) {
                Some(Segment::AnyDepth) => {
                    p += 1;
                    star = Some((p, n));
                    continue;
                }
                Some(Segment::Name(tokens)) if segment_matches(tokens, names[n]) => {
                    p += 1;
                    n += 1;
                    continue;
                }
                _ => {}
            }
            let Some((after, end)) = star.take() else {
                return false;
            };
            p = after;
            n = end + 1;
            star = Some((after, n));
        }
        true
    }

    /// Whether `path` matches, segment by segment, `**` taking any number of
    /// them: the search `segment_matches` makes over characters, here over
    /// segments, with no copy of the path.
    pub(crate) fn matches(&self, path: &str) -> bool {
        let mut names = path.split('/').filter(|s| !s.is_empty());
        let mut p = 0;
        let mut star = None;
        loop {
            let mut rest = names.clone();
            let Some(name) = rest.next() else {
                break;
            };
            match self.0.get(p) {
                Some(Segment::AnyDepth) => {
                    p += 1;
                    star = Some((p, names.clone()));
                    continue;
                }
                Some(Segment::Name(tokens)) if segment_matches(tokens, name) => {
                    p += 1;
                    names = rest;
                    continue;
                }
                _ => {}
            }
            let Some((after, mut end)) = star.take() else {
                return false;
            };
            end.next();
            p = after;
            names = end.clone();
            star = Some((after, end));
        }
        self.0[p..].iter().all(|s| matches!(s, Segment::AnyDepth))
    }
}

/// Whether `path` matches `pattern`, segment by segment; `**` is any number of
/// segments, none included.
pub(crate) fn glob_matches(pattern: &str, path: &str) -> bool {
    Glob::new(pattern).matches(path)
}

/// The part of a pattern before its first segment with a glob character: the
/// directory, or the object prefix, to list.
pub(crate) fn literal_prefix(pattern: &str) -> &str {
    let first = pattern.find(['*', '?', '[']).unwrap_or(pattern.len());
    match pattern[..first].rfind('/') {
        Some(slash) => &pattern[..=slash],
        None => "",
    }
}

/// Whether a path under the listed root is passed over in a directory or
/// prefix: any segment starting with `.` or `_`.
pub(crate) fn hidden(relative: &str) -> bool {
    relative
        .split('/')
        .any(|s| s.starts_with('.') || s.starts_with('_'))
}

/// Whether reading `spec` as a directory or a glob would read `file`, a path
/// that may not exist yet: the same root, the same match and the same names
/// passed over as the read itself. How a run tells that an output it is about
/// to write is one of its inputs.
pub(crate) fn would_read(spec: &str, file: &Path) -> bool {
    let path = Path::new(spec);
    let pattern = if path.is_dir() {
        None
    } else if is_pattern(spec) && !path.exists() {
        Some(spec)
    } else {
        return false;
    };
    let root = match pattern {
        Some(p) if !literal_prefix(p).is_empty() => literal_prefix(p),
        Some(_) => ".",
        None => spec,
    };
    let parent = match file.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let (Ok(root), Ok(parent), Some(name)) = (
        std::fs::canonicalize(root),
        std::fs::canonicalize(parent),
        file.file_name(),
    ) else {
        return false;
    };
    let Ok(under) = parent.join(name).strip_prefix(&root).map(Path::to_path_buf) else {
        return false;
    };
    let relative: Vec<_> = under
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect();
    let relative = relative.join("/");
    match pattern {
        Some(p) => glob_matches(p, &format!("{}{relative}", literal_prefix(p))),
        None => !hidden(&relative),
    }
}

/// A table format whose directory is not the table: what to say instead of
/// reading every file in it. `names` are the paths under the root.
/// A table format whose directory is not the table, found under the root:
/// the format and where the table is (relative to the root, empty for the
/// root itself). `names` are the paths under the root.
pub(crate) fn table_format<'a>(
    names: impl IntoIterator<Item = &'a str>,
) -> Option<(&'static str, String)> {
    for n in names {
        if let Some(at) = n
            .find("_delta_log/")
            .filter(|&at| at == 0 || n[..at].ends_with('/'))
        {
            return Some(("Delta", n[..at].trim_end_matches('/').to_string()));
        }
        if n.ends_with(".metadata.json")
            && let Some(at) = n
                .find("metadata/")
                .filter(|&at| at == 0 || n[..at].ends_with('/'))
        {
            return Some(("Iceberg", n[..at].trim_end_matches('/').to_string()));
        }
    }
    None
}

/// The error for a table format found under a directory or prefix: a Delta
/// table further down is read by naming it; an Iceberg table is not read.
pub(crate) fn refuse_table(spec: &str, found: &(&str, String)) -> Error {
    let (format, at) = (found.0, &found.1);
    let sep = if spec.ends_with('/') { "" } else { "/" };
    if format == "Delta" {
        return Error::new(format!(
            "{spec} holds a Delta table at {at}/, whose directory has the files of earlier \
             versions as well as the current one; name the table to read a version of it \
             ({spec}{sep}{at} for the latest, {spec}{sep}{at}@v<n> for version n)"
        ));
    }
    Error::new(format!(
        "{spec} is an Iceberg table (or holds one), which is not read here: its directory \
         holds the files of earlier snapshots as well as the current one. Compare the files \
         of one snapshot (a glob of them, or a copy), or export the table"
    ))
}

/// The Hive partitions in a part's path below the root it was listed from:
/// `date=2026-10-01/region=eu/part-0.parquet` holds `date` and `region`.
/// Values are percent-decoded, as Hive writes them, and Hive's name for a
/// null partition is read as empty.
pub(crate) fn partitions_of(relative: &str) -> Vec<(String, String)> {
    let segments: Vec<&str> = relative.split('/').filter(|s| !s.is_empty()).collect();
    let dirs = &segments[..segments.len().saturating_sub(1)];
    dirs.iter()
        .filter_map(|s| s.split_once('='))
        .filter(|(k, _)| !k.is_empty())
        .map(|(k, v)| {
            let v = percent_decode(v);
            let v = if v == "__HIVE_DEFAULT_PARTITION__" {
                String::new()
            } else {
                v
            };
            (percent_decode(k), v)
        })
        .collect()
}

/// The byte that an escape at the start of `b` stands for: a `%` and two hex
/// digits. Read as bytes, since a `%` that escapes nothing can stand before a
/// character of several.
pub(super) fn percent_escape(b: &[u8]) -> Option<u8> {
    let &[b'%', high, low, ..] = b else {
        return None;
    };
    let digit = |c: u8| (c as char).to_digit(16);
    Some((digit(high)? << 4 | digit(low)?) as u8)
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if let Some(v) = percent_escape(&b[i..]) {
            out.push(v);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A table's partition columns, and each part's values of them.
pub(crate) type TablePartitions = (Vec<String>, Vec<Vec<String>>);

/// The partition columns of a table of parts, given each part's path below
/// the root: the names every part's path has, in the same order, and each
/// part's values. Parts that do not agree have no partition columns.
pub(crate) fn table_partitions<'a>(
    relative: impl ExactSizeIterator<Item = &'a str>,
) -> Result<Option<TablePartitions>> {
    let count = relative.len();
    let mut names: Vec<String> = Vec::new();
    let mut values: Vec<Vec<String>> = Vec::new();
    let mut room = crate::alloc::Small::new(crate::alloc::FILES);
    for (i, path) in relative.enumerate() {
        let part = partitions_of(path);
        if i == 0 {
            names = part.iter().map(|(k, _)| k.clone()).collect();
            if names.is_empty() {
                return Ok(None);
            }
            values = crate::alloc::sized(count, crate::alloc::FILES)?;
        }
        if part.len() != names.len() || part.iter().zip(&names).any(|((k, _), n)| k != n) {
            return Ok(None);
        }
        room.take(part.len() * size_of::<String>())?;
        for (_, value) in &part {
            room.take(value.len())?;
        }
        values.push(part.into_iter().map(|(_, v)| v).collect());
    }
    Ok((!names.is_empty()).then_some((names, values)))
}

/// The files a local directory or glob names, in path order; `None` for a
/// spec that is neither, read as one file.
/// Local parts with what to say about them, the Delta version they are or
/// nothing, and the bytes they hold together.
pub(super) type LocalParts = (Vec<(String, PathBuf)>, String, u64);

pub(super) fn local_files(spec: &str) -> Result<Option<LocalParts>> {
    let (table, version) = super::delta::split_version(spec);
    let log = Path::new(table).join("_delta_log");
    if log.is_dir() {
        return delta_files(spec, Path::new(table), &log, version).map(Some);
    }
    if version.is_some() {
        return Err(Error::new(format!(
            "{spec}: @v{} names a version of a Delta table, and {table} is not one",
            version.unwrap_or_default()
        )));
    }
    let path = Path::new(spec);
    let (root, pattern) = if path.is_dir() {
        (path.to_path_buf(), None)
    } else if is_pattern(spec) && !path.exists() {
        let prefix = literal_prefix(spec);
        let root = if prefix.is_empty() { "." } else { prefix };
        if !Path::new(root).is_dir() {
            return Err(Error::new(format!("no files match {spec}")));
        }
        (PathBuf::from(root), Some(spec))
    } else {
        return Ok(None);
    };
    let base = if pattern.is_some() {
        literal_prefix(spec)
    } else {
        ""
    };
    let glob = pattern.map(Glob::new);
    let mut found: Vec<(String, PathBuf)> = Vec::new();
    walk(&root, glob.as_ref(), base, &mut found)?;
    if pattern.is_none()
        && let Some(found) = table_format(found.iter().map(|f| f.0.as_str()))
    {
        return Err(refuse_table(spec, &found));
    }
    // Sorted out in place: a second list would be as long as the first.
    let mut kept = 0;
    let mut bytes = 0u64;
    for i in 0..found.len() {
        let (relative, full) = &found[i];
        let keep = match &glob {
            // Matched against the spec as written, so `./x/*.csv` and
            // `x/*.csv` both work.
            Some(g) => g.matches(&format!("{base}{relative}")),
            None => !hidden(relative),
        };
        if !keep {
            continue;
        }
        // An empty file is passed over, as is one gone since the listing; one
        // that cannot be looked at (a path too long for the system) is not
        // left out without a word.
        match std::fs::metadata(full) {
            Ok(m) if m.len() > 0 => {
                found.swap(kept, i);
                kept += 1;
                bytes = bytes.saturating_add(m.len());
            }
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(Error::new(format!("cannot read {}: {e}", full.display())));
            }
            _ => {}
        }
    }
    found.truncate(kept);
    if found.is_empty() {
        return Err(Error::new(match pattern {
            Some(_) => format!("no files match {spec}"),
            None => format!("no files in {spec}"),
        }));
    }
    // In place too: a stable sort takes half the list again.
    found.sort_unstable();
    Ok(Some((found, String::new(), bytes)))
}

/// `name` below `dir`, in a buffer of its length: [`Path::join`]'s may be twice
/// as long, and a list of files keeps every one.
fn joined(dir: &Path, name: &Path) -> PathBuf {
    let mut path = PathBuf::with_capacity(dir.as_os_str().len() + 1 + name.as_os_str().len());
    path.push(dir);
    path.push(name);
    path
}

/// The files of one version of a local Delta table, in path order.
fn delta_files(spec: &str, table: &Path, log: &Path, version: Option<u64>) -> Result<LocalParts> {
    let mut names: Vec<String> = Vec::new();
    let mut room = crate::alloc::Small::new(crate::alloc::FILES);
    let entries = std::fs::read_dir(log)
        .map_err(|e| Error::new(format!("cannot list {}: {e}", log.display())))?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        room.take(name.len())?;
        crate::alloc::push(
            &mut names,
            name.to_string_lossy().into_owned(),
            crate::alloc::FILES,
        )?;
    }
    let plan = super::delta::plan(&names, version, spec)?;
    let mut read = |name: &str| -> Result<Vec<u8>> {
        std::fs::read(log.join(name))
            .map_err(|e| Error::from(e).context(format!("{spec}: cannot read the log ({name}): ")))
    };
    let listed = super::delta::replay(&plan, &mut read, spec)?;
    let mut files = crate::alloc::sized(listed.len(), crate::alloc::FILES)?;
    let mut bytes = 0u64;
    for relative in listed {
        room.take(table.as_os_str().len() + 1 + relative.len())?;
        let full = joined(table, Path::new(&relative));
        let Some(m) = std::fs::metadata(&full).ok().filter(|m| m.is_file()) else {
            return Err(Error::new(format!(
                "{spec}: version {} names {relative}, which is no longer there (vacuumed?)",
                plan.version
            )));
        };
        bytes = bytes.saturating_add(m.len());
        files.push((relative, full));
    }
    Ok((files, format!(", Delta version {}", plan.version), bytes))
}

/// The most directories a walk goes down below its root. Partition
/// directories nest one level a column, and a tree past this is a symlink
/// loop or built to be one; the Delta log and checkpoint readers hold their
/// nesting to the same.
const MAX_WALK_DEPTH: usize = 128;

/// The most paths through links that may reach one directory in a walk. A
/// link to a directory reads it like a copy, under the link's name (a
/// partition directory linked as two partitions gives its rows under both
/// values), but directories that each hold two links to the next reach the
/// last one by 2^depth paths with no loop in them. With this bound the paths
/// to a directory grow by at most this many at each level that links reach,
/// where two links a level doubled them.
const MAX_LINKS_TO_A_DIR: usize = 16;

/// The most directory entries a walk lists through links, added up over the
/// whole walk. The per-directory bound above caps the paths to one directory,
/// but links that lead to more links still multiply the listings: 2,016 links
/// (16 to each of 126 nested directories) listed 201,700 copies in about
/// 17 s. This caps the whole walk instead. The number is set from what an
/// honest layout reaches through links, measured on this box: a 10-partition
/// table of 200 files with three partitions linked to the data lists 600
/// entries through links (800 copies in all), and a `latest` alias of 200
/// files lists 200 (400 in all). A few thousand leaves such layouts untouched
/// and refuses the multiplying ones.
const MAX_LINK_LISTED: usize = 4096;

/// What tells two paths to the same directory apart from two directories.
#[cfg(unix)]
type DirId = (u64, u64);
#[cfg(not(unix))]
type DirId = PathBuf;

#[cfg(unix)]
fn dir_id(_path: &Path, meta: &std::fs::Metadata) -> Option<DirId> {
    use std::os::unix::fs::MetadataExt;
    Some((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn dir_id(path: &Path, _meta: &std::fs::Metadata) -> Option<DirId> {
    std::fs::canonicalize(path).ok()
}

/// Every file under `root`, with its path relative to it. The walk keeps its
/// own stack, so depth costs no thread stack, and lists one directory at a
/// time, so it holds one directory open whatever the depth. Symlinks are
/// followed, so a linked file or directory is read; a linked directory that
/// is one of its own ancestors is refused, as are a directory more than
/// `MAX_LINKS_TO_A_DIR` links reach, a walk that lists more than
/// `MAX_LINK_LISTED` entries through links, and a tree deeper than
/// `MAX_WALK_DEPTH`, rather than listing files over and over.
///
/// When `pattern` is given the walk is pruned by it: a directory is descended
/// into only where a prefix of the pattern's segments can still match, so a
/// link under a literal prefix the pattern can never reach (the `other` of
/// `g/*/*.csv` holding links to an empty directory) is not followed and does
/// not refuse the walk. `base` is the pattern's literal prefix, prepended to a
/// relative path to match it as written.
fn walk(
    root: &Path,
    pattern: Option<&Glob>,
    base: &str,
    out: &mut Vec<(String, PathBuf)>,
) -> Result<()> {
    // A directory to list: its path, its path relative to the root, how deep
    // it is, and whether the path to it went through a link.
    let mut dirs: Vec<(PathBuf, String, usize, bool)> =
        vec![(root.to_path_buf(), String::new(), 0, false)];
    // Per directory a link reached: how many links did, and the first.
    let mut linked: HashMap<DirId, (usize, String)> = HashMap::new();
    // Entries listed in directories the walk reached through links, so far.
    let mut link_listed: usize = 0;
    let mut room = crate::alloc::Small::new(crate::alloc::FILES);
    while let Some((dir, relative, depth, via_link)) = dirs.pop() {
        let entries = std::fs::read_dir(&dir)
            .map_err(|e| Error::new(format!("cannot list {}: {e}", dir.display())))?;
        let mut listed: usize = 0;
        for entry in entries {
            let entry = entry?;
            listed += 1;
            // Its path, and its path below the root, kept for a file or for a
            // directory still to be listed.
            let length = entry.file_name().len();
            room.take(dir.as_os_str().len() + 1 + length)?;
            room.take(relative.len() + 1 + length)?;
            let name = entry.file_name();
            let mut rel = String::with_capacity(relative.len() + 1 + length);
            if !relative.is_empty() {
                rel.push_str(&relative);
                rel.push('/');
            }
            rel.push_str(&name.to_string_lossy());
            let path = joined(&dir, Path::new(&name));
            // The entry's own type comes with the listing; only a link costs
            // a look at what it names, and one that names nothing is passed
            // over.
            let kind = entry.file_type()?;
            let (is_dir, meta) = if kind.is_symlink() {
                match std::fs::metadata(&path) {
                    Ok(m) if m.is_dir() => (true, Some(m)),
                    Ok(m) if m.is_file() => (false, Some(m)),
                    _ => continue,
                }
            } else if kind.is_dir() {
                (true, None)
            } else if kind.is_file() {
                (false, None)
            } else {
                continue;
            };
            if !is_dir {
                crate::alloc::push(out, (rel, path), crate::alloc::FILES)?;
                continue;
            }
            // Prune by the pattern: descend only where a prefix of its
            // segments can still match the path so far.
            if let Some(g) = pattern {
                let full = format!("{base}{rel}");
                let names: Vec<&str> = full.split('/').filter(|s| !s.is_empty()).collect();
                if !g.could_prefix(&names) {
                    continue;
                }
            }
            // A linked directory is one the walk reaches again; the checks
            // that keep that bounded run only when it is descended into.
            let via_link = via_link || kind.is_symlink();
            if kind.is_symlink() {
                let m = meta.expect("a linked directory was looked at");
                if loops_back(&path, depth + 1) {
                    return Err(Error::new(format!(
                        "{}: {rel} links back to a directory that holds it, so \
                         its files would be read over and over; remove the link or \
                         name a directory without it",
                        root.display()
                    )));
                }
                if let Some(id) = dir_id(&path, &m) {
                    let (links, first) = linked.entry(id).or_insert_with(|| (0, rel.clone()));
                    *links += 1;
                    if *links > MAX_LINKS_TO_A_DIR {
                        return Err(Error::new(format!(
                            "{}: {rel} links to a directory the walk has reached by \
                             {MAX_LINKS_TO_A_DIR} other paths through links already \
                             (the first: {first}), and each path reads its files again; \
                             links that lead to more links multiply the paths at every \
                             level, so remove the extra links or name the linked \
                             directory itself",
                            root.display()
                        )));
                    }
                }
            }
            if depth == MAX_WALK_DEPTH {
                return Err(Error::new(format!(
                    "{}: its directories nest deeper than {MAX_WALK_DEPTH} levels, under {}; \
                     name a directory nearer the files",
                    root.display(),
                    rel.split('/').next().unwrap_or_default()
                )));
            }
            let dir = (path, rel, depth + 1, via_link);
            crate::alloc::push(&mut dirs, dir, crate::alloc::FILES)?;
        }
        // A directory reached through links lists its entries once more for
        // every path that reaches it; cap the total, not just the paths to one.
        if via_link {
            link_listed += listed;
            if link_listed > MAX_LINK_LISTED {
                return Err(Error::new(format!(
                    "{}: the walk has listed {link_listed} directory entries through \
                     links (past the {MAX_LINK_LISTED} it reads that way), under {}; links \
                     that lead to more links multiply the listings at every level, so \
                     remove the extra links or name the linked directory itself",
                    root.display(),
                    relative.split('/').next().unwrap_or_default()
                )));
            }
        }
    }
    Ok(())
}

/// Whether the directory `link` reaches is one of the `depth` directories
/// above it in the walk: the walk's root and those between. Only a linked
/// directory can be, so only one is asked.
fn loops_back(link: &Path, depth: usize) -> bool {
    link.ancestors()
        .skip(1)
        .take(depth)
        .any(|above| same_dir(above, link))
}

/// Whether two paths name the same directory, links followed.
#[cfg(unix)]
fn same_dir(a: &Path, b: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (std::fs::metadata(a), std::fs::metadata(b)) {
        (Ok(a), Ok(b)) => a.dev() == b.dev() && a.ino() == b.ino(),
        _ => false,
    }
}

/// Whether two paths name the same directory, links followed.
#[cfg(not(unix))]
fn same_dir(a: &Path, b: &Path) -> bool {
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// What a part holds, by its first bytes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Kind {
    Parquet,
    Json,
    Text,
}

impl Kind {
    fn label(self) -> &'static str {
        match self {
            Kind::Parquet => "Parquet",
            Kind::Json => "JSON",
            Kind::Text => "CSV",
        }
    }
}

/// The compression a part's first bytes say it has, if any.
pub(crate) fn compression(head: &[u8]) -> Option<&'static str> {
    if head.starts_with(&[0x1f, 0x8b]) {
        Some("gzip")
    } else if head.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        Some("zstd")
    } else if head.starts_with(b"BZh") {
        Some("bzip2")
    } else if head.starts_with(&[0xfd, b'7', b'z', b'X', b'Z', 0]) {
        Some("xz")
    } else if head.starts_with(b"PK\x03\x04") {
        Some("zip")
    } else {
        None
    }
}

/// A CSV header as its readers take it.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Header {
    /// Where it ends, its line ending included.
    end: usize,
    /// The delimiter it is read with.
    by: u8,
    /// Whether a quote is open where the text ends, so that all of it is the
    /// header.
    open: bool,
}

/// The header of `text`, or `None` where `text` stops before what tells it,
/// which is never so when it is `all` there is.
///
/// A line ending inside a quoted name is the name's, and what opens a quote is
/// the readers' rule ([`Quotes`]): with the lines cut at any line feed a name
/// of two lines was half a header, and with every quote taken for one that
/// opens or closes, a name such as `5" pipe` had the rows after it for its
/// rest. A carriage return outside quotes ends the header too, with the line
/// feed that follows it if one does.
///
/// A delimiter not `given` is told by the header alone where it can be
/// ([`told`]). A header that has quotes inside its names by every delimiter
/// there is to detect is read by the one its engine detects then: by the text
/// to the first line feed as `turbo` does, which declines a file whose header
/// ends in a carriage return alone, and then by the text to that as the engines
/// built on the `csv` crate do. Before the first line feed is read, such a
/// header is known to end in such a carriage return where it does by every
/// delimiter there is to detect.
fn first_record(text: &[u8], given: Option<u8>, all: bool) -> Option<Header> {
    let read = |by| header_by(text, by, all);
    if given.is_some() {
        return given.and_then(read);
    }
    match told(text, all) {
        Told::By(header) => return Some(header),
        Told::Not => return None,
        Told::Stray => {}
    }
    let detected = |cr| {
        let line = line_end(text, cr).unwrap_or(text.len());
        detect_delimiter(&text[..line])
    };
    if all || line_end(text, false).is_some() {
        let header = read(detected(false))?;
        let declined = text[..header.end].ends_with(b"\r") && header.end < text.len();
        if header.open || !declined {
            return Some(header);
        }
    } else if !DELIMITERS.iter().all(|&by| read(by).is_some()) {
        return None;
    }
    read(detected(true))
}

/// What the start of an object has of what is wanted first of it.
#[cfg_attr(not(feature = "cloud"), allow(dead_code))]
#[derive(Debug, PartialEq)]
pub(crate) enum Start {
    /// All of it, in this many bytes, with this many rows in them.
    Has(usize, usize),
    /// Not all of it.
    More,
    /// It is not told by a start: a quote in a CSV's header is not closed, the
    /// header ends in a carriage return alone, which is another engine's to
    /// read, or has no name; or a JSON object is not on a line of its own.
    Whole,
    /// Compressed, Parquet, or JSON whose names are wanted, for a later row can
    /// have more of them.
    Other,
}

/// Whether `start`, the first bytes of an object or `all` of it, has what is
/// wanted `first`, a CSV read by the delimiter `given` or by its own.
#[cfg_attr(not(feature = "cloud"), allow(dead_code))]
pub(crate) fn start_has(start: &[u8], given: Option<u8>, all: bool, first: First) -> Start {
    if compression(start).is_some() || start.starts_with(b"PAR1") {
        return Start::Other;
    }
    let wanted = match first {
        First::Names => 0,
        First::Rows(rows) => rows,
    };
    let text = bare_text(start);
    match text.iter().find(|b| !b.is_ascii_whitespace()) {
        Some(b'{') if first != First::Names => {
            let from = start.len() - text.trim_ascii_start().len();
            // The first object's line tells whether each has one. Its names
            // are looked at where no row is wanted, too.
            return match line_end(&start[from..], false) {
                None if !all => Start::More,
                _ if json_framed(start) => Start::Whole,
                _ => rows_in(start, from, None, all, wanted.max(1)),
            };
        }
        Some(b'{' | b'[') => return Start::Other,
        None if !all => return Start::More,
        _ => {}
    }
    match first_record(start, given, all) {
        None => Start::More,
        // A quote in it may be open: at the end of all there is, and nowhere else.
        Some(Header { end, .. }) if all && end == start.len() => Start::Has(end, 0),
        Some(Header { end, by, .. }) => {
            let header = bare_text(&start[..end]);
            if header.ends_with(b"\r") || header.trim_ascii().is_empty() {
                return match all {
                    // Its rows, if it has any, are counted by nobody here: the
                    // next object's are read for none.
                    true => Start::Has(start.len(), 0),
                    false => Start::Whole,
                };
            }
            rows_in(start, end, Some(by), all, wanted)
        }
    }
}

/// Where the first `wanted` rows of `start` end, which begin at `from`: lines
/// that are not empty, in JSON not white space alone, and of a CSV, with its
/// delimiter `by`, do not end inside quotes.
fn rows_in(start: &[u8], from: usize, by: Option<u8>, all: bool, wanted: usize) -> Start {
    let (mut at, mut rows) = (from, 0);
    let (mut row, mut quotes) = (from, Quotes::default());
    while rows < wanted {
        let Some(line) = line_end(&start[at..], false) else {
            // The last line may have no end.
            let last = !start[row..].trim_ascii().is_empty();
            return match all {
                true => Start::Has(start.len(), rows + usize::from(last)),
                false => Start::More,
            };
        };
        let end = at + line + 1;
        if let Some(by) = by {
            quotes.fields_ended(&start[at..end], by);
        }
        at = end;
        if !quotes.open() {
            let empty = match by {
                Some(_) => matches!(&start[row..end], b"\n" | b"\r\n"),
                None => start[row..end].trim_ascii().is_empty(),
            };
            rows += usize::from(!empty);
            row = end;
        }
    }
    Start::Has(at, rows)
}

/// The delimiter `turbo` detects in a CSV, all of it `text`.
pub(crate) fn delimiter_of(text: &[u8]) -> u8 {
    first_record(text, None, true).map_or(b',', |header| header.by)
}

/// The delimiter the engines built on the `csv` crate detect in a CSV that
/// begins with `start`.
pub(crate) fn delimiter_from(start: &[u8]) -> u8 {
    match told(start, true) {
        Told::By(header) => header.by,
        _ => detect_delimiter(&start[..line_end(start, true).unwrap_or(start.len())]),
    }
}

/// What the header of a CSV says of its delimiter, no row looked at.
enum Told {
    /// It is the one that stands between most names, of those that leave its
    /// quotes around whole names; of those met as often, the earliest. One
    /// inside such a name is not counted.
    By(Header),
    /// By every delimiter there is to detect it has a quote inside a name.
    Stray,
    /// The text stops before what tells.
    Not,
}

fn told(text: &[u8], all: bool) -> Told {
    let mut most: Option<(usize, Header)> = None;
    for by in DELIMITERS {
        match whole_names(text, by, all) {
            Names::Whole { end, between } if most.as_ref().is_none_or(|(n, _)| between > *n) => {
                let open = false;
                most = Some((between, Header { end, by, open }));
            }
            Names::Whole { .. } | Names::Stray => {}
            Names::Untold => return Told::Not,
        }
    }
    most.map_or(Told::Stray, |(_, header)| Told::By(header))
}

/// A header by one delimiter.
enum Names {
    /// Every quote opens a name or closes one at its end, or is doubled in a
    /// name between two such. The header ends at `end`, at its first line
    /// ending outside quotes, with `between` delimiters between its names.
    Whole {
        end: usize,
        between: usize,
    },
    /// A quote stands inside a name, or is never closed.
    Stray,
    Untold,
}

fn whole_names(text: &[u8], by: u8, all: bool) -> Names {
    let mut at = text.len() - bare_text(text).len();
    let mut between = 0;
    loop {
        if text.get(at) == Some(&b'"') {
            // Past the quote that closes it, a doubled one being no such.
            loop {
                match text[at + 1..].iter().position(|&b| b == b'"') {
                    Some(n) => at += n + 2,
                    None if all => return Names::Stray,
                    None => return Names::Untold,
                }
                if text.get(at) != Some(&b'"') {
                    break;
                }
            }
        } else {
            let stops = |&b: &u8| b == by || matches!(b, b'"' | b'\r' | b'\n');
            let name = text[at..].iter().position(stops);
            at = name.map_or(text.len(), |n| at + n);
        }
        let end = match (text.get(at), text.get(at + 1)) {
            (Some(&b), _) if b == by => {
                (at, between) = (at + 1, between + 1);
                continue;
            }
            (Some(b'\r'), Some(b'\n')) => at + 2,
            // A line feed may follow it, or a quote that doubles the last.
            (Some(b'\r'), None) | (None, _) if !all => return Names::Untold,
            (Some(b'\r' | b'\n'), _) => at + 1,
            (None, _) => at,
            (Some(_), _) => return Names::Stray,
        };
        return Names::Whole { end, between };
    }
}

/// [`first_record`] by one delimiter: a walk of the header's lines, each
/// passed once.
fn header_by(text: &[u8], by: u8, all: bool) -> Option<Header> {
    let mut quotes = Quotes::default();
    let bare = bare_text(text);
    let mut from = text.len() - bare.len();
    loop {
        let end = match line_end(&text[from..], true).map(|at| from + at) {
            Some(at) if text[at] == b'\r' => match text.get(at + 1) {
                Some(b'\n') => at + 2,
                // A line feed may follow it.
                None if !all => return None,
                _ => at + 1,
            },
            Some(at) => at + 1,
            None if !all => return None,
            None => text.len(),
        };
        quotes.fields_ended(&text[from..end], by);
        let open = quotes.open();
        if !open || end == text.len() && all {
            return Some(Header { end, by, open });
        }
        from = end;
    }
}

/// What is said of a header that is all of its file, read by `by`.
fn open_header(name: &str, by: u8, given: Option<u8>) -> Error {
    let detected = match given {
        Some(_) => String::new(),
        None => format!(
            "; if its delimiter is not {:?}, give it with --delimiter",
            by as char
        ),
    };
    Error::input(format!(
        "{name}: a quote in its header is never closed, so that all of the file is the header\
         {detected}"
    ))
}

/// What is said of a header whose end the [`HEADER_WINDOW`] does not have.
fn long_header(name: &str) -> Error {
    Error::input(format!(
        "{name}: its header does not end within {} MB, the most that is read for one in a folder: \
         a quote in it is not closed, its delimiter is not told (give it with --delimiter), or \
         its names are longer than that",
        HEADER_WINDOW >> 20
    ))
}

/// Where the first line ending in `bytes` is: the first line feed, or with
/// `cr` the first line feed or carriage return.
fn line_end(bytes: &[u8], cr: bool) -> Option<usize> {
    if cr {
        line_end_as::<true>(bytes)
    } else {
        line_end_as::<false>(bytes)
    }
}

/// [`line_end`] for one kind of ending. Each block of 32 bytes is made into
/// a mask, a bit a byte that ends a line, which the compiler does with
/// vector compares and a move of their sign bits; the lowest bit set is the
/// place. Testing a block for any ending and then searching it byte by byte,
/// with the carriage return asked for at run time, took 3.8 instructions a
/// byte of a partitioned part of line feeds; this takes 1.1, which is about
/// one a byte fewer than `read_until` took to copy the same lines.
#[inline]
fn line_end_as<const CR: bool>(bytes: &[u8]) -> Option<usize> {
    const BLOCK: usize = 32;
    let (blocks, rest) = bytes.as_chunks::<BLOCK>();
    for (k, block) in blocks.iter().enumerate() {
        let mut mask = 0u32;
        for (i, &b) in block.iter().enumerate() {
            mask |= u32::from((b == b'\n') | (CR & (b == b'\r'))) << i;
        }
        if mask != 0 {
            return Some(k * BLOCK + mask.trailing_zeros() as usize);
        }
    }
    rest.iter()
        .position(|&b| (b == b'\n') | (CR & (b == b'\r')))
        .map(|at| blocks.len() * BLOCK + at)
}

/// Appends one line of `input` to `line`, its ending included; the bytes
/// read, 0 at the end. A line ends at a line feed, or with `cr` at a
/// carriage return as well, and a carriage return followed by a line feed
/// ends it with both. `line` grows through a check, so a line the heap has
/// no room for is refused, naming `what`, where `read_until` aborts.
fn read_line(
    input: &mut impl std::io::BufRead,
    line: &mut Vec<u8>,
    cr: bool,
    what: &str,
    cannot: impl Fn(std::io::Error) -> Error,
) -> Result<usize> {
    let start = line.len();
    let mut ended = false;
    while !ended {
        let buf = match input.fill_buf() {
            Ok(buf) => buf,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(cannot(e)),
        };
        if buf.is_empty() {
            break;
        }
        let take = match line_end(buf, cr) {
            Some(at) => {
                ended = true;
                at + 1
            }
            None => buf.len(),
        };
        crate::alloc::room(line, take, what)?;
        line.extend_from_slice(&buf[..take]);
        input.consume(take);
    }
    if ended && line.ends_with(b"\r") {
        // The line feed that may follow, in the next block read.
        let next = loop {
            match input.fill_buf() {
                Ok(buf) => break buf.first().copied(),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(cannot(e)),
            }
        };
        if next == Some(b'\n') {
            crate::alloc::push(line, b'\n', what)?;
            input.consume(1);
        }
    }
    Ok(line.len() - start)
}

/// The lines a text ends, counted a block at a time as [`read_line`] ends
/// them: at a line feed, and in a text whose first line ends in a carriage
/// return alone, at a carriage return as well, with a line feed that follows
/// it in the same ending. What a reader says is line N of a file and what
/// maps N back to the part of a combined file it falls in both count this
/// way; counting line feeds alone, a part whose lines end in a carriage
/// return was one line, and its bad row was said to be on its first.
pub(crate) struct Lines {
    /// Whether a carriage return alone ends a line; `None` until the first
    /// ending is seen.
    cr: Option<bool>,
    /// The last byte counted was a carriage return: a line feed first in the
    /// next block belongs to its ending.
    after_cr: bool,
    /// The lines ended so far.
    pub(crate) ended: usize,
}

impl Lines {
    pub(crate) fn new() -> Lines {
        Lines {
            cr: None,
            after_cr: false,
            ended: 0,
        }
    }

    /// Counts the endings in `bytes`, which follow those counted before.
    pub(crate) fn count(&mut self, mut bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        if self.after_cr {
            // A carriage return ended the block before, and its line, counted
            // there: a line feed here is part of its ending. When it was the
            // first ending, what follows it says the mode.
            self.after_cr = false;
            let lf = bytes[0] == b'\n';
            self.cr.get_or_insert(!lf);
            if lf {
                bytes = &bytes[1..];
            }
        }
        while self.cr.is_none() {
            let Some(at) = line_end(bytes, true) else {
                return;
            };
            if bytes[at] == b'\n' {
                self.cr = Some(false);
                self.ended += 1;
                bytes = &bytes[at + 1..];
            } else if let Some(&next) = bytes.get(at + 1) {
                // A carriage return and a line feed end the line at the line
                // feed, counted with the rest in the mode they choose.
                self.cr = Some(next != b'\n');
                bytes = &bytes[at + 1..];
                if next != b'\n' {
                    self.ended += 1;
                }
            } else {
                self.ended += 1;
                self.after_cr = true;
                return;
            }
        }
        if self.cr == Some(false) {
            self.ended += bytes.iter().filter(|&&b| b == b'\n').count();
            return;
        }
        while let Some(at) = line_end(bytes, true) {
            self.ended += 1;
            if bytes[at] == b'\r' {
                match bytes.get(at + 1) {
                    Some(&b'\n') => bytes = &bytes[at + 2..],
                    Some(_) => bytes = &bytes[at + 1..],
                    None => {
                        self.after_cr = true;
                        return;
                    }
                }
            } else {
                bytes = &bytes[at + 1..];
            }
        }
    }
}

/// The line (1-based) of byte `at` of `data`, a whole text, its lines
/// counted as [`Lines`] counts them.
pub(crate) fn line_of(data: &[u8], at: usize) -> usize {
    let at = at.min(data.len());
    let mut lines = Lines::new();
    // The ending that decides the mode may lie past `at`.
    if let Some(first) = line_end(data, true) {
        lines.cr = Some(data[first] == b'\r' && data.get(first + 1) != Some(&b'\n'));
    }
    lines.count(&data[..at]);
    1 + lines.ended
}

/// The line (1-based) of the first row at or after byte `at` of `path`, its
/// lines counted as [`Lines`] counts them. For a reader that gives a row's
/// start as where the row before it ended, blank lines and all.
pub(crate) fn line_of_row(path: &Path, at: u64) -> std::io::Result<usize> {
    line_in(path, at, |b| !matches!(b, b'\r' | b'\n'))
}

/// The line (1-based) of byte `at` of `path`, counted so.
pub(crate) fn line_at(path: &Path, at: u64) -> std::io::Result<usize> {
    line_in(path, at, |_| true)
}

/// The line of the first byte at or after `at` that `there` takes.
fn line_in(path: &Path, at: u64, there: fn(&u8) -> bool) -> std::io::Result<usize> {
    let mut file = super::open_input(path)?;
    let mut lines = Lines::new();
    let mut buf = [0u8; 8 << 10];
    let mut pos = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let from = usize::try_from(at.saturating_sub(pos)).map_or(n, |from| from.min(n));
        let row = buf[from..n].iter().position(there);
        lines.count(&buf[..row.map_or(n, |row| from + row)]);
        if row.is_some() {
            break;
        }
        pos += n as u64;
    }
    Ok(1 + lines.ended)
}

/// What UTF-8 text may begin with, which is no part of its first field.
const BYTE_ORDER_MARK: &[u8] = b"\xEF\xBB\xBF";

/// `text` without a byte-order mark before it.
fn bare_text(text: &[u8]) -> &[u8] {
    text.strip_prefix(BYTE_ORDER_MARK).unwrap_or(text)
}

/// A header as compared between parts: no byte-order mark, no line ending.
fn bare_header(h: &[u8]) -> &[u8] {
    let h = bare_text(h);
    let h = h.strip_suffix(b"\n").unwrap_or(h);
    h.strip_suffix(b"\r").unwrap_or(h)
}

/// Whether the header `other` names the columns `first` does, in its order: one
/// writer puts names in quotes where another does not. Both are read with
/// `delimiter`, as the parts' rows will be.
fn same_names(first: &[u8], other: &[u8], delimiter: u8, what: &str) -> Result<bool> {
    /// A field's bytes and whether quotes stood around them; `None` for one
    /// that goes on past its closing quote, which is only ever itself.
    fn name(field: &[u8]) -> Option<(&[u8], bool)> {
        let Some(rest) = field.strip_prefix(b"\"") else {
            return Some((field, false));
        };
        let inner = rest.strip_suffix(b"\"")?;
        let mut runs = inner.chunk_by(|x, y| (*x == b'"') == (*y == b'"'));
        let doubled = runs.all(|run| run[0] != b'"' || run.len() % 2 == 0);
        doubled.then_some((inner, true))
    }
    /// The name itself: one quote of the two that stand for it.
    fn bytes((field, quoted): (&[u8], bool)) -> impl Iterator<Item = &u8> {
        let mut kept = true;
        field.iter().filter(move |&&b| {
            kept = !quoted || b != b'"' || !kept;
            kept
        })
    }
    let (mut a, mut b) = (Vec::new(), Vec::new());
    field_spans(first, delimiter, &mut a, what)?;
    field_spans(other, delimiter, &mut b, what)?;
    Ok(a.len() == b.len()
        && a.iter().zip(&b).all(|(&(x, x_end), &(y, y_end))| {
            let (x, y) = (&first[x..x_end], &other[y..y_end]);
            x == y
                || name(x)
                    .zip(name(y))
                    .is_some_and(|(x, y)| bytes(x).eq(bytes(y)))
        }))
}

/// The header the parts of a table share, as the first one has it.
struct TableHeader {
    /// Without its line ending or a byte-order mark.
    names: Vec<u8>,
    by: u8,
    /// Whether a line ending ends it, and not its part or the window.
    ends: bool,
    /// Whether it goes on past the [`HEADER_WINDOW`].
    cut: bool,
}

/// Where the header of `text` ends, its line ending included, when it is
/// `first`, another part's header without its own; `None` when it is not, or
/// `text` stops before what tells. Alike to the byte, the two end at the same
/// place, so the parts of a table need no [`first_record`] but the first's.
fn same_header(text: &[u8], first: &[u8]) -> Option<usize> {
    let bare = bare_text(text);
    let ending = match bare.strip_prefix(first)? {
        [b'\r', b'\n', ..] => 2,
        [b'\n', ..] | [b'\r', _, ..] => 1,
        _ => return None,
    };
    Some(text.len() - bare.len() + first.len() + ending)
}

/// How much of a part is read at first, to tell its format and its header.
const HEAD: usize = 64 << 10;

/// The most of a text part read to find its header. One that does not end
/// there is refused, but where it is the header of a side's only file.
pub(crate) const HEADER_WINDOW: u64 = 16 << 20;

/// The largest part read whole into the [`Tail`]'s buffer, checked and
/// blanked there: a larger one is copied by the kernel.
const SMALL_PART: usize = 64 << 10;

/// How much of the joined file is handed to the disk at a time
/// ([`crate::memory::HandedOver`]): two of these are in flight at most, and
/// both sides are joined at once.
const HANDED: u64 = 4 << 20;

/// The joined file as it is appended to: its last bytes are held in a buffer
/// and written together.
///
/// A part of a kilobyte written by itself took nine calls on the joined file
/// (its position set, its descriptor copied, the copy, the header read back
/// and blanked, the last byte read back), two buffers of a megabyte cleared
/// where it was compressed or partitioned, and in a container near its heap
/// limit a wait for the disk. Here a part that fits is read into the buffer
/// and nothing else is asked of the joined file until the buffer is full.
///
/// Every write is at an offset, so the file's position, which its other
/// descriptors share, is nobody's but the kernel copy's, which sets it.
struct Tail {
    file: File,
    claim: Arc<Claim>,
    /// The bytes from `at` on that the file does not have yet, the first
    /// `len` of `buf`.
    buf: Box<[u8]>,
    len: usize,
    at: u64,
    handed: crate::memory::HandedOver,
}

impl Tail {
    /// Twice the largest part read into it, so that a buffer that has no room
    /// for one is at least half full when it is written.
    const SIZE: usize = 2 * SMALL_PART;

    fn new(file: File, claim: Arc<Claim>) -> Result<Tail> {
        let buf = crate::alloc::filled(0u8, Self::SIZE, "the buffer the parts are joined through")?;
        Ok(Tail {
            file,
            claim,
            buf: buf.into_boxed_slice(),
            len: 0,
            at: 0,
            handed: crate::memory::HandedOver::at(0, HANDED),
        })
    }

    /// Where the next byte appended goes.
    fn end(&self) -> u64 {
        self.at + self.len as u64
    }

    /// `len` bytes at the end left to be written by someone else, before
    /// anything is appended.
    #[cfg_attr(not(feature = "cloud"), allow(dead_code))]
    fn skip(&mut self, len: u64) {
        debug_assert_eq!(
            self.len, 0,
            "bytes held would be written past the room left"
        );
        self.at += len;
        self.handed = crate::memory::HandedOver::at(self.at, HANDED);
    }

    /// Writes what is held, taken first from the claim for `what`.
    fn write_out(&mut self, what: &str) -> Result<()> {
        if self.len == 0 {
            return Ok(());
        }
        let n = self.len as u64;
        self.claim.take(n, what)?;
        write_at(&self.file, &self.buf[..self.len], self.at)
            .map_err(|e| e.context(format!("{what}: ")))?;
        self.at += n;
        self.len = 0;
        self.handed.wrote(&self.file, n);
        Ok(())
    }

    /// Appends `bytes`, of `what`.
    #[inline]
    fn append(&mut self, bytes: &[u8], what: &str) -> Result<()> {
        let end = self.len + bytes.len();
        if end > self.buf.len() {
            return self.append_past(bytes, what);
        }
        self.buf[self.len..end].copy_from_slice(bytes);
        self.len = end;
        Ok(())
    }

    /// [`Tail::append`] of what does not fit beside what is held.
    #[cold]
    #[inline(never)]
    fn append_past(&mut self, mut bytes: &[u8], what: &str) -> Result<()> {
        while !bytes.is_empty() {
            if self.len == self.buf.len() {
                self.write_out(what)?;
            }
            let n = bytes.len().min(self.buf.len() - self.len);
            self.buf[self.len..self.len + n].copy_from_slice(&bytes[..n]);
            self.len += n;
            bytes = &bytes[n..];
        }
        Ok(())
    }

    /// All of `from`, `what`, read into the buffer and written as it fills;
    /// the bytes appended.
    fn append_from(&mut self, from: &mut dyn Read, what: &str) -> Result<u64> {
        let mut copied = 0u64;
        loop {
            if self.len == self.buf.len() {
                self.write_out(what)?;
            }
            match from.read(&mut self.buf[self.len..]) {
                Ok(0) => return Ok(copied),
                Ok(n) => {
                    self.len += n;
                    copied += n as u64;
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => {
                    return Err(refusal_or(e, |e| {
                        Error::new(format!("cannot read {what}: {e}"))
                    }));
                }
            }
        }
    }

    /// `input`, the file of `what`, whole in the buffer after what is held,
    /// not yet appended: its bytes, or `None`, with `input` at its start
    /// again, where it is more than [`SMALL_PART`].
    fn read_small(&mut self, input: &mut File, what: &str) -> Result<Option<usize>> {
        if self.buf.len() - self.len <= SMALL_PART {
            self.write_out(what)?;
        }
        let n = read_up_to(input, &mut self.buf[self.len..][..SMALL_PART + 1])?;
        if n > SMALL_PART {
            input.seek(SeekFrom::Start(0))?;
            return Ok(None);
        }
        Ok(Some(n))
    }

    /// Appends the local file `input`, `size` bytes when it was opened, by
    /// the kernel where it can; the bytes appended.
    fn copy(&mut self, input: &mut File, size: u64, what: &str) -> Result<u64> {
        self.write_out(what)?;
        self.file.seek(SeekFrom::Start(self.at))?;
        let n = copy_plain(input, &mut self.file, size, &self.claim, what)
            .map_err(|e| refusal_or(e, |e| Error::new(format!("cannot read {what}: {e}"))))?;
        self.at += n;
        self.handed.copied(&self.file, n);
        Ok(n)
    }

    /// The bytes at `at` of the joined file, held here or not.
    fn read_at(&self, buf: &mut [u8], at: u64) -> Result<()> {
        let (before, held) = buf.split_at_mut(self.before(buf.len(), at));
        if !before.is_empty() {
            read_at(&self.file, before, at)?;
        }
        if !held.is_empty() {
            let from = (at + before.len() as u64 - self.at) as usize;
            let there = self.buf[..self.len].get(from..from + held.len());
            held.copy_from_slice(
                there.ok_or_else(|| Error::new("unexpected end of a temporary file"))?,
            );
        }
        Ok(())
    }

    /// Writes `bytes` over those at `at` of the joined file, held here or not.
    fn write_over(&mut self, bytes: &[u8], at: u64) -> Result<()> {
        let (before, held) = bytes.split_at(self.before(bytes.len(), at));
        if !before.is_empty() {
            write_at(&self.file, before, at)?;
        }
        if !held.is_empty() {
            let from = (at + before.len() as u64 - self.at) as usize;
            self.buf[..self.len][from..from + held.len()].copy_from_slice(held);
        }
        Ok(())
    }

    /// Of `len` bytes at `at`, how many lie before those held.
    fn before(&self, len: usize, at: u64) -> usize {
        self.at.saturating_sub(at).min(len as u64) as usize
    }
}

/// Where a part starts in the file it is joined into: its first byte, or the
/// one after its header where that was blanked out, and how many of the part's
/// lines come before.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PartStart {
    pub(crate) name: String,
    pub(crate) at: u64,
    pub(crate) lines: usize,
}

/// The one file the parts become, written in part order.
/// A Parquet part of the joined file: where it starts there, where its
/// metadata does and how long it is, its name, and its partition values.
struct PartFooter {
    base: u64,
    at: u64,
    len: usize,
    name: String,
    values: Vec<String>,
}

/// The parts' footers as [`crate::parquet::merge_footers`] asks for them, read
/// back from the joined file, where they are.
struct Footers<'a> {
    parts: &'a [PartFooter],
    tail: &'a mut Tail,
}

impl crate::parquet::Parts for Footers<'_> {
    fn footer(&mut self, part: usize, meta: &mut Vec<u8>) -> Result<u64> {
        let part = &self.parts[part];
        meta.clear();
        if meta.capacity() < part.len {
            // Given back first: grown, it would be copied, and both held.
            *meta = Vec::new();
            let what = format!("the parquet footer of {}", part.name);
            crate::alloc::grow(meta, part.len, &what)?;
        }
        meta.resize(part.len, 0);
        self.tail.read_at(meta, part.at)?;
        Ok(part.base)
    }

    fn place(&mut self, bytes: &[u8]) -> Result<u64> {
        let at = self.tail.end();
        self.tail.append(bytes, "a column of partition values")?;
        Ok(at)
    }
}

pub(crate) struct Combined {
    pub(crate) path: PathBuf,
    pub(crate) file: File,
    /// The file's claim on the temporary directory's room: every byte that
    /// is written past what a download took is taken here first.
    pub(super) claim: Arc<Claim>,
    /// The file's end, where the next appended part goes.
    tail: Tail,
    /// The start of the part being taken in, and a small part that is
    /// expanded or rewritten: kept from part to part.
    head: Vec<u8>,
    small: Vec<u8>,
    /// The decoder of the small gzip parts, once there is one.
    gzip: Option<Box<GzipAgain>>,
    kind: Option<Kind>,
    first: String,
    header: Option<TableHeader>,
    /// The delimiter the CSV parts are read by, `delimiter` or the one the
    /// first of them was found to have: detected again in a later part, its
    /// rows could make it another.
    by: Option<u8>,
    /// Per Parquet part, what its footer is read by once all are there.
    footers: Vec<PartFooter>,
    /// What maps a line the joined file's reader names back to the part it
    /// falls in, in part order.
    starts: Vec<PartStart>,
    pub(crate) parts: usize,
    /// The table's partition columns, from its paths.
    partitions: Vec<String>,
    /// The delimiter `--delimiter` gave, by which the parts are read; detected
    /// in each one's header without it.
    delimiter: Option<u8>,
    /// Whether the text parts end their lines in a carriage return alone, as
    /// the first one's header does.
    cr: Option<bool>,
    /// The CSV rows that had fewer fields than their part's header, and got
    /// the missing ones, empty, before their partition values.
    short_rows: u64,
    /// What the lists of parts here take, a name or two a part.
    room: crate::alloc::Small,
}

impl Combined {
    /// How many parts pass between two askings for room for the small
    /// allocations a part makes and drops, a few of a name's length: each
    /// asking is four system calls, as many as reading a small part, and what
    /// this many could take is a sliver of the reserve it keeps whole.
    const RENEWED: usize = 16;

    /// A new one, and the temporary file it writes: the caller keeps that
    /// for as long as the file is read, which is past this.
    pub(crate) fn new(delimiter: Option<u8>) -> Result<(Combined, Temp)> {
        let (temp, file) = temp_file("combined")?;
        let combined = Combined {
            path: temp.path().to_path_buf(),
            tail: Tail::new(file.try_clone()?, temp.claim().clone())?,
            file,
            claim: temp.claim().clone(),
            head: Vec::new(),
            small: Vec::new(),
            gzip: None,
            kind: None,
            first: String::new(),
            header: None,
            by: delimiter,
            footers: Vec::new(),
            starts: Vec::new(),
            parts: 0,
            partitions: Vec::new(),
            delimiter,
            cr: None,
            short_rows: 0,
            room: crate::alloc::Small::new(crate::alloc::FILES),
        };
        Ok((combined, temp))
    }

    /// The partition columns the parts' paths hold, for each part's values to
    /// be added to it as columns.
    pub(crate) fn set_partitions(&mut self, names: Vec<String>) {
        self.partitions = names;
    }

    pub(crate) fn has_partitions(&self) -> bool {
        !self.partitions.is_empty()
    }

    /// Room for `len` bytes at the end, for a part written there by someone
    /// else (a download); where it starts.
    #[cfg_attr(not(feature = "cloud"), allow(dead_code))]
    pub(crate) fn reserve(&mut self, len: u64) -> u64 {
        let at = self.tail.end();
        self.tail.skip(len);
        at
    }

    #[cfg_attr(not(feature = "cloud"), allow(dead_code))]
    pub(crate) fn end(&self) -> u64 {
        self.tail.end()
    }

    /// Appends a local part, decompressing a gzip or zstd one; `values` are
    /// its partition values, one per [`Combined::set_partitions`] name. The
    /// bytes the part holds where it is.
    pub(crate) fn append_file(
        &mut self,
        name: &str,
        path: &Path,
        values: &[String],
    ) -> Result<u64> {
        if self.parts.is_multiple_of(Self::RENEWED) {
            self.room.renew()?;
        }
        let cannot = |e: std::io::Error| Error::new(format!("cannot read {name}: {e}"));
        let mut input = super::open_input(path).map_err(cannot)?;
        let stored = input.metadata().map_err(cannot)?.len();
        if stored <= SMALL_PART as u64
            && let Some(n) = self.tail.read_small(&mut input, name)?
        {
            self.append_small(name, n, values)?;
            return Ok(stored);
        }
        let mut head = [0u8; 6];
        let n = read_up_to(&mut input, &mut head)?;
        if n == 0 {
            return Ok(stored);
        }
        input.seek(SeekFrom::Start(0))?;
        let base = self.tail.end();
        let kind = known_compression(&head[..n], name)?;
        // Text with its partition values added to every row as it is copied:
        // the one case that rewrites a part rather than copying it.
        let rewritten = self.has_partitions() && !head[..n].starts_with(b"PAR1");
        let written = if rewritten {
            let reader: Box<dyn Read> = match kind {
                None => Box::new(input),
                Some(kind) => Box::new(decoder(kind, compressed(kind, input, name)?, name)?),
            };
            // The buffer is taken with a check too: the other side's part is
            // copied on a thread of its own, and when its line took the heap,
            // a `BufReader`'s megabyte here aborted the run.
            let what = format!("the buffer {name} is read through");
            self.with_partitions(name, Buffered::new(reader, 1 << 20, &what)?, values)?
        } else if let Some(kind) = kind {
            let input = compressed(kind, input, name)?;
            self.tail
                .append_from(&mut decoder(kind, input, name)?, name)?
        } else {
            self.tail.copy(&mut input, stored, name)?
        };
        self.placed(name, base, written, false, values)?;
        Ok(stored)
    }

    /// Appends the start of a text part, cut where a row ends, where no more of
    /// it is looked at. What [`Combined::append_file`] refuses in that is
    /// refused.
    #[cfg_attr(not(feature = "cloud"), allow(dead_code))]
    pub(crate) fn append_start(
        &mut self,
        name: &str,
        start: &[u8],
        values: &[String],
    ) -> Result<()> {
        let base = self.tail.end();
        let written = if self.has_partitions() {
            self.with_partitions(name, start, values)?
        } else {
            self.tail.append(start, name)?;
            start.len() as u64
        };
        self.placed(name, base, written, false, values)
    }

    /// [`Combined::append_file`] of a part whose `n` bytes [`Tail::read_small`]
    /// put after those held.
    fn append_small(&mut self, name: &str, n: usize, values: &[String]) -> Result<()> {
        if n == 0 {
            return Ok(());
        }
        let base = self.tail.end();
        let part = &self.tail.buf[self.tail.len..][..n];
        let kind = known_compression(part, name)?;
        let rewritten = self.has_partitions() && !part.starts_with(b"PAR1");
        if kind.is_none() && !rewritten {
            self.tail.len += n;
            return self.placed(name, base, n as u64, false, values);
        }
        // Read from a copy: what it becomes goes where it is.
        let mut small = std::mem::take(&mut self.small);
        small.clear();
        crate::alloc::grow(&mut small, n, "the buffer a part is read from")?;
        small.extend_from_slice(part);
        let written = match kind {
            None => self.with_partitions(name, &small[..], values)?,
            Some("gzip") => {
                let mut gz = self
                    .gzip
                    .take()
                    .unwrap_or_else(|| Box::new(GzipAgain::new()));
                let expanded = Expanded::again(&mut gz, std::mem::take(&mut small), name);
                let written = self.append_expanded(name, expanded, rewritten, values)?;
                small = gz.take_buffer();
                self.gzip = Some(gz);
                written
            }
            Some(kind) => {
                let expanded = decoder(kind, &small[..], name)?;
                self.append_expanded(name, expanded, rewritten, values)?
            }
        };
        self.small = small;
        self.placed(name, base, written, false, values)
    }

    /// Appends what the small part `name` expands to, `rewritten` where its
    /// rows get their partition values.
    fn append_expanded(
        &mut self,
        name: &str,
        mut part: Expanded,
        rewritten: bool,
        values: &[String],
    ) -> Result<u64> {
        if !rewritten {
            return self.tail.append_from(&mut part, name);
        }
        let what = format!("the buffer {name} is read through");
        let reader = Buffered::new(part, SMALL_PART, &what)?;
        self.with_partitions(name, reader, values)
    }

    /// Appends the text part `input` reads, each row given the partition
    /// values as fields of its own -- the header the names -- minding quoted
    /// fields that hold newlines; a JSON row gets them as its last members
    /// (see [`JsonRows`]). The bytes written.
    ///
    /// A partition column the part's rows hold as well takes the path's
    /// value in every row, as DuckDB 2.0.1 reads a Hive table of CSV, JSON or
    /// Parquet parts and Polars 2.2.0 one of Parquet parts: a CSV part's own
    /// field is replaced, a JSON row's own member is followed by the path's,
    /// and of a name repeated in one object the last is the value (as
    /// `Combined::finish` gives a Parquet part's own column chunk the path's
    /// value). Before, the part's own value stayed, and a JSON part decided
    /// by its first row for all of them, so a row of its own with the column
    /// lost it to the path's when the first row had none.
    fn with_partitions(
        &mut self,
        name: &str,
        mut input: impl std::io::BufRead,
        values: &[String],
    ) -> Result<u64> {
        let cannot =
            |e: std::io::Error| refusal_or(e, |e| Error::new(format!("cannot read {name}: {e}")));
        let mut line = Vec::with_capacity(4096);
        let base = self.tail.end();
        let mut first = true;
        let mut quotes = Quotes::default();
        let mut delimiter = b',';
        // CSV: how many fields the part's own header has, and of the row being
        // copied how many have ended and whether it has got its values.
        let (mut width, mut ended, mut given) = (0, 0, false);
        let mut blank = 0;
        // CSV: the partition columns the header lacks, appended to each row,
        // and those it has, by their place in it, replaced in each row.
        let mut take: Vec<usize> = Vec::new();
        let mut replace: Vec<(usize, usize)> = Vec::new();
        // What each row gets for the columns it lacks, made once a part: made
        // a row, it was an allocation per row and column.
        let mut appended: Vec<u8> = Vec::new();
        // CSV with a column to replace: the record read so far, which a
        // quoted field can carry across lines.
        let mut record: Vec<u8> = Vec::new();
        // A record's fields, where each starts and ends.
        let mut spans: Vec<(usize, usize)> = Vec::new();
        let mut rows = JsonRows::default();
        let mut closes: Vec<(usize, bool)> = Vec::new();
        // What a JSON row gets before its closing brace.
        let members = json_members(&self.partitions, values);
        let (known, forced) = (self.by, self.delimiter);
        let (tail, short_rows) = (&mut self.tail, &mut self.short_rows);
        let mut put = |bytes: &[u8]| tail.append(bytes, name);
        // A part whose first line ends in a carriage return alone is read by
        // lines that end in either, as the `csv` crate's readers take it. Read
        // to a line feed alone, such a part was one line, held whole with a
        // copy of it and every field it seemed to have as its header, and its
        // partition values went after its last row only. A part of line feeds
        // is read to a line feed, byte for byte. Every line, of either kind,
        // and every copy made of one grows through a check: `read_until`
        // grew its buffer unchecked, so one line longer than the heap allows,
        // such as a part with no line ending at all, aborted the process.
        let what = format!("a line of {name}");
        let fields = format!("the fields of a line of {name}");
        read_line(&mut input, &mut line, true, &what, cannot)?;
        // A byte-order mark is no part of the first column's name: left on it,
        // a partition column that stood first was not found there and was given
        // a second time.
        let bare = bare_text(&line);
        let json = lossy(bare, &what)?.trim_start().starts_with('{');
        // What was read past the header to tell its end, twice its length at
        // most and the line that passed that.
        let mut past = Vec::new();
        if !json {
            let mut all = line.is_empty();
            let header = loop {
                // What 16 MB do not tell is taken as if they were all there
                // is: the lines read end where they do.
                let most = line.len() as u64 >= HEADER_WINDOW;
                if let Some(header) = first_record(&line, known, all || most) {
                    break header;
                }
                let enough = 2 * line.len();
                while !all && line.len() < enough {
                    all = read_line(&mut input, &mut line, true, &what, cannot)? == 0;
                }
            };
            if header.open {
                return Err(match all {
                    true => open_header(name, header.by, forced),
                    false => long_header(name),
                });
            }
            delimiter = header.by;
            let rows = &line[header.end..];
            crate::alloc::room(&mut past, rows.len(), &what)?;
            past.extend_from_slice(rows);
            line.truncate(header.end);
        }
        let cr = line.ends_with(b"\r");
        let mut input = std::io::Cursor::new(past).chain(input);
        loop {
            if !first {
                line.clear();
                read_line(&mut input, &mut line, cr, &what, cannot)?;
            }
            if line.is_empty() {
                break;
            }
            let body_end = line.len()
                - usize::from(line.ends_with(b"\n"))
                - usize::from(line.ends_with(b"\r\n"))
                - usize::from(cr && line.ends_with(b"\r"));
            let (body, ending) = line.split_at(body_end);
            let ending: &[u8] = match ending {
                // As the first part ends its lines, or where it is this one.
                b"" if first && self.cr == Some(true) => b"\r",
                b"" => b"\n",
                _ => ending,
            };
            if first {
                first = false;
                if !json {
                    let text = lossy(bare_text(body), &what)?;
                    let fields = format!("the fields of the header of {name}");
                    field_spans(text.as_bytes(), delimiter, &mut spans, &fields)?;
                    width = spans.len();
                    let mut header: Vec<&str> = crate::alloc::sized(spans.len(), &fields)?;
                    header.extend(
                        spans
                            .iter()
                            .map(|&(from, to)| text[from..to].trim().trim_matches('"')),
                    );
                    for (i, column) in self.partitions.iter().enumerate() {
                        match header.iter().position(|c| c == column) {
                            Some(at) => replace.push((at, i)),
                            None => take.push(i),
                        }
                    }
                    self.by = Some(delimiter);
                    put(body)?;
                    for &i in &take {
                        put(&[delimiter])?;
                        put(&field(&self.partitions[i], delimiter))?;
                        appended.push(delimiter);
                        appended.extend_from_slice(&field(&values[i], delimiter));
                    }
                    put(ending)?;
                    continue;
                }
            }
            if json {
                // The line as it is, up to each brace that closes a row, and
                // before that brace the members the row is given.
                closes.clear();
                let mut from = 0;
                rows.walk(body, &mut closes, &what)?;
                for &(at, filled) in &closes {
                    put(&body[from..at])?;
                    if !members.is_empty() {
                        if filled {
                            put(b",")?;
                        }
                        put(&members)?;
                    }
                    from = at;
                }
                put(&body[from..])?;
                put(ending)?;
                continue;
            }
            let was_open = quotes;
            let more = quotes.fields_ended(body, delimiter);
            // A row ends where a line ends outside quotes; a blank line is
            // not a row and gets nothing.
            let row_ends = !quotes.open() && !body.is_empty() && body != b"\r";
            if !replace.is_empty() {
                // A record can go on past this line.
                crate::alloc::room(&mut record, body.len() + ending.len(), &what)?;
                record.extend_from_slice(body);
                if quotes.open() {
                    record.extend_from_slice(ending);
                    continue;
                }
                if row_ends {
                    field_spans(&record, delimiter, &mut spans, &fields)?;
                    let row = Row {
                        record: &record,
                        spans: &spans,
                        width,
                        delimiter,
                    };
                    *short_rows += u64::from(spans.len() < width);
                    row.put_with(&mut put, &replace, values, &appended)?;
                    // A value replaced takes the line ends it held with it:
                    // blank lines, which are no rows, keep the lines after it
                    // where the part has them, for an error to name.
                    let mut lost = Lines::new();
                    for &(at, _) in &replace {
                        if let Some(&(from, to)) = spans.get(at) {
                            lost.count(&record[from..to]);
                        }
                    }
                    blank = lost.ended;
                } else {
                    put(&record)?;
                }
                record.clear();
                for _ in 0..=std::mem::take(&mut blank) {
                    put(ending)?;
                }
                continue;
            }
            // The values stand after the header's last field: at the end of a
            // row as long as the header, which most are.
            let mut from = 0;
            if !given && ended + more >= width {
                from = was_open.end_of_field(body, delimiter, width - ended);
                put(&body[..from])?;
                put(&appended)?;
                given = true;
            }
            put(&body[from..])?;
            ended += more;
            if row_ends {
                if !given {
                    *short_rows += u64::from(ended + 1 < width);
                    for _ in ended + 1..width {
                        put(&[delimiter])?;
                    }
                    put(&appended)?;
                }
                (ended, given) = (0, false);
            }
            put(ending)?;
        }
        // A quote left open at the end: copied as it is, for the reader to
        // refuse with its line.
        put(&record)?;
        if let Some((line, text)) = rows.unclosed() {
            return Err(Error::input(format!(
                "{name}: line {line} ({text:?}) opens a row that the part ends inside: a brace \
                 or bracket is missing, or a string is left open; check it with jq empty {name}"
            )));
        }
        Ok(self.tail.end() - base)
    }

    /// Writes `bytes` at `at` that `name` adds to the file.
    fn add_at(&self, bytes: &[u8], at: u64, name: &str) -> Result<()> {
        self.claim.take(bytes.len() as u64, name)?;
        write_at(&self.file, bytes, at).map_err(|e| e.context(format!("{name}: ")))
    }

    /// [`Combined::take_in`], through the buffer kept from part to part.
    pub(crate) fn placed(
        &mut self,
        name: &str,
        base: u64,
        len: u64,
        spare: bool,
        values: &[String],
    ) -> Result<()> {
        let mut head = std::mem::take(&mut self.head);
        self.take_in(name, base, len, spare, values, &mut head)?;
        // One that grew to a long header's length is not kept.
        if head.capacity() <= HEAD {
            self.head = head;
        }
        Ok(())
    }

    /// Takes in a part that is in place at `base`, `len` bytes, the byte after
    /// it reserved for a newline when `spare`: checks it is what the parts
    /// before it were, and for text blanks out its header and ends its last
    /// line. `values` are its partition values, and `head` is a buffer for the
    /// part's start.
    fn take_in(
        &mut self,
        name: &str,
        base: u64,
        len: u64,
        spare: bool,
        values: &[String],
        head: &mut Vec<u8>,
    ) -> Result<()> {
        if len == 0 {
            if spare {
                self.add_at(b"\n", base, name)?;
            }
            return Ok(());
        }
        self.room.take(name.len())?;
        let start = PartStart {
            name: name.to_string(),
            at: base,
            lines: 0,
        };
        crate::alloc::push(&mut self.starts, start, crate::alloc::FILES)?;
        let what = format!("the header of {name}");
        let window = len.min(HEAD as u64) as usize;
        head.clear();
        crate::alloc::grow(head, window, &what)?;
        head.resize(window, 0);
        self.tail.read_at(head, base)?;
        if let Some(c) = compression(head) {
            return Err(Error::new(format!(
                "{name} is {c}-compressed though its name does not say so; name it .gz or \
                 .zst, or decompress it"
            )));
        }
        let kind = if head.starts_with(b"PAR1") {
            Kind::Parquet
        } else {
            let start = head
                .strip_prefix(b"\xEF\xBB\xBF".as_slice())
                .unwrap_or(head);
            match start.iter().find(|b| !b.is_ascii_whitespace()) {
                Some(b'{') => Kind::Json,
                Some(b'[') => {
                    return Err(Error::new(format!(
                        "{name} is a JSON array; the parts of one side are read as one table, \
                         and arrays cannot be (newline-delimited JSON can)"
                    )));
                }
                _ => Kind::Text,
            }
        };
        match self.kind {
            None => {
                self.kind = Some(kind);
                self.first = name.to_string();
            }
            Some(k) if k != kind => {
                return Err(Error::new(format!(
                    "{name} is {} but {} is {}; the parts of one side must be of one format",
                    kind.label(),
                    self.first,
                    k.label()
                )));
            }
            _ => {}
        }
        self.parts += 1;
        match kind {
            Kind::Parquet => {
                let mut tail = [0u8; 8];
                if len < 12 {
                    return Err(Error::new(format!("{name} is a truncated parquet file")));
                }
                self.tail.read_at(&mut tail, base + len - 8)?;
                if &tail[4..] != b"PAR1" {
                    return Err(Error::new(format!("{name} is a truncated parquet file")));
                }
                let meta_len = u32::from_le_bytes(tail[..4].try_into().unwrap()) as u64;
                if meta_len + 12 > len {
                    return Err(Error::new(format!(
                        "{name}: the parquet footer is longer than the file"
                    )));
                }
                self.room.take(name.len())?;
                self.room.take(std::mem::size_of_val(values))?;
                for value in values {
                    self.room.take(value.len())?;
                }
                let footer = PartFooter {
                    base,
                    at: base + len - 8 - meta_len,
                    len: meta_len as usize,
                    name: name.to_string(),
                    values: values.to_vec(),
                };
                crate::alloc::push(&mut self.footers, footer, crate::alloc::FILES)?;
                if spare {
                    self.add_at(b"\0", base + len, name)?;
                }
                return Ok(());
            }
            Kind::Json => {}
            Kind::Text => {
                let met = self.header.as_ref().filter(|first| first.ends);
                let met = met
                    .and_then(|first| same_header(head, &first.names).map(|end| (end, first.by)));
                // A header longer than the first 64 KB: read on for it, the
                // window doubled at a time up to 16 MB and grown with a
                // check. Read whole at once, a header of 120 KB took a 16 MB
                // window, and under a heap limit of 4-16 MB that allocation
                // aborted the process before any engine started. What 16 MB
                // do not tell is taken as if they were all there is.
                let most = len.min(HEADER_WINDOW) as usize;
                let (Header { end, by, open }, all) = loop {
                    let have = head.len().min(len as usize);
                    let all = have as u64 == len;
                    if let Some((end, by)) = met {
                        break (
                            Header {
                                end,
                                by,
                                open: false,
                            },
                            all,
                        );
                    }
                    let mut text = &head[..have];
                    if have >= most && !all {
                        // A line feed may follow it.
                        text = text.strip_suffix(b"\r").unwrap_or(text);
                    }
                    if let Some(header) = first_record(text, self.by, have >= most) {
                        break (header, all);
                    }
                    let to = have.saturating_mul(2).min(most);
                    crate::alloc::grow(head, to - have, &what)?;
                    head.resize(to, 0);
                    self.tail.read_at(&mut head[have..], base + have as u64)?;
                };
                if open {
                    return Err(match all {
                        true => open_header(name, by, self.delimiter),
                        false => long_header(name),
                    });
                }
                let header_len = end;
                let ends = matches!(head[..end].last(), Some(b'\n' | b'\r'));
                let cut = !ends && !all;
                let header = &head[..header_len];
                // The engine that ends a row at a line feed alone, `turbo`,
                // declines a file whose first line ends in a carriage return
                // alone, by that line: a part of such lines after a first of
                // line feeds would be read as one row.
                let cr = header.ends_with(b"\r");
                match self.cr {
                    None => self.cr = Some(cr),
                    // A part that is its header alone, with no line ending,
                    // ends no line in either way.
                    Some(first) if first != cr && ends => {
                        let ends = |cr: bool| {
                            if cr {
                                "a carriage return alone"
                            } else {
                                "a line feed"
                            }
                        };
                        return Err(Error::new(format!(
                            "{name} ends its lines with {} but {} with {}; the parts of one side \
                             are read as one table and must end their lines alike: give the \
                             parts line feeds (tr '\\r' '\\n' < part > copy)",
                            ends(cr),
                            self.first,
                            ends(first)
                        )));
                    }
                    _ => {}
                }
                match &self.header {
                    None => {
                        let bare = bare_header(header);
                        let mut copy = crate::alloc::sized(bare.len(), &what)?;
                        copy.extend_from_slice(bare);
                        self.by = Some(by);
                        self.header = Some(TableHeader {
                            names: copy,
                            by,
                            ends,
                            cut,
                        });
                    }
                    // Alone, a part is read by its engine, however long its
                    // header is; of two, the rest of the second's was a row.
                    Some(first) if cut || first.cut => {
                        return Err(long_header(if cut { name } else { &self.first }));
                    }
                    Some(first) => {
                        let by = first.by;
                        let first = first.names.as_slice();
                        if bare_header(header) != first
                            && !same_names(first, bare_header(header), by, &what)?
                        {
                            // 200 characters are at most 800 bytes: the rest
                            // of a header of megabytes is neither copied nor
                            // counted for a message that shows none of it.
                            let show = |h: &[u8]| {
                                let s = String::from_utf8_lossy(&h[..h.len().min(801)]);
                                if s.chars().count() > 200 {
                                    format!("{}...", s.chars().take(200).collect::<String>())
                                } else {
                                    s.into_owned()
                                }
                            };
                            return Err(Error::new(format!(
                                "{name} has the header `{}` where {} has `{}`; the parts of one \
                                 side are read as one table and must have the same columns",
                                show(bare_header(header)),
                                self.first,
                                show(first)
                            )));
                        }
                        // Blanked where it was read: a copy of newlines as
                        // long as the header was another allocation of up to
                        // 16 MB, made unchecked.
                        // Its bytes are as many lines now, so the part is told
                        // by its first line after them.
                        if let Some(start) = self.starts.last_mut() {
                            let mut lines = Lines::new();
                            lines.count(header);
                            start.at += header_len as u64;
                            start.lines = lines.ended;
                        }
                        head[..header_len].fill(b'\n');
                        self.tail.write_over(&head[..header_len], base)?;
                    }
                }
            }
        }
        // A part that does not end its last line would run into the next.
        let mut last = [0u8; 1];
        self.tail.read_at(&mut last, base + len - 1)?;
        if spare {
            self.add_at(b"\n", base + len, name)?;
        } else if last[0] != b'\n' {
            self.tail.append(b"\n", name)?;
        }
        Ok(())
    }

    /// The single file, with a Parquet whole given its footer. Its size.
    pub(crate) fn finish(&mut self) -> Result<u64> {
        if self.parts == 0 {
            return Err(Error::new("every file is empty"));
        }
        if self.kind == Some(Kind::Parquet) {
            let mut footers = std::mem::take(&mut self.footers);
            let count = footers.len();
            // The values taken, not copied: a few strings a part.
            let mut values: Vec<Vec<String>> = crate::alloc::sized(count, crate::alloc::FILES)?;
            values.extend(footers.iter_mut().map(|f| std::mem::take(&mut f.values)));
            let mut names: Vec<&str> = crate::alloc::sized(count, crate::alloc::FILES)?;
            names.extend(footers.iter().map(|f| f.name.as_str()));
            let partitions = crate::parquet::Partitions {
                names: &self.partitions,
                values: &values,
            };
            let partitions = (!self.partitions.is_empty()).then_some(&partitions);
            let long = footers.iter().map(|f| f.len).sum();
            let mut parts = Footers {
                parts: &footers,
                tail: &mut self.tail,
            };
            let meta = crate::parquet::merge_footers(&mut parts, &names, long, partitions)?;
            let what = "the joined parquet footer";
            self.tail.append(&meta, what)?;
            self.tail.append(&(meta.len() as u32).to_le_bytes(), what)?;
            self.tail.append(b"PAR1", what)?;
        }
        self.tail.write_out("the joined file")?;
        self.tail.handed.rest(&self.file);
        let end = self.tail.end();
        self.file.set_len(end)?;
        Ok(end)
    }

    /// Where each part starts in the joined file, in part order: taken, not
    /// copied, a name of each part.
    pub(crate) fn part_starts(&mut self) -> Vec<PartStart> {
        std::mem::take(&mut self.starts)
    }

    /// The delimiter the joined file is read by, where the parts are CSV.
    pub(crate) fn delimiter(&self) -> Option<u8> {
        self.header.as_ref().map(|header| header.by)
    }

    /// The short CSV rows made as long as their header here.
    pub(crate) fn short_rows(&self) -> u64 {
        self.short_rows
    }

    /// One line for stderr: how many parts became how much.
    pub(crate) fn note(&self) -> String {
        let partitions = if self.partitions.is_empty() {
            String::new()
        } else {
            format!(", partitioned by {}", self.partitions.join(", "))
        };
        let file = format!("{} file", self.kind.map_or("", |k| k.label()));
        format!(
            "{} read{} ({}{partitions})",
            count(self.parts, &file),
            if self.parts == 1 { "" } else { " as one" },
            human(self.tail.end())
        )
    }
}

/// A value as one delimited field, quoted when it has to be.
fn field(value: &str, delimiter: u8) -> Vec<u8> {
    if value
        .bytes()
        .any(|b| b == delimiter || b == b'"' || b == b'\n' || b == b'\r')
    {
        format!("\"{}\"", value.replace('"', "\"\"")).into_bytes()
    } else {
        value.as_bytes().to_vec()
    }
}

fn json_string(value: &str) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_else(|_| b"\"\"".to_vec())
}

/// The partition columns as JSON members, `"date":"2026-10-01"`,
/// comma-separated.
fn json_members(names: &[String], values: &[String]) -> Vec<u8> {
    let mut out = Vec::new();
    for (k, (name, value)) in names.iter().zip(values).enumerate() {
        if k > 0 {
            out.push(b',');
        }
        out.extend(json_string(name));
        out.push(b':');
        out.extend(json_string(value));
    }
    out
}

/// Which bytes of a CSV row are inside quotes, a line of it after the other,
/// as the readers have it: a quote opens a quoted field only where a field
/// starts, and anywhere else is content, as in `5" nail`. Taken for one that
/// opens, it took every row up to the next one like it as its own, and they
/// got no partition values.
///
/// Whether a byte is inside quotes is the parity of the quotes up to it, while
/// none of them is content: a register of the line becomes two masks, a bit a
/// byte, of its quotes and its delimiters, and the prefix XOR of the first
/// sets the bits inside. A line with a quote that is content is walked a byte
/// at a time, and so is every line on a CPU without those registers.
///
/// The masks are the reader's own ([`Scan`]). Written as a loop over the bytes
/// for the compiler to find the vector compares, one mask of a block was 23
/// instructions, and two of the same block 823.
#[derive(Clone, Copy, Default)]
struct Quotes {
    /// All ones while a quoted field is open.
    inside: u64,
}

impl Quotes {
    fn open(&self) -> bool {
        self.inside != 0
    }

    /// How many fields end in `line`, at a delimiter.
    #[inline]
    fn fields_ended(&mut self, line: &[u8], delimiter: u8) -> usize {
        if let Some(w) = Wide::detect() {
            let mut quotes = *self;
            // Safety: `w` proves the CPU has AVX2, or NEON on aarch64.
            if let Some(ended) = unsafe { quotes.fields_ended_wide(w, line, delimiter) } {
                *self = quotes;
                return ended;
            }
        }
        let mut ended = 0;
        self.by_bytes(line, delimiter, |_| ended += 1);
        ended
    }

    /// [`Quotes::fields_ended`], compiled for AVX2 in a baseline x86-64 build,
    /// and for NEON on aarch64; `None` where a quote is content.
    ///
    /// # Safety
    /// Holding a `Wide` is the proof the CPU has AVX2, or NEON on aarch64; nothing else is required.
    #[cfg_attr(
        all(target_arch = "x86_64", not(target_feature = "avx2")),
        target_feature(enable = "avx2,popcnt,bmi1")
    )]
    #[cfg_attr(target_arch = "aarch64", target_feature(enable = "neon"))]
    // Safety: `w: Wide` proves the CPU has AVX2, BMI1 and POPCNT on x86-64, or NEON on aarch64, which this fn's `target_feature`
    // enables; the body is the safe `by_registers`, so the feature is the only requirement.
    unsafe fn fields_ended_wide(&mut self, w: Wide, line: &[u8], delimiter: u8) -> Option<usize> {
        let mut ended = 0;
        self.by_registers(w, line, delimiter, |_, ends| {
            ended += ends.count_ones() as usize;
        })
        .then_some(ended)
    }

    /// Where in `line` its `n`th field ends, at a delimiter.
    fn end_of_field(mut self, line: &[u8], delimiter: u8, n: usize) -> usize {
        let (mut ended, mut end) = (0, line.len());
        self.by_bytes(line, delimiter, |at| {
            ended += 1;
            if ended == n {
                end = at;
            }
        });
        end
    }

    /// Gives `each` a mask of the delimiters that end a field, for each
    /// register of `line` with where it starts; `false` where a quote is
    /// content, and then what `each` was given is wrong.
    #[inline(always)]
    fn by_registers<S: Scan>(
        &mut self,
        scan: S,
        line: &[u8],
        delimiter: u8,
        mut each: impl FnMut(usize, u64),
    ) -> bool {
        let mut step = |at: usize, len: usize, quotes: u64, delimiters: u64| {
            if quotes | self.inside == 0 {
                each(at, delimiters);
                return true;
            }
            let inside = prefix_xor(quotes) ^ self.inside;
            // What a quote may open after: a delimiter, a quote that closed,
            // which makes the two a doubled one, or the start of a row.
            let before_field = (delimiters | quotes) & !inside;
            let opens =
                self.inside == 0 && (at == 0 || line[at - 1] == delimiter || line[at - 1] == b'"');
            if quotes & inside & !((before_field << 1) | u64::from(opens)) != 0 {
                return false;
            }
            // A quote is never a delimiter, as the byte walk has it.
            each(at, delimiters & !quotes & !inside);
            self.inside = 0u64.wrapping_sub((inside >> (len - 1)) & 1);
            true
        };
        let mut at = 0;
        while line.len() - at >= S::STEP {
            let quotes = scan.hits(line, at, b'"', b'"');
            let delimiters = scan.hits(line, at, delimiter, delimiter);
            if !step(at, S::STEP, quotes, delimiters) {
                return false;
            }
            at += S::STEP;
        }
        let left = line.len() - at;
        if left == 0 {
            return true;
        }
        // The last bytes, in the last register of the line with the bits of
        // those before them shifted out, or alone in one of zeros.
        let mut short = [0u8; 64];
        let (bytes, from, seen) = if at > 0 {
            (line, line.len() - S::STEP, S::STEP - left)
        } else {
            short[..left].copy_from_slice(line);
            (&short[..], 0, 0)
        };
        let valid = (1u64 << left) - 1;
        let quotes = (scan.hits(bytes, from, b'"', b'"') >> seen) & valid;
        let delimiters = (scan.hits(bytes, from, delimiter, delimiter) >> seen) & valid;
        step(at, left, quotes, delimiters)
    }

    /// The same a byte at a time: the rule itself.
    fn by_bytes(&mut self, line: &[u8], delimiter: u8, mut each: impl FnMut(usize)) {
        let (mut inside, mut opens) = (self.open(), !self.open());
        let mut at = 0;
        while at < line.len() {
            let byte = line[at];
            if inside {
                if byte == b'"' {
                    // A doubled quote is one of the value's.
                    inside = line.get(at + 1) == Some(&b'"');
                    at += usize::from(inside);
                }
            } else if byte == b'"' {
                inside = opens;
                opens = false;
            } else {
                opens = byte == delimiter;
                if opens {
                    each(at);
                }
            }
            at += 1;
        }
        self.inside = if inside { u64::MAX } else { 0 };
    }
}

/// Where each field of a CSV record starts and ends, its quotes read as
/// [`Quotes`] reads them.
fn field_spans(
    record: &[u8],
    delimiter: u8,
    spans: &mut Vec<(usize, usize)>,
    what: &str,
) -> Result<()> {
    let fields = Quotes::default().fields_ended(record, delimiter) + 1;
    spans.clear();
    crate::alloc::room(spans, fields, what)?;
    // Safety: `w` proves the CPU has AVX2, or NEON on aarch64.
    if !Wide::detect().is_some_and(|w| unsafe { spans_wide(w, record, delimiter, spans) }) {
        spans.clear();
        let mut from = 0;
        Quotes::default().by_bytes(record, delimiter, |end| {
            spans.push((from, end));
            from = end + 1;
        });
    }
    let from = spans.last().map_or(0, |&(_, end)| end + 1);
    spans.push((from, record.len()));
    Ok(())
}

/// The spans of the fields that end at a delimiter, for [`field_spans`];
/// `false` where a quote is content, and then they are wrong.
///
/// # Safety
/// Holding a `Wide` is the proof the CPU has AVX2, or NEON on aarch64; nothing else is required.
#[cfg_attr(
    all(target_arch = "x86_64", not(target_feature = "avx2")),
    target_feature(enable = "avx2,popcnt,bmi1")
)]
#[cfg_attr(target_arch = "aarch64", target_feature(enable = "neon"))]
// Safety: `w: Wide` proves the CPU has AVX2, BMI1 and POPCNT on x86-64, or NEON on aarch64, which this fn's `target_feature`
// enables; the body is the safe `by_registers`, so the feature is the only requirement.
unsafe fn spans_wide(
    w: Wide,
    record: &[u8],
    delimiter: u8,
    spans: &mut Vec<(usize, usize)>,
) -> bool {
    // Room was made for the fields the record has; one with a quote that is
    // content can seem to have more before that quote is met.
    let room = spans.capacity();
    let mut from = 0;
    Quotes::default().by_registers(w, record, delimiter, |at, mut ends| {
        while ends != 0 && spans.len() < room {
            let end = at + ends.trailing_zeros() as usize;
            spans.push((from, end));
            from = end + 1;
            ends &= ends - 1;
        }
    })
}

/// Each bit the XOR of itself and every lower bit: set where an odd number
/// of the bits up to it are set.
#[inline(always)]
fn prefix_xor(mut bits: u64) -> u64 {
    bits ^= bits << 1;
    bits ^= bits << 2;
    bits ^= bits << 4;
    bits ^= bits << 8;
    bits ^= bits << 16;
    bits ^= bits << 32;
    bits
}

/// `String::from_utf8_lossy` whose copy, made when `bytes` are not UTF-8,
/// grows through a check, naming `what`.
fn lossy<'a>(bytes: &'a [u8], what: &str) -> Result<std::borrow::Cow<'a, str>> {
    if let Ok(text) = std::str::from_utf8(bytes) {
        return Ok(std::borrow::Cow::Borrowed(text));
    }
    let mut text = Vec::new();
    for chunk in bytes.utf8_chunks() {
        let valid = chunk.valid().as_bytes();
        crate::alloc::room(&mut text, valid.len() + 3, what)?;
        text.extend_from_slice(valid);
        if !chunk.invalid().is_empty() {
            text.extend_from_slice("\u{FFFD}".as_bytes());
        }
    }
    // Valid pieces and replacement characters only.
    Ok(std::borrow::Cow::Owned(
        String::from_utf8(text).unwrap_or_default(),
    ))
}

/// A CSV record of a part, to be written with its partition values.
struct Row<'a> {
    record: &'a [u8],
    /// Its fields, from [`field_spans`].
    spans: &'a [(usize, usize)],
    /// How many fields the part's header has.
    width: usize,
    delimiter: u8,
}

impl Row<'_> {
    /// The record with the fields `replace` places, `(column, partition)`,
    /// holding the partition's value instead, and `appended` after the
    /// header's last field: a short record is given empty fields up to there.
    fn put_with(
        &self,
        put: &mut dyn FnMut(&[u8]) -> Result<()>,
        replace: &[(usize, usize)],
        values: &[String],
        appended: &[u8],
    ) -> Result<()> {
        for column in 0..self.width.max(self.spans.len()) {
            if column == self.width {
                put(appended)?;
            }
            if column > 0 {
                put(&[self.delimiter])?;
            }
            if let Some(&(_, i)) = replace.iter().find(|&&(at, _)| at == column) {
                put(&field(&values[i], self.delimiter))?;
            } else if let Some(&(from, to)) = self.spans.get(column) {
                put(&self.record[from..to])?;
            }
        }
        if self.spans.len() <= self.width {
            put(appended)?;
        }
        Ok(())
    }
}

/// A stream of JSON objects read a line at a time, for where its rows close.
///
/// A row's partition values go into the row, so the copy has to know which
/// braces are a row's. A line was taken for a row when it opened with a
/// brace: in a pretty-printed stream (`jq .`) an object in an array opens a
/// line too, and the values went into every such object as well; of several
/// rows on a line, the first alone got them. Only the depth tells a row from
/// an object inside one, and only a walk from the start of the part knows
/// it: brackets, braces and strings, across lines.
#[derive(Default)]
struct JsonRows {
    depth: u32,
    string: bool,
    /// The byte just read was a backslash inside a string. One that ends a
    /// line escapes the line feed, as the reader takes it.
    escape: bool,
    /// A row has opened and nothing but space has followed yet.
    opened: bool,
    /// The row being read has a member, so what is added follows a comma.
    filled: bool,
    /// The lines walked.
    line: usize,
    /// The line the open row opened on, and up to 32 bytes of it from its
    /// brace: what a part that ends inside the row is refused with.
    opened_on: usize,
    opened_text: Vec<u8>,
}

/// Whether `bytes` hold no bracket, brace or backslash, and their quotes in
/// pairs: the parity of the quotes and whether there is any of the others,
/// both zero for yes.
///
/// Written so the compiler vectorises it, which it did only this way: the
/// comparisons joined by `|`, not `matches!` or `||` (a branch in the loop),
/// and the two bytes returned from a function of its own rather than tested
/// where it is called (narrowed to bits, the loop went a byte at a time).
/// Otherwise the scan of a newline-delimited part took 14 instructions a
/// byte, a third more CPU for a partitioned gigabyte than reading it.
#[inline(never)]
fn plain(bytes: &[u8]) -> (u8, u8) {
    let (mut quotes, mut stops) = (0u8, 0u8);
    for &b in bytes {
        quotes ^= u8::from(b == b'"');
        // `[` and `]` are `{` and `}` without the 0x20 bit.
        let folded = b | 0x20;
        stops |= u8::from(folded == b'{') | u8::from(folded == b'}') | u8::from(b == b'\\');
    }
    (quotes, stops)
}

/// The bytes that open or close a string, an object or an array: all the
/// walk past the first row stops at.
const STRUCTURE: [bool; 256] = {
    let mut t = [false; 256];
    t[b'"' as usize] = true;
    t[b'{' as usize] = true;
    t[b'}' as usize] = true;
    t[b'[' as usize] = true;
    t[b']' as usize] = true;
    t
};

impl JsonRows {
    /// Walks one line, noting where each row closes and whether it had a
    /// member: the offset of its closing brace.
    /// The list grows through a check, naming `what`: a line can hold a
    /// great many rows.
    fn walk(&mut self, line: &[u8], closes: &mut Vec<(usize, bool)>, what: &str) -> Result<()> {
        self.escape = false;
        self.line += 1;
        if !self.string && self.settled(line, closes) {
            return Ok(());
        }
        let mut at = 0;
        while at < line.len() {
            if self.string {
                if self.escape {
                    self.escape = false;
                    at += 1;
                    continue;
                }
                let stop = match line[at..].iter().position(|&b| b == b'"' || b == b'\\') {
                    Some(k) => at + k,
                    None => return Ok(()),
                };
                let b = line[stop];
                at = stop + 1;
                if b == b'\\' {
                    self.escape = true;
                } else {
                    self.string = false;
                }
                continue;
            }
            if self.opened {
                if line[at].is_ascii_whitespace() {
                    at += 1;
                    continue;
                }
                self.opened = false;
                self.filled = line[at] != b'}';
            }
            if !STRUCTURE[line[at] as usize] {
                match line[at..].iter().position(|&b| STRUCTURE[b as usize]) {
                    Some(k) => at += k,
                    None => return Ok(()),
                }
                continue;
            }
            match line[at] {
                b'"' => {
                    self.string = true;
                    if self.depth == 0 {
                        self.opened_on = self.line;
                        self.opened_text.clear();
                        self.opened_text
                            .extend_from_slice(&line[at..line.len().min(at + 32)]);
                    }
                }
                b'{' | b'[' => {
                    if self.depth == 0 {
                        self.opened = true;
                        self.opened_on = self.line;
                        self.opened_text.clear();
                        self.opened_text
                            .extend_from_slice(&line[at..line.len().min(at + 32)]);
                    }
                    self.depth += 1;
                }
                // A stray closing bracket does not take the depth below the
                // rows'.
                b'}' | b']' => match self.depth {
                    0 => {}
                    1 => {
                        self.depth = 0;
                        crate::alloc::push(closes, (at, self.filled), what)?;
                    }
                    _ => self.depth -= 1,
                },
                _ => {}
            }
            at += 1;
        }
        Ok(())
    }

    /// The row the part ended inside, if it did: the line it opened on and
    /// the start of its text. Its brace never closed, so the walk never gave
    /// it the partition values, and the rows after it, read as inside it,
    /// had none either.
    fn unclosed(&self) -> Option<(usize, String)> {
        (self.depth > 0 || self.string).then(|| {
            (
                self.opened_on,
                String::from_utf8_lossy(&self.opened_text).into_owned(),
            )
        })
    }

    /// The two lines a stream mostly has, settled without a walk: a whole
    /// row, `{` first and `}` last (newline-delimited JSON), and a line of
    /// members (most of a pretty-printed row), with no other bracket, no
    /// backslash and the quotes in pairs between. Then every string opens
    /// and closes on the line and nothing between changes the depth. Asking
    /// that is one pass the compiler vectorises; the walk stops at every
    /// quote, and on a newline-delimited part, where one comes every few
    /// bytes, it cost half a second of CPU a gigabyte. False: walk the line.
    fn settled(&mut self, line: &[u8], closes: &mut Vec<(usize, bool)>) -> bool {
        let Some(first) = line.iter().position(|b| !b.is_ascii_whitespace()) else {
            return true;
        };
        let last = line
            .iter()
            .rposition(|b| !b.is_ascii_whitespace())
            .unwrap_or(first);
        let row = self.depth == 0 && last > first && line[first] == b'{' && line[last] == b'}';
        let inner = if row { &line[first + 1..last] } else { line };
        if plain(inner) != (0, 0) {
            return false;
        }
        if row {
            let filled = inner.iter().any(|b| !b.is_ascii_whitespace());
            closes.push((last, filled));
        } else if self.opened {
            self.opened = false;
            self.filled = true;
        }
        true
    }
}

/// The compression `head` says the part `name` has, "gzip" or "zstd", or a
/// refusal of one that is not read.
fn known_compression(head: &[u8], name: &str) -> Result<Option<&'static str>> {
    match compression(head) {
        None => Ok(None),
        Some(kind @ ("gzip" | "zstd")) => Ok(Some(kind)),
        Some(other) => Err(Error::new(format!(
            "{name} is {other}-compressed, which is not read here; gzip and zstd are"
        ))),
    }
}

/// `input`, a compressed part, through the buffer it is decompressed from,
/// taken with a check, where a `BufReader`'s megabyte (gzip) or the zstd
/// decoder's own (128 KB) had no failure path but the abort: both sides'
/// parts are copied at once, and when the other side took the heap, the run
/// ended on signal 6 rather than in a refusal that says what to raise. zstd's
/// is the size its decoder takes in at a time, as it was.
fn compressed(kind: &str, input: File, name: &str) -> Result<Buffered<File>> {
    let size = match kind {
        "gzip" => 1 << 20,
        _ => zstd::zstd_safe::DCtx::in_size(),
    };
    Buffered::new(
        input,
        size,
        &format!("the buffer {name} is decompressed from"),
    )
}

/// What decompresses the `kind` part `name` that `input` reads. A part that
/// expands past what a single input may is refused by its name, as that is
/// ([`Expanded`]).
fn decoder<'a>(kind: &str, input: impl std::io::BufRead + 'a, name: &str) -> Result<Expanded<'a>> {
    Expanded::new(kind, input, name).map_err(|e| Error::new(format!("cannot read {name}: {e}")))
}

/// The local file `input` copied to `out`, both where they stand, by the
/// kernel where it can: a stretch at a time, each taken from `claim` first by
/// the size the file has. The bytes copied.
fn copy_plain(
    input: &mut File,
    out: &mut File,
    size: u64,
    claim: &Arc<Claim>,
    name: &str,
) -> std::io::Result<u64> {
    /// Not the whole file at once: a copy that shares the file's blocks takes
    /// no room, which shows once a stretch is written.
    const STRETCH: u64 = 64 << 20;
    let mut copied = 0;
    while copied < size {
        let n = STRETCH.min(size - copied);
        claim.take(n, name).map_err(std::io::Error::other)?;
        let k =
            std::io::copy(&mut (&mut *input).take(n), out).map_err(|e| write_failed(e, name))?;
        copied += k;
        if k < n {
            claim.give(n - k);
            return Ok(copied);
        }
    }
    // What was added to the file since its size was read, nothing as a rule.
    let mut more = [0u8; 512];
    loop {
        let n = match input.read(&mut more) {
            Ok(0) => return Ok(copied),
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        claim.take(n as u64, name).map_err(std::io::Error::other)?;
        out.write_all(&more[..n])
            .map_err(|e| write_failed(e, name))?;
        copied += n as u64;
    }
}

/// Writes `bytes` at `at` in `file`, a temporary file: a full temporary
/// directory is said as that ([`super::temp_write_failed`]).
#[cfg(unix)]
pub(crate) fn write_at(file: &File, bytes: &[u8], at: u64) -> Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(bytes, at)
        .map_err(super::temp_write_failed)
}

#[cfg(unix)]
pub(crate) fn read_at(file: &File, buf: &mut [u8], at: u64) -> Result<()> {
    use std::os::unix::fs::FileExt;
    Ok(file.read_exact_at(buf, at)?)
}

#[cfg(windows)]
pub(crate) fn write_at(file: &File, mut bytes: &[u8], mut at: u64) -> Result<()> {
    use std::os::windows::fs::FileExt;
    while !bytes.is_empty() {
        let n = file
            .seek_write(bytes, at)
            .map_err(super::temp_write_failed)?;
        bytes = &bytes[n..];
        at += n as u64;
    }
    Ok(())
}

#[cfg(windows)]
pub(crate) fn read_at(file: &File, mut buf: &mut [u8], mut at: u64) -> Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_read(buf, at)?;
        if n == 0 {
            return Err(Error::new("unexpected end of a temporary file"));
        }
        buf = &mut buf[n..];
        at += n as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buffered::Flushed;

    /// A tiny deterministic generator, so a failing case can be replayed.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    fn rand_name(rng: &mut Rng) -> String {
        const ALPHA: &[u8] = b"abcxyz01";
        let len = 1 + rng.below(3);
        (0..len)
            .map(|_| ALPHA[rng.below(ALPHA.len())] as char)
            .collect()
    }

    /// A random tree under `dir`: directories and files, no links.
    fn rand_tree(rng: &mut Rng, dir: &Path, depth: usize) {
        let n = 1 + rng.below(3);
        for i in 0..n {
            let name = format!("{}{}", rand_name(rng), i);
            let path = dir.join(&name);
            if depth > 0 && rng.below(2) == 0 {
                std::fs::create_dir(&path).unwrap();
                rand_tree(rng, &path, depth - 1);
            } else {
                let ext = match rng.below(3) {
                    0 => ".csv",
                    1 => ".txt",
                    _ => "",
                };
                std::fs::write(path.with_extension(ext), "id,v\n1,2\n").unwrap();
            }
        }
    }

    fn rand_segment(rng: &mut Rng) -> String {
        if rng.below(5) == 0 {
            return "**".to_string();
        }
        let mut s = String::new();
        for _ in 0..rng.below(3) {
            match rng.below(6) {
                0 => s.push('*'),
                1 => s.push('?'),
                2 => s.push_str(match rng.below(3) {
                    0 => "[ab]",
                    1 => "[!a]",
                    _ => "[a-c]",
                }),
                _ => s.push(rand_name(rng).chars().next().unwrap()),
            }
        }
        if s.is_empty() {
            s.push('*');
        }
        s
    }

    fn rand_pattern(rng: &mut Rng) -> String {
        (0..1 + rng.below(4))
            .map(|_| rand_segment(rng))
            .collect::<Vec<_>>()
            .join("/")
    }

    /// The pruned walk finds the same files as the unpruned one, on random
    /// trees and patterns: pruning only skips a directory a prefix of the
    /// pattern can never match, so no file the pattern matches is lost.
    #[test]
    fn the_pruned_walk_agrees_with_the_unpruned() {
        let root = std::env::temp_dir().join(format!("compara-prune-diff-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let mut rng = Rng(0x9e3779b97f4a7c15);
        let mut cases = 0u32;
        for t in 0..100 {
            let tree = root.join(format!("t{t}"));
            std::fs::create_dir(&tree).unwrap();
            rand_tree(&mut rng, &tree, 3);
            // The unpruned walk: every file, in path order.
            let mut all = Vec::new();
            walk(&tree, None, "", &mut all).unwrap();
            let all: Vec<String> = all.into_iter().map(|(r, _)| r).collect();
            for _ in 0..100 {
                let pattern = rand_pattern(&mut rng);
                let base = literal_prefix(&pattern);
                let glob = Glob::new(&pattern);
                let mut pruned = Vec::new();
                walk(&tree, Some(&glob), base, &mut pruned).unwrap();
                let got: Vec<String> = pruned
                    .into_iter()
                    .map(|(r, _)| r)
                    .filter(|r| glob.matches(&format!("{base}{r}")))
                    .collect();
                let want: Vec<String> = all
                    .iter()
                    .filter(|r| glob.matches(&format!("{base}{r}")))
                    .cloned()
                    .collect();
                assert_eq!(got, want, "pattern {pattern:?} in tree {t}");
                cases += 1;
            }
        }
        assert!(cases >= 10_000, "only {cases} cases");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn globs_match_like_a_shell() {
        assert!(glob_matches("data/*.csv", "data/a.csv"));
        assert!(!glob_matches("data/*.csv", "data/x/a.csv"));
        assert!(glob_matches("data/**/*.csv", "data/a.csv"));
        assert!(glob_matches("data/**/*.csv", "data/x/y/a.csv"));
        assert!(glob_matches(
            "data/date=2026-1[0-2]-*/part-?.parquet",
            "data/date=2026-10-01/part-3.parquet"
        ));
        assert!(!glob_matches(
            "data/date=2026-1[0-2]-*/part-?.parquet",
            "data/date=2026-09-01/part-3.parquet"
        ));
        assert!(glob_matches("x/[!a]*", "x/b1"));
        assert!(!glob_matches("x/[!a]*", "x/a1"));
        assert!(!glob_matches("x/*", "x/.hidden"));
        assert!(glob_matches("x/.*", "x/.hidden"));
        assert!(glob_matches("bucket/pre*/**", "bucket/prefix/a/b"));
    }

    /// The matcher before it was linear, kept as the reference: every split
    /// of the name, star by star.
    fn reference_segment(pattern: &[char], name: &[char]) -> bool {
        if name.first() == Some(&'.') && pattern.first() != Some(&'.') {
            return false;
        }
        fn go(p: &[char], n: &[char]) -> bool {
            match p.first() {
                None => n.is_empty(),
                Some('*') => (0..=n.len()).any(|i| go(&p[1..], &n[i..])),
                Some('?') => !n.is_empty() && go(&p[1..], &n[1..]),
                Some('[') => {
                    let Some(close) = p.iter().skip(2).position(|&c| c == ']').map(|i| i + 2)
                    else {
                        return n.first() == Some(&'[') && go(&p[1..], &n[1..]);
                    };
                    let Some(&c) = n.first() else {
                        return false;
                    };
                    let (negate, class) = match p[1] {
                        '!' | '^' => (true, &p[2..close]),
                        _ => (false, &p[1..close]),
                    };
                    let mut hit = false;
                    let mut i = 0;
                    while i < class.len() {
                        if i + 2 < class.len() && class[i + 1] == '-' {
                            hit |= class[i] <= c && c <= class[i + 2];
                            i += 3;
                        } else {
                            hit |= class[i] == c;
                            i += 1;
                        }
                    }
                    hit != negate && go(&p[close + 1..], &n[1..])
                }
                Some(&c) => n.first() == Some(&c) && go(&p[1..], &n[1..]),
            }
        }
        go(pattern, name)
    }

    fn reference_glob(pattern: &str, path: &str) -> bool {
        let split = |s: &str| -> Vec<Vec<char>> {
            s.split('/')
                .filter(|s| !s.is_empty())
                .map(|s| s.chars().collect())
                .collect()
        };
        let (p, n) = (split(pattern), split(path));
        fn go(p: &[Vec<char>], n: &[Vec<char>]) -> bool {
            match p.first() {
                None => n.is_empty(),
                Some(seg) if seg.len() == 2 && seg[0] == '*' && seg[1] == '*' => {
                    (0..=n.len()).any(|i| go(&p[1..], &n[i..]))
                }
                Some(seg) => !n.is_empty() && reference_segment(seg, &n[0]) && go(&p[1..], &n[1..]),
            }
        }
        go(&p, &n)
    }

    /// The linear matcher and the reference agree on random patterns and
    /// paths made of the characters that mean something to either: stars,
    /// `**`, classes with ranges and negation, unclosed brackets, leading
    /// dots, and a character of two bytes.
    #[test]
    fn the_matcher_agrees_with_trying_every_split() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move |below: usize| {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            ((z ^ (z >> 31)) % below as u64) as usize
        };
        let pattern_pieces = [
            "a", "b", ".", "*", "*", "?", "[", "]", "!", "^", "-", "/", "/", "**", "[a-b]", "[!a]",
            "[]a]", "*a", "a*", "é", "?é", "[a-é]",
        ];
        let name_pieces = ["a", "a", "b", ".", "-", "[", "]", "!", "é", "/", "/"];
        let (mut cases, mut matched) = (0, 0);
        for _ in 0..400_000 {
            let pattern: String = (0..next(9))
                .map(|_| pattern_pieces[next(pattern_pieces.len())])
                .collect();
            let path: String = (0..next(11))
                .map(|_| name_pieces[next(name_pieces.len())])
                .collect();
            let want = reference_glob(&pattern, &path);
            assert_eq!(glob_matches(&pattern, &path), want, "{pattern:?} {path:?}");
            cases += 1;
            matched += usize::from(want);
        }
        // Not a test of nothing: some of the cases match.
        assert!(matched > 10_000, "{matched} of {cases} matched");
    }

    /// Patterns that made the old matcher try every split: many stars and
    /// no match, in one segment and across segments.
    #[test]
    fn a_pattern_with_many_stars_answers_at_once() {
        let started = std::time::Instant::now();
        let stars = format!("d/{}b*", "*a".repeat(30));
        assert!(!glob_matches(&stars, &format!("d/{}", "a".repeat(200))));
        assert!(glob_matches(&stars, &format!("d/{}b", "a".repeat(200))));
        let deep = format!("{}x", "**/".repeat(30));
        assert!(!glob_matches(&deep, &format!("{}y", "a/".repeat(100))));
        assert!(glob_matches(&deep, &format!("{}x", "a/".repeat(100))));
        let both = format!("{}*a*a*a*a*b", "**/*a*/".repeat(12));
        assert!(!glob_matches(
            &both,
            &format!("{}a", "aaaaaaaa/".repeat(40))
        ));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn prefixes_and_hidden_names() {
        assert_eq!(literal_prefix("s3://b/t/date=*/x.parquet"), "s3://b/t/");
        assert_eq!(literal_prefix("*.csv"), "");
        assert_eq!(literal_prefix("a/b/c.csv"), "a/b/");
        assert!(hidden("_SUCCESS"));
        assert!(hidden("date=1/.part-0.crc"));
        assert!(hidden("_temporary/0/part-1"));
        assert!(!hidden("date=1/part-0.parquet"));
        assert_eq!(
            table_format(["part-0.parquet", "_delta_log/00000.json"]).map(|f| f.0),
            Some("Delta")
        );
        assert_eq!(
            table_format(["data/a.parquet", "metadata/v1.metadata.json"]).map(|f| f.0),
            Some("Iceberg")
        );
        assert_eq!(table_format(["a/part-0.parquet"]), None);
    }

    #[test]
    fn partitions_come_from_key_value_directories() {
        let pair = |k: &str, v: &str| (k.to_string(), v.to_string());
        assert_eq!(
            partitions_of("date=2026-10-01/region=eu%2Fwest/part-0.parquet"),
            vec![pair("date", "2026-10-01"), pair("region", "eu/west")]
        );
        assert_eq!(partitions_of("part-0.parquet"), vec![]);
        assert_eq!(partitions_of("d=__HIVE_DEFAULT_PARTITION__/x.csv")[0].1, "");
        // A `%` that escapes nothing is itself, whatever follows it.
        for v in ["5%\u{20ac}", "5%a\u{e9}", "5%+1", "5%4", "5%"] {
            assert_eq!(partitions_of(&format!("d={v}/x.csv"))[0].1, v);
        }
        assert_eq!(partitions_of("5%\u{20ac}=1/x.csv")[0].0, "5%\u{20ac}");
        let partitions = |v: &[&str]| table_partitions(v.iter().copied()).unwrap();
        let (names, values) = partitions(&["d=1/a.csv", "d=2/b.csv"]).expect("partitioned");
        assert_eq!(names, vec!["d".to_string()]);
        assert_eq!(values, vec![vec!["1".to_string()], vec!["2".to_string()]]);
        assert!(partitions(&["d=1/a.csv", "e=2/b.csv"]).is_none());
        assert!(partitions(&["d=1/a.csv", "b.csv"]).is_none());
        assert!(partitions(&["a.csv", "d=1/b.csv"]).is_none());
        assert!(partitions(&[]).is_none());
    }

    #[test]
    fn a_start_has_the_names_where_its_header_ends_in_it() {
        let has = |start: &str, all| start_has(start.as_bytes(), None, all, First::Names);
        assert_eq!(has("id,v\n1,", false), Start::Has(5, 0));
        assert_eq!(has("\u{feff}id,v\r\n1,", false), Start::Has(9, 0));
        assert_eq!(has("\"a\nb\",v\n1,", false), Start::Has(8, 0));
        for more in ["", "id,v", "id,v\r", "\"a\nb", " \n\t"] {
            assert_eq!(has(more, false), Start::More, "{more:?}");
            assert_eq!(has(more, true), Start::Has(more.len(), 0), "{more:?}");
        }
        for whole in ["id,v\r1,2\r", "\nid,v\n"] {
            assert_eq!(has(whole, false), Start::Whole, "{whole:?}");
        }
        for other in ["{\"id\":1}\n", " \n[{", "PAR1\u{15}", "BZh91"] {
            assert_eq!(has(other, false), Start::Other, "{other:?}");
            assert_eq!(has(other, true), Start::Other, "{other:?}");
        }
        // By the delimiter given, a quote in a later name opens nothing.
        let given = start_has(b"a;\"b\nc\"\n", Some(b','), false, First::Names);
        assert_eq!(given, Start::Has(5, 0));
    }

    #[test]
    fn a_start_has_the_first_rows_where_they_end_in_it() {
        let has =
            |start: &str, rows, all| start_has(start.as_bytes(), None, all, First::Rows(rows));
        // An empty line is no row, and one that ends inside quotes no end.
        let csv = "id,v\n1,2\n\n\"3\n\n\",4\r\n\r\n5,6";
        for (rows, end) in [(0, 5), (1, 9), (2, 19)] {
            assert_eq!(has(csv, rows, false), Start::Has(end, rows), "{rows}");
            assert_eq!(has(csv, rows, true), Start::Has(end, rows), "{rows}");
        }
        for rows in [3, 9] {
            assert_eq!(has(csv, rows, false), Start::More);
            assert_eq!(has(csv, rows, true), Start::Has(csv.len(), 3));
        }
        assert_eq!(has("id,v\n1,2\n\n", 2, true), Start::Has(10, 1));
        let json = "\n{\"id\":1}\n\n{\"id\":2}\n{";
        for (rows, end) in [(0, 10), (1, 10), (2, 20)] {
            assert_eq!(has(json, rows, false), Start::Has(end, rows.max(1)));
        }
        assert_eq!(has(json, 3, false), Start::More);
        // White space alone on a line is no row of JSON, and is one of a CSV.
        let spaces = "{\"id\":1}\n \t\r\n{\"id\":2}\n{";
        assert_eq!(has(spaces, 2, false), Start::Has(22, 2));
        assert_eq!(has("id\n1\n \n2\n", 2, false), Start::Has(7, 2));
        assert_eq!(has("{\"id\":", 1, false), Start::More);
        assert_eq!(has("{\"id\":1}", 1, true), Start::Has(8, 1));
        for whole in ["{\n\"id\":1}\n", "{\"id\":1} {\"id\":2}\n"] {
            assert_eq!(has(whole, 1, false), Start::Whole, "{whole:?}");
        }
        assert_eq!(has("[{\"id\":1}]\n", 1, false), Start::Other);
    }

    #[test]
    fn headers_are_found_past_quoted_newlines() {
        let end = |text: &[u8], given| first_record(text, given, false).map(|h| h.end);
        assert_eq!(end(b"a,b\n1,2\n", None), Some(4));
        assert_eq!(end(b"\"a\nx\",b\r\n1,2", None), Some(9));
        assert_eq!(end(b"a,b", None), None);
        assert_eq!(bare_header(b"\xEF\xBB\xBFa,b\r\n"), b"a,b");
        // A carriage return alone ends it, outside quotes, unless it is the
        // last byte there is, where a line feed may follow.
        assert_eq!(end(b"a,b\r1,2\r", None), Some(4));
        assert_eq!(end(b"\"a\rx\",b\r1,2", None), Some(8));
        assert_eq!(end(b"a,b\r", None), None);
        assert_eq!(bare_header(b"a,b\r"), b"a,b");
        // A quote opens a name at its start alone, after the mark too, and
        // where one starts is the delimiter's to say.
        assert_eq!(end(b"id,5\" pipe\n1,\"a\"\n", None), Some(11));
        assert_eq!(end(b"\xEF\xBB\xBF\"a\nx\",b\n1", None), Some(11));
        assert_eq!(end(b"a~\"b\nc\"\n1~2", Some(b'~')), Some(8));
        assert_eq!(end(b"a~\"b\nc\"\n1~2", None), Some(5));
        // The delimiter is the one in the text to the first line feed, whatever
        // the text to a carriage return in a name has.
        let header = |end, by, open| Some(Header { end, by, open });
        for (text, ends) in [
            (b"\"a\rb\";id;\"c\rd\"\n1".as_slice(), 15),
            (b"id;\"a,b\rc\";v\n1", 13),
        ] {
            assert_eq!(first_record(text, None, false), header(ends, b';', false));
            assert_eq!(first_record(&text[..ends - 1], None, false), None);
        }
        // Where the header ends in a carriage return by that, `turbo` declines
        // the file, and the delimiter is the one before the first of them.
        assert_eq!(end(b"x;\"a\rb,c,d\n1", None), None);
        let text = b"x;\"a\rb,c,d\n1";
        assert_eq!(first_record(text, None, true), header(12, b';', true));
        // The rows have no say in it, whatever they hold, nor has a delimiter
        // inside a name.
        for text in [
            b"id,\"x;\"\r1,a;b;c\r".as_slice(),
            b"id,\"x;\"\r1,a;b\n;c\r",
            b"id,\"x;\"\r1,\"a;b;c\nd\"\r",
            b"id,\"x;\"\r1",
        ] {
            assert_eq!(first_record(text, None, false), header(8, b',', false));
            assert_eq!((delimiter_of(text), delimiter_from(text)), (b',', b','));
        }
        let text = b"\"a, b\";\"c, d\"\n1;2\n";
        assert_eq!(first_record(text, None, false), header(14, b';', false));
        // It is told by the text to a line ending where a quote stands inside a
        // name by each: to the first line feed, all of a file with none.
        let text = b"i\"d,\"x;\"\r1,2\r3,4\r";
        assert_eq!(first_record(text, None, false), None);
        assert_eq!(first_record(text, None, true), header(9, b',', false));
        let text = b"i\"d;\"a,b\rc\";v\n1";
        assert_eq!(first_record(text, None, false), header(14, b';', false));
        // All there is of a file, with no line ending and with an open quote.
        assert_eq!(first_record(b"a;b", None, true), header(3, b';', false));
        assert_eq!(first_record(b"a,b\r", None, true), header(4, b',', false));
        assert_eq!(first_record(b"a,\"b\n1", None, true), header(6, b',', true));
    }

    #[test]
    fn a_header_is_of_whole_names_by_a_delimiter_or_not() {
        let whole = |text: &[u8], by, all| match whole_names(text, by, all) {
            Names::Whole { end, between } => Ok((&text[end..] == b"1", between)),
            Names::Stray => Err("stray"),
            Names::Untold => Err("untold"),
        };
        for (header, between) in [
            (b"a,b\r\n".as_slice(), Ok(1)),
            (b"a,b\r", Ok(1)),
            (b"\n", Ok(0)),
            (b"\xEF\xBB\xBF\"a\",\"b,\"\"c\"\"\"\r", Ok(1)),
            (b",\"\",\n", Ok(2)),
            (b"\"a\r\nb\rc\",d\n", Ok(1)),
            (b"a,\"\"\"\"\n", Ok(1)),
            (b"5\" pipe,b\n", Err("stray")),
            (b"a,\"b\"c\n", Err("stray")),
            (b"a;\"b;\"\n", Err("stray")),
            (b"a, \"b\"\n", Err("stray")),
            // Never closed: what follows could close it, until all is read.
            (b"a,\"b\"\"\n", Err("untold")),
        ] {
            let shown = String::from_utf8_lossy(header);
            let text = [header, b"1"].concat();
            let want = between.map(|n| (true, n));
            assert_eq!(whole(&text, b',', false), want, "{shown:?}");
            let want = want.map_err(|_| "stray");
            assert_eq!(whole(&text, b',', true), want, "{shown:?}");
        }
        // What may follow the last byte of a text: a line feed, a quote.
        for text in [b"a,b\r".as_slice(), b"a,\"b\"", b"a,b", b"a,\"b"] {
            assert_eq!(whole(text, b',', false), Err("untold"));
        }
        for (text, end) in [(b"a,b\r".as_slice(), 4), (b"a,\"b\"", 5), (b"a,b", 3)] {
            let read = whole_names(text, b',', true);
            assert!(matches!(read, Names::Whole { end: at, between: 1 } if at == end));
        }
        // The most met, and of as many the earliest.
        let by = |text: &[u8]| match told(text, true) {
            Told::By(header) => Some(header.by),
            _ => None,
        };
        assert_eq!(by(b"a|b|c;d\n"), Some(b'|'));
        assert_eq!(by(b"a\tb;c\n"), Some(b';'));
        assert_eq!(by(b"a;b,c\n"), Some(b','));
        assert_eq!(by(b"id\n1;2;3\n"), Some(b','));
        assert_eq!(by(b"\"a,b,c\";d\n"), Some(b';'));
        assert_eq!(by(b"5\" pipe;b\n"), None);
    }

    /// A header known from another part ends where it would be found to, or is
    /// looked for.
    #[test]
    fn a_header_met_before_ends_where_it_is_found_to() {
        let headers: [&[u8]; 4] = [b"a,b", b"\"a\nx\",b", b"5\" pipe,b", b"\"a\rb;c\",d;e"];
        let endings: [&[u8]; 7] = [b"\n", b"\r\n", b"\r", b"\n\n", b"", b",c\n", b"\""];
        for mark in [b"".as_slice(), BYTE_ORDER_MARK] {
            for (first, ending, rest) in headers.iter().flat_map(|h| {
                let rests: [&[u8]; 2] = [b"1,2\n", b""];
                endings.iter().flat_map(move |e| rests.map(|r| (h, e, r)))
            }) {
                let text = [mark, first, ending, rest].concat();
                let shown = String::from_utf8_lossy(&text).into_owned();
                let found = first_record(&text, None, false).map(|header| header.end);
                match same_header(&text, first) {
                    Some(end) => assert_eq!(Some(end), found, "{shown:?}"),
                    None => assert!(![b"\n".as_slice(), b"\r\n"].contains(ending), "{shown:?}"),
                }
                assert_eq!(same_header(&text, b"a,c"), None, "{shown:?}");
            }
        }
    }

    /// What is taken for the header is the first record to the `csv` crate, a
    /// reader this code has no part in, and the rest are the others.
    #[test]
    fn a_header_ends_where_its_reader_ends_it() {
        let read = |text: &[u8], by: u8| -> Vec<Vec<Vec<u8>>> {
            csv::ReaderBuilder::new()
                .has_headers(false)
                .flexible(true)
                .delimiter(by)
                .from_reader(text)
                .byte_records()
                .map(|r| r.expect("read").iter().map(<[u8]>::to_vec).collect())
                .collect()
        };
        let mut rng = Rng(0x4ead_e12d);
        let (mut open, mut none) = (0, 0);
        let rounds = if cfg!(miri) { 300 } else { 30_000 };
        for case in 0..rounds {
            // Detected, it is a comma: nothing else that could be is there.
            let given = [None, Some(b'~'), Some(b';')][case % 3];
            let by = given.unwrap_or(b',');
            let other = if given.is_some() { b',' } else { b'a' };
            let alphabet = [by, by, b'"', b'"', b'\n', b'\r', b'a', other];
            // A blank line first is no record to the crate.
            let mut text = vec![[b'a', b'"', by][rng.below(3)]];
            text.extend((0..rng.below(40)).map(|_| alphabet[rng.below(alphabet.len())]));
            let all = read(&text, by);
            let shown = String::from_utf8_lossy(&text).into_owned();
            let whole = first_record(&text, given, true).expect("all is there");
            assert_eq!(whole.by, by, "case {case}: {shown:?}");
            let Some(header) = first_record(&text, given, false) else {
                assert!(all.len() <= 1, "case {case}: {shown:?}");
                assert_eq!(whole.end, text.len(), "case {case}: {shown:?}");
                none += 1;
                continue;
            };
            assert_eq!(header, whole, "case {case}: {shown:?}");
            let end = header.end;
            let mut parts = read(&text[..end], by);
            assert_eq!(parts.len(), 1, "case {case}: {shown:?} to {end}");
            parts.extend(read(&text[end..], by));
            assert_eq!(parts, all, "case {case}: {shown:?} to {end}");
            open += usize::from(text[..end - 1].contains(&b'\n'));
        }
        assert!(
            open * 10 > rounds && none * 20 > rounds,
            "{open} of many lines and {none} without an end, of {rounds}"
        );
    }

    /// Lines read through buffers of every small size, so an ending falls
    /// across a block's edge and a carriage return is the last byte of one,
    /// are the lines a byte-at-a-time split of the same text gives, with
    /// either ending and with a line feed alone.
    #[test]
    fn lines_read_by_blocks_are_the_lines_split_a_byte_at_a_time() {
        fn reference(text: &[u8], cr: bool) -> Vec<Vec<u8>> {
            let (mut lines, mut line) = (Vec::new(), Vec::new());
            let mut i = 0;
            while i < text.len() {
                line.push(text[i]);
                if text[i] == b'\n' || (cr && text[i] == b'\r') {
                    if text[i] == b'\r' && text.get(i + 1) == Some(&b'\n') {
                        line.push(b'\n');
                        i += 1;
                    }
                    lines.push(std::mem::take(&mut line));
                }
                i += 1;
            }
            if !line.is_empty() {
                lines.push(line);
            }
            lines
        }
        let mut rng = Rng(0x5eed);
        let cannot = |e: std::io::Error| Error::new(e.to_string());
        for case in 0..400 {
            let len = (rng.next() % 300) as usize;
            let text: Vec<u8> = (0..len)
                .map(|_| match rng.next() % 8 {
                    0 => b'\n',
                    1 | 2 => b'\r',
                    _ => b'a' + (rng.next() % 26) as u8,
                })
                .collect();
            // Runs past a block of 32 with no ending at all, too.
            let text = if case % 5 == 0 {
                [&text[..], &[b'x'; 70][..], &text[..]].concat()
            } else {
                text
            };
            for cr in [false, true] {
                let want = reference(&text, cr);
                for capacity in 1..=9 {
                    let mut input = Buffered::new(&text[..], capacity, "a buffer").unwrap();
                    let mut got = Vec::new();
                    loop {
                        let mut line = Vec::new();
                        let n = read_line(&mut input, &mut line, cr, "a line", cannot).unwrap();
                        if n == 0 {
                            break;
                        }
                        assert_eq!(n, line.len());
                        got.push(line);
                    }
                    assert_eq!(got, want, "case {case}, cr {cr}, capacity {capacity}");
                    let at = text.iter().position(|&b| b == b'\n' || (cr && b == b'\r'));
                    assert_eq!(line_end(&text, cr), at, "case {case}, cr {cr}");
                }
            }
        }
    }

    /// Lines counted through blocks of every small size, so an ending falls
    /// across a block's edge and a carriage return is the last byte of one,
    /// are the lines [`read_line`] ends, told the mode the first ending says;
    /// and [`line_of`] gives each line's first byte its place.
    #[test]
    fn lines_counted_by_blocks_are_the_lines_read_line_ends() {
        let mut rng = Rng(0x11e5);
        let cannot = |e: std::io::Error| Error::new(e.to_string());
        for case in 0..400 {
            let len = (rng.next() % 300) as usize;
            let text: Vec<u8> = (0..len)
                .map(|_| match rng.next() % 8 {
                    0 => b'\n',
                    1 | 2 => b'\r',
                    _ => b'a' + (rng.next() % 26) as u8,
                })
                .collect();
            // Each start: a text of line feeds, of carriage returns alone, of
            // both; one with no ending; a carriage return as the last byte.
            let text = match case % 5 {
                0 => [&b"x\r\n"[..], &text].concat(),
                1 => [&b"x\r"[..], &text].concat(),
                2 => [&b"x\n"[..], &text].concat(),
                3 => [&[b'x'; 70][..], &text, &b"\r"[..]].concat(),
                _ => text,
            };
            let first = text.iter().position(|&b| b == b'\n' || b == b'\r');
            let cr = first.is_some_and(|i| text[i] == b'\r' && text.get(i + 1) != Some(&b'\n'));
            let mut input = &text[..];
            let mut lines = Vec::new();
            loop {
                let mut line = Vec::new();
                if read_line(&mut input, &mut line, cr, "a line", cannot).unwrap() == 0 {
                    break;
                }
                lines.push(line);
            }
            let ended = lines
                .iter()
                .filter(|l| l.ends_with(b"\n") || (cr && l.ends_with(b"\r")))
                .count();
            for size in 1..=9 {
                let mut counted = Lines::new();
                for block in text.chunks(size) {
                    counted.count(block);
                }
                assert_eq!(counted.ended, ended, "case {case}, size {size}");
            }
            let mut at = 0;
            for (n, line) in lines.iter().enumerate() {
                assert_eq!(line_of(&text, at), n + 1, "case {case}, at {at}");
                at += line.len();
            }
        }
    }

    /// The line a row the text ends inside opened on, and its text.
    type Unclosed = Option<(usize, String)>;

    /// Each line's row closes, as (line, offset, the row had a member), and
    /// the row the text ends inside.
    fn closes(text: &str) -> (Vec<(usize, usize, bool)>, Unclosed) {
        let mut rows = JsonRows::default();
        let mut out = Vec::new();
        for (n, line) in text.split('\n').enumerate() {
            let mut at = Vec::new();
            rows.walk(line.as_bytes(), &mut at, "a line").expect("room");
            out.extend(at.into_iter().map(|(i, filled)| (n, i, filled)));
        }
        (out, rows.unclosed())
    }

    #[test]
    fn a_json_row_closes_at_its_own_brace_and_nowhere_inside_it() {
        // Pretty-printed: an object in an array opens and closes lines of its
        // own; a brace in a string, escaped quote and all, is text.
        let pretty =
            "{\n  \"d\\u0061y\": 1,\n  \"t\": [\n    {\n      \"x\": \"}\\\"{\"\n    }\n  ]\n}\n{}";
        let (got, open) = closes(pretty);
        assert_eq!(got, vec![(7, 0, true), (8, 1, false)]);
        assert_eq!(open, None);
        // Newline-delimited, several on a line, and a nested one: each row's
        // own closing brace, whichever way the line is settled.
        let lines = "{\"a\":1}\n{\"a\":2} {\"a\":{\"b\":3}}\n {\"a\":\"[\"} \n{\"a\":\"\\\\\"}";
        let (got, open) = closes(lines);
        assert_eq!(
            got,
            vec![
                (0, 6, true),
                (1, 6, true),
                (1, 20, true),
                (2, 9, true),
                (3, 9, true)
            ]
        );
        assert_eq!(open, None);
        // A backslash that ends a line escapes the line feed, not the next
        // line's first byte.
        let (got, _) = closes("{\"a\":\"x\\\n\"}\n{\"a\":1}");
        assert_eq!(got, vec![(1, 1, true), (2, 6, true)]);
    }

    #[test]
    fn a_row_the_part_ends_inside_is_told_by_the_line_it_opened_on() {
        // A brace missing: the rows after it read as inside it, none closes.
        let (got, open) = closes("{\"id\":0}\n{\"id\":1,\"v\":{\"a\":1}\n{\"id\":2}\n");
        assert_eq!(got, vec![(0, 7, true)]);
        assert_eq!(open, Some((2, "{\"id\":1,\"v\":{\"a\":1}".to_string())));
        // A string left open.
        let (_, open) = closes("{\"id\":1,\"v\":\"ab}\n");
        assert_eq!(open, Some((1, "{\"id\":1,\"v\":\"ab}".to_string())));
        // A pretty-printed row cut short, told by its first line.
        let (_, open) = closes("{\n  \"a\": [\n    1,\n");
        assert_eq!(open, Some((1, "{".to_string())));
    }

    #[test]
    fn what_is_written_through_a_checked_buffer_comes_out_whole_and_in_order() {
        let mut rng = Rng(0xf105);
        for case in 0..200 {
            let capacity = 1 + (rng.next() % 12) as usize;
            let mut w = Flushed::new(Vec::new(), capacity, "a buffer").unwrap();
            let mut want = Vec::new();
            for _ in 0..(rng.next() % 20) {
                let piece: Vec<u8> = (0..rng.next() % 30).map(|_| rng.next() as u8).collect();
                w.write_all(&piece).unwrap();
                want.extend_from_slice(&piece);
            }
            let got = w.into_inner().unwrap();
            assert_eq!(got, want, "case {case}, capacity {capacity}");
            // Read back through a checked buffer, by `read` and by lines.
            let mut back = Vec::new();
            Buffered::new(&want[..], capacity, "a buffer")
                .unwrap()
                .read_to_end(&mut back)
                .unwrap();
            assert_eq!(back, want, "case {case}, capacity {capacity}");
        }
    }

    /// The parts joined, whether through the buffer, by the kernel or part by
    /// part from a decoder, are the parts one after another, each header after
    /// the first blanked out and each last line ended: sizes at and around
    /// what the buffer takes, so that parts are held, split between the buffer
    /// and the file, and copied past it.
    #[test]
    fn parts_joined_through_the_buffer_are_the_parts_one_after_another() {
        let dir = std::env::temp_dir().join(format!("compara-joined-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut rng = Rng(0x7a11);
        let header = b"id,name\n";
        let sizes = [
            header.len(),
            header.len() + 1,
            SMALL_PART - 1,
            SMALL_PART,
            SMALL_PART + 1,
            Tail::SIZE - 1,
            Tail::SIZE,
            Tail::SIZE + 1,
        ];
        for case in 0..60 {
            let (mut combined, temp) = Combined::new(None).unwrap();
            let (mut want, mut starts, mut stored) = (Vec::new(), Vec::new(), 0);
            for part in 0..1 + rng.below(12) {
                let size = match rng.below(3) {
                    0 => sizes[rng.below(sizes.len())],
                    _ => header.len() + rng.below(3000),
                };
                let mut text = header.to_vec();
                while text.len() < size {
                    let end = rng.below(9) == 0;
                    text.push(if end {
                        b'\n'
                    } else {
                        b'a' + (text.len() % 26) as u8
                    });
                }
                let bytes = match rng.below(4) {
                    0 => {
                        let mut gz =
                            flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
                        gz.write_all(&text).unwrap();
                        gz.finish().unwrap()
                    }
                    1 => zstd::encode_all(&text[..], 1).unwrap(),
                    _ => text.clone(),
                };
                let path = dir.join("part");
                std::fs::write(&path, &bytes).unwrap();
                let name = format!("part {part}");
                assert_eq!(
                    combined.append_file(&name, &path, &[]).unwrap(),
                    bytes.len() as u64
                );
                stored += bytes.len();
                // After the first, a part is told by the line after its header.
                let blanked = if part > 0 { header.len() } else { 0 };
                starts.push(PartStart {
                    name,
                    at: (want.len() + blanked) as u64,
                    lines: usize::from(part > 0),
                });
                if part > 0 {
                    text[..header.len()].fill(b'\n');
                }
                if !text.ends_with(b"\n") {
                    text.push(b'\n');
                }
                want.extend_from_slice(&text);
                // What is asked back lies in the file, in the buffer or in
                // both.
                let from = rng.below(want.len());
                let mut some = vec![0u8; rng.below(want.len() - from + 1)];
                combined.tail.read_at(&mut some, from as u64).unwrap();
                assert!(some == want[from..from + some.len()], "case {case}");
            }
            assert!(stored > 0);
            assert_eq!(combined.finish().unwrap(), want.len() as u64);
            assert!(std::fs::read(temp.path()).unwrap() == want, "case {case}");
            assert_eq!(combined.part_starts(), starts, "case {case}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Rows are given their partition values alike whether the part is small,
    /// read from the buffer, or not, compressed or not.
    #[test]
    fn a_small_part_gets_its_partition_values_as_a_large_one_does() {
        let dir = std::env::temp_dir().join(format!("compara-valued-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("part");
        for rows in [1, 40, 3000, 20_000] {
            let (mut text, mut want) = ("id,name\n".to_string(), "id,name,day\n".to_string());
            for i in 0..rows {
                text.push_str(&format!("{i},\"a\n{i}\"\n"));
                want.push_str(&format!("{i},\"a\n{i}\",\"x,1\"\n"));
            }
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            gz.write_all(text.as_bytes()).unwrap();
            for bytes in [
                text.clone().into_bytes(),
                gz.finish().unwrap(),
                zstd::encode_all(text.as_bytes(), 1).unwrap(),
            ] {
                std::fs::write(&path, &bytes).unwrap();
                let (mut combined, temp) = Combined::new(None).unwrap();
                combined.set_partitions(vec!["day".to_string()]);
                combined
                    .append_file("part", &path, &["x,1".to_string()])
                    .unwrap();
                combined.finish().unwrap();
                let got = std::fs::read(temp.path()).unwrap();
                assert!(
                    got == want.as_bytes(),
                    "{rows} rows, {} stored",
                    bytes.len()
                );
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A part is copied to its end, whatever size it was said to have: one
    /// under `/proc` says none.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_part_longer_than_its_size_is_copied_whole() {
        let (temp, mut out) = temp_file("probe").unwrap();
        let from = Path::new("/proc/self/environ");
        let want = std::fs::read(from).unwrap();
        let mut input = File::open(from).unwrap();
        assert_eq!(input.metadata().unwrap().len(), 0);
        let n = copy_plain(&mut input, &mut out, 0, temp.claim(), "part").unwrap();
        assert_eq!(n, want.len() as u64);
        assert!(std::fs::read(temp.path()).unwrap() == want);
    }

    #[test]
    fn a_checked_lossy_copy_is_the_standard_one() {
        let mut rng = Rng(0x10551);
        for case in 0..300 {
            let len = (rng.next() % 80) as usize;
            let bytes: Vec<u8> = (0..len)
                .map(|_| match rng.next() % 6 {
                    0 => 0x80 + (rng.next() % 0x40) as u8,
                    1 => 0xC0 + (rng.next() % 0x40) as u8,
                    _ => b'a' + (rng.next() % 26) as u8,
                })
                .collect();
            let got = lossy(&bytes, "a header").expect("room");
            assert_eq!(got, String::from_utf8_lossy(&bytes), "case {case}");
        }
        assert!(matches!(
            lossy("é,b".as_bytes(), "a header"),
            Ok(std::borrow::Cow::Borrowed(_))
        ));
    }

    /// The bytes of the widest register a line is walked by.
    const QUOTE_BLOCK: usize = 64;

    /// The fields one after the other, each by the reader's rule, as the
    /// reference: one that starts with a quote runs past the quote that closes
    /// it, and any then to its delimiter.
    fn field_spans_bytewise(record: &[u8], delimiter: u8) -> Vec<(usize, usize)> {
        let (mut spans, mut from) = (Vec::new(), 0);
        loop {
            let mut at = from;
            if record.get(at) == Some(&b'"') {
                at += 1;
                while at < record.len() {
                    at += 1;
                    if record[at - 1] == b'"' {
                        if record.get(at) != Some(&b'"') {
                            break;
                        }
                        at += 1;
                    }
                }
            }
            while at < record.len() && (record[at] != delimiter || delimiter == b'"') {
                at += 1;
            }
            spans.push((from, at));
            if at == record.len() {
                return spans;
            }
            from = at + 1;
        }
    }

    #[test]
    fn field_spans_by_blocks_are_the_byte_loops() {
        let mut rng = Rng(0x5eed_f1e1d);
        let mut spans = Vec::new();
        // Records of quotes, doubled quotes, delimiters, line endings and
        // text, of every length across a few blocks, some made of the
        // delimiter or of quotes alone; and every delimiter the reader
        // detects, the quote and a zero byte, which pads the last block.
        for case in 0..if cfg!(miri) { 400 } else { 40_000 } {
            let delimiter = [b',', b';', b'\t', b'|', b'"', 0][case % 6];
            let len = if case % 7 == 0 {
                rng.below(4 * QUOTE_BLOCK + 2)
            } else {
                rng.below(QUOTE_BLOCK + 2) + [0, QUOTE_BLOCK - 1, 2 * QUOTE_BLOCK - 1][rng.below(3)]
            };
            let alphabet: &[u8] = match case % 5 {
                0 => b"\"",
                1 => &[delimiter],
                2 => &[b'"', delimiter],
                _ => &[
                    b'a', b'"', b'"', delimiter, delimiter, b'\r', b'\n', 0, b' ',
                ],
            };
            let mut record: Vec<u8> = (0..len)
                .map(|_| alphabet[rng.below(alphabet.len())])
                .collect();
            if case % 11 == 0 && len >= 2 {
                // A doubled quote across a block's edge.
                let at = (QUOTE_BLOCK - 1).min(len - 2);
                record[at] = b'"';
                record[at + 1] = b'"';
            }
            field_spans(&record, delimiter, &mut spans, "a record").expect("room");
            assert_eq!(
                spans,
                field_spans_bytewise(&record, delimiter),
                "case {case}: {:?}",
                String::from_utf8_lossy(&record)
            );
        }
    }

    /// Two headers are one where the `csv` crate, a reader this code has no
    /// part in, reads the same names in both under the first one's delimiter.
    /// A field that goes on past its closing quote is only ever itself.
    #[test]
    fn headers_are_the_same_where_their_names_are() {
        let mut rng = Rng(0x4ead_e125);
        let names = [
            "",
            "a",
            "id",
            "a,b",
            "a;b",
            "5\" nail",
            "\"",
            "two\nlines",
            " a",
        ];
        let read = |header: &[u8], delimiter: u8| -> Vec<Vec<u8>> {
            let mut reader = csv::ReaderBuilder::new()
                .has_headers(false)
                .delimiter(delimiter)
                .from_reader(header);
            let row = reader.byte_records().next();
            row.map_or(Vec::new(), |r| {
                r.expect("read").iter().map(<[u8]>::to_vec).collect()
            })
        };
        let (mut same, mut unlike) = (0, 0);
        for case in 0..if cfg!(miri) { 200 } else { 20_000 } {
            let delimiter = b",;\t"[case % 3];
            let row: Vec<&str> = (0..1 + rng.below(4))
                .map(|_| names[rng.below(names.len())])
                .collect();
            let mut write = |row: &[&str], delimiter: u8| -> Vec<u8> {
                let mut out = Vec::new();
                for (i, name) in row.iter().enumerate() {
                    if i > 0 {
                        out.push(delimiter);
                    }
                    let must = name.contains([delimiter as char, '\n']) || name.starts_with('"');
                    if must || rng.below(2) == 0 {
                        out.extend_from_slice(
                            format!("\"{}\"", name.replace('"', "\"\"")).as_bytes(),
                        );
                    } else {
                        out.extend_from_slice(name.as_bytes());
                    }
                }
                out
            };
            let first = write(&row, delimiter);
            let mut other = row.clone();
            match case % 5 {
                0 => other.reverse(),
                1 => other[0] = "id",
                2 => other.push("a"),
                _ => {}
            }
            let other = write(&other, if case % 7 == 0 { b';' } else { delimiter });
            // A header of no bytes has no row to the crate and one name here.
            if first.is_empty() || other.is_empty() {
                continue;
            }
            let line = first.split(|&b| b == b'\n').next().unwrap();
            let by = detect_delimiter(line);
            let want = read(&first, by) == read(&other, by);
            let got = same_names(&first, &other, by, "a header").expect("room");
            let shown = [&first, &other].map(|h| String::from_utf8_lossy(h).into_owned());
            // Read by another delimiter than it was written with, a field can
            // go on past its closing quote: that is refused, whatever it is.
            if by == delimiter && case % 7 != 0 {
                assert_eq!(got, want, "case {case}: {shown:?}");
            } else {
                assert!(want || !got, "case {case}: {shown:?}");
            }
            *(if got { &mut same } else { &mut unlike }) += 1;
        }
        assert!(
            cfg!(miri) || same > 5000 && unlike > 5000,
            "{same} {unlike}"
        );
        let past = same_names(b"\"q\"tail,a", b"qtail,a", b',', "a header");
        assert!(!past.expect("room"));
    }

    /// The fields that end in a line, and whether a quoted one is open after
    /// it, are the byte walk's, a line after the other: lines of every length
    /// across a few registers, with quotes that open, double, close and are
    /// content. No file, so miri runs it.
    #[test]
    fn the_fields_of_a_line_are_counted_as_the_byte_walk_does() {
        let mut rng = Rng(0x71e5_0fa1);
        let (mut quotes, mut open) = (Quotes::default(), 0);
        let rounds = if cfg!(miri) { 300 } else { 40_000 };
        for case in 0..rounds {
            let delimiter = b",\t"[case % 2];
            let pieces: [&[u8]; 6] = [
                b"a",
                b"\"",
                b"\"\"",
                &[delimiter],
                &[delimiter, b'"'],
                b"0123456789012",
            ];
            // Few kinds in some lines, so that whole registers have no quote.
            let kinds = 1 + rng.below(pieces.len());
            let len = rng.below(QUOTE_BLOCK * 2 + 2);
            let mut line = Vec::new();
            while line.len() < len {
                line.extend_from_slice(pieces[pieces.len() - 1 - rng.below(kinds)]);
            }
            line.truncate(len);
            let (before, mut walked, mut ends) = (quotes, quotes, Vec::new());
            walked.by_bytes(&line, delimiter, |at| ends.push(at));
            let text = String::from_utf8_lossy(&line);
            assert_eq!(
                quotes.fields_ended(&line, delimiter),
                ends.len(),
                "{text:?}"
            );
            assert_eq!(quotes.open(), walked.open(), "case {case}: {text:?}");
            open += usize::from(before.open());
            let n = 1 + rng.below(ends.len() + 1);
            let end = ends.get(n - 1).copied().unwrap_or(line.len());
            assert_eq!(before.end_of_field(&line, delimiter, n), end, "{text:?}");
        }
        assert!(
            open * 5 > rounds && open * 5 < rounds * 4,
            "{open} of {rounds}"
        );
    }

    /// A part's rows, whatever they hold, keep their fields where they were,
    /// and the partition values stand after the header's last: read back by the
    /// `csv` crate, a reader this code has no part in. Rows short and long,
    /// quotes that open a field and quotes that are content, values and names
    /// with delimiters and line ends, a delimiter given that is not the one
    /// detected, and a partition column the part has itself.
    #[test]
    fn a_partition_value_stands_in_its_own_column_in_every_row() {
        let mut rng = Rng(0x9a27_1e55);
        let cells = [
            "",
            "a",
            "bc d",
            "5\" nail",
            "\"x,y\"",
            "\"two\nlines\"",
            "\"a \"\"b\"\" c\"",
            "\"q\"tail",
            "\"\"",
            "'",
            "0123456789012345678901234567890123456789",
            "\"0123456789012345678901234567890,123456789\n0123456789012345678901,23456789\"",
        ];
        let names = [
            "\"unit\nprice\"",
            "5\" pipe",
            "\"a,b\"",
            "\"\"\"q\"\"\r\nr\"",
            "\"\n\"",
        ];
        let read = |text: &[u8], by: u8| -> Vec<Vec<String>> {
            csv::ReaderBuilder::new()
                .has_headers(false)
                .delimiter(by)
                .flexible(true)
                .from_reader(text)
                .records()
                .map(|r| r.expect("read").iter().map(str::to_string).collect())
                .collect()
        };
        let dir = std::env::temp_dir().join(format!("compara-stands-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("part");
        let (mut short, mut long, mut named) = (0, 0, 0);
        for case in 0..if cfg!(miri) { 40 } else { 3_000 } {
            let width = 1 + rng.below(4);
            // The part has the second partition column itself in some cases.
            let own = (case % 3 == 0).then(|| rng.below(width));
            let given = [None, Some(b'~'), Some(b';')][case / 2 % 3];
            let by = given.unwrap_or(b',');
            let mut header: Vec<String> = (0..width).map(|i| format!("c{i}")).collect();
            if case % 7 < 3 {
                header[rng.below(width)] = names[rng.below(names.len())].to_string();
                named += 1;
            }
            if let Some(own) = own {
                header[own] = "day".to_string();
            }
            let end = ["\n", "\r\n"][case % 2];
            // With a delimiter given, commas are in values and names alone,
            // some of them in no quotes, and more in a header than it has of
            // its own; a value's quotes hold the delimiter too.
            let sep = (by as char).to_string();
            let with = |field: &str| match given {
                Some(_) if field.starts_with('"') => field.replace(',', &format!(",{sep},")),
                Some(_) => field.replace(' ', ", ,"),
                None => field.to_string(),
            };
            let header: Vec<String> = header.iter().map(|name| with(name)).collect();
            let mut text = header.join(&sep) + end;
            for _ in 0..rng.below(12) {
                let fields = if rng.below(3) > 0 {
                    width
                } else {
                    1 + rng.below(width + 2)
                };
                let row: Vec<String> = (0..fields)
                    .map(|_| with(cells[rng.below(cells.len())]))
                    .collect();
                text += &row.join(&sep);
                text += end;
            }
            if case % 5 == 0 {
                text.truncate(text.len() - end.len());
            }
            let (mut combined, temp) = Combined::new(given).unwrap();
            combined.set_partitions(vec!["region".to_string(), "day".to_string()]);
            let values = ["e,u;~".to_string(), "2026-10".to_string()];
            std::fs::write(&path, &text).unwrap();
            combined.append_file("part", &path, &values).unwrap();
            combined.finish().unwrap();
            let got = read(&std::fs::read(temp.path()).unwrap(), by);

            let mut want = read(text.as_bytes(), by);
            let mut shorts = 0;
            for (n, row) in want.iter_mut().enumerate() {
                let [region, day] = if n == 0 {
                    ["region", "day"]
                } else {
                    ["e,u;~", "2026-10"]
                };
                shorts += u64::from(row.len() < width);
                long += usize::from(row.len() > width);
                while row.len() < width {
                    row.push(String::new());
                }
                if let Some(own) = own {
                    row[own] = day.to_string();
                } else {
                    row.insert(width, day.to_string());
                }
                row.insert(width, region.to_string());
            }
            assert_eq!(got, want, "case {case}: {text:?}");
            assert_eq!(combined.short_rows(), shorts, "case {case}: {text:?}");
            short += shorts;
        }
        assert!(
            cfg!(miri) || short > 1000 && long > 1000 && named > 1000,
            "{short} short rows, {long} long, {named} headers of odd names"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_csv_record_has_its_partition_field_replaced() {
        let mut out = Vec::new();
        let values = ["2026".to_string(), "a,b".to_string()];
        let mut put = |b: &[u8]| {
            out.extend_from_slice(b);
            Ok(())
        };
        // `d` is the second field; a quoted field holds the delimiter.
        let mut spans = Vec::new();
        for (record, width, replace) in [
            (b"1,own,\"x,y\"".as_slice(), 3, [(1, 0)].as_slice()),
            (b"|2", 4, &[(1, 0), (3, 1)]),
            (b"|3,own,z,extra", 3, &[(1, 0)]),
        ] {
            field_spans(record, b',', &mut spans, "a record").expect("room");
            let row = Row {
                record,
                spans: &spans,
                width,
                delimiter: b',',
            };
            row.put_with(&mut put, replace, &values, b",new")
                .expect("written");
        }
        let want = b"1,2026,\"x,y\",new|2,2026,,\"a,b\",new|3,2026,z,new,extra";
        assert_eq!(out, want);
    }
}
