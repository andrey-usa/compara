//! Object storage and HTTP inputs (feature `cloud`).
//!
//! `s3://`, `gs://` and `az://` (with `adl`, `azure`, `abfs`, `abfss`) go
//! through Apache Arrow's `object_store`, each configured from its own
//! environment the way that cloud's own tools are: `AWS_*` (keys, session
//! token, region, `AWS_ENDPOINT_URL` for MinIO and the like, web identity for
//! EKS, the ECS task role, instance metadata) and a profile in
//! `~/.aws/credentials`; `GOOGLE_*` (a service account file, application
//! default credentials, the metadata server); `AZURE_*` (an account key, a SAS
//! token, a service principal, managed or workload identity, Azurite).
//! `http://` and `https://` are plain GETs, query string and all, so a
//! presigned S3 URL or an Azure SAS URL reads as it is; one that is refused
//! and names a bucket or a storage account is tried again signed.
//!
//! Everything is read in ranges of [`PART`] bytes, [`CONCURRENCY`] at a time
//! (`COMPARA_FETCH_CONCURRENCY`), and written where it belongs in a temporary
//! file as it arrives, so memory holds a few buffers whatever the object's
//! size, and under a heap limit no more requests are in flight than it has
//! room for. A Parquet object is read as far as the comparison reads it: the
//! first request is for its last 64 KB, which holds the footer of any file
//! not unusually wide; the footer names the column chunks; and only the
//! chunks of the columns compared are fetched. The rest of the local file is
//! a hole, which no reader here touches.

use std::fs::File;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use futures::{StreamExt, TryStreamExt};
use object_store::{
    GetOptions, GetRange, ObjectMeta, ObjectStore, ObjectStoreExt, path::Path as ObjectPath,
};

use super::delta;
use super::ledger::{ledger, temp_disk};
use super::many::{self, Combined, Start, read_at, write_at};
use super::{First, Source, Temp, Want, count, human, room_for, temp_file, temp_write_failed};
use crate::alloc::{self, FILES, Small};
use crate::error::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Bytes per ranged request.
const PART: u64 = 8 << 20;
/// Ranged requests in flight at once.
const CONCURRENCY: usize = 16;
/// The first request: the end of the object, where a Parquet footer is.
const TAIL: u64 = 64 << 10;
/// Two wanted ranges closer than this are fetched as one.
const GAP: u64 = 256 << 10;
/// How long a read waits for the server's answer, and then for each next
/// piece of it, before taking the server for stalled and asking again: what
/// AWS's Java SDK waits on a socket, and `curl --speed-time`'s default. The
/// wait starts again with every piece, so a slow transfer that keeps moving
/// is never cut off.
const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// `spec` downloaded, or `None` if `stop` was given first: the transfer ends
/// where it is and its files go, as at an error.
pub(super) fn fetch(spec: &str, want: &Want, stop: &Stop) -> Result<Option<Source>> {
    use futures::future::{Either, select};
    let _quiet = QuietPipe::new();
    runtime("download")?.block_on(async {
        let work = std::pin::pin!(fetch_async(spec, want));
        match select(stop.told.clone(), work).await {
            Either::Left(_) => Ok(None),
            Either::Right((fetched, _)) => fetched.map(Some),
        }
    })
}

/// Tells the downloads under way that what they are for is refused already.
pub(super) struct Stop {
    give: std::sync::Mutex<Option<futures::channel::oneshot::Sender<()>>>,
    told: Signal<()>,
}

impl Stop {
    pub(super) fn new() -> Stop {
        use futures::FutureExt;
        let (give, told) = futures::channel::oneshot::channel();
        Stop {
            give: std::sync::Mutex::new(Some(give)),
            told: told.shared(),
        }
    }

    pub(super) fn now(&self) {
        let mut give = self.give.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(give) = give.take() {
            let _ = give.send(());
        }
    }

    pub(super) fn given(&self) -> bool {
        self.give
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none()
    }
}

/// The runtime a transfer runs on: the calling thread's own, which drives the
/// requests in flight; a large read spreads its parts over more threads, each
/// with a runtime of its own ([`fetch_jobs`]), and A and B are read at once
/// on two threads where the system gives two ([`Source::open_both`]).
///
/// Not a multi-thread runtime: tokio starts its threads itself and panics,
/// exit 101, when the system refuses one (a thread wants a stack, and under a
/// data limit, `ulimit -d` or a container's, stacks count against it), and a
/// refusal while the runtime is being built leaves the build waiting, on
/// unwinding, for the workers it did start: a hang. Checking first that the
/// threads can be had holds none of them; A's and B's checks both passed and
/// their two runtimes then took more than was left. Nothing here asks tokio
/// for a thread: a name lookup gets a thread of its own or this one
/// ([`look_up`]).
fn runtime(what: &str) -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| Error::new(format!("cannot start the {what} runtime: {e}")))
}

/// The addresses of `host`, looked up by the system on a thread started for
/// it, so that the requests in flight go on meanwhile, or on the runtime's
/// own when the system refuses one: the lookup then holds them up for the
/// time it takes. Not on tokio's blocking pool, which panics when refused.
async fn look_up(host: String) -> std::io::Result<Vec<std::net::SocketAddr>> {
    use std::net::ToSocketAddrs;
    fn find(host: &str) -> std::io::Result<Vec<std::net::SocketAddr>> {
        (host, 0u16).to_socket_addrs().map(|a| a.collect())
    }
    let (sent, found) = futures::channel::oneshot::channel();
    let asked = host.clone();
    let spawned = crate::parallel::spawn_named("compara-lookup", move || {
        // The receiver is gone if the request was given up meanwhile.
        let _ = sent.send(find(&asked));
    });
    match spawned {
        Ok(_) => match found.await {
            Ok(result) => result,
            // The thread ended without an answer: look it up here.
            Err(_) => find(&host),
        },
        Err(_) => find(&host),
    }
}

/// How the bytes are asked for.
#[derive(Clone)]
enum Reader {
    Store(Arc<dyn ObjectStore>, ObjectPath),
    Http(reqwest::Client, String),
}

impl Reader {
    /// What a copy of it takes, in bytes: the key's or the URL's.
    fn length(&self) -> usize {
        match self {
            Reader::Store(_, key) => key.as_ref().len(),
            Reader::Http(_, url) => url.len(),
        }
    }
}

async fn fetch_async(spec: &str, want: &Want) -> Result<Source> {
    let started = Instant::now();
    max_download()?;
    let url = url::Url::parse(spec).map_err(|e| Error::new(format!("{spec}: not a URL: {e}")))?;
    let scheme = url.scheme().to_ascii_lowercase();
    let store_scheme = scheme != "http" && scheme != "https";
    if store_scheme
        && let Some((_, key)) = split_key(spec)
        && (key.is_empty()
            || key.ends_with('/')
            || many::is_pattern(key)
            || delta::split_version(spec).1.is_some())
    {
        return fetch_many(spec, want).await;
    }
    let mut reader = if scheme == "http" || scheme == "https" {
        if let Some(why) = metadata_url(&url).filter(|_| !link_local_allowed()) {
            return Err(Error::new(why));
        }
        Reader::Http(http_client(true)?, spec.to_string())
    } else {
        store_for(spec, &url).await?
    };

    // The end of the object first: its size comes with it, and for Parquet
    // the footer.
    let mut public = false;
    let got = match tail(&reader, spec, None).await {
        Ok(found) => found,
        Err(Refused(status)) if signable(&url) && matches!(reader, Reader::Http(..)) => {
            // A plain GET of a private object: sign it as its cloud would.
            reader = store_for(spec, &url).await.map_err(|e| {
                Error::new(format!(
                    "{spec}: HTTP {status} unsigned, and signing it failed: {e}"
                ))
            })?;
            tail(&reader, spec, None)
                .await
                .map_err(|e| e.into_error(spec))?
        }
        // No credentials anywhere: a public bucket reads unsigned.
        Err(FetchError::Other(message)) if store_scheme && no_credentials(&message) => {
            let unsigned = store_signed(spec, &url, false, true).await?;
            match tail(&unsigned, spec, None).await {
                Ok(found) => {
                    reader = unsigned;
                    public = true;
                    found
                }
                Err(_) => return Err(Error::new(format!("{spec}: {message}"))),
            }
        }
        // No such object, but perhaps a prefix: `s3://bucket/orders` for the
        // parts under `orders/`.
        Err(Refused(404)) if store_scheme && !spec.ends_with('/') => {
            let prefix = format!("{spec}/");
            return match fetch_many(&prefix, want).await {
                Ok(source) => Ok(source),
                Err(e) if e.to_string().starts_with("no objects") => {
                    Err(Error::new(format!("not found: {spec}")))
                }
                Err(e) => Err(e),
            };
        }
        Err(e) => return Err(e.into_error(spec)),
    };
    // What is held already: the end of the object, or its start where the
    // server gives no end by `bytes=-n`.
    let (size, tail, etag, tail_at) = match got {
        Got::Tail(size, tail, etag) => (size, tail, etag, None),
        Got::Head(size, head, etag) => (size, head, etag, Some(0)),
        Got::Whole(temp, size) => {
            let secs = started.elapsed().as_secs_f64();
            return Ok(Source {
                spec: spec.to_string(),
                path: temp.path().to_path_buf(),
                stored: size,
                temps: vec![temp],
                steps: vec![format!(
                    "downloaded {} whole (the server sends no ranges) in {secs:.1}s ({}/s)",
                    human(size),
                    human((size as f64 / secs.max(1e-3)) as u64)
                )],
                held: None,
                parts: Vec::new(),
                short_rows: 0,
            });
        }
    };

    let mut cap = Cap::now()?;
    cap.needs(tail.len() as u64, spec)?;
    let (temp, file) = temp_file("download")?;
    let claim = temp.claim().clone();
    claim.take_download(tail.len() as u64, spec)?;
    let mut source = Source {
        spec: spec.to_string(),
        path: temp.path().to_path_buf(),
        stored: size,
        temps: vec![temp],
        steps: Vec::new(),
        held: None,
        parts: Vec::new(),
        short_rows: 0,
    };
    file.set_len(size)?;
    let tail_at = tail_at.unwrap_or(size - tail.len() as u64);
    let tail_end = tail_at + tail.len() as u64;
    write_at(&file, &tail, tail_at)?;

    let mut note = String::new();
    let mut ranges: Vec<Range<u64>> = Vec::new();
    // What the start of a text object took where its header is looked for.
    let mut started_with = 0;
    let parquet = tail_end == size && size >= 12 && tail.ends_with(b"PAR1");
    if parquet {
        let footer_at = footer_place(&tail, size, spec)?;
        if footer_at < tail_at {
            footer_room(size - footer_at, spec)?;
            cap.needs(tail_at - footer_at, spec)?;
            claim.take_download(tail_at - footer_at, spec)?;
            fetch_ranges(
                &reader,
                &file,
                std::iter::once(footer_at..tail_at).collect(),
                etag.as_deref(),
                size,
                spec,
            )
            .await?;
        }
        let mut read = Vec::new();
        let (names, chunks) = footer(&tail, size, footer_at, (&file, 0), &mut read)
            .and_then(|footer| {
                crate::parquet::chunk_ranges(footer, &|n| want.needs(n), &mut { want.rows })
            })
            .map_err(|e| e.context(format!("{spec}: ")))?;
        drop(read);
        let wanted = names.iter().filter(|n| want.needs(n)).count();
        ranges.push(0..4.min(tail_at));
        ranges.extend(chunks);
        note = format!(", {wanted} of {} columns", names.len());
    } else {
        // All that is not held, before the end or after the start.
        let (from, until) = match tail_at {
            0 => (tail_end, size),
            _ => (0, tail_at),
        };
        let mut at = from;
        let mut told = Start::More;
        if let Some(first) = want.first_rows() {
            let object = (&reader, etag.as_deref(), size, spec);
            let mut head = Vec::new();
            (at, told) = start_of_text(
                object,
                &file,
                from..until,
                (want.delimiter, first),
                (&mut cap, &claim),
                &mut head,
            )
            .await?;
            started_with = at - from;
        }
        if !matches!(told, Start::Has(..)) {
            ranges.push(at..until);
        }
    }
    let ranges = coalesce(ranges, if tail_end == size { tail_at } else { size });
    let rest: u64 = ranges.iter().map(|r| r.end - r.start).sum();
    let fetched = rest + started_with + tail.len() as u64;
    cap.needs(rest, spec)?;
    room_for(fetched, spec)?;
    claim.take_download(rest, spec)?;
    fetch_ranges(&reader, &file, ranges, etag.as_deref(), size, spec).await?;
    claim.written();
    file.sync_data().ok();
    let secs = started.elapsed().as_secs_f64();
    if public {
        note.push_str(", unsigned (no credentials here; a public bucket)");
    }
    source.steps.push(format!(
        "downloaded {} of {}{note} in {secs:.1}s ({}/s)",
        human(fetched),
        human(size),
        human((fetched as f64 / secs.max(1e-3)) as u64)
    ));
    cap.keep();
    Ok(source)
}

/// Where the footer of a Parquet object of `size` bytes begins, by the length
/// that the end of the object, `tail`, gives it.
fn footer_place(tail: &[u8], size: u64, name: &str) -> Result<u64> {
    let len = u32::from_le_bytes(tail[tail.len() - 8..tail.len() - 4].try_into().unwrap());
    size.checked_sub(8 + u64::from(len))
        .filter(|&at| at >= 4)
        .ok_or_else(|| {
            Error::new(format!(
                "{name}: the parquet footer is longer than the file: {len} bytes, by its own \
                 count, of {size}; the file is damaged or was cut short: write it again"
            ))
        })
}

/// What a refused footer says it was for.
const FOOTER: &str = "the parquet footer";

/// Refuses a footer of `len` bytes, longer than the end of its object that is
/// held, before it is fetched if there is no room to read it: the length is
/// the file's own figure, up to 4 GB.
fn footer_room(len: u64, name: &str) -> Result<()> {
    alloc::probe(usize::try_from(len).unwrap_or(usize::MAX), FOOTER)
        .map_err(|e| e.context(format!("{name}: ")))
}

/// The metadata of a Parquet object of `size` bytes whose footer begins at
/// `at`: in the end of it that is held, `tail`, or, where it is longer than
/// that, read back into `read` from `file`, a local file and where the object
/// begins there.
fn footer<'a>(
    tail: &'a [u8],
    size: u64,
    at: u64,
    file: (&File, u64),
    read: &'a mut Vec<u8>,
) -> Result<&'a [u8]> {
    let tail_at = size - tail.len() as u64;
    if at >= tail_at {
        return Ok(&tail[(at - tail_at) as usize..tail.len() - 8]);
    }
    let len = usize::try_from(size - 8 - at).unwrap_or(usize::MAX);
    if read.capacity() < len {
        // Given back first: grown, it would be copied, and both held.
        *read = Vec::new();
    }
    read.clear();
    alloc::grow(read, len, FOOTER)?;
    read.resize(len, 0);
    read_at(file.0, read, file.1 + at)?;
    Ok(read)
}

/// `scheme://bucket/` and the key after it, as the spec spells them: a glob
/// is matched against keys as written, not as a URL parser would read `?`.
fn split_key(spec: &str) -> Option<(&str, &str)> {
    let (_, rest) = spec.split_once("://")?;
    let slash = rest.find('/')?;
    let root_len = spec.len() - rest.len() + slash + 1;
    Some((&spec[..root_len], &spec[root_len..]))
}

/// Whether an object's name says it is compressed: it is then downloaded and
/// expanded whole, rather than read in place.
fn named_compressed(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    [".gz", ".gzip", ".zst", ".zstd", ".bz2", ".xz", ".zip"]
        .iter()
        .any(|e| k.ends_with(e))
}

/// One object of several.
struct Part {
    name: String,
    reader: Reader,
    size: u64,
    /// How many of its last bytes came with its size.
    end: u64,
    /// The last eight of them: a Parquet file's length of footer and mark.
    last: [u8; 8],
    etag: Option<String>,
    /// Where it begins in the joined file.
    base: u64,
}

impl Part {
    fn is_parquet(&self) -> bool {
        self.size >= 12 && self.last.ends_with(b"PAR1")
    }

    /// Where the bytes begin that came with its size.
    fn end_at(&self) -> u64 {
        self.size - self.end
    }

    /// `range` of it, for its place in the joined file.
    fn job(&self, range: Range<u64>) -> Job<'_> {
        Job {
            reader: &self.reader,
            range,
            shift: self.base,
            etag: self.etag.as_deref(),
            size: self.size,
            spec: &self.name,
        }
    }
}

/// Every object under a prefix, or matching a glob, read as one table (see
/// [`many`]): listed, sorted by key, the end of each fetched, and then each
/// fetched into its place in one local file -- for Parquet only as far as the
/// comparison reads it, as for one object.
async fn fetch_many(spec: &str, want: &Want) -> Result<Source> {
    let started = Instant::now();
    max_download()?;
    // `table@v12`: a version of a Delta table, listed as its directory.
    let (table, version) = delta::split_version(spec);
    let as_dir;
    let (root, key) = {
        let (root, key) =
            split_key(table).ok_or_else(|| Error::new(format!("{spec}: no bucket in the URL")))?;
        if version.is_some() && !key.is_empty() && !key.ends_with('/') {
            as_dir = format!("{key}/");
            (root, as_dir.as_str())
        } else {
            (root, key)
        }
    };
    let pattern = many::is_pattern(key).then_some(key);
    let prefix = match pattern {
        Some(p) => many::literal_prefix(p),
        None => key,
    };
    let url = url::Url::parse(root).map_err(|e| Error::new(format!("{spec}: not a URL: {e}")))?;
    let trimmed = prefix.trim_end_matches('/');
    // What the lists of the objects take, a name or two an object.
    let mut room = Small::new(FILES);
    let Reader::Store(mut store, _) = store_for(root, &url).await? else {
        unreachable!("store_for returns a store");
    };
    let mut public = false;
    let mut objects: Vec<ObjectMeta> = match list(&store, trimmed, &mut room).await? {
        Ok(listed) => listed,
        Err(e) => {
            let message = explain(&e.to_string());
            // No credentials anywhere: a public bucket lists unsigned.
            let retried = if no_credentials(&message) {
                let Reader::Store(unsigned, _) = store_signed(root, &url, false, true).await?
                else {
                    unreachable!("store_signed returns a store");
                };
                list(&unsigned, trimmed, &mut room)
                    .await?
                    .ok()
                    .map(|l| (unsigned, l))
            } else {
                None
            };
            let Some((unsigned, listed)) = retried else {
                return Err(Error::new(format!("cannot list {spec}: {message}")));
            };
            store = unsigned;
            public = true;
            listed
        }
    };
    let mut delta_note = String::new();
    let mut delta_files: Option<Vec<String>> = None;
    if pattern.is_none() {
        let mut names: Vec<&str> = alloc::sized(objects.len(), FILES)?;
        names.extend(objects.iter().map(|m| below(m, trimmed)));
        if delta::is_delta(names.iter().copied()) {
            // A Delta table: its log says which files are this version.
            let mut log: Vec<String> = Vec::new();
            let mut sizes: HashMap<&str, u64> = HashMap::new();
            for m in &objects {
                let Some(n) = below(m, trimmed)
                    .strip_prefix("_delta_log/")
                    .filter(|n| !n.contains('/'))
                else {
                    continue;
                };
                room.take(n.len())?;
                alloc::push(&mut log, n.to_string(), FILES)?;
                alloc::map_room(&mut sizes, 1, FILES)?;
                sizes.insert(n, m.size);
            }
            let plan = delta::plan(&log, version, spec)?;
            let wanted = || plan.checkpoint.iter().chain(&plan.commits);
            // Each is held whole until it is read, in memory the store's
            // client takes with no check.
            let size = |n: &String| sizes.get(n.as_str()).copied().unwrap_or(0);
            let width = concurrency().min(wanted().count().max(1));
            let (width, _requests) =
                room_for_requests(width, wanted().map(size).max().unwrap_or(0))
                    .await
                    .map_err(|e| Error::new(format!("{spec}: {e}")))?;
            room.ahead(usize::try_from(wanted().map(size).sum::<u64>()).unwrap_or(usize::MAX))?;
            let mut files: HashMap<&str, Vec<u8>> = futures::stream::iter(wanted().map(|n| {
                let store = store.clone();
                let path =
                    ObjectPath::from(format!("{trimmed}/_delta_log/{n}").trim_start_matches('/'));
                async move {
                    let fail = |e: object_store::Error| {
                        Error::new(format!("{spec}: cannot read the log ({n}): {e}"))
                    };
                    let got = store.get(&path).await.map_err(fail)?;
                    let bytes = got.bytes().await.map_err(fail)?;
                    Ok::<_, Error>((n.as_str(), Vec::from(bytes)))
                }
            }))
            .buffer_unordered(width)
            .try_collect()
            .await?;
            // Handed over, not copied: each is read once.
            let mut read = |n: &str| -> Result<Vec<u8>> {
                files
                    .remove(n)
                    .ok_or_else(|| Error::new(format!("{spec}: {n} was not read")))
            };
            let set = delta::replay(&plan, &mut read, spec)?;
            names.sort_unstable();
            let present = |f: &str| names.binary_search(&f).is_ok();
            if let Some(gone) = set.iter().find(|f| !present(f)) {
                return Err(Error::new(format!(
                    "{spec}: version {} names {gone}, which is no longer there (vacuumed?)",
                    plan.version
                )));
            }
            delta_note = format!(", Delta version {}", plan.version);
            delta_files = Some(set);
        } else if version.is_some() {
            return Err(Error::new(format!(
                "{spec}: @v{} names a version of a Delta table, and {table} is not one",
                version.unwrap_or_default()
            )));
        } else if let Some(found) = many::table_format(names.iter().copied()) {
            return Err(many::refuse_table(spec, &found));
        }
    }
    let glob = pattern.map(many::Glob::new);
    // In place, and sorted in place: a list of its own, or a stable sort's
    // half of one, would be one more to have room for.
    objects.retain(|m| {
        let name = below(m, trimmed);
        m.size > 0
            && match (&delta_files, &glob) {
                // In path order, as `replay` gives them.
                (Some(set), _) => set.binary_search_by(|f| f.as_str().cmp(name)).is_ok(),
                (None, Some(g)) => g.matches(m.location.as_ref()),
                (None, None) => !many::hidden(name),
            }
    });
    if objects.is_empty() {
        return Err(Error::new(match pattern {
            Some(_) => format!("no objects match {spec}"),
            None => format!("no objects under {spec}"),
        }));
    }
    objects.sort_unstable_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
    let listed_bytes: u64 = objects.iter().map(|m| m.size).sum();
    let mut cap = Cap::now()?;

    let compressed = objects
        .iter()
        .any(|m| named_compressed(m.location.as_ref()));
    let (mut combined, temp) = Combined::new(want.delimiter)?;
    let mut source = Source {
        spec: spec.to_string(),
        path: combined.path.clone(),
        stored: listed_bytes,
        temps: vec![temp],
        steps: Vec::new(),
        held: None,
        parts: Vec::new(),
        short_rows: 0,
    };

    let partitions = many::table_partitions(objects.iter().map(|m| below(m, trimmed)))?;
    if let Some((names, _)) = &partitions {
        combined.set_partitions(names.clone());
    }
    let values_of = |i: usize| -> &[String] { partitions.as_ref().map_or(&[], |p| &p.1[i]) };

    if compressed {
        cap.needs(listed_bytes, spec)?;
        append_whole(&store, root, &objects, &values_of, &mut combined).await?;
    } else {
        // The end of every object first: sizes, versions, Parquet footers. Each
        // is written to its place as it comes, and none is kept: they are 64 KB
        // an object, and a prefix can have thousands.
        let mut parts: Vec<Part> = alloc::sized(objects.len(), FILES)?;
        let mut ends = futures::stream::iter(objects.iter().map(|m| {
            // Its name and its key, kept with its end.
            let length = m.location.as_ref().len();
            let there = room.take(root.len() + length).and(room.take(length));
            let store = store.clone();
            async move {
                there?;
                let reader = Reader::Store(store, m.location.clone());
                let name = format!("{root}{}", m.location.as_ref());
                let (size, tail, etag) = tail(&reader, &name, Some(m.size))
                    .await
                    .map_err(|e| e.into_error(&name))?
                    .ranged(&name)?;
                let mut last = [0; 8];
                if let Some(bytes) = tail.last_chunk() {
                    last = *bytes;
                }
                let part = Part {
                    name,
                    reader,
                    size,
                    end: tail.len() as u64,
                    last,
                    etag,
                    base: 0,
                };
                Ok::<_, Error>((part, tail))
            }
        }))
        .buffered(concurrency());
        let mut parquet = false;
        // How many of the objects are read from the joined file, and how much
        // of them the cap has been asked for.
        let (mut used, mut asked) = (0, 0);
        while let Some((mut part, tail)) = ends.try_next().await? {
            let i = parts.len();
            if i == 0 {
                parquet = part.is_parquet();
                used = match parquet {
                    // Downloaded whole, below, or as far as its first rows.
                    false if combined.has_partitions() || want.first_rows().is_some() => 0,
                    _ => objects.len(),
                };
                if used == 0 {
                    // The rest are looked at as each is put in.
                    break;
                }
                let ends = objects[..used].iter().map(|m| m.size.min(TAIL)).sum();
                combined.claim.take_download(ends, spec)?;
                // Asked before anything is written, not found out from a full
                // disk. Of text all is read, and of Parquet more than the ends.
                asked = match parquet {
                    true => ends,
                    false => objects[..used].iter().map(|m| m.size).sum(),
                };
                cap.needs(asked, spec)?;
            }
            if part.is_parquet() != parquet {
                return Err(Error::new(format!(
                    "{} is {} but {} is {}; the parts of one side must be of one format",
                    part.name,
                    if parquet { "not Parquet" } else { "Parquet" },
                    parts[0].name,
                    if parquet { "Parquet" } else { "not" }
                )));
            }
            if i < used {
                // One written to since it was listed can be longer.
                let more = part.end.saturating_sub(objects[i].size.min(TAIL));
                combined.claim.take_download(more, spec)?;
                part.base = combined.reserve(part.size + u64::from(!parquet));
                write_at(&combined.file, &tail, part.base + part.end_at())?;
            }
            parts.push(part);
        }
        drop(ends);
        if used == 0 {
            // Text gets its partition values written into every row, so it
            // is downloaded whole and rewritten into place rather than read
            // in place.
            drop(parts);
            let mut said = human(listed_bytes);
            let starts = match want.first_rows() {
                Some(first) => {
                    let from = (&store, root, spec);
                    let how = (want.delimiter, first);
                    append_starts(from, &objects, &values_of, how, &mut combined, &mut cap).await?
                }
                None => None,
            };
            if let Some(fetched) = starts {
                said = format!("{} of {said}", human(fetched));
            } else {
                cap.needs(listed_bytes, spec)?;
                append_whole(&store, root, &objects, &values_of, &mut combined).await?;
            }
            let size = combined.finish()?;
            source.joined(&mut combined)?;
            let _ = size;
            source.steps.push(format!(
                "downloaded {said} in {} in {:.1}s",
                count(objects.len(), "object"),
                started.elapsed().as_secs_f64()
            ));
            source
                .steps
                .push(format!("{}{delta_note}", combined.note()));
            cap.keep();
            return Ok(source);
        }
        let parts = &parts[..used];
        let tails: u64 = parts.iter().map(|p| p.end).sum();
        combined.file.set_len(combined.end())?;
        let mut jobs: Vec<Job> = Vec::new();
        let mut columns = String::new();
        if parquet {
            // A footer longer than the tail first.
            let mut footers: Vec<Job> = Vec::new();
            let mut footer_at = alloc::sized(parts.len(), FILES)?;
            let mut longest: Option<(u64, &str)> = None;
            for p in parts {
                let at = footer_place(&p.last, p.size, &p.name)?;
                if at < p.end_at() {
                    if longest.is_none_or(|(len, _)| len < p.size - at) {
                        longest = Some((p.size - at, &p.name));
                    }
                    let job = p.job(at..p.end_at());
                    alloc::push(&mut footers, job, FILES)?;
                }
                footer_at.push(at);
                write_at(&combined.file, b"PAR1", p.base)?;
            }
            if let Some((len, name)) = longest {
                footer_room(len, name)?;
            }
            let footer_bytes = footers
                .iter()
                .map(|j| j.range.end - j.range.start)
                .sum::<u64>()
                + tails;
            cap.needs(footer_bytes.saturating_sub(asked), spec)?;
            // And the four bytes each part begins with, written above.
            let first = 4 * parts.len() as u64;
            combined
                .claim
                .take_download(footer_bytes - tails + first, spec)?;
            fetch_jobs(footers, &combined.file, spec).await?;
            let mut wanted = 0;
            let mut rows = want.rows;
            // The footers read back, one at a time.
            let mut read = Vec::new();
            for (p, &at) in parts.iter().zip(&footer_at) {
                let (names, chunks) = footer(&[], p.size, at, (&combined.file, p.base), &mut read)
                    .and_then(|f| crate::parquet::chunk_ranges(f, &|n| want.needs(n), &mut rows))
                    .map_err(|e| e.context(format!("{}: ", p.name)))?;
                if columns.is_empty() {
                    wanted = names.iter().filter(|n| want.needs(n)).count();
                    columns = format!(", {wanted} of {} columns", names.len());
                }
                for range in coalesce(chunks, p.end_at()) {
                    alloc::push(&mut jobs, p.job(range), FILES)?;
                }
            }
            let _ = wanted;
        } else {
            for p in parts {
                if p.end_at() > 0 {
                    alloc::push(&mut jobs, p.job(0..p.end_at()), FILES)?;
                }
            }
        }
        let fetched: u64 = jobs
            .iter()
            .map(|j| j.range.end - j.range.start)
            .sum::<u64>()
            + tails;
        // The tails are taken with the footers where those were fetched.
        let before = if parquet { tails } else { asked };
        cap.needs(fetched.saturating_sub(before), spec)?;
        room_for(fetched, spec)?;
        let ranges = jobs.iter().map(|j| j.range.end - j.range.start).sum();
        combined.claim.take_download(ranges, spec)?;
        fetch_jobs(jobs, &combined.file, spec).await?;
        combined.claim.written();
        for (i, p) in parts.iter().enumerate() {
            combined.placed(&p.name, p.base, p.size, !parquet, values_of(i))?;
        }
        let secs = started.elapsed().as_secs_f64();
        if public {
            columns.push_str(", unsigned (no credentials here; a public bucket)");
        }
        source.steps.push(format!(
            "downloaded {} of {} in {}{columns} in {secs:.1}s ({}/s)",
            human(fetched),
            human(listed_bytes),
            count(parts.len(), "object"),
            human((fetched as f64 / secs.max(1e-3)) as u64)
        ));
    }
    let size = combined.finish()?;
    source.joined(&mut combined)?;
    let _ = size;
    source
        .steps
        .push(format!("{}{delta_note}", combined.note()));
    cap.keep();
    Ok(source)
}

/// The objects under `prefix`, in the order the store gives them. The outer
/// error is a list there is no room for.
///
/// The store's client reads a page of the list, a thousand names or so, whole
/// and with no check, and makes its strings before it hands over the first:
/// each time a page is waited for, room is asked for what the one before took,
/// put together and then as strings, beside the connection's buffer.
async fn list(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    room: &mut Small,
) -> Result<object_store::Result<Vec<ObjectMeta>>> {
    use futures::FutureExt;
    // The first page is as long as it is: what its connection may take is
    // promised, as for a part.
    let (_, request) = room_for_requests(1, READ_BUFFER_MAX)
        .await
        .map_err(Error::new)?;
    let mut request = Some(request);
    let under = (!prefix.is_empty()).then(|| ObjectPath::from(prefix));
    let mut objects = store.list(under.as_ref());
    let mut listed: Vec<ObjectMeta> = Vec::new();
    let mut page = 0;
    loop {
        let mut next = objects.try_next();
        let next = match (&mut next).now_or_never() {
            Some(next) => next,
            None => {
                if page > 0 {
                    room.ahead(2 * page + READ_BUFFER_MAX as usize)?;
                }
                page = 0;
                next.await
            }
        };
        let m = match next {
            Ok(Some(m)) => m,
            Ok(None) => return Ok(Ok(listed)),
            Err(e) => return Ok(Err(e)),
        };
        drop(request.take());
        let tags = [&m.e_tag, &m.version].map(|t| t.as_ref().map_or(0, String::len));
        let length = m.location.as_ref().len() + tags[0] + tags[1];
        room.take(length)?;
        page += length + LISTED;
        alloc::push(&mut listed, m, FILES)?;
    }
}

/// What a page of a list spends on an object besides its key and its tags:
/// the names of its fields, twice each, its size and its date.
const LISTED: usize = 300;

/// An object's key below `prefix`.
fn below<'a>(m: &'a ObjectMeta, prefix: &str) -> &'a str {
    let key = m.location.as_ref();
    key.strip_prefix(prefix)
        .unwrap_or(key)
        .trim_start_matches('/')
}

/// How many of `objects`, the first of them, are downloaded whole at once: four,
/// or of small ones as many as are asked for at once, take no more on the disk
/// than four parts of a large one, and have what they hold in half of the
/// `room` under a heap limit, the other side being read meanwhile.
fn at_once(objects: &[ObjectMeta], room: Option<u64>) -> usize {
    let (mut bytes, mut holding) = (0u64, 0u64);
    let small = objects.iter().take_while(|m| {
        bytes = bytes.saturating_add(m.size);
        holding += request_room(m.size) + TAIL;
        bytes <= 4 * PART && room.is_none_or(|free| holding <= free / 2)
    });
    small.take(concurrency()).count().max(4).min(objects.len())
}

/// Downloads each object whole, some at a time ([`at_once`]), and appends it to
/// `combined` in order -- expanded when compressed, its partition values added
/// when text -- each download deleted once it is in. None is on its way
/// meanwhile: a long one is minutes in the expanding, and a server not listened
/// to for so long would be taken for stalled.
async fn append_whole<'a>(
    store: &Arc<dyn ObjectStore>,
    root: &str,
    objects: &[ObjectMeta],
    values_of: &impl Fn(usize) -> &'a [String],
    combined: &mut Combined,
) -> Result<()> {
    let mut next = 0;
    while next < objects.len() {
        let room = crate::memory::headroom();
        let group = next..next + at_once(&objects[next..], room);
        next = group.end;
        let done = futures::future::try_join_all(group.map(|i| {
            let m = &objects[i];
            let reader = Reader::Store(store.clone(), m.location.clone());
            async move {
                let name = format!("{root}{}", m.location.as_ref());
                let (size, tail, etag) = tail(&reader, &name, Some(m.size))
                    .await
                    .map_err(|e| e.into_error(&name))?
                    .ranged(&name)?;
                let (temp, file) = temp_file("part")?;
                temp.claim().take_download(size, &name)?;
                file.set_len(size)?;
                let rest = size - tail.len() as u64;
                write_at(&file, &tail, rest)?;
                drop(tail);
                if rest > 0 {
                    fetch_ranges(
                        &reader,
                        &file,
                        std::iter::once(0..rest).collect(),
                        etag.as_deref(),
                        size,
                        &name,
                    )
                    .await?;
                }
                temp.claim().written();
                Ok::<_, Error>((name, temp, values_of(i)))
            }
        }))
        .await?;
        for (name, temp, values) in done {
            #[cfg(all(test, unix))]
            super::tests::written(temp.path());
            combined.append_file(&name, temp.path(), values)?;
        }
    }
    Ok(())
}

/// Reads the start of the text object `(reader, validator, size, name)`, for
/// what is wanted first of it: `ask` of it, which begins where what is held of
/// it in `file` ends, and in steps, each as much again, until that is there. How
/// far it came, and what `head`, all that is held from its first byte, has.
async fn start_of_text(
    (reader, etag, size, name): (&Reader, Option<&str>, u64, &str),
    file: &File,
    ask: Range<u64>,
    (by, first): (Option<u8>, First),
    (cap, claim): (&mut Cap, &super::ledger::Claim),
    head: &mut Vec<u8>,
) -> Result<(u64, Start)> {
    let mut have = ask.start;
    head.clear();
    loop {
        if have > 0 {
            let held = head.len();
            alloc::grow(head, have as usize - held, "the start of an object")?;
            head.resize(have as usize, 0);
            read_at(file, &mut head[held..], held as u64)
                .map_err(|e| Error::new(format!("{name}: {e}")))?;
            let told = many::start_has(head, by, have == size, first);
            if told != Start::More {
                return Ok((have, told));
            }
        }
        // Not there as far as a header is looked for: the whole is read.
        let to = (2 * have).max(TAIL).min(ask.end);
        if to == have || have >= many::HEADER_WINDOW {
            return Ok((have, Start::Whole));
        }
        cap.needs(to - have, name)?;
        claim.take_download(to - have, name)?;
        let part = std::iter::once(have..to).collect();
        fetch_ranges(reader, file, part, etag, size, name).await?;
        have = to;
    }
}

/// How many objects' starts are read together by [`append_starts`], into one
/// file that the next as many are written over.
const STARTS: usize = 256;

/// Appends the start of each object of text under a prefix, as far as the names
/// of its columns are told and, of the first ones, the rows wanted are there: no
/// more is read of one than the 64 KB that ends in, or as much again until it
/// does. The bytes read; or `None`, with nothing appended, where the first
/// object is to be read whole, and so all of them.
async fn append_starts<'a>(
    (store, root, spec): (&Arc<dyn ObjectStore>, &str, &str),
    objects: &[ObjectMeta],
    values_of: &impl Fn(usize) -> &'a [String],
    (delimiter, mut first): (Option<u8>, First),
    combined: &mut Combined,
    cap: &mut Cap,
) -> Result<Option<u64>> {
    let (temp, file) = temp_file("starts")?;
    let most: u64 = (objects.chunks(STARTS))
        .map(|group| group.iter().map(|m| m.size.min(TAIL)).sum())
        .max()
        .unwrap_or(0);
    temp.claim().take_download(most, spec)?;
    let (mut fetched, mut head) = (0, Vec::new());
    for (g, group) in objects.chunks(STARTS).enumerate() {
        let mut from: Vec<(String, Reader)> = alloc::sized(group.len(), FILES)?;
        from.extend(group.iter().map(|m| {
            let reader = Reader::Store(store.clone(), m.location.clone());
            (format!("{root}{}", m.location.as_ref()), reader)
        }));
        let mut jobs: Vec<Job> = alloc::sized(group.len(), FILES)?;
        jobs.extend(
            group
                .iter()
                .zip(&from)
                .enumerate()
                .map(|(k, (m, from))| Job {
                    reader: &from.1,
                    range: 0..m.size.min(TAIL),
                    shift: k as u64 * TAIL,
                    etag: None,
                    size: m.size,
                    spec: &from.0,
                }),
        );
        let starts = group.iter().map(|m| m.size.min(TAIL)).sum();
        cap.needs(starts, spec)?;
        fetched += starts;
        fetch_jobs(jobs, &file, spec).await?;
        for (k, (m, (name, reader))) in group.iter().zip(&from).enumerate() {
            let i = g * STARTS + k;
            let by = combined.delimiter().or(delimiter);
            let held = m.size.min(TAIL) as usize;
            head.clear();
            alloc::grow(&mut head, held, "the start of an object")?;
            head.resize(held, 0);
            read_at(&file, &mut head, k as u64 * TAIL)
                .map_err(|e| Error::new(format!("{name}: {e}")))?;
            let mut told = many::start_has(&head, by, held as u64 == m.size, first);
            if told == Start::More {
                let (temp, file) = temp_file("start")?;
                let object = (reader, None, m.size, name.as_str());
                let room = (&mut *cap, &**temp.claim());
                let at;
                (at, told) =
                    start_of_text(object, &file, 0..m.size, (by, first), room, &mut head).await?;
                fetched += at;
            }
            match told {
                Start::Has(end, rows) => {
                    combined.append_start(name, &head[..end], values_of(i))?;
                    if let First::Rows(wanted) = &mut first {
                        *wanted = wanted.saturating_sub(rows);
                    }
                }
                _ if i == 0 => return Ok(None),
                // Refused by what it is, as a comparison refuses it.
                Start::Other if !combined.has_partitions() => {
                    combined.append_start(name, &head, values_of(i))?;
                }
                _ => {
                    cap.needs(m.size, spec)?;
                    fetched += m.size;
                    let one = std::slice::from_ref(m);
                    append_whole(store, root, one, &|_| values_of(i), combined).await?;
                }
            }
        }
    }
    Ok(Some(fetched))
}

/// Writes the local file `from` to `dest`: in one request when it is small,
/// as a multipart upload of 16 MB parts, eight in flight, when it is not
/// ([`send_parts`]). A plain `https://` URL -- a presigned PUT -- takes the
/// whole file in one PUT, read from the file as it is sent and watched
/// ([`Sent`]).
pub(super) fn upload(from: std::fs::File, dest: &str) -> Result<u64> {
    let _quiet = QuietPipe::new();
    runtime("upload")?.block_on(upload_async(from, dest))
}

async fn upload_async(mut from: std::fs::File, dest: &str) -> Result<u64> {
    // Overridable so the multipart path can be tested on a small file.
    let env_size = |name: &str, default: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(default)
    };
    let one_shot = env_size("COMPARA_UPLOAD_ONE_SHOT", 32 << 20);
    let chunk = env_size("COMPARA_UPLOAD_PART", 16 << 20) as usize;
    let url = url::Url::parse(dest).map_err(|e| Error::new(format!("{dest}: not a URL: {e}")))?;
    let size = from.metadata()?.len();
    let plain = matches!(url.scheme(), "http" | "https") && !signable(&url);
    let fail = |e: String| Error::new(format!("cannot write {dest}: {e}"));
    if plain {
        let file = from;
        let sent = Arc::new(Sent::new(size, send_buffer_max()));
        let request = http_client(false)?
            .put(dest)
            .header(reqwest::header::CONTENT_LENGTH, size)
            .body(reqwest::Body::wrap_stream(pieces(file, size, sent.clone())))
            .send();
        let gave_up = sent.watch(dest, read_timeout(), progress_every());
        let response =
            match futures::future::select(std::pin::pin!(request), std::pin::pin!(gave_up)).await {
                futures::future::Either::Left((answer, _)) => answer.map_err(|e| fail(said(&e)))?,
                futures::future::Either::Right((why, _)) => return Err(fail(why)),
            };
        if !response.status().is_success() {
            return Err(fail(format!("HTTP {}", response.status())));
        }
        return Ok(size);
    }
    let Reader::Store(store, path) = store_signed(dest, &url, true, false).await? else {
        unreachable!("store_signed returns a store");
    };
    if size <= one_shot {
        let mut bytes = alloc::sized(
            usize::try_from(size).unwrap_or(usize::MAX),
            "the file to send",
        )
        .map_err(|e| e.context(format!("cannot write {dest}: ")))?;
        std::io::Read::read_to_end(&mut from, &mut bytes)?;
        store
            .put(&path, bytes.into())
            .await
            .map_err(|e| fail(explain(&e.to_string())))?;
        return Ok(size);
    }
    let file = from;
    let mut upload = store
        .put_multipart(&path)
        .await
        .map_err(|e| fail(explain(&e.to_string())))?;
    send_parts(upload.as_mut(), file, size, chunk)
        .await
        .map_err(fail)?;
    Ok(size)
}

/// Parts of an upload in flight at once.
const PARTS_IN_FLIGHT: usize = 8;

/// What became of one part: sent, or why not.
type PartSent = std::result::Result<(), String>;

/// Says what became of a part when it is dropped, sent or not: a part a
/// thread dropped unsent (it panicked, or its runtime is gone) fails the
/// upload rather than leaves it waiting.
struct PartReport {
    to: futures::channel::mpsc::UnboundedSender<PartSent>,
    sent: Option<PartSent>,
}

impl PartReport {
    fn say(mut self, sent: PartSent) {
        self.sent = Some(sent);
    }
}

impl Drop for PartReport {
    fn drop(&mut self) {
        let sent = self
            .sent
            .take()
            .unwrap_or_else(|| Err("an upload thread stopped before its part was sent".into()));
        let _ = self.to.unbounded_send(sent);
    }
}

/// Sends `file`, `size` bytes, as the parts of `upload`, `chunk` bytes each,
/// [`PARTS_IN_FLIGHT`] at once, and completes it; aborts it on the first
/// failure.
///
/// A part is in memory until it is sent. Under a heap limit that has no room
/// for one more, those in flight are waited for, and with none in flight the
/// upload is refused: taken unchecked, eight at once ended a run on signal 6
/// that had compared its files and written its export.
///
/// Where there are cores for them and the system gives them, the parts are
/// sent from up to [`LANES`] threads compara starts itself, each driving its
/// requests on a runtime of its own, while this thread reads the file: the
/// work of a part -- its signature's SHA-256 over the body, TLS, the socket
/// writes -- runs on several cores, as under tokio's multi-thread runtime
/// with four workers, where on this thread alone a 1 GiB upload took 1.7 s
/// of one core. A thread the system refuses is a lane fewer, never an error;
/// with none, this thread sends them. The lanes go on driving their runtimes
/// until the upload is complete, for a connection one of them opened may
/// carry a later request.
async fn send_parts(
    upload: &mut dyn object_store::MultipartUpload,
    mut file: std::fs::File,
    size: u64,
    chunk: usize,
) -> std::result::Result<(), String> {
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use std::io::Read;
    use std::task::Poll;
    type Lane = (
        std::thread::JoinHandle<()>,
        futures::channel::mpsc::UnboundedSender<BoxFuture<'static, ()>>,
    );
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let (end_tx, end_rx) = futures::channel::oneshot::channel::<()>();
    let end = end_rx.shared();
    let (report, mut reports) = futures::channel::mpsc::unbounded::<PartSent>();
    let mut lanes: Vec<Lane> = Vec::new();
    if LANES.min(cores) > 1 {
        for _ in 0..LANES.min(cores) {
            let (to_lane, parts) = futures::channel::mpsc::unbounded::<BoxFuture<'static, ()>>();
            let (ready_tx, ready) = futures::channel::oneshot::channel::<()>();
            let end = end.clone();
            let spawned = crate::parallel::spawn_named("compara-upload", move || {
                let _quiet = QuietPipe::new();
                // A lane whose runtime cannot start says nothing and takes no
                // parts.
                if let Ok(rt) = runtime("upload") {
                    let _ = ready_tx.send(());
                    rt.block_on(async move {
                        let work = parts.for_each_concurrent(None, |part| part);
                        futures::future::select(std::pin::pin!(work), end.clone()).await;
                        let _ = end.await;
                    });
                }
            });
            match spawned {
                Ok(thread) => {
                    if ready.await.is_ok() {
                        lanes.push((thread, to_lane));
                    } else {
                        let _ = thread.join();
                    }
                }
                Err(_) => break,
            }
        }
    }
    let mut here = futures::stream::FuturesUnordered::<BoxFuture<'static, ()>>::new();
    // The next report, while driving the parts sent from this thread.
    async fn next_report(
        here: &mut futures::stream::FuturesUnordered<BoxFuture<'static, ()>>,
        reports: &mut futures::channel::mpsc::UnboundedReceiver<PartSent>,
    ) -> Option<PartSent> {
        futures::future::poll_fn(|cx| {
            while let Poll::Ready(Some(())) = here.poll_next_unpin(cx) {}
            reports.poll_next_unpin(cx)
        })
        .await
    }
    let mut failed: Option<String> = None;
    let mut in_flight = 0usize;
    let mut turn = 0usize;
    let mut left = size;
    'parts: while left > 0 {
        let want = usize::try_from(left).unwrap_or(usize::MAX).min(chunk);
        let mut part = loop {
            if in_flight < PARTS_IN_FLIGHT {
                if let Some(part) = alloc::tried(want) {
                    break part;
                }
                if in_flight == 0 {
                    let refused = alloc::refuse("a part of the file to send", want);
                    failed = Some(refused.to_string());
                    break 'parts;
                }
            }
            in_flight -= 1;
            if let Some(Err(e)) = next_report(&mut here, &mut reports).await {
                failed = Some(e);
                break 'parts;
            }
        };
        match (&mut file).take(want as u64).read_to_end(&mut part) {
            Ok(n) if n == want => left -= n as u64,
            Ok(n) => {
                let short = left - n as u64;
                failed = Some(format!("the file ended {short} bytes short"));
                break;
            }
            Err(e) => {
                failed = Some(e.to_string());
                break;
            }
        }
        let sending = upload.put_part(part.into());
        let done = PartReport {
            to: report.clone(),
            sent: None,
        };
        let part: BoxFuture<'static, ()> = async move {
            done.say(sending.await.map_err(|e| explain(&e.to_string())));
        }
        .boxed();
        in_flight += 1;
        turn += 1;
        let part = match lanes.get(turn % lanes.len().max(1)) {
            Some((_, to_lane)) => match to_lane.unbounded_send(part) {
                Ok(()) => continue,
                Err(e) => e.into_inner(),
            },
            None => part,
        };
        here.push(part);
    }
    while failed.is_none() && in_flight > 0 {
        in_flight -= 1;
        match next_report(&mut here, &mut reports).await {
            Some(Ok(())) => {}
            Some(Err(e)) => failed = Some(e),
            None => failed = Some("the upload's parts stopped reporting".into()),
        }
    }
    let result = match failed {
        None => upload
            .complete()
            .await
            .map(|_| ())
            .map_err(|e| explain(&e.to_string())),
        Some(e) => Err(e),
    };
    drop(here);
    let _ = end_tx.send(());
    for (thread, to_lane) in lanes {
        drop(to_lane);
        let _ = thread.join();
    }
    if result.is_err() {
        // Parts already sent are otherwise kept, and billed, by S3 and GCS.
        let _ = upload.abort().await;
    }
    result
}

/// The slowest a server may take a plain PUT and still be waited for, in
/// bytes a second: 16 KiB. compara sees an upload leave only as the
/// connection takes its body, and the sockets between it and the server hold
/// megabytes of it: a server that has stopped and one reading slowly look the
/// same until those bytes would have drained, so the waits of
/// [`Sent::allowed`] last as long as they would take at this pace, and the
/// error names it. At 1 KiB a second, a server that took 398 KB whole and
/// never answered was waited for 419 s; at 16 KiB, 54 s.
const UPLOAD_FLOOR: f64 = 16.0 * 1024.0;

/// The most a socket's send buffer grows to: the ceiling of Linux's
/// `tcp_wmem`, 4 MiB unless the system is tuned otherwise, and about that
/// elsewhere.
fn send_buffer_max() -> u64 {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if let Some(max) = std::fs::read_to_string("/proc/sys/net/ipv4/tcp_wmem")
        .ok()
        .and_then(|t| t.split_whitespace().nth(2)?.parse::<u64>().ok())
    {
        return max.clamp(64 << 10, 1 << 30);
    }
    4 << 20
}

/// Bytes a plain PUT's body is read from its file in: the connection takes
/// the next one once it has room for it. 1 GiB over loopback went up in
/// 0.48 s in 256 KiB pieces, 0.51 s in 64 KiB ones (medians of 8, local,
/// indicative).
const UPLOAD_PIECE: usize = 256 << 10;

/// How far a plain PUT has got: the bytes of its body the connection has
/// taken, and when it took the last of them.
struct Sent {
    size: u64,
    /// The most the connection takes of a body no one reads: a send buffer,
    /// the HTTP client's own of a few hundred KB, and the server's window.
    /// Over loopback, 4.0 to 4.5 MB with a 4 MiB send buffer (local,
    /// indicative).
    held: u64,
    /// While the body is going, the most a slow server reads before the
    /// connection takes more: Linux wakes a writer once a third of its full
    /// send buffer is free, and this is half of it. Over loopback the
    /// connection took nothing for 1,300 s from a server reading 1 KB a
    /// second, then 1.5 MB at once (local, indicative).
    room: u64,
    start: Instant,
    taken: std::sync::atomic::AtomicU64,
    /// Milliseconds after `start`.
    last: std::sync::atomic::AtomicU64,
}

impl Sent {
    /// For a body of `size` bytes, over sockets whose send buffer grows to
    /// `buffer` bytes ([`send_buffer_max`]).
    fn new(size: u64, buffer: u64) -> Self {
        Sent {
            size,
            held: buffer + (4 << 20),
            room: buffer / 2,
            start: Instant::now(),
            taken: Default::default(),
            last: Default::default(),
        }
    }

    fn took(&self, n: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.taken.fetch_add(n, Relaxed);
        self.last
            .store(self.start.elapsed().as_millis() as u64, Relaxed);
    }

    /// What the server may not have read yet once `taken` bytes have gone:
    /// while the body is going, what it reads before the connection takes
    /// more (`room`); after the last byte, all of it, up to `held`.
    fn unread(&self, taken: u64) -> u64 {
        if taken < self.size {
            taken.min(self.room)
        } else {
            taken.min(self.held)
        }
    }

    /// The server's pace, in bytes a second, once `taken` bytes have gone,
    /// the last at `last`: known once more has gone than the sockets hold,
    /// for the rest it has read; never taken for less than [`UPLOAD_FLOOR`].
    fn pace(&self, taken: u64, last: std::time::Duration) -> f64 {
        let read = taken.saturating_sub(self.held) as f64 / last.as_secs_f64().max(1e-3);
        read.max(UPLOAD_FLOOR)
    }

    /// How long the server may take nothing once `taken` bytes have gone, the
    /// last at `last`: `wait`, and the time [`Sent::unread`] needs at its
    /// [`Sent::pace`].
    fn allowed(&self, taken: u64, last: std::time::Duration, wait: std::time::Duration) -> f64 {
        wait.as_secs_f64() + self.unread(taken) as f64 / self.pace(taken, last)
    }

    /// Resolves, with what to say, once the server has taken nothing for
    /// longer than [`Sent::allowed`]: while the body is going, or after its
    /// last byte, waiting for the answer. Every `every` seconds (0: never) of
    /// a long upload, says how far it has got.
    async fn watch(&self, dest: &str, wait: std::time::Duration, every: f64) -> String {
        use std::sync::atomic::Ordering::Relaxed;
        let tick = (wait / 8).clamp(
            std::time::Duration::from_millis(100),
            std::time::Duration::from_secs(1),
        );
        let mut said = 0.0;
        loop {
            tokio::time::sleep(tick).await;
            let taken = self.taken.load(Relaxed);
            let last = std::time::Duration::from_millis(self.last.load(Relaxed));
            let now = self.start.elapsed().as_secs_f64();
            let idle = now - last.as_secs_f64();
            let allowed = self.allowed(taken, last, wait);
            let sent = format!("{} of {}", human(taken), human(self.size));
            if idle > allowed {
                let why = format!(
                    "compara gives up on a server taking less than {} KB/s (it waited {} s, \
                     and the time {} takes at {}/s)",
                    UPLOAD_FLOOR / 1024.0,
                    wait.as_secs_f64(),
                    human(self.unread(taken)),
                    human(self.pace(taken, last) as u64)
                );
                let then = "try again later, or wait longer with COMPARA_READ_TIMEOUT=<seconds>";
                return if taken < self.size {
                    format!(
                        "the server took nothing for {idle:.0} s with {sent} sent; {why}; {then}"
                    )
                } else {
                    format!(
                        "no answer {idle:.0} s after the last of {} was sent; {why}; {then}",
                        human(self.size)
                    )
                };
            }
            if every > 0.0 && now >= said + every {
                said = now;
                let state = if taken < self.size {
                    format!("{sent} sent")
                } else {
                    format!("{} sent, waiting for the answer", human(self.size))
                };
                let quiet = if idle >= wait.as_secs_f64() {
                    format!(", nothing taken for {idle:.0}s of {allowed:.0}s")
                } else {
                    String::new()
                };
                crate::tell!("{dest}: {state} in {now:.0}s{quiet}");
            }
        }
    }
}

/// The body of a plain PUT: `file`, `size` bytes of it, read a piece at a
/// time as the connection takes them, so memory holds a few pieces whatever
/// the size. Each piece handed over is noted in `sent`.
fn pieces(
    mut file: File,
    size: u64,
    sent: Arc<Sent>,
) -> impl futures::Stream<Item = std::io::Result<bytes::Bytes>> + Send + 'static {
    use std::io::Read;
    futures::stream::try_unfold(0u64, move |at| {
        let read = if at >= size {
            Ok(None)
        } else {
            // Read into spare capacity: not zeroed first, as a vec![0; n] is.
            let want = UPLOAD_PIECE.min((size - at) as usize);
            let mut piece = Vec::with_capacity(want);
            match (&mut file).take(want as u64).read_to_end(&mut piece) {
                Ok(n) if n == want => {
                    sent.took(n as u64);
                    Ok(Some((bytes::Bytes::from(piece), at + n as u64)))
                }
                Ok(n) => Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("the file ended {} bytes short", size - at - n as u64),
                )),
                Err(e) => Err(e),
            }
        };
        std::future::ready(read)
    })
}

/// SIGPIPE held back on this thread while it moves bytes over the network.
///
/// compara restores SIGPIPE's default so that a closed standard output ends
/// it quietly, as it ends `cat`. A socket the server has closed raises it as
/// well when it is written with `writev`, as the HTTP client writes a large
/// body: the process was killed there, with no word and exit 141, where the
/// write's own error says what happened. Blocked on this thread, the signal
/// waits and the write fails with EPIPE; one that came is taken back before
/// the mask is restored, so it never ends the process later. (On macOS the
/// sockets are opened with SO_NOSIGPIPE; Windows has no SIGPIPE.)
struct QuietPipe {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    old: Option<libc::sigset_t>,
}

impl QuietPipe {
    fn new() -> Self {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            // SAFETY: the sets are initialised by sigemptyset and
            // pthread_sigmask before they are read, and only this thread's
            // mask changes.
            unsafe {
                let mut pipe: libc::sigset_t = std::mem::zeroed();
                libc::sigemptyset(&mut pipe);
                libc::sigaddset(&mut pipe, libc::SIGPIPE);
                let mut old: libc::sigset_t = std::mem::zeroed();
                let blocked = libc::pthread_sigmask(libc::SIG_BLOCK, &pipe, &mut old) == 0;
                // Already blocked, the thread's owner takes care of it.
                let mine = blocked && libc::sigismember(&old, libc::SIGPIPE) == 0;
                QuietPipe {
                    old: mine.then_some(old),
                }
            }
        }
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        QuietPipe {}
    }
}

impl Drop for QuietPipe {
    fn drop(&mut self) {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if let Some(old) = self.old.take() {
            // SAFETY: as in `new`; sigtimedwait with a zero timeout only
            // takes a SIGPIPE already pending, and never waits.
            unsafe {
                let mut pipe: libc::sigset_t = std::mem::zeroed();
                libc::sigemptyset(&mut pipe);
                libc::sigaddset(&mut pipe, libc::SIGPIPE);
                let now = libc::timespec {
                    tv_sec: 0,
                    tv_nsec: 0,
                };
                while libc::sigtimedwait(&pipe, std::ptr::null_mut(), &now) == libc::SIGPIPE {}
                libc::pthread_sigmask(libc::SIG_SETMASK, &old, std::ptr::null_mut());
            }
        }
    }
}

/// Why a request failed, kept apart so a refused unsigned GET can be retried.
/// What a request for the end of an object got.
enum Got {
    /// Its size, its last bytes, its strong validator.
    Tail(u64, Vec<u8>, Option<String>),
    /// Its size, its first bytes (fewer than its size), its strong
    /// validator: from a server that gives no end by `bytes=-n`.
    Head(u64, Vec<u8>, Option<String>),
    /// A server that doesn't do ranges sent the whole object: already
    /// written to this temporary file, of this size.
    Whole(Temp, u64),
}

impl Got {
    /// The end of an object from a store, which always takes ranges.
    fn ranged(self, spec: &str) -> Result<(u64, Vec<u8>, Option<String>)> {
        match self {
            Got::Tail(size, tail, etag) => Ok((size, tail, etag)),
            Got::Head(..) => Err(Error::new(format!(
                "{spec}: the store sent the start of the object for its end"
            ))),
            Got::Whole(temp, ..) => {
                drop(temp);
                Err(Error::new(format!(
                    "{spec}: the store sent the whole object for a range"
                )))
            }
        }
    }
}

enum FetchError {
    Refused(u16),
    /// Worth another try: a dropped connection, a 5xx, a 429.
    Transient(String),
    /// Nothing came for [`read_timeout`]: worth another try too, and said
    /// as a stall when the last one also fails ([`stalled`]); `answered`
    /// when the answer had begun.
    Stalled {
        answered: bool,
    },
    Other(String),
}
use FetchError::Refused;

impl FetchError {
    fn into_error(self, spec: &str) -> Error {
        match self {
            Refused(404) => Error::new(format!("not found: {spec}")),
            Refused(status) => Error::new(format!("{spec}: HTTP {status}")),
            FetchError::Transient(e) | FetchError::Other(e) => Error::new(format!("{spec}: {e}")),
            FetchError::Stalled { answered } => {
                Error::new(format!("{spec}: {}", stalled(answered, "1 try")))
            }
        }
    }
}

impl From<object_store::Error> for FetchError {
    fn from(e: object_store::Error) -> Self {
        match e {
            object_store::Error::NotFound { .. } => Refused(404),
            object_store::Error::Precondition { .. } => FetchError::Other(changed()),
            e if not_implemented(&e) => Refused(501),
            e => {
                let message = explain(&e.to_string());
                match store_stalled(&e) {
                    // The store has asked again already, as for any failure.
                    Some(answered) if !no_credentials(&message) => {
                        FetchError::Other(stalled(answered, "the store asked again too"))
                    }
                    _ => FetchError::Other(message),
                }
            }
        }
    }
}

/// A store error, with what to do about the common one: no credentials.
///
/// That one is said first: the store's own message opens with its retry log
/// for a metadata service the user never asked about (`Error performing PUT
/// http://169.254.169.254/latest/api/token in 14.4s, after 10 retries, …`),
/// and the advice used to come after two hundred characters of it.
fn explain(e: &str) -> String {
    let lower = e.to_ascii_lowercase();
    let credentials =
        lower.contains("credential") || lower.contains("metadata") || lower.contains("token");
    if !credentials {
        return e.to_string();
    }
    let advice = match PROFILE_TROUBLE.get() {
        Some(trouble) if lower.contains("credential") || lower.contains("metadata") => {
            trouble.to_string()
        }
        _ => "set the cloud's usual variables (AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY or \
              AWS_PROFILE; GOOGLE_APPLICATION_CREDENTIALS; AZURE_STORAGE_ACCOUNT_KEY or \
              AZURE_STORAGE_SAS_KEY), run where a role is attached, or for a public bucket set \
              AWS_SKIP_SIGNATURE=true"
            .to_string(),
    };
    format!("{NO_CREDENTIALS}: {advice} (the store said: {})", brief(e))
}

/// How [`explain`] opens a missing-credentials error, and how
/// [`no_credentials`] knows one.
const NO_CREDENTIALS: &str = "no usable credentials";

/// The first sentence of a library's message, at most 160 characters: enough
/// to search for, without its retry bookkeeping.
fn brief(e: &str) -> String {
    // Cut where the retry bookkeeping starts: ` in 14.4s`, `, after 10
    // retries`, ` - HTTP error: …`.
    let timed = e
        .match_indices(" in ")
        .find(|(at, _)| e[at + 4..].starts_with(|c: char| c.is_ascii_digit()))
        .map(|(at, _)| at);
    let end = [e.find(", after "), e.find(" - "), timed]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(e.len());
    let first = e[..end].trim();
    let mut out: String = first.chars().take(160).collect();
    if out.len() < first.len() {
        out.push('…');
    }
    out
}

/// The object's size and its last [`TAIL`] bytes (all of it, if smaller), or
/// its first from a plain HTTP server that gives no end
/// by `bytes=-n` ([`start_of`]). A plain HTTP server that answers 5xx (not 501)
/// or 429, or drops the connection, is asked again, three times, a little later
/// each time, as a range is, and so is any server whose answer does not hold
/// the bytes it says it does; object_store asks again itself after its own
/// failures. A server that sends nothing for the silence budget
/// ([`Heard::silence`]), however many tries that is, has stalled. `known` is
/// the object's size where a listing gave it: a store that refuses `bytes=-n`
/// is then asked for the end by its first byte at once ([`store_start`]).
async fn tail(
    reader: &Reader,
    spec: &str,
    known: Option<u64>,
) -> std::result::Result<Got, FetchError> {
    // Its connection's buffer grows as a part's does ([`room_for_requests`]).
    let (_, _room) = room_for_requests(1, TAIL)
        .await
        .map_err(FetchError::Other)?;
    let heard = Heard::new();
    let tries = async {
        let mut attempt = 0u32;
        loop {
            let result = tail_once(reader, spec, known, &heard).await;
            let retryable = match &result {
                Err(FetchError::Transient(_) | FetchError::Stalled { .. }) => true,
                // 501 says the server does not do what was asked.
                Err(Refused(status)) => (*status >= 500 && *status != 501) || *status == 429,
                _ => false,
            };
            if !retryable || attempt >= 3 {
                return result.map_err(|e| gave_up(e, attempt));
            }
            attempt += 1;
            tokio::time::sleep(std::time::Duration::from_millis(250 << attempt)).await;
        }
    };
    match futures::future::select(std::pin::pin!(tries), std::pin::pin!(heard.silence())).await {
        futures::future::Either::Left((result, _)) => result,
        futures::future::Either::Right((why, _)) => Err(FetchError::Other(why)),
    }
}

async fn tail_once(
    reader: &Reader,
    spec: &str,
    known: Option<u64>,
    heard: &Heard,
) -> std::result::Result<Got, FetchError> {
    // Refused before at this store or host: not asked again.
    let place = suffix_place(reader);
    match reader {
        Reader::Store(store, path) if suffix_refused(&place) => {
            store_start(store, path, known, heard).await
        }
        Reader::Http(client, url) if suffix_refused(&place) => {
            let suffix = format!("bytes=-{TAIL}");
            start_of(client, url, &suffix, 501, spec, heard).await
        }
        Reader::Store(store, path) => {
            let got = store
                .get_opts(
                    path,
                    GetOptions {
                        range: Some(GetRange::Suffix(TAIL)),
                        ..Default::default()
                    },
                )
                .await;
            let got = match got {
                Ok(g) => g,
                // Azure takes no suffix range: the size first, then the end.
                Err(object_store::Error::NotSupported { .. }) => {
                    let meta = store.head(path).await?;
                    if meta.size == 0 {
                        return Ok(Got::Tail(0, Vec::new(), meta.e_tag));
                    }
                    let from = meta.size.saturating_sub(TAIL);
                    store
                        .get_opts(
                            path,
                            GetOptions {
                                range: Some(GetRange::Bounded(from..meta.size)),
                                if_match: meta.e_tag.clone(),
                                ..Default::default()
                            },
                        )
                        .await?
                }
                // No end by this form (Fastly: 501 Unsupported client
                // range): by the first byte, as from a plain HTTP server.
                Err(e) if not_implemented(&e) => {
                    refuse_suffix(place);
                    return store_start(store, path, known, heard).await;
                }
                // An empty object has no suffix to give.
                Err(e) => {
                    let meta = store.head(path).await;
                    match meta {
                        Ok(m) if m.size == 0 => return Ok(Got::Tail(0, Vec::new(), m.e_tag)),
                        _ => return Err(e.into()),
                    }
                }
            };
            let (span, size, bytes, etag) = held(got, heard).await?;
            the_end(&span, size, bytes.len())?;
            Ok(Got::Tail(size, bytes, etag))
        }
        Reader::Http(client, url) => {
            let suffix = format!("bytes=-{TAIL}");
            match ask(client, url, &suffix, heard).await? {
                Answer::Part(span, size, bytes, etag) => {
                    the_end(&span, size, bytes.len())?;
                    Ok(Got::Tail(size, bytes, etag))
                }
                Answer::Whole(response) => whole(response, spec, heard).await,
                // An empty body: nothing to take the end of.
                Answer::Status(416, Some(0)) => Ok(Got::Tail(0, Vec::new(), None)),
                // Not empty, by the size it names: no end by this form.
                Answer::Status(416, Some(size)) => end_of(client, url, size, spec, heard).await,
                // No end by this form (Fastly: 501 Unsupported client range),
                // or an empty object: the start says which, and the size.
                Answer::Status(refused @ (416 | 501), _) => {
                    // A 416 may be an empty object; a 501 is the server's.
                    if refused == 501 {
                        refuse_suffix(place);
                    }
                    start_of(client, url, &suffix, refused, spec, heard).await
                }
                Answer::Status(status, _) => Err(Refused(status)),
            }
        }
    }
}

/// Where a suffix range was answered 501 in this run, by
/// [`suffix_place`]: the next object there is asked for its start, or its
/// end by first byte, at once: under a prefix of 256 objects behind such a
/// server, 16 objects a side are refused (those asked together), not 256. A
/// and B of a pair are asked together, so B is refused too.
static NO_SUFFIX: std::sync::Mutex<BTreeSet<String>> = std::sync::Mutex::new(BTreeSet::new());

/// A store and its bucket (`AmazonS3(bkt)`), or an HTTP host and port.
fn suffix_place(reader: &Reader) -> String {
    match reader {
        Reader::Store(store, _) => store.to_string(),
        Reader::Http(_, url) => url::Url::parse(url)
            .ok()
            .map(|u| {
                let port = u.port_or_known_default().unwrap_or(0);
                format!("{}:{port}", u.host_str().unwrap_or(""))
            })
            .unwrap_or_default(),
    }
}

fn suffix_refused(place: &str) -> bool {
    NO_SUFFIX.lock().is_ok_and(|set| set.contains(place))
}

fn refuse_suffix(place: String) {
    if let Ok(mut set) = NO_SUFFIX.lock() {
        set.insert(place);
    }
}

/// A store's answer to a range, read: the bytes it holds, the object's
/// size, the bytes (no more than the span), the validator.
async fn held(
    got: object_store::GetResult,
    heard: &Heard,
) -> std::result::Result<(Range<u64>, u64, Vec<u8>, Option<String>), FetchError> {
    let size = got.meta.size;
    let etag = got.meta.e_tag.clone();
    let span = got.range.clone();
    let mut bytes = alloc::sized((span.end - span.start) as usize, "the end of an object")
        .map_err(|e| FetchError::Other(e.to_string()))?;
    let mut stream = got.into_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        heard.now();
        bytes.extend_from_slice(&chunk);
        // No more is held than was asked for.
        if bytes.len() as u64 > span.end - span.start {
            break;
        }
    }
    Ok((span, size, bytes, etag))
}

/// The end of an object, or its start and its size, from a store that
/// answered `bytes=-n` with 501, as [`start_of`] asks a plain HTTP server:
/// the end by its first byte where the size is `known`, else the first
/// [`TAIL`] bytes, and a Parquet file's end after them.
async fn store_start(
    store: &Arc<dyn ObjectStore>,
    path: &ObjectPath,
    known: Option<u64>,
    heard: &Heard,
) -> std::result::Result<Got, FetchError> {
    let bounded = |range: Range<u64>, if_match: Option<String>| GetOptions {
        range: Some(GetRange::Bounded(range)),
        if_match,
        ..Default::default()
    };
    // Refused that way too: no range is read here.
    let refused = |what: &str, range: &str| {
        FetchError::Other(format!(
            "the store refused the end of the object (Range: bytes=-{TAIL}, {}) and its {what} \
             (Range: {range}, {}), so it cannot be read in ranges; download it first (aws s3 \
             cp, gcloud storage cp or azcopy copy) and compare the local copy",
            said_status(501),
            said_status(501)
        ))
    };
    let end = |size: u64, etag: Option<String>| async move {
        let from = size.saturating_sub(TAIL);
        let got = match store.get_opts(path, bounded(from..size, etag)).await {
            Ok(got) => got,
            Err(e) if not_implemented(&e) => {
                let range = format!("bytes={from}-{}", size - 1);
                return Err(refused("end by its first byte", &range));
            }
            Err(e) => return Err(e.into()),
        };
        let (span, size, bytes, etag) = held(got, heard).await?;
        the_end(&span, size, bytes.len())?;
        Ok(Got::Tail(size, bytes, etag))
    };
    match known {
        Some(0) => return Ok(Got::Tail(0, Vec::new(), None)),
        Some(size) => return end(size, None).await,
        None => {}
    }
    let got = match store.get_opts(path, bounded(0..TAIL, None)).await {
        Ok(got) => got,
        Err(e) if not_implemented(&e) => {
            return Err(refused("start", &format!("bytes=0-{}", TAIL - 1)));
        }
        // An empty object has no first byte either.
        Err(e) => {
            return match store.head(path).await {
                Ok(m) if m.size == 0 => Ok(Got::Tail(0, Vec::new(), m.e_tag)),
                _ => Err(e.into()),
            };
        }
    };
    let (span, size, bytes, etag) = held(got, heard).await?;
    if span.start != 0 || span.end - span.start != bytes.len() as u64 {
        return Err(FetchError::Transient(format!(
            "the start of the object came as {} bytes for bytes {}-{} of {size}",
            bytes.len(),
            span.start,
            span.end.saturating_sub(1)
        )));
    }
    if span.end == size {
        return Ok(Got::Tail(size, bytes, etag));
    }
    if bytes.starts_with(b"PAR1") {
        return end(size, etag).await;
    }
    Ok(Got::Head(size, bytes, etag))
}

/// Where an `http(s)://` URL's first request was sent on to by a redirect
/// in this run (GitHub sends a release asset to a signed URL on its CDN):
/// its parts are asked there directly, which saves each the redirect's
/// round trip. Forgotten when it is refused ([`fetch_part_once`]), as a
/// signed URL is once it expires; the URL itself is then asked again.
static LANDED: std::sync::Mutex<BTreeMap<String, String>> = std::sync::Mutex::new(BTreeMap::new());

fn land(url: &str, at: &str) {
    if let Ok(mut landed) = LANDED.lock() {
        landed.insert(url.to_string(), at.to_string());
    }
}

fn landed(url: &str) -> Option<String> {
    LANDED.lock().ok().and_then(|l| l.get(url).cloned())
}

fn forget_landing(url: &str) {
    if let Ok(mut landed) = LANDED.lock() {
        landed.remove(url);
    }
}

/// What a ranged GET got.
enum Answer {
    /// 206: the bytes its Content-Range says it holds, the object's size,
    /// the bytes (at most [`TAIL`]), the strong validator.
    Part(Range<u64>, u64, Vec<u8>, Option<String>),
    /// 200: the whole object, its body still to come.
    Whole(reqwest::Response),
    /// Any other status, and the size a 416's `bytes */<size>` names.
    Status(u16, Option<u64>),
}

/// One GET of at most [`TAIL`] bytes, `range` its Range header. A server
/// that answers 5xx or drops the connection is asked again by [`tail`].
async fn ask(
    client: &reqwest::Client,
    url: &str,
    range: &str,
    heard: &Heard,
) -> std::result::Result<Answer, FetchError> {
    let response = client
        .get(url)
        .header(reqwest::header::RANGE, range)
        .send()
        .await
        .map_err(|e| {
            // A connection made and then dropped or reset is worth
            // another try; one that could not be made, a refused
            // redirect or a malformed request is not.
            stall_of(&e, false).unwrap_or_else(|| {
                if e.is_timeout() || (e.is_request() && !e.is_connect()) {
                    FetchError::Transient(said(&e))
                } else {
                    FetchError::Other(said(&e))
                }
            })
        })?;
    if response.status().is_success() && response.url().as_str() != url {
        land(url, response.url().as_str());
    }
    let status = response.status();
    let header = |name| {
        response
            .headers()
            .get(name)
            .and_then(|v: &reqwest::header::HeaderValue| v.to_str().ok())
    };
    if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
        let size = header(reqwest::header::CONTENT_RANGE)
            .and_then(|v| v.trim().strip_prefix("bytes */"))
            .and_then(|n| n.trim().parse::<u64>().ok());
        return Ok(Answer::Status(416, size));
    }
    if !status.is_success() {
        return Ok(Answer::Status(status.as_u16(), None));
    }
    if status != reqwest::StatusCode::PARTIAL_CONTENT {
        return Ok(Answer::Whole(response));
    }
    // A strong validator only: a weak one does not promise the bytes.
    let etag = header(reqwest::header::ETAG)
        .filter(|v| !v.starts_with("W/"))
        .map(str::to_string);
    let Some((span, Some(size))) = header(reqwest::header::CONTENT_RANGE).and_then(content_range)
    else {
        return Err(FetchError::Other(
            "a partial response without a total size".into(),
        ));
    };
    // At most what was asked for is held: a server that says it sends more
    // is not read on (a 64 KB request answered with a 3 GB span was all
    // held in memory).
    if span.end.saturating_sub(span.start) > TAIL {
        return Err(FetchError::Other(format!(
            "the server answered `Range: {range}` with bytes {}-{} of {size}, more than the {TAIL} bytes asked for",
            span.start,
            span.end.saturating_sub(1)
        )));
    }
    // An answer cut off is asked for again, as a part's is.
    let mut bytes = Vec::with_capacity((span.end - span.start).min(TAIL) as usize);
    let mut response = response;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| stall_of(&e, true).unwrap_or_else(|| FetchError::Transient(said(&e))))?
    {
        heard.now();
        bytes.extend_from_slice(&chunk);
        // No more is held than was asked for.
        if bytes.len() as u64 > span.end - span.start {
            break;
        }
    }
    Ok(Answer::Part(span, size, bytes, etag))
}

/// The end of an object of `size` bytes, asked for by its first byte
/// (`bytes=<size - TAIL>-<size - 1>`), the form every server that takes
/// ranges takes.
async fn end_of(
    client: &reqwest::Client,
    url: &str,
    size: u64,
    spec: &str,
    heard: &Heard,
) -> std::result::Result<Got, FetchError> {
    if size == 0 {
        return Ok(Got::Tail(0, Vec::new(), None));
    }
    let from = size.saturating_sub(TAIL);
    match ask(client, url, &format!("bytes={from}-{}", size - 1), heard).await? {
        Answer::Part(span, size, bytes, etag) => {
            the_end(&span, size, bytes.len())?;
            Ok(Got::Tail(size, bytes, etag))
        }
        Answer::Whole(response) => whole(response, spec, heard).await,
        Answer::Status(status, _) => Err(Refused(status)),
    }
}

/// The start of an object and its size, from a server that refused its end
/// by `suffix` with `refused`: the first [`TAIL`] bytes, by their first
/// byte. A Parquet file's end is asked for after it, its footer being there.
/// One request more than a server that takes `suffix` needs, two for
/// Parquet; DuckDB's httpfs asks a HEAD and then ranges by their first byte,
/// with `bytes=0-1` where the HEAD fails.
async fn start_of(
    client: &reqwest::Client,
    url: &str,
    suffix: &str,
    refused: u16,
    spec: &str,
    heard: &Heard,
) -> std::result::Result<Got, FetchError> {
    let range = format!("bytes=0-{}", TAIL - 1);
    match ask(client, url, &range, heard).await? {
        Answer::Part(span, size, bytes, etag) => {
            if span.start != 0 || span.end > size || span.end - span.start != bytes.len() as u64 {
                return Err(FetchError::Transient(format!(
                    "the start of the object came as {} bytes for bytes {}-{} of {size}",
                    bytes.len(),
                    span.start,
                    span.end.saturating_sub(1)
                )));
            }
            if span.end == size {
                return Ok(Got::Tail(size, bytes, etag));
            }
            if bytes.starts_with(b"PAR1") {
                return end_of(client, url, size, spec, heard).await;
            }
            Ok(Got::Head(size, bytes, etag))
        }
        Answer::Whole(response) => whole(response, spec, heard).await,
        // Nothing at the first byte: an empty object.
        Answer::Status(416, None | Some(0)) => Ok(Got::Tail(0, Vec::new(), None)),
        Answer::Status(status, _) if status == 429 || (status >= 500 && status != 501) => {
            Err(Refused(status))
        }
        Answer::Status(status, _) => Err(FetchError::Other(format!(
            "the server refused the end of the file (Range: {suffix}, {}) and its start \
             (Range: {range}, {}), so it cannot be read in ranges; download it first \
             (curl -L -o FILE URL) and compare the local copy",
            said_status(refused),
            said_status(status)
        ))),
    }
}

/// `HTTP 501 Not Implemented`.
fn said_status(status: u16) -> String {
    match reqwest::StatusCode::from_u16(status)
        .ok()
        .and_then(|s| s.canonical_reason())
    {
        Some(reason) => format!("HTTP {status} {reason}"),
        None => format!("HTTP {status}"),
    }
}

/// A server that does not do ranges sent the whole object: this response is
/// the download. It goes to disk as it comes, never whole into memory (a
/// 1 GB object aborted the process), with the temporary directory's room
/// checked first and as it grows, and never past the download's [`Cap`]: by
/// its Content-Length before a byte is written, and by the bytes that came
/// before each is written, for a body of no stated length can be endless
/// (it filled the temporary directory's disk).
async fn whole(
    response: reqwest::Response,
    spec: &str,
    heard: &Heard,
) -> std::result::Result<Got, FetchError> {
    let other = |e: Error| FetchError::Other(e.to_string());
    let mut cap = Cap::now().map_err(other)?;
    // What the cap has given this body: its stated length, taken whole up
    // front, then each piece past it.
    let mut claimed = 0u64;
    if let Some(len) = response.content_length() {
        cap.take(
            len,
            "download refused before it began: the server announces ",
            " (Content-Length)",
        )
        .map_err(FetchError::Other)?;
        claimed = len;
        room_for(len, spec).map_err(other)?;
    }
    let (temp, mut file) = temp_file("download").map_err(other)?;
    let claim = temp.claim().clone();
    claim.take_download(claimed, "it").map_err(other)?;
    let mut written = 0u64;
    let mut response = response;
    let result: std::result::Result<(), FetchError> = async {
        while let Some(chunk) = response.chunk().await.map_err(|e| {
            // A body cut off part-way is asked for again, as a part's is.
            stall_of(&e, true).unwrap_or_else(|| FetchError::Transient(said(&e)))
        })? {
            heard.now();
            let reached = written + chunk.len() as u64;
            if reached > claimed {
                cap.take(reached - claimed, "download stopped at ", "")
                    .map_err(FetchError::Other)?;
                claim
                    .take_downloaded(reached - claimed, "it")
                    .map_err(other)?;
                claimed = reached;
            }
            // The disk is shared with everything else that writes there:
            // what is kept free is checked as it fills.
            if reached >> 20 != written >> 20
                && let Some(why) = cap.overrun(reached)
            {
                return Err(FetchError::Other(why));
            }
            std::io::Write::write_all(&mut file, &chunk)
                .map_err(|e| other(temp_write_failed(e)))?;
            written = reached;
        }
        claim.written();
        Ok(())
    }
    .await;
    // An error drops the file with `temp`, and then what `cap` took for it.
    result?;
    cap.keep();
    Ok(Got::Whole(temp, written))
}

/// Whether the answer for the end of an object of `size` bytes, `len` bytes
/// said to be `span`, is that: its bytes are placed by their count, so a
/// body that ran past its range (or fell short of it) would put every byte
/// out of place. Asked for again if not.
fn the_end(span: &Range<u64>, size: u64, len: usize) -> std::result::Result<(), FetchError> {
    if span.end == size && span.end - span.start == len as u64 {
        return Ok(());
    }
    Err(FetchError::Transient(format!(
        "the end of the object came as {len} bytes for bytes {}-{} of {size}",
        span.start,
        span.end.saturating_sub(1)
    )))
}

/// A download's cap, held while it runs: what the downloads in flight in
/// this run may write to the temporary directory together, the room its
/// filesystem had when the first of them began, the run's own files not
/// counted, less the reserve (one [`super::ledger::Ledger`] for all, so A and
/// B read at once, or the parts of a prefix, stay within it together where
/// each alone had been checked against the same free space), and for each
/// download alone `COMPARA_MAX_DOWNLOAD`. A body of no stated length had no bound at all: an
/// endless one filled the disk, and the run and whatever else wrote there
/// then failed on "No space left on device".
struct Cap {
    /// `COMPARA_MAX_DOWNLOAD` as given, and in bytes.
    set: Option<(String, u64)>,
    /// What this download has taken.
    took: u64,
    /// Whether its file stays once it ends ([`Cap::keep`]).
    kept: bool,
}

/// `COMPARA_MAX_DOWNLOAD` in bytes (`512M`, `8G`, as `--memory` takes), if
/// it is set; an error if it is set to something else, rather than no cap.
fn max_download() -> Result<Option<(String, u64)>> {
    match std::env::var("COMPARA_MAX_DOWNLOAD") {
        Ok(v) if !v.trim().is_empty() => match crate::memory::parse_size(&v) {
            Some(n) => Ok(Some((v.trim().to_string(), n))),
            None => Err(Error::new(format!(
                "COMPARA_MAX_DOWNLOAD must be a size such as 512M or 8G, got: {v}"
            ))),
        },
        _ => Ok(None),
    }
}

impl Cap {
    /// The cap of a download starting now, held until it is dropped.
    fn now() -> Result<Cap> {
        let set = max_download()?;
        ledger().join(temp_disk);
        Ok(Cap {
            set,
            took: 0,
            kept: false,
        })
    }

    /// Ends a download whose file stays: what it took stays taken while
    /// others are in flight. One that ends any other way leaves no file, and
    /// what it took is given back: a body cut off and asked for again would
    /// count twice, and a run that fits be refused.
    fn keep(mut self) {
        self.kept = true;
    }

    /// Takes `n` bytes more for this download, or refuses them: the
    /// refusal says how far it got, with `before` and `after` around the
    /// size it would reach.
    fn take(&mut self, n: u64, before: &str, after: &str) -> std::result::Result<(), String> {
        let reached = self.took.saturating_add(n);
        if let Some((given, most)) = &self.set
            && reached > *most
        {
            let (said, cap) = sizes(reached, *most);
            let tmp = tmp_said(ledger().download_free());
            return Err(format!(
                "{before}{said}{after}, over the cap of {cap} set by \
                 COMPARA_MAX_DOWNLOAD={given} ({tmp}); raise COMPARA_MAX_DOWNLOAD, or download \
                 it first (curl -L -o FILE URL) and compare the local copy"
            ));
        }
        let mut shared = ledger();
        if !shared.take_download(n) {
            // What the other downloads in flight took.
            let others = shared.downloaded() - self.took;
            let (said, cap) = sizes(reached, shared.download_room());
            let tmp = tmp_said(shared.download_free());
            let with = if others > 0 {
                format!(
                    " with {} taken by this run's other downloads",
                    human(others)
                )
            } else {
                String::new()
            };
            return Err(format!(
                "{before}{said}{after}, over the cap of {cap}{with} ({tmp}); set TMPDIR to a \
                 larger disk, or COMPARA_MAX_DOWNLOAD to a lower cap"
            ));
        }
        self.took = reached;
        Ok(())
    }

    /// [`Cap::take`] for bytes a download is about to fetch, as an error
    /// that names `spec`.
    fn needs(&mut self, n: u64, spec: &str) -> Result<()> {
        self.take(n, "download refused before it began: it needs ", "")
            .map_err(|why| Error::new(format!("{spec}: {why}")))
    }

    /// The refusal of a download at `n` bytes where the temporary directory
    /// now has less free than the downloads in flight and this run's other
    /// files leave ([`super::ledger::Ledger::left_free`]): another program
    /// took the room the cap counted on.
    fn overrun(&self, n: u64) -> Option<String> {
        self.overrun_on(n, temp_disk)
    }

    /// [`Cap::overrun`] by what `disk` says is free, asked under the ledger's
    /// lock: a file of this run takes its bytes from the ledger before they are
    /// written, and is gone before it gives them back. What it wrote between
    /// two readings, each alone, was another program's.
    fn overrun_on(&self, n: u64, disk: impl FnOnce() -> Option<(u64, u64)>) -> Option<String> {
        let dir = std::env::temp_dir();
        let (now, kept) = {
            let ledger = ledger();
            (disk()?.0, ledger.left_free()?)
        };
        (now < kept).then(|| {
            format!(
                "download stopped at {}: TMPDIR {} has {} free, under the {} kept free (other \
                 writers are filling it); set TMPDIR to a larger disk, or COMPARA_MAX_DOWNLOAD \
                 to a lower cap",
                human(n),
                dir.display(),
                human(now),
                human(kept)
            )
        })
    }
}

impl Drop for Cap {
    fn drop(&mut self) {
        ledger().leave(if self.kept { 0 } else { self.took });
    }
}

/// `n` and a cap as a refusal shows them: with their bytes where they would
/// read the same.
fn sizes(n: u64, cap: u64) -> (String, String) {
    let (said, most) = (human(n), human(cap));
    if said == most {
        (
            format!("{said} ({n} bytes)"),
            format!("{most} ({cap} bytes)"),
        )
    } else {
        (said, most)
    }
}

/// The temporary directory, and its free space and reserve where known.
fn tmp_said(free: Option<(u64, u64)>) -> String {
    let dir = std::env::temp_dir();
    match free {
        Some((free, kept)) => format!(
            "TMPDIR {} had {} free, {} of it kept free",
            dir.display(),
            human(free),
            human(kept)
        ),
        None => format!("TMPDIR {}", dir.display()),
    }
}

/// Fetches `ranges` into `file` at their offsets, in parts, several at a time.
async fn fetch_ranges(
    reader: &Reader,
    file: &File,
    ranges: Vec<Range<u64>>,
    etag: Option<&str>,
    size: u64,
    spec: &str,
) -> Result<()> {
    let jobs = ranges
        .into_iter()
        .map(|range| Job {
            reader,
            range,
            shift: 0,
            etag,
            size,
            spec,
        })
        .collect();
    fetch_jobs(jobs, file, spec).await
}

/// A range of one object, written to the local file `shift` bytes further on
/// than it sits in the object, which is of the version its end was: that
/// answer's strong validator, if it had one, and size.
struct Job<'a> {
    reader: &'a Reader,
    range: Range<u64>,
    shift: u64,
    etag: Option<&'a str>,
    size: u64,
    spec: &'a str,
}

/// Bytes per ranged request: [`PART`], or `COMPARA_FETCH_PART`, so that a
/// small file can be read in many parts in a test; never under
/// [`MIN_PART`], for each part is a request and an entry held until the
/// transfer ends.
fn part_size() -> u64 {
    part_from(std::env::var("COMPARA_FETCH_PART").ok().as_deref())
}

/// [`part_size`] from the variable's value, if it has one.
fn part_from(value: Option<&str>) -> u64 {
    value
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map_or(PART, |n| n.max(MIN_PART))
}

/// The smallest part [`part_size`] takes: a 1 GiB file is then at most
/// 16,384 requests, where `COMPARA_FETCH_PART=1` would have been a billion.
const MIN_PART: u64 = 64 << 10;

/// How long a read waits for the server: [`READ_TIMEOUT`], or
/// `COMPARA_READ_TIMEOUT` seconds.
fn read_timeout() -> std::time::Duration {
    read_timeout_from(std::env::var("COMPARA_READ_TIMEOUT").ok().as_deref())
}

/// [`read_timeout`] from the variable's value, if it has a positive one; at
/// most a day, for a deadline past what a clock can count would panic.
fn read_timeout_from(value: Option<&str>) -> std::time::Duration {
    value
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|&secs| secs > 0.0)
        .map_or(READ_TIMEOUT, |secs| {
            std::time::Duration::from_secs_f64(secs.min(86_400.0))
        })
}

/// A stall, if that is what `e` is: the read timeout ran out waiting for an
/// answer, or, `answered`, for the next piece of one. A connection that could
/// not be made in time says so in its own words ([`said`]).
fn stall_of(e: &reqwest::Error, answered: bool) -> Option<FetchError> {
    (e.is_timeout() && !e.is_connect()).then_some(FetchError::Stalled { answered })
}

/// A store's error that is a stall, as [`stall_of`] tells one, wherever in
/// its chain the client's error is; `answered` when it came while reading an
/// answer (the store says so for a body it was reading).
fn store_stalled(e: &object_store::Error) -> Option<bool> {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(c) = cause {
        if let Some(r) = c.downcast_ref::<reqwest::Error>() {
            return (r.is_timeout() && !r.is_connect()).then(|| r.is_body() || r.is_decode());
        }
        cause = c.source();
    }
    None
}

/// A stall, said: what stalled, for how long, `tries`, and what to do.
fn stalled(answered: bool, tries: &str) -> String {
    let secs = read_timeout().as_secs_f64();
    let what = if answered {
        format!("the server stopped sending: nothing came for {secs} s")
    } else {
        format!("no answer from the server within {secs} s")
    };
    format!("{what} ({tries}); try again later, or wait longer with COMPARA_READ_TIMEOUT=<seconds>")
}

/// When a transfer last had a byte of an answer from its server.
struct Heard {
    start: Instant,
    /// Milliseconds after `start`.
    last: std::sync::atomic::AtomicU64,
}

impl Heard {
    fn new() -> Self {
        Heard {
            start: Instant::now(),
            last: Default::default(),
        }
    }

    fn now(&self) {
        self.last.fetch_max(
            self.start.elapsed().as_millis() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// Resolves, with what to say, once nothing has come for the silence
    /// budget, twice [`read_timeout`]: a stalled request and its next try.
    /// One request stalled while others are answered, or every request
    /// stalled once together, is asked again and gets through; a server
    /// that has stopped answering ends the transfer then, rather than after
    /// each request's every try in turn.
    async fn silence(&self) -> String {
        let budget = read_timeout() * 2;
        let tick = (read_timeout() / 8).clamp(
            std::time::Duration::from_millis(100),
            std::time::Duration::from_secs(1),
        );
        loop {
            tokio::time::sleep(tick).await;
            let last = std::time::Duration::from_millis(
                self.last.load(std::sync::atomic::Ordering::Relaxed),
            );
            if self.start.elapsed().saturating_sub(last) > budget {
                return format!(
                    "the server sent nothing for {} s on any request (each asked again after {} s); \
                     try again later, or wait longer with COMPARA_READ_TIMEOUT=<seconds>",
                    budget.as_secs_f64(),
                    read_timeout().as_secs_f64()
                );
            }
        }
    }
}

fn concurrency() -> usize {
    std::env::var("COMPARA_FETCH_CONCURRENCY")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(CONCURRENCY)
}

/// Threads one transfer's parts are read on at most. With two or more, the
/// calling thread writes what they read, as it did under tokio's multi-thread
/// runtime with four workers.
const LANES: usize = 4;

/// The most hyper grows a connection's read buffer to: its default
/// `max_buf_size`, 8 KB + 400 KB, which reqwest does not change.
const READ_BUFFER_MAX: u64 = 8192 + 4096 * 100;

/// A connection's own state besides its read buffer: over TLS, the session's
/// records in and out.
const CONNECTION_ROOM: u64 = 128 << 10;

/// What a ranged request for `len` bytes may come to hold, as a heap limit
/// counts it (`VmData`), beyond what its connection held before. hyper reads
/// into a buffer whose next growth doubles whenever a read fills it, up to
/// [`READ_BUFFER_MAX`], and grows it by allocating anew while a piece of the
/// last answer is still being written: up to three times the largest read,
/// which is no more than the part.
fn request_room(len: u64) -> u64 {
    3 * len.min(READ_BUFFER_MAX) + CONNECTION_ROOM
}

/// How many of `width` ranged requests of up to `len` bytes fit under the
/// heap limit at once, and the room for them, promised
/// ([`crate::memory::promise`]) until the transfer ends.
///
/// hyper grows a connection's read buffer with the allocator's abort on
/// failure, so under a heap limit (`ulimit -d`, or a container's) sixteen
/// requests in flight on each side took the last of it and ended the process
/// on signal 6, "memory allocation of 131072 bytes failed" or the like, at
/// every limit from 9 to 24 MB (a 20,000-row pair in 64 KB parts). So a
/// transfer keeps no more in flight than have [`request_room`] each besides
/// what is in use and what is promised to others: another transfer, and a
/// thread started meanwhile ([`crate::parallel`]) leaves it too. The room is
/// held for the whole transfer, not a request: a connection keeps its grown
/// buffer for the next request it carries, and what a request gives back the
/// allocator keeps, so what is in use does not come down between them. With
/// no room for one request, it waits for what others have promised, or with
/// nothing promised, is refused. Without a heap limit nothing is counted.
async fn room_for_requests(
    width: usize,
    len: u64,
) -> std::result::Result<(usize, crate::memory::Promise), String> {
    let room = request_room(len);
    loop {
        let fit = crate::memory::headroom().map_or(width as u64, |free| free / room);
        let n = fit.min(width as u64);
        if n > 0 {
            if let Ok(promise) = crate::memory::promise(n * room) {
                return Ok((n as usize, promise));
            }
            // Another promise came first: count again.
            continue;
        }
        match crate::memory::promise(room) {
            Ok(promise) => return Ok((1, promise)),
            Err(short) if short.promised == 0 => {
                return Err(format!(
                    "out of memory: a request needs about {} and {} of the {} this process \
                     may use is taken (a container limit or `ulimit -d`): raise it",
                    human(room),
                    human(short.used),
                    human(short.limit)
                ));
            }
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(2)).await,
        }
    }
}

/// A part of a job, owned, for whichever lane takes it.
struct Piece {
    reader: Reader,
    part: Range<u64>,
    shift: u64,
    etag: Option<String>,
    size: u64,
    spec: String,
}

/// What the lanes of one transfer share: the parts, the next one to take, the
/// bytes read, and, once one fails, its error and a stop for the others.
struct Lanes {
    pieces: Vec<Piece>,
    next: std::sync::atomic::AtomicUsize,
    done: std::sync::atomic::AtomicU64,
    failed: std::sync::atomic::AtomicBool,
    error: std::sync::Mutex<Option<Error>>,
    stop: std::sync::Mutex<Option<futures::channel::oneshot::Sender<()>>>,
    heard: Heard,
}

type Signal<T> = futures::future::Shared<futures::channel::oneshot::Receiver<T>>;

impl Lanes {
    /// The first failure is the transfer's; every lane stops at once.
    fn fail(&self, e: Error) {
        self.error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert(e);
        self.halt();
    }

    /// No lane takes a part any more, and none waits for one it has.
    fn halt(&self) {
        use std::sync::PoisonError;
        self.failed
            .store(true, std::sync::atomic::Ordering::Release);
        if let Some(stop) = self
            .stop
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = stop.send(());
        }
    }

    /// Takes parts until none are left, `width` in flight, until a lane fails.
    async fn run(&self, out: &Out<'_>, width: usize, stop: Signal<()>) {
        use std::sync::atomic::Ordering::{Acquire, Relaxed};
        let taken = std::iter::from_fn(|| {
            if self.failed.load(Acquire) {
                return None;
            }
            self.pieces.get(self.next.fetch_add(1, Relaxed))
        });
        let work = futures::stream::iter(taken)
            .map(|p| async move {
                fetch_part(
                    &p.reader,
                    out,
                    p.part.clone(),
                    p.shift,
                    p.etag.as_deref(),
                    p.size,
                    &self.heard,
                )
                .await
                .map_err(|e| e.into_error(&p.spec))?;
                self.done.fetch_add(p.part.end - p.part.start, Relaxed);
                Ok::<(), Error>(())
            })
            .buffer_unordered(width.max(1))
            .try_collect::<Vec<()>>();
        if let futures::future::Either::Left((Err(e), _)) =
            futures::future::select(std::pin::pin!(work), stop).await
        {
            self.fail(e);
        }
    }
}

/// The threads the lanes of one transfer run on, stopped and waited for when
/// it is over, however it ends: at its last part, or given up part way
/// ([`Stop`]).
struct Crew {
    lanes: Arc<Lanes>,
    end: Option<futures::channel::oneshot::Sender<()>>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Drop for Crew {
    fn drop(&mut self) {
        self.lanes.halt();
        // Dropped, it ends the wait of the lanes that are through.
        self.end = None;
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// Where a lane puts what it reads: in the file, or with the thread that
/// writes it.
enum Out<'a> {
    File(&'a File),
    Writer(futures::channel::mpsc::Sender<Wrote>),
}

/// What a lane hands the writer: bytes for a place in the file, or a part
/// that is all there ([`crate::memory::write_behind`]).
enum Wrote {
    Bytes(u64, bytes::Bytes),
    Part(u64, u64),
}

/// [`Out`] for one part in flight.
enum PartOut<'a> {
    File(&'a File),
    Writer(futures::channel::mpsc::Sender<Wrote>),
}

impl Out<'_> {
    fn part(&self) -> PartOut<'_> {
        match self {
            Out::File(file) => PartOut::File(file),
            Out::Writer(to) => PartOut::Writer(to.clone()),
        }
    }
}

impl PartOut<'_> {
    async fn put(&mut self, at: u64, bytes: bytes::Bytes) -> std::result::Result<(), FetchError> {
        use futures::SinkExt;
        match self {
            PartOut::File(file) => {
                write_at(file, &bytes, at).map_err(|e| FetchError::Other(e.to_string()))
            }
            // The writer stops only on its own failure, which is the error
            // the transfer reports.
            PartOut::Writer(to) => to
                .send(Wrote::Bytes(at, bytes))
                .await
                .map_err(|_| FetchError::Other("the file's writer stopped".into())),
        }
    }

    async fn written(&mut self, from: u64, len: u64) {
        use futures::SinkExt;
        match self {
            PartOut::File(file) => crate::memory::write_behind(file, from, len, None),
            PartOut::Writer(to) => {
                let _ = to.send(Wrote::Part(from, len)).await;
            }
        }
    }
}

/// Fetches every job into `file`, cut into parts of at most [`part_size`] bytes,
/// [`concurrency`] at a time across all of them: many small objects keep as
/// many requests in flight as one large one.
///
/// Where there are cores for them and the system gives them, up to [`LANES`]
/// threads read the parts, each taking the next as it has room and driving
/// its requests on a runtime of its own, and this thread writes what they
/// read: reading the responses runs on several cores, and the file has one
/// writer, as under tokio's multi-thread runtime. A thread the system refuses
/// is a lane fewer, never an error; with none, this thread reads and writes.
/// Every lane goes on driving its runtime until all are through, for its
/// connections may be serving another lane's requests.
async fn fetch_jobs(jobs: Vec<Job<'_>>, file: &File, label: &str) -> Result<()> {
    use futures::FutureExt;
    use std::sync::atomic::Ordering::Relaxed;
    let part = part_size();
    // Under a prefix of many objects, a list as long as theirs.
    let mut room = Small::new(FILES);
    let mut pieces: Vec<Piece> = Vec::new();
    for job in &jobs {
        let mut at = job.range.start;
        while at < job.range.end {
            let end = (at + part).min(job.range.end);
            let etag = job.etag.map_or(0, str::len);
            room.take(etag + job.spec.len())?;
            room.take(job.reader.length())?;
            let piece = Piece {
                reader: job.reader.clone(),
                part: at..end,
                shift: job.shift,
                etag: job.etag.map(str::to_string),
                size: job.size,
                spec: job.spec.to_string(),
            };
            alloc::push(&mut pieces, piece, FILES)?;
            at = end;
        }
    }
    let total: u64 = pieces.iter().map(|p| p.part.end - p.part.start).sum();
    let longest = pieces
        .iter()
        .map(|p| p.part.end - p.part.start)
        .max()
        .unwrap_or(0);
    let (width, _room) = room_for_requests(concurrency().min(pieces.len().max(1)), longest)
        .await
        .map_err(|e| Error::new(format!("{label}: {e}")))?;
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let lanes = LANES.min(cores).min(pieces.len()).min(width);
    let (stop_tx, stop_rx) = futures::channel::oneshot::channel::<()>();
    let stop = stop_rx.shared();
    let (go_tx, go_rx) = futures::channel::oneshot::channel::<usize>();
    let go = go_rx.shared();
    let (end_tx, end_rx) = futures::channel::oneshot::channel::<()>();
    let end = end_rx.shared();
    let (to_writer, mut writes) = futures::channel::mpsc::channel::<Wrote>(WRITES_QUEUED);
    let shared = Arc::new(Lanes {
        pieces,
        next: Default::default(),
        done: Default::default(),
        failed: Default::default(),
        error: Default::default(),
        stop: std::sync::Mutex::new(Some(stop_tx)),
        heard: Heard::new(),
    });
    let mut others = Vec::new();
    let mut crew = Crew {
        lanes: shared.clone(),
        end: Some(end_tx),
        threads: Vec::new(),
    };
    if lanes > 1 {
        for _ in 0..lanes {
            let (sent, result) = futures::channel::oneshot::channel::<()>();
            let (lane, stop, go, end) = (shared.clone(), stop.clone(), go.clone(), end.clone());
            let out = Out::Writer(to_writer.clone());
            let spawned = crate::parallel::spawn_named("compara-fetch", move || {
                let _quiet = QuietPipe::new();
                // A lane whose runtime cannot start takes no parts; the
                // others, or this thread, take them.
                if let Ok(rt) = runtime("download") {
                    rt.block_on(async {
                        if let Ok(width) = go.await {
                            lane.run(&out, width, stop).await;
                        }
                        drop(out);
                        let _ = sent.send(());
                        let _ = end.await;
                    });
                } else {
                    drop(out);
                    let _ = sent.send(());
                }
            });
            match spawned {
                Ok(thread) => {
                    crew.threads.push(thread);
                    others.push(result);
                }
                Err(_) => break,
            }
        }
    }
    drop(to_writer);
    let _ = go_tx.send(width.div_ceil(others.len().max(1)));
    let work = async {
        if !others.is_empty() {
            while let Some(wrote) = writes.next().await {
                match wrote {
                    Wrote::Bytes(at, bytes) => {
                        if let Err(e) = write_at(file, &bytes, at) {
                            shared.fail(Error::new(format!("{label}: {e}")));
                            break;
                        }
                        // A write that took long held the lanes up, not
                        // the server.
                        shared.heard.now();
                    }
                    Wrote::Part(from, len) => crate::memory::write_behind(file, from, len, None),
                }
            }
            drop(writes);
            for result in &mut others {
                if result.await.is_err() {
                    // The lane's thread ended without saying it was through:
                    // a panic, which its parts must not pass as fetched.
                    shared.fail(Error::new(format!(
                        "{label}: a download thread stopped before its parts were in"
                    )));
                }
            }
        }
        // What no lane took (none started, or none could run): here.
        shared.run(&Out::File(file), width, stop.clone()).await;
    };
    // A long download says how far it has got, every so often, so a log --
    // a CI job's, a pod's -- shows it moving.
    let started = Instant::now();
    let every = progress_every();
    let done = &shared.done;
    let ticker = async {
        if every <= 0.0 {
            return std::future::pending::<()>().await;
        }
        let mut every = tokio::time::interval(std::time::Duration::from_secs_f64(every));
        every.tick().await;
        loop {
            every.tick().await;
            let got = done.load(Relaxed);
            let secs = started.elapsed().as_secs_f64();
            crate::tell!(
                "{label}: {} of {} ({}%) in {secs:.0}s, {}/s",
                human(got),
                human(total),
                got * 100 / total.max(1),
                human((got as f64 / secs.max(1e-3)) as u64)
            );
        }
    };
    // A server that sends nothing on any request for the silence budget
    // ends the transfer, rather than each request's every try in turn.
    let quiet = async {
        let why = shared.heard.silence().await;
        shared.fail(Error::new(format!("{label}: {why}")));
        std::future::pending::<()>().await
    };
    futures::future::select(
        std::pin::pin!(work),
        std::pin::pin!(futures::future::join(ticker, quiet)),
    )
    .await;
    drop(crew);
    if let Some(e) = shared
        .error
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
    {
        return Err(e);
    }
    if done.load(Relaxed) != total {
        return Err(Error::new(format!(
            "{label}: {} of {} downloaded, and no error said why",
            human(done.load(Relaxed)),
            human(total)
        )));
    }
    Ok(())
}

/// Writes queued for the writer besides the one each lane and each part in
/// flight may have waiting: none. Responses come in pieces of up to a few
/// hundred KB; 16 more raised the peak RSS of reading 1 GiB from 25 to 32 MB
/// and left the time as it was (local, indicative).
const WRITES_QUEUED: usize = 0;

/// How often, in seconds, a transfer in progress says how far it has got
/// (`COMPARA_PROGRESS`; 0 for never).
const PROGRESS_EVERY_SECS: f64 = 10.0;

fn progress_every() -> f64 {
    std::env::var("COMPARA_PROGRESS")
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .unwrap_or(PROGRESS_EVERY_SECS)
}

/// One part, pinned to the version of the object the first request saw (its
/// `etag`, its `size`): a part of a later version fails rather than lands
/// beside parts of the earlier one, whether the server refuses it on the
/// `If-Match` asked or sends it under its own validator or size. A plain HTTP
/// part that fails in transit or with a 5xx or 429 is tried again, three
/// times, a little later each time, and so is any part that runs past its
/// range or ends short of it; object_store asks again itself after its own
/// failures.
async fn fetch_part(
    reader: &Reader,
    out: &Out<'_>,
    part: Range<u64>,
    shift: u64,
    etag: Option<&str>,
    size: u64,
    heard: &Heard,
) -> std::result::Result<(), FetchError> {
    let mut attempt = 0u32;
    loop {
        let result = fetch_part_once(reader, out, part.clone(), shift, etag, size, heard).await;
        // A store's own failures come back as Other, asked again already.
        let retryable = matches!(
            &result,
            Err(FetchError::Transient(_) | FetchError::Stalled { .. })
        );
        if !retryable || attempt >= 3 {
            return result.map_err(|e| gave_up(e, attempt));
        }
        attempt += 1;
        tokio::time::sleep(std::time::Duration::from_millis(250 << attempt)).await;
    }
}

async fn fetch_part_once(
    reader: &Reader,
    out: &Out<'_>,
    part: Range<u64>,
    shift: u64,
    etag: Option<&str>,
    size: u64,
    heard: &Heard,
) -> std::result::Result<(), FetchError> {
    let mut at = part.start;
    let mut to = out.part();
    match reader {
        Reader::Store(store, path) => {
            let got = store
                .get_opts(
                    path,
                    GetOptions {
                        range: Some(GetRange::Bounded(part.clone())),
                        if_match: etag.map(str::to_string),
                        ..Default::default()
                    },
                )
                .await?;
            // A store that does not check If-Match still says what it sent.
            if got.meta.size != size || other_version(etag, got.meta.e_tag.as_deref()) {
                return Err(FetchError::Other(changed()));
            }
            let mut stream = got.into_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                heard.now();
                let len = chunk.len() as u64;
                if at + len > part.end {
                    return Err(FetchError::Transient("a range ran past its end".into()));
                }
                to.put(at + shift, chunk).await?;
                at += len;
            }
        }
        Reader::Http(client, url) => {
            let landed = landed(url);
            let mut request = client.get(landed.as_deref().unwrap_or(url)).header(
                reqwest::header::RANGE,
                format!("bytes={}-{}", part.start, part.end - 1),
            );
            if let Some(tag) = etag {
                request = request.header(reqwest::header::IF_MATCH, tag);
            }
            let response = request.send().await.map_err(|e| {
                stall_of(&e, false).unwrap_or_else(|| FetchError::Transient(said(&e)))
            })?;
            let status = response.status();
            // Where it was sent on to refuses it now (a signed URL that has
            // expired): the URL itself again, redirect and all.
            if landed.is_some() && status.is_client_error() && status.as_u16() != 412 {
                forget_landing(url);
                return Err(FetchError::Transient(format!(
                    "HTTP {status} where the URL had been sent on to"
                )));
            }
            if status == reqwest::StatusCode::PRECONDITION_FAILED {
                return Err(FetchError::Other(changed()));
            }
            if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                return Err(FetchError::Transient(format!("HTTP {status}")));
            }
            if status != reqwest::StatusCode::PARTIAL_CONTENT {
                return Err(if status.is_success() {
                    FetchError::Other(format!(
                        "HTTP {status} to a range request: the server stopped honouring ranges"
                    ))
                } else {
                    Refused(status.as_u16())
                });
            }
            // A server that does not check If-Match still says what it sent:
            // its validator, and the object's size after the range.
            let header = |name| {
                response
                    .headers()
                    .get(name)
                    .and_then(|v: &reqwest::header::HeaderValue| v.to_str().ok())
            };
            let range = header(reqwest::header::CONTENT_RANGE).map(content_range);
            if other_version(etag, header(reqwest::header::ETAG))
                || matches!(range, Some(Some((_, Some(total)))) if total != size)
            {
                return Err(FetchError::Other(changed()));
            }
            match range {
                Some(Some((span, _))) if span == part => {}
                // No Content-Range: the length is checked as it comes.
                None => {}
                _ => {
                    return Err(FetchError::Transient(format!(
                        "the answer to bytes {}-{} was {}",
                        part.start,
                        part.end - 1,
                        header(reqwest::header::CONTENT_RANGE).unwrap_or("unreadable")
                    )));
                }
            }
            let mut stream = response.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|e| {
                    stall_of(&e, true).unwrap_or_else(|| FetchError::Transient(said(&e)))
                })?;
                heard.now();
                let len = chunk.len() as u64;
                if at + len > part.end {
                    return Err(FetchError::Transient("a range ran past its end".into()));
                }
                to.put(at + shift, chunk).await?;
                at += len;
            }
        }
    }
    to.written(part.start + shift, at - part.start).await;
    if at != part.end {
        return Err(FetchError::Transient(format!(
            "a range ended early: {} of {} bytes",
            at - part.start,
            part.end - part.start
        )));
    }
    Ok(())
}

/// Whether an answer's validator, `answered`, says it is of another version
/// of the object than `etag`, the end's: compared by the tag, for a weak one
/// (`W/"…"`) names a version too, on either side (a store's tag is taken as
/// it comes). Without both there is nothing to compare.
fn other_version(etag: Option<&str>, answered: Option<&str>) -> bool {
    fn tag(t: &str) -> &str {
        t.trim().trim_start_matches("W/")
    }
    match (etag, answered) {
        (Some(want), Some(got)) => tag(got) != tag(want),
        _ => false,
    }
}

/// A Content-Range header, `bytes <first>-<last>/<size>`: the bytes it holds,
/// and the object's size unless `*`; None if it is not one.
fn content_range(value: &str) -> Option<(Range<u64>, Option<u64>)> {
    let (unit, rest) = value.trim().split_once(' ')?;
    let (span, total) = rest.trim().split_once('/')?;
    let (first, last) = span.split_once('-')?;
    let (first, end) = (
        first.parse::<u64>().ok()?,
        last.parse::<u64>().ok()?.checked_add(1)?,
    );
    let total = match total {
        "*" => None,
        t => Some(t.parse::<u64>().ok()?),
    };
    (unit.eq_ignore_ascii_case("bytes") && first < end).then_some((first..end, total))
}

/// The error a request ends with after `attempt` retries: no longer worth
/// another try.
fn gave_up(e: FetchError, attempt: u32) -> FetchError {
    let tries = match attempt {
        0 => "1 try".to_string(),
        n => format!("{} tries", n + 1),
    };
    match e {
        FetchError::Transient(m) => FetchError::Other(format!("{m} ({tries}); try again later")),
        FetchError::Stalled { answered } => FetchError::Other(stalled(answered, &tries)),
        e => e,
    }
}

fn changed() -> String {
    "the object changed while it was being read; run the comparison again".to_string()
}

/// Sorted, merged where they touch or nearly do, and cut at `limit` (what is
/// already held past it).
///
/// In place: a footer names a range for each column of each row group.
fn coalesce(mut ranges: Vec<Range<u64>>, limit: u64) -> Vec<Range<u64>> {
    for r in &mut ranges {
        *r = r.start.min(limit)..r.end.min(limit);
    }
    ranges.retain(|r| r.start < r.end);
    ranges.sort_unstable_by_key(|r| r.start);
    ranges.dedup_by(|r, last| {
        let near = r.start <= last.end.saturating_add(GAP);
        if near {
            last.end = last.end.max(r.end);
        }
        near
    });
    ranges
}

/// Whether a refused `https://` URL names a bucket or account to sign for.
fn signable(url: &url::Url) -> bool {
    let host = url.host_str().unwrap_or("");
    url.query().is_none()
        && (host.ends_with(".amazonaws.com")
            || host.ends_with(".blob.core.windows.net")
            || host.ends_with(".dfs.core.windows.net")
            || host.ends_with(".r2.cloudflarestorage.com"))
}

/// Cloud metadata services (where a machine's credentials come from) answer
/// at link-local addresses: 169.254.169.254, fe80::/10, AWS's fd00:ec2::254.
/// An `http(s)://` table that is there, by its address, its name or a
/// redirect, is refused unless `COMPARA_ALLOW_LINK_LOCAL=1`.
fn metadata_address(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => v4.is_link_local(),
        std::net::IpAddr::V6(v6) => {
            (v6.segments()[0] & 0xffc0) == 0xfe80
                || v6 == std::net::Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254)
                || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_link_local())
        }
    }
}

fn link_local_allowed() -> bool {
    std::env::var("COMPARA_ALLOW_LINK_LOCAL").is_ok_and(|v| v.trim() == "1")
}

/// The refusal for a URL whose host is a metadata address, if it is one.
fn metadata_url(url: &url::Url) -> Option<String> {
    metadata_url_via(url, proxy_from_env().is_some())
}

/// [`metadata_url`], `proxied` or not. Through a proxy the proxy looks the
/// name up, past [`NoMetadata`], so the name is looked up here too: one that
/// leads to a metadata address, or a metadata service's own name, is refused
/// before anything is sent. A name only the proxy can look up passes.
fn metadata_url_via(url: &url::Url, proxied: bool) -> Option<String> {
    let refused = || {
        format!(
            "{url}: a link-local address (a cloud metadata service) is not read; \
             COMPARA_ALLOW_LINK_LOCAL=1 allows it"
        )
    };
    let ip = match url.host()? {
        url::Host::Ipv4(v4) => std::net::IpAddr::V4(v4),
        url::Host::Ipv6(v6) => std::net::IpAddr::V6(v6),
        url::Host::Domain(name) if proxied => {
            use std::net::ToSocketAddrs;
            let name = name.trim_end_matches('.').to_ascii_lowercase();
            let known = matches!(
                name.as_str(),
                "metadata.google.internal"
                    | "metadata.goog"
                    | "instance-data"
                    | "instance-data.ec2.internal"
            );
            let port = url.port_or_known_default().unwrap_or(80);
            let leads = (name.as_str(), port)
                .to_socket_addrs()
                .is_ok_and(|mut found| found.any(|a| metadata_address(a.ip())));
            return (known || leads).then(refused);
        }
        url::Host::Domain(_) => return None,
    };
    metadata_address(ip).then(refused)
}

/// Name resolution that leaves out metadata addresses (see [`metadata_address`]).
struct NoMetadata;

/// Name resolution as the system does it, by [`look_up`] all the same: the
/// client's own resolver asks tokio's blocking pool for a thread, and tokio
/// panics when the system refuses one.
struct System;

impl reqwest::dns::Resolve for System {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        Box::pin(async move {
            let found = look_up(host).await?;
            Ok(Box::new(found.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

impl reqwest::dns::Resolve for NoMetadata {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        Box::pin(async move {
            let found = look_up(host.clone()).await?;
            let kept: Vec<_> = found
                .into_iter()
                .filter(|a| !metadata_address(a.ip()))
                .collect();
            if kept.is_empty() {
                return Err(format!(
                    "{host} is a link-local address (a cloud metadata service), which is not read; \
                     COMPARA_ALLOW_LINK_LOCAL=1 allows it"
                )
                .into());
            }
            Ok(Box::new(kept.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// Whether an error's text (lower case) says the connection was refused:
/// "connection refused" on Unix, "... actively refused it" on Windows.
fn refused(lower: &str) -> bool {
    lower.contains("connection refused") || lower.contains("actively refused")
}

/// Whether one of `e`'s causes is an operating-system error of `kind`. The
/// kind is the same on every system and in every language, where the text is
/// not: Windows words its errors in the language it is set up in, so a German
/// one refuses a connection without the English words [`refused`] reads.
fn caused_by(e: &reqwest::Error, kind: std::io::ErrorKind) -> bool {
    let mut cause = std::error::Error::source(e);
    while let Some(c) = cause {
        if c.downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == kind)
        {
            return true;
        }
        cause = c.source();
    }
    false
}

/// An HTTP error in plain words, with what caused it (a refused redirect
/// says why only there).
///
/// The client's own text repeats the URL the caller already names (`error
/// sending request for url (…)`), wraps the cause in its layers (`client error
/// (Connect): tcp connect error: …`) and ends in an OS error number. A
/// connection that failed says which way it failed instead, and that a proxy
/// is set when one is: through a dead proxy every host looks unreachable.
fn said(e: &reqwest::Error) -> String {
    // The URL it names is the one the request went to: after a redirect, a
    // signed one. Taken out whole, whatever it holds; `plain` then finds no
    // `for url (` to cut at its first `)`, which a query string can hold.
    let mut text = e.to_string();
    if let Some(url) = e.url() {
        text = text.replacen(&format!(" for url ({url})"), "", 1);
    }
    let mut cause = std::error::Error::source(e);
    while let Some(c) = cause {
        let more = c.to_string();
        if !text.contains(&more) {
            text = format!("{text}: {more}");
        }
        cause = c.source();
    }
    let lower = text.to_ascii_lowercase();
    let why = if [
        "dns error",
        "failed to lookup",
        "name or service not known",
        "nodename nor servname",
        "no such host",
    ]
    .iter()
    .any(|m| lower.contains(m))
    {
        Some("the host name does not resolve")
    } else if refused(&lower) || caused_by(e, std::io::ErrorKind::ConnectionRefused) {
        Some("connection refused (nothing answers on that port)")
    } else if e.is_connect()
        && (e.is_timeout()
            || lower.contains("timed out")
            || caused_by(e, std::io::ErrorKind::TimedOut))
    {
        Some("no answer within 30 s")
    } else if e.is_connect() && (lower.contains("certificate") || lower.contains("tls")) {
        Some("the TLS handshake failed (a certificate this system doesn't trust?)")
    } else {
        None
    };
    let proxy = proxy_from_env()
        .map(|p| format!(" (a proxy is set: {p})"))
        .unwrap_or_default();
    match why {
        Some(why) => format!("cannot connect: {why}{proxy}"),
        None => plain(&text),
    }
}

/// `text` without the URL the caller already names and the OS error number.
fn plain(text: &str) -> String {
    let mut out = text.to_string();
    if let Some(at) = out.find(" for url (")
        && let Some(len) = out[at..].find(')')
    {
        out.replace_range(at..at + len + 1, "");
    }
    while let Some(at) = out.find(" (os error ") {
        let Some(len) = out[at..].find(')') else {
            break;
        };
        out.replace_range(at..at + len + 1, "");
    }
    out
}

/// A client to read with, over HTTP/1.1, which waits [`read_timeout`] for
/// the server's answer and then for each piece of it, or to upload with,
/// which does not: that wait runs from the request's first byte to its
/// answer, and a large body takes longer than that to send. An upload is
/// watched instead ([`Sent`]), and sets no TCP_USER_TIMEOUT: the client's own
/// 30 s ends a connection whose server has kept its receive window shut that
/// long in all, reading or not -- one reading 1 KB a second was cut off at
/// 30 s, and with 90 and 150 s at 91 and 151 s, its window opening on the way
/// (Linux 6.18, loopback; local, indicative).
fn http_client(reading: bool) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .user_agent(concat!("compara/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(std::time::Duration::from_secs(30));
    if reading {
        builder = builder.read_timeout(read_timeout());
        // Reads in parts go over HTTP/1.1, a connection each, as
        // object_store's stores do: over one HTTP/2 connection every part's
        // TLS and framing ran on the thread that opened it, which also
        // writes the file, and its streams handed each piece across threads
        // twice. 1 GiB from an h2 server over loopback: 2.2 s of CPU and
        // 3.7 s against 1.1 s and 2.1 s (local, indicative).
        builder = builder.http1_only();
    } else {
        #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
        {
            builder = builder.tcp_user_timeout(None);
        }
    }
    if link_local_allowed() {
        builder = builder.dns_resolver(Arc::new(System));
    } else {
        builder =
            builder
                .dns_resolver(Arc::new(NoMetadata))
                .redirect(reqwest::redirect::Policy::custom(|attempt| {
                    if attempt.previous().len() >= 10 {
                        return attempt.error("more than 10 redirects");
                    }
                    match metadata_url(attempt.url()) {
                        Some(why) => attempt.error(why),
                        None => attempt.follow(),
                    }
                }));
    }
    if let Some(proxy) = proxy_from_env() {
        builder = builder.proxy(
            reqwest::Proxy::all(&proxy)
                .map_err(|e| Error::new(format!("HTTPS_PROXY={proxy}: {e}")))?
                .no_proxy(reqwest::NoProxy::from_env()),
        );
    }
    builder
        .build()
        .map_err(|e| Error::new(format!("cannot start an HTTP client: {e}")))
}

fn proxy_from_env() -> Option<String> {
    [
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
        "HTTP_PROXY",
        "http_proxy",
    ]
    .iter()
    .find_map(|k| std::env::var(k).ok().filter(|v| !v.trim().is_empty()))
}

/// Whether plain `http://` is allowed for this cloud: its endpoint is one (an
/// emulator, a MinIO), or `<PREFIX>_ALLOW_HTTP` says so -- which object_store
/// reads from the environment itself, into options replaced here.
fn allow_http(prefix: &str, endpoints: &[&str]) -> bool {
    std::env::var(format!("{prefix}_ALLOW_HTTP"))
        .is_ok_and(|v| v.trim().eq_ignore_ascii_case("true"))
        || endpoints
            .iter()
            .any(|k| std::env::var(k).is_ok_and(|v| v.trim().starts_with("http://")))
}

/// A store's client: for `reading`, one that waits [`read_timeout`] for each
/// read, the store asking again as it does after any failure, and sets no
/// limit on a whole request, which a slow link that keeps moving would pass;
/// for uploading, one whose requests have five minutes each (see
/// [`http_client`]).
fn client_options(reading: bool) -> object_store::ClientOptions {
    let mut options =
        object_store::ClientOptions::new().with_connect_timeout(std::time::Duration::from_secs(30));
    options = if reading {
        options
            .with_timeout_disabled()
            .with_read_timeout(read_timeout())
    } else {
        // A request carries up to 32 MB (a part, or a small file whole); on
        // a slow link that is not quick, and the default request timeout
        // would cut it off.
        options.with_timeout(std::time::Duration::from_secs(300))
    };
    if let Some(proxy) = proxy_from_env() {
        options = options.with_proxy_url(proxy);
        if let Some(excludes) = ["NO_PROXY", "no_proxy"]
            .iter()
            .find_map(|k| std::env::var(k).ok())
        {
            options = options.with_proxy_excludes(excludes);
        }
    }
    // The store's own resolver hands each lookup to tokio's blocking pool,
    // which panics when the system refuses it a thread.
    options.with_dns_resolver(Arc::new(StoreLookUp))
}

/// A store's HTTP client: object_store's own, except that a 501 is final.
/// The store asks again after any 5xx, up to ten times over three minutes,
/// and a 501 says the server does not do what was asked -- Fastly answers a
/// suffix range (`bytes=-n`) so -- which no later try changes. The 501 comes
/// back as an error the store does not retry, [`NotImplemented`], which
/// [`not_implemented`] finds.
#[derive(Debug)]
struct FinalNotImplemented;

impl object_store::client::HttpConnector for FinalNotImplemented {
    fn connect(
        &self,
        options: &object_store::ClientOptions,
    ) -> object_store::Result<object_store::client::HttpClient> {
        let inner = object_store::client::ReqwestConnector::default().connect(options)?;
        Ok(object_store::client::HttpClient::new(NotAskedAgain(inner)))
    }
}

#[derive(Debug)]
struct NotAskedAgain(object_store::client::HttpClient);

type Answered =
    std::result::Result<object_store::client::HttpResponse, object_store::client::HttpError>;

impl object_store::client::HttpService for NotAskedAgain {
    fn call<'a, 'b>(
        &'a self,
        request: object_store::client::HttpRequest,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Answered> + Send + 'b>>
    where
        'a: 'b,
        Self: 'b,
    {
        Box::pin(async move {
            let response = self.0.execute(request).await?;
            if response.status() == reqwest::StatusCode::NOT_IMPLEMENTED {
                return Err(object_store::client::HttpError::new(
                    object_store::client::HttpErrorKind::Unknown,
                    NotImplemented,
                ));
            }
            Ok(response)
        })
    }
}

/// A store's request answered 501 ([`FinalNotImplemented`]).
#[derive(Debug)]
struct NotImplemented;

impl std::fmt::Display for NotImplemented {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&said_status(501))
    }
}

impl std::error::Error for NotImplemented {}

/// Whether a store's request was answered 501 ([`FinalNotImplemented`]).
fn not_implemented(e: &object_store::Error) -> bool {
    let mut source = std::error::Error::source(e);
    while let Some(s) = source {
        if s.is::<NotImplemented>() {
            return true;
        }
        source = s.source();
    }
    false
}

/// A store's name resolution: [`look_up`], with the addresses shuffled as the
/// store's own resolver shuffles them, so that parts spread over a service's
/// addresses rather than all going to the first.
#[derive(Debug)]
struct StoreLookUp;

impl object_store::client::DnsResolver for StoreLookUp {
    fn resolve(&self, host: &str) -> object_store::client::DnsFuture {
        let host = host.to_string();
        Box::pin(async move {
            let mut found: Vec<_> = look_up(host).await?.into_iter().map(|a| a.ip()).collect();
            shuffle(&mut found);
            Ok(found)
        })
    }
}

/// `items` in a random order (Fisher-Yates, from a seed the standard
/// library's hasher draws at random for each call).
fn shuffle<T>(items: &mut [T]) {
    use std::hash::{BuildHasher, Hasher};
    let mut seed = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
        | 1;
    for i in (1..items.len()).rev() {
        // xorshift64
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        items.swap(i, (seed % (i as u64 + 1)) as usize);
    }
}

/// A signed store for the URL's cloud, configured from the environment, to
/// read from.
async fn store_for(spec: &str, url: &url::Url) -> Result<Reader> {
    store_signed(spec, url, true, true).await
}

/// Whether a store error is the absence of credentials, the one an unsigned
/// request to a public bucket gets past.
fn no_credentials(message: &str) -> bool {
    message.contains(NO_CREDENTIALS)
}

/// A store as [`store_for`] builds it, or with `signed` false one that sends
/// its requests unsigned: a public bucket's, read with no credentials at all;
/// `reading` or written to ([`client_options`]).
async fn store_signed(spec: &str, url: &url::Url, signed: bool, reading: bool) -> Result<Reader> {
    let (scheme, path) = object_store::ObjectStoreScheme::parse(url)
        .map_err(|e| Error::new(format!("{spec}: {e}")))?;
    let fail = |e: object_store::Error| Error::new(format!("{spec}: {}", explain(&e.to_string())));
    let store: Arc<dyn ObjectStore> = match scheme {
        object_store::ObjectStoreScheme::AmazonS3 => {
            let mut b = object_store::aws::AmazonS3Builder::from_env()
                .with_url(spec)
                .with_client_options(client_options(reading));
            for (key, value) in aws_profile() {
                b = b.with_config(*key, value);
            }
            let endpoint = std::env::var("AWS_ENDPOINT_URL")
                .or_else(|_| std::env::var("AWS_ENDPOINT"))
                .ok();
            if endpoint
                .as_deref()
                .is_some_and(|e| e.starts_with("http://"))
                || allow_http("AWS", &[])
            {
                b = b.with_allow_http(true);
            }
            let has_region = ["AWS_REGION", "AWS_DEFAULT_REGION"]
                .iter()
                .any(|k| std::env::var(k).is_ok_and(|v| !v.is_empty()))
                || aws_profile()
                    .iter()
                    .any(|(k, _)| *k == object_store::aws::AmazonS3ConfigKey::Region);
            if !has_region
                && endpoint.is_none()
                && let Some(bucket) = url.host_str()
                && (scheme_is(url, "s3") || scheme_is(url, "s3a"))
            {
                // The bucket says where it is; a request to the wrong region
                // comes back as a redirect object_store does not follow.
                if let Ok(region) =
                    object_store::aws::resolve_bucket_region(bucket, &client_options(reading)).await
                {
                    b = b.with_region(region);
                }
            }
            if !signed {
                b = b.with_skip_signature(true);
            }
            Arc::new(
                b.with_http_connector(FinalNotImplemented)
                    .build()
                    .map_err(fail)?,
            )
        }
        object_store::ObjectStoreScheme::GoogleCloudStorage => {
            let mut b = object_store::gcp::GoogleCloudStorageBuilder::from_env()
                .with_url(spec)
                .with_client_options(
                    client_options(reading)
                        .with_allow_http(allow_http("GOOGLE", &["GOOGLE_BASE_URL"])),
                );
            if !signed {
                b = b.with_skip_signature(true);
            }
            Arc::new(
                b.with_http_connector(FinalNotImplemented)
                    .build()
                    .map_err(fail)?,
            )
        }
        object_store::ObjectStoreScheme::MicrosoftAzure => {
            let mut b = object_store::azure::MicrosoftAzureBuilder::from_env()
                .with_url(spec)
                .with_client_options(client_options(reading).with_allow_http(allow_http(
                    "AZURE",
                    &[
                        "AZURE_STORAGE_ENDPOINT",
                        "AZURE_ENDPOINT",
                        "AZURE_STORAGE_EMULATOR_HOST",
                    ],
                )));
            if !signed {
                b = b.with_skip_signature(true);
            } else if azure_cli_only() {
                // Signed in with `az login` and nothing else: the CLI's token,
                // as the Azure tools use it, rather than a managed identity
                // this machine does not have.
                b = b.with_use_azure_cli(true);
            }
            Arc::new(
                b.with_http_connector(FinalNotImplemented)
                    .build()
                    .map_err(fail)?,
            )
        }
        other => {
            return Err(Error::new(format!(
                "{spec}: {other:?} URLs are not read here"
            )));
        }
    };
    Ok(Reader::Store(store, path))
}

/// Where each cloud's credentials would come from here, by what is set and
/// on disk -- nothing is fetched or run, and no secret is shown: for `compara
/// env`, to say why a pod can or cannot read a bucket.
pub(super) fn credential_sources() -> Vec<(&'static str, String)> {
    let set = |k: &str| std::env::var_os(k).is_some_and(|v| !v.is_empty());
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from);
    let aws = if set("AWS_ACCESS_KEY_ID") {
        "keys in the environment".to_string()
    } else if set("AWS_WEB_IDENTITY_TOKEN_FILE") {
        "web identity (an EKS service account's role)".to_string()
    } else if set("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
        || set("AWS_CONTAINER_CREDENTIALS_FULL_URI")
    {
        "the container's role (ECS, EKS Pod Identity)".to_string()
    } else {
        let profile = aws_profile_name();
        let files = ["credentials", "config"].iter().any(|f| {
            home.as_ref()
                .is_some_and(|h| h.join(".aws").join(f).is_file())
        }) || set("AWS_SHARED_CREDENTIALS_FILE")
            || set("AWS_CONFIG_FILE");
        if files {
            format!("the profile `{profile}` in ~/.aws, or instance metadata")
        } else {
            "instance metadata, if this is an EC2 instance; else none (public buckets \
             are read unsigned)"
                .to_string()
        }
    };
    let gcs = if set("GOOGLE_APPLICATION_CREDENTIALS") || set("GOOGLE_SERVICE_ACCOUNT") {
        "a service account file".to_string()
    } else if home.as_ref().is_some_and(|h| {
        h.join(".config/gcloud/application_default_credentials.json")
            .is_file()
    }) {
        "application default credentials (gcloud auth application-default login)".to_string()
    } else {
        "the metadata server, if this runs on Google Cloud; else none".to_string()
    };
    let azure = if set("AZURE_STORAGE_ACCOUNT_KEY") || set("AZURE_STORAGE_ACCESS_KEY") {
        "an account key".to_string()
    } else if set("AZURE_STORAGE_SAS_KEY") || set("AZURE_STORAGE_SAS_TOKEN") {
        "a SAS token".to_string()
    } else if set("AZURE_CLIENT_SECRET") {
        "a service principal's secret".to_string()
    } else if set("AZURE_FEDERATED_TOKEN_FILE") {
        "workload identity".to_string()
    } else if set("AZURE_STORAGE_USE_EMULATOR") {
        "the emulator (Azurite)".to_string()
    } else if azure_cli_only() {
        "the Azure CLI's sign-in (az login)".to_string()
    } else {
        "managed identity, if this runs on Azure; else none".to_string()
    };
    vec![("s3", aws), ("gs", gcs), ("az", azure)]
}

/// Whether the only Azure credentials here are an Azure CLI sign-in: no key,
/// SAS, secret, token or identity endpoint in the environment, and `az` on
/// the PATH with a profile in `~/.azure`.
fn azure_cli_only() -> bool {
    let configured = [
        "AZURE_STORAGE_ACCOUNT_KEY",
        "AZURE_STORAGE_ACCESS_KEY",
        "AZURE_STORAGE_KEY",
        "AZURE_STORAGE_SAS_KEY",
        "AZURE_STORAGE_SAS_TOKEN",
        "AZURE_STORAGE_TOKEN",
        "AZURE_CLIENT_SECRET",
        "AZURE_FEDERATED_TOKEN_FILE",
        "AZURE_STORAGE_USE_EMULATOR",
        "AZURE_USE_AZURE_CLI",
        "AZURE_SKIP_SIGNATURE",
        "IDENTITY_ENDPOINT",
        "MSI_ENDPOINT",
    ]
    .iter()
    .any(|k| std::env::var_os(k).is_some());
    if configured {
        return false;
    }
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    let signed_in = std::env::var_os("AZURE_CONFIG_DIR")
        .map(PathBuf::from)
        .or_else(|| home.map(|h| PathBuf::from(h).join(".azure")))
        .is_some_and(|d| d.join("azureProfile.json").is_file());
    let names: &[&str] = if cfg!(windows) {
        &["az.cmd", "az.exe"]
    } else {
        &["az"]
    };
    signed_in
        && std::env::var_os("PATH").is_some_and(|paths| {
            std::env::split_paths(&paths).any(|d| names.iter().any(|n| d.join(n).is_file()))
        })
}

fn scheme_is(url: &url::Url, scheme: &str) -> bool {
    url.scheme().eq_ignore_ascii_case(scheme)
}

/// Keys, token and region from the shared files, as the AWS CLI reads them,
/// when the environment has no keys of its own. `AWS_PROFILE` (or
/// `AWS_DEFAULT_PROFILE`) names the profile, `default` by default. Static keys
/// are read from `~/.aws/credentials`; a profile that only points elsewhere
/// -- `credential_process`, SSO, a role to assume -- is asked for keys the way
/// the SDKs ask: its `credential_process` run, or else the AWS CLI's
/// `aws configure export-credentials`, which resolves all of them. Read once.
fn aws_profile() -> &'static [(object_store::aws::AmazonS3ConfigKey, String)] {
    static PROFILE: std::sync::OnceLock<Vec<(object_store::aws::AmazonS3ConfigKey, String)>> =
        std::sync::OnceLock::new();
    PROFILE.get_or_init(read_aws_profile)
}

fn aws_profile_name() -> String {
    std::env::var("AWS_PROFILE")
        .or_else(|_| std::env::var("AWS_DEFAULT_PROFILE"))
        .ok()
        .filter(|p| !p.trim().is_empty())
        .unwrap_or_else(|| "default".into())
}

fn read_aws_profile() -> Vec<(object_store::aws::AmazonS3ConfigKey, String)> {
    use object_store::aws::AmazonS3ConfigKey as K;
    if std::env::var("AWS_ACCESS_KEY_ID").is_ok() {
        return Vec::new();
    }
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    let profile = aws_profile_name();
    let file = |var: &str, name: &str| -> Option<String> {
        let path = std::env::var_os(var).map(PathBuf::from).or_else(|| {
            home.as_ref()
                .map(|h| PathBuf::from(h).join(".aws").join(name))
        })?;
        std::fs::read_to_string(path).ok()
    };
    let credentials = file("AWS_SHARED_CREDENTIALS_FILE", "credentials")
        .map(|t| ini_section(&t, &profile))
        .unwrap_or_default();
    let config = file("AWS_CONFIG_FILE", "config")
        .map(|t| {
            let name = if profile == "default" {
                "default".to_string()
            } else {
                format!("profile {profile}")
            };
            ini_section(&t, &name)
        })
        .unwrap_or_default();
    let get = |k: &str| {
        credentials
            .iter()
            .chain(&config)
            .find(|(name, _)| name == k)
            .map(|(_, v)| v.clone())
    };
    let mut out = Vec::new();
    for (name, key) in [
        ("aws_access_key_id", K::AccessKeyId),
        ("aws_secret_access_key", K::SecretAccessKey),
        ("aws_session_token", K::Token),
    ] {
        if let Some(v) = get(name) {
            out.push((key, v));
        }
    }
    let delegated = [
        "credential_process",
        "sso_session",
        "sso_start_url",
        "role_arn",
    ]
    .iter()
    .any(|k| get(k).is_some());
    if out.is_empty() && delegated {
        let process = get("credential_process");
        let output = match &process {
            Some(command) if cfg!(windows) => std::process::Command::new("cmd")
                .args(["/C", command])
                .output(),
            Some(command) => std::process::Command::new("sh")
                .args(["-c", command])
                .output(),
            None => std::process::Command::new("aws")
                .args(["configure", "export-credentials", "--profile", &profile])
                .args(["--format", "process"])
                .output(),
        };
        match output {
            Ok(o) if o.status.success() => {
                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&o.stdout) {
                    for (name, key) in [
                        ("AccessKeyId", K::AccessKeyId),
                        ("SecretAccessKey", K::SecretAccessKey),
                        ("SessionToken", K::Token),
                    ] {
                        if let Some(text) = v[name].as_str() {
                            out.push((key, text.to_string()));
                        }
                    }
                }
            }
            Ok(o) => {
                let why = String::from_utf8_lossy(&o.stderr).trim().to_string();
                let _ = PROFILE_TROUBLE.set(format!(
                    "the AWS profile `{profile}` gave no credentials ({}){}",
                    if why.is_empty() {
                        format!("exit {}", o.status)
                    } else {
                        why
                    },
                    if get("sso_session").is_some() || get("sso_start_url").is_some() {
                        format!("; `aws sso login --profile {profile}` first")
                    } else {
                        String::new()
                    }
                ));
            }
            Err(e) => {
                let _ = PROFILE_TROUBLE.set(format!(
                    "the AWS profile `{profile}` needs {} to give credentials, which could \
                     not be run ({e}); or export them: `aws configure export-credentials \
                     --profile {profile} --format env`",
                    if process.is_some() {
                        "its credential_process"
                    } else {
                        "the AWS CLI"
                    }
                ));
            }
        }
    }
    if let Some(v) = get("region") {
        out.push((K::Region, v));
    }
    out
}

/// Why the AWS profile gave no credentials, for the error that follows.
static PROFILE_TROUBLE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

fn ini_section(text: &str, name: &str) -> Vec<(String, String)> {
    let mut inside = false;
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('#') || line.starts_with(';') || line.is_empty() {
            continue;
        }
        if let Some(header) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            inside = header.trim() == name;
            continue;
        }
        if inside && let Some((k, v)) = line.split_once('=') {
            out.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::super::ledger::tests::{FAKE_DISK, ONE_DISK, held_in, on_a_small_disk, rows};
    use super::*;

    /// [`fetch`] with nothing to stop it.
    fn fetched(url: &str) -> Result<Source> {
        fetch(url, &Want::all(), &Stop::new()).map(|got| got.expect("not stopped"))
    }

    /// What `QuietPipe`'s unsafe blocks promise: SIGPIPE blocked on this
    /// thread while it lives, a SIGPIPE raised meanwhile taken back, and the
    /// thread's mask as it was once it is dropped; a mask that blocked it
    /// already is left blocked.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn a_quiet_pipe_blocks_sigpipe_on_its_thread_and_puts_the_mask_back() {
        fn blocked() -> bool {
            // Safety: a zeroed set filled by pthread_sigmask, which changes
            // nothing with a null new set.
            unsafe {
                let mut now: libc::sigset_t = std::mem::zeroed();
                assert_eq!(
                    libc::pthread_sigmask(libc::SIG_BLOCK, std::ptr::null(), &mut now),
                    0
                );
                libc::sigismember(&now, libc::SIGPIPE) == 1
            }
        }
        std::thread::spawn(|| {
            assert!(!blocked());
            let quiet = QuietPipe::new();
            assert!(blocked());
            // Safety: raised on this thread, where it is blocked: it waits
            // until the drop takes it back, and never runs its default.
            assert_eq!(
                unsafe { libc::pthread_kill(libc::pthread_self(), libc::SIGPIPE) },
                0
            );
            drop(quiet);
            assert!(!blocked());
            // Already blocked: a second one leaves it blocked.
            let outer = QuietPipe::new();
            drop(QuietPipe::new());
            assert!(blocked());
            drop(outer);
            assert!(!blocked());
        })
        .join()
        .unwrap();
    }

    /// Windows words a refused connection its own way; both are told as
    /// refused, so the message names the cause (and a proxy, if one is set).
    #[test]
    fn a_refused_connection_is_told_in_the_words_of_each_system() {
        let unix = "error sending request: client error (connect): tcp connect error: \
                    connection refused (os error 111)";
        let windows = "error sending request: client error (connect): tcp connect error: no \
                       connection could be made because the target machine actively refused it. \
                       (os error 10061)";
        assert!(refused(unix));
        assert!(refused(windows));
        assert!(!refused("error sending request: operation timed out"));
    }

    /// A refused connection is told by its error's kind, which no system's
    /// language changes, and not only by the words of an English one: a real
    /// refusal from this system, through every layer of the client.
    #[test]
    fn a_refused_connection_is_told_by_its_kind_in_any_language() {
        // A port nothing listens on, and nothing can until this test is done:
        // bound and never listened on, it refuses every connection and stays
        // this socket's. One given up would be free for the next server any
        // other test starts, which would answer in its place. macOS drops a
        // connection to a socket that is bound and not listening, so the
        // client times out instead of being refused: there the port is one
        // just given up, as before, and the rare race stays.
        let held = (!cfg!(target_os = "macos")).then(|| {
            let held = tokio::net::TcpSocket::new_v4().unwrap();
            held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            held
        });
        let port = match &held {
            Some(held) => held.local_addr().unwrap().port(),
            None => std::net::TcpListener::bind("127.0.0.1:0")
                .and_then(|l| l.local_addr())
                .map(|a| a.port())
                .unwrap(),
        };
        if held.is_some() {
            let taken = std::net::TcpListener::bind(("127.0.0.1", port)).map(|_| ());
            assert_eq!(
                taken.map_err(|e| e.kind()),
                Err(std::io::ErrorKind::AddrInUse),
                "no other server can take the port"
            );
        }
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let e = runtime("test")
            .unwrap()
            .block_on(client.get(format!("http://127.0.0.1:{port}/")).send())
            .unwrap_err();
        drop(held);
        assert!(
            caused_by(&e, std::io::ErrorKind::ConnectionRefused),
            "{e:?}"
        );
        assert!(!caused_by(&e, std::io::ErrorKind::TimedOut), "{e:?}");
        assert!(
            said(&e).starts_with("cannot connect: connection refused"),
            "{}",
            said(&e)
        );
    }

    /// A size and a cap that would read the same are said with their bytes.
    #[test]
    fn a_size_just_over_the_cap_is_told_from_it() {
        const G: u64 = 1 << 30;
        assert_eq!(
            sizes(90 * G + 1, 90 * G),
            (
                "90.0 GB (96636764161 bytes)".to_string(),
                "90.0 GB (96636764160 bytes)".to_string()
            )
        );
        assert_eq!(
            sizes(G, 90 * G),
            ("1.0 GB".to_string(), "90.0 GB".to_string())
        );
    }

    /// A server that takes no ranges and answers every request with `body`
    /// bytes of no stated length; its URL.
    fn endless(body: u64) -> String {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                std::thread::spawn(move || {
                    let mut buf = [0u8; 4096];
                    let _ = std::io::Read::read(&mut stream, &mut buf);
                    let head = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\
                                Connection: close\r\n\r\n";
                    let piece = "1,x\n".repeat(16 << 10);
                    let mut left = body;
                    let mut wrote = stream.write_all(head.as_bytes());
                    while wrote.is_ok() && left > 0 {
                        let n = (piece.len() as u64).min(left) as usize;
                        wrote = stream
                            .write_all(format!("{n:x}\r\n").as_bytes())
                            .and_then(|()| stream.write_all(&piece.as_bytes()[..n]))
                            .and_then(|()| stream.write_all(b"\r\n"));
                        left -= n as u64;
                    }
                    let _ = stream.write_all(b"0\r\n\r\n");
                });
            }
        });
        format!("http://127.0.0.1:{port}/a.csv")
    }

    /// A request given up says how often it was tried and what to do.
    #[test]
    fn a_request_given_up_says_its_tries() {
        let said = |e, attempt| gave_up(e, attempt).into_error("u").to_string();
        assert_eq!(
            said(FetchError::Transient("HTTP 503".into()), 3),
            "u: HTTP 503 (4 tries); try again later"
        );
        assert!(said(FetchError::Stalled { answered: true }, 0).contains("(1 try); try again"));
    }

    /// A server that takes no ranges and sends `body` bytes, their length
    /// stated, cutting the first answer off half way; its URL.
    fn cut_once(body: usize) -> String {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let mut sent = body / 2;
            for mut stream in listener.incoming().flatten() {
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {body}\r\nConnection: close\r\n\r\n"
                );
                let _ = stream
                    .write_all(head.as_bytes())
                    .and_then(|()| stream.write_all(&vec![b'1'; sent]));
                sent = body;
            }
        });
        format!("http://127.0.0.1:{port}/a.csv")
    }

    /// A download cut off and asked for again counts once: its first file is
    /// gone, so what it took is the ledger's again. Counted twice, a run
    /// that fits was refused while the other input was still coming.
    #[test]
    fn a_download_asked_for_again_is_counted_once() {
        const M: u64 = 1 << 20;
        let _alone = ONE_DISK.lock().unwrap_or_else(|e| e.into_inner());
        *FAKE_DISK.lock().unwrap() = Some((64 * M, 64 * M));
        let mut other = Cap::now().unwrap();
        other.take(5 * M, "", "").unwrap();
        let got = fetched(&cut_once(20 << 20));
        let taken = ledger().downloaded();
        *FAKE_DISK.lock().unwrap() = None;
        let got = got.unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(got.stored, 20 * M);
        assert_eq!(taken, 25 * M);
    }

    /// The disk and what this run has written of it are read as of one moment.
    /// Read one after the other, the 40 MB another input wrote in between were
    /// another program's, and the download was stopped, once in many runs.
    #[test]
    fn a_file_written_while_the_disk_is_read_is_the_runs_own() {
        use super::super::ledger::Claim;
        const M: u64 = 1 << 20;
        let _alone = ONE_DISK.lock().unwrap_or_else(|e| e.into_inner());
        *FAKE_DISK.lock().unwrap() = Some((64 * M, 64 * M));
        let cap = Cap::now().unwrap();
        let claim = Claim::new();
        let refused = std::thread::scope(|s| {
            cap.overrun_on(M, || {
                // While the disk is read, another thread writes: it is waited
                // for as long as it takes one that nothing holds up.
                let (wrote, told) = std::sync::mpsc::channel();
                let claim = &claim;
                s.spawn(move || {
                    claim.take(40 * M, "").unwrap();
                    let _ = wrote.send(());
                });
                let wrote = told.recv_timeout(std::time::Duration::from_millis(200));
                let free = if wrote.is_ok() { 24 * M } else { 64 * M };
                Some((free, 64 * M))
            })
        });
        *FAKE_DISK.lock().unwrap() = None;
        assert_eq!(refused, None);
    }

    /// Bodies of no stated length read at once (A and B) stop within the one
    /// cap they share with every download in flight, and give back what they
    /// took. The disk here is 64 MiB, 32 MiB of it kept free; a third
    /// download holds 8 MiB of the rest, so that each body, of 64 MiB, is
    /// stopped by a cap that counts another's bytes however they interleave.
    #[test]
    fn two_endless_bodies_at_once_stop_within_one_cap() {
        const M: u64 = 1 << 20;
        let _alone = ONE_DISK.lock().unwrap_or_else(|e| e.into_inner());
        let urls = [endless(64 * M), endless(64 * M)];
        *FAKE_DISK.lock().unwrap() = Some((64 * M, 64 * M));
        let mut third = Cap::now().unwrap();
        third.take(8 * M, "", "").unwrap();
        let start = std::sync::Barrier::new(2);
        let errors: Vec<String> = std::thread::scope(|s| {
            let runs: Vec<_> = urls
                .iter()
                .map(|url| {
                    let start = &start;
                    s.spawn(move || {
                        start.wait();
                        match fetched(url) {
                            Ok(_) => "read whole".to_string(),
                            Err(e) => e.to_string(),
                        }
                    })
                })
                .collect();
            runs.into_iter().map(|r| r.join().unwrap()).collect()
        });
        let taken = ledger().downloaded();
        *FAKE_DISK.lock().unwrap() = None;
        for e in &errors {
            assert!(
                e.contains("download stopped at ")
                    && e.contains("over the cap of 32.0 MB with ")
                    && e.contains("taken by this run's other downloads")
                    && e.contains("32.0 MB of it kept free"),
                "{e}"
            );
        }
        assert_eq!(taken, 8 * M, "{errors:?}");
    }

    /// A server that takes no ranges and sends a CSV of `body` bytes, their
    /// length `stated` or not: 1 MB of it at once, and the rest when told to;
    /// its URL, and what tells it.
    fn held_back(body: u64, stated: bool) -> (String, std::sync::mpsc::Sender<()>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (go, told) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0u8; 4096]);
            let length = if stated {
                format!("Content-Length: {body}\r\n")
            } else {
                String::new()
            };
            let text = rows(body);
            let (first, rest) = text.split_at(1 << 20);
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\n{length}Connection: close\r\n\r\n"
            )
            .and_then(|()| stream.write_all(first));
            let _ = told.recv();
            let _ = stream.write_all(rest);
        });
        (format!("http://127.0.0.1:{port}/b.csv"), go)
    }

    /// B downloading (`body` bytes) while A, a directory of `table` bytes,
    /// is written: A's bytes come once the download has begun. What each
    /// came to.
    fn download_beside(
        dir: &std::path::Path,
        table: u64,
        body: u64,
        stated: bool,
    ) -> (Result<Source>, Result<Source>) {
        let a = dir.join("a");
        std::fs::create_dir_all(&a).unwrap();
        std::fs::write(a.join("1.csv"), rows(table)).unwrap();
        let (url, go) = held_back(body, stated);
        std::thread::scope(|s| {
            let b = s.spawn(move || Source::open(&url, &Want::all()));
            while held_in(&std::env::temp_dir()) == 0 && !b.is_finished() {
                std::thread::yield_now();
            }
            let a = Source::open(a.to_str().unwrap(), &Want::all());
            let _ = go.send(());
            (a, b.join().unwrap())
        })
    }

    /// The other input written while one downloads is this run's, and what
    /// the reserve is kept for: 20 MB of it beside 10 MB downloaded are read
    /// on a disk of 32 MB. The download had been stopped at its next
    /// megabyte, with under 16 MB free, for "other writers are filling it".
    #[test]
    fn an_input_written_beside_a_download_draws_on_its_reserve() {
        on_a_small_disk(
            "source::remote::tests::an_input_written_beside_a_download_draws_on_its_reserve",
            |dir| {
                for stated in [true, false] {
                    let (a, b) = download_beside(dir, 20 << 20, 10 << 20, stated);
                    a.unwrap();
                    b.unwrap();
                    // And begun once the table is there, with 12 MB free.
                    let a = Source::open(dir.join("a").to_str().unwrap(), &Want::all());
                    let (url, go) = held_back(10 << 20, stated);
                    go.send(()).unwrap();
                    fetched(&url).unwrap();
                    a.unwrap();
                }
            },
        );
    }

    /// Each within the free space and over it together: one of the two is
    /// refused before the disk is full, for what this run's files hold.
    #[test]
    fn an_input_and_a_download_stop_within_the_disk_together() {
        on_a_small_disk(
            "source::remote::tests::an_input_and_a_download_stop_within_the_disk_together",
            |dir| {
                for stated in [true, false] {
                    let (a, b) = download_beside(dir, 20 << 20, 14 << 20, stated);
                    // Its length stated, the download has its room first.
                    let (refused, read) = if stated { (a, b) } else { (b, a) };
                    read.unwrap();
                    let e = refused.err().expect("read past the disk").to_string();
                    for said in [
                        "(TMPDIR), which had 32.0 MB free",
                        "of it taken by this run's temporary files",
                        "set TMPDIR to a larger disk",
                    ] {
                        assert!(e.contains(said), "no {said:?} in: {e}");
                    }
                    assert!(!e.contains("other writers"), "{e}");
                }
            },
        );
    }

    #[test]
    fn a_part_is_never_under_64_kb() {
        assert_eq!(part_from(None), PART);
        assert_eq!(part_from(Some("not a size")), PART);
        assert_eq!(part_from(Some(" 262144 ")), 262_144);
        assert_eq!(part_from(Some("1")), MIN_PART);
        assert_eq!(part_from(Some("0")), MIN_PART);
    }

    #[test]
    fn a_content_range_is_the_bytes_held_and_the_size() {
        assert_eq!(
            content_range("bytes 0-65535/4140750"),
            Some((0..65536, Some(4_140_750)))
        );
        assert_eq!(content_range(" bytes 7-7/*"), Some((7..8, None)));
        for bad in [
            "bytes */4140750",
            "bytes 9-8/10",
            "items 0-1/2",
            "bytes 0-18446744073709551615/1",
            "bytes 0-1",
            "",
        ] {
            assert_eq!(content_range(bad), None, "{bad}");
        }
    }

    #[test]
    fn another_validator_is_another_version_and_none_says_nothing() {
        let tag = Some("\"abc-1\"");
        assert!(!other_version(tag, Some("\"abc-1\"")));
        assert!(!other_version(tag, Some("W/\"abc-1\"")));
        assert!(!other_version(Some("W/\"abc-1\""), Some("W/\"abc-1\"")));
        assert!(!other_version(Some("W/\"abc-1\""), Some("\"abc-1\"")));
        assert!(other_version(Some("W/\"abc-1\""), Some("W/\"abc-2\"")));
        assert!(other_version(tag, Some("\"abc-2\"")));
        assert!(!other_version(tag, None));
        assert!(!other_version(None, Some("\"abc-2\"")));
    }

    #[test]
    fn a_read_waits_thirty_seconds_unless_told_a_positive_time() {
        use std::time::Duration;
        assert_eq!(read_timeout_from(None), READ_TIMEOUT);
        assert_eq!(READ_TIMEOUT, Duration::from_secs(30));
        assert_eq!(
            read_timeout_from(Some(" 2.5 ")),
            Duration::from_millis(2500)
        );
        for never in ["0", "-1", "soon", "NaN", ""] {
            assert_eq!(read_timeout_from(Some(never)), READ_TIMEOUT, "{never}");
        }
        // A deadline past what the clock counts would panic.
        for huge in ["1e300", "inf"] {
            assert_eq!(read_timeout_from(Some(huge)), Duration::from_secs(86_400));
        }
    }

    #[test]
    fn an_upload_is_waited_for_as_long_as_16_kb_a_second_would_need() {
        use std::time::Duration;
        let wait = Duration::from_secs(30);
        let at = Duration::from_millis(10);
        // A 4 MiB send buffer: up to 8 MiB held, 2 MiB to free.
        let buffer = 4 << 20;
        // All of a small body gone at once: the server may be reading all
        // of it at 16 KB/s before it answers.
        let small = Sent::new(400 << 10, buffer);
        assert_eq!(small.allowed(400 << 10, at, wait), 30.0 + 25.0);
        // Under way, it may read what the sockets must free, at that pace,
        // before the connection takes more -- however much it took at once.
        let big = Sent::new(40 << 20, buffer);
        assert_eq!(big.allowed(1 << 20, at, wait), 30.0 + 64.0);
        assert_eq!(big.allowed(9 << 19, at, wait), 30.0 + 128.0);
        // At the end, what the sockets hold, up to 8 MiB, at the pace it has
        // shown -- or 16 KB/s, if slower.
        let slow = Duration::from_secs(100_000);
        assert_eq!(big.allowed(40 << 20, slow, wait), 30.0 + 512.0);
        let fast = big.allowed(40 << 20, Duration::from_millis(30), wait);
        assert!(fast > 30.0 && fast < 30.01, "{fast}");
    }

    #[test]
    fn an_upload_body_is_the_file_in_pieces_each_noted() {
        use std::io::Write;
        let path = std::env::temp_dir().join(format!("compara-pieces-{}", std::process::id()));
        let bytes: Vec<u8> = (0..600_000u32).map(|i| (i % 251) as u8).collect();
        std::fs::File::create(&path)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
        let read = |size: u64| {
            let sent = Arc::new(Sent::new(size, 4 << 20));
            let body = pieces(File::open(&path).unwrap(), size, sent.clone());
            let got: std::io::Result<Vec<bytes::Bytes>> =
                runtime("test").unwrap().block_on(body.try_collect());
            (got, sent.taken.load(std::sync::atomic::Ordering::Relaxed))
        };
        let (got, taken) = read(bytes.len() as u64);
        let got = got.unwrap();
        let lens: Vec<usize> = got.iter().map(|b| b.len()).collect();
        assert_eq!(lens, [262_144, 262_144, 75_712]);
        assert_eq!(got.concat(), bytes);
        assert_eq!(taken, bytes.len() as u64);
        // A file shorter than its size said is an error, not a short body.
        let (got, taken) = read(bytes.len() as u64 + 10);
        let e = got.unwrap_err();
        assert!(e.to_string().contains("ended 10 bytes short"), "{e}");
        assert_eq!(taken, 524_288);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_shuffle_keeps_every_address_and_moves_them() {
        let start: Vec<u32> = (0..8).collect();
        let mut moved = false;
        for _ in 0..64 {
            let mut v = start.clone();
            shuffle(&mut v);
            let mut sorted = v.clone();
            sorted.sort_unstable();
            assert_eq!(sorted, start);
            moved |= v != start;
        }
        assert!(moved, "64 shuffles of 8 left them all in place");
        let mut one = [7u8];
        shuffle(&mut one);
        assert_eq!(one, [7]);
        shuffle::<u8>(&mut []);
    }

    #[test]
    fn library_errors_lose_the_url_twice_and_the_os_error_number() {
        let raw = "error sending request for url (http://h:1/x.csv): client error (Connect): \
                   tcp connect error: Broken pipe (os error 32)";
        assert_eq!(
            plain(raw),
            "error sending request: client error (Connect): tcp connect error: Broken pipe"
        );
        let log = "Generic S3 error: Error performing PUT http://169.254.169.254/latest/api/token in 14.4s, \
                   after 10 retries, max_retries: 10, retry_timeout: 180s - HTTP error: error sending request";
        let said = explain(log);
        assert!(said.starts_with("no usable credentials: "), "{said}");
        assert!(!said.contains("max_retries"), "{said}");
        assert!(no_credentials(&said));
    }

    #[test]
    fn metadata_addresses_are_link_local_ones() {
        for ip in [
            "169.254.169.254",
            "169.254.0.1",
            "fe80::1",
            "fd00:ec2::254",
            "::ffff:169.254.169.254",
        ] {
            assert!(metadata_address(ip.parse().unwrap()), "{ip}");
        }
        for ip in [
            "127.0.0.1",
            "10.0.0.1",
            "8.8.8.8",
            "::1",
            "fd00::1",
            "2001:db8::1",
        ] {
            assert!(!metadata_address(ip.parse().unwrap()), "{ip}");
        }
        let url = |u: &str| url::Url::parse(u).unwrap();
        assert!(metadata_url(&url("http://169.254.169.254/latest/meta-data/")).is_some());
        assert!(metadata_url(&url("http://[fd00:ec2::254]/")).is_some());
        assert!(metadata_url(&url("https://example.com/a.csv")).is_none());
        assert!(metadata_url(&url("http://127.0.0.1:8080/a.csv")).is_none());
        // Through a proxy, names too: a metadata service's own, or one that
        // leads to a metadata address here.
        assert!(metadata_url_via(&url("http://metadata.google.internal/x.csv"), true).is_some());
        assert!(metadata_url_via(&url("http://Metadata.Google.Internal./x.csv"), true).is_some());
        assert!(metadata_url_via(&url("http://metadata.google.internal/x.csv"), false).is_none());
        assert!(metadata_url_via(&url("http://localhost:8080/a.csv"), true).is_none());
        assert!(metadata_url_via(&url("http://169.254.169.254.nip.invalid/a.csv"), true).is_none());
    }

    /// Four large objects are downloaded at once and no more, sixteen small
    /// ones, and of others as many as take 32 MB together, or as a heap limit
    /// has room for.
    #[test]
    fn small_objects_are_downloaded_sixteen_at_once() {
        const MB: u64 = 1 << 20;
        let objects = |sizes: &[u64]| -> Vec<ObjectMeta> {
            let object = |(i, &size): (usize, &u64)| ObjectMeta {
                location: ObjectPath::from(format!("day={i}/f.csv")),
                last_modified: Default::default(),
                size,
                e_tag: None,
                version: None,
            };
            sizes.iter().enumerate().map(object).collect()
        };
        for (sizes, at_a_time) in [
            (vec![MB / 64; 40], vec![16, 16, 8]),
            (vec![4 * MB; 20], vec![8, 8, 4]),
            (vec![100 * MB; 9], vec![4, 4, 1]),
            (vec![9 * MB, 9 * MB, 9 * MB], vec![3]),
            ([vec![MB; 10], vec![30 * MB; 6]].concat(), vec![10, 4, 2]),
        ] {
            let objects = objects(&sizes);
            let (mut next, mut groups) = (0, Vec::new());
            while next < objects.len() {
                groups.push(at_once(&objects[next..], None));
                next += groups[groups.len() - 1];
            }
            assert_eq!(groups, at_a_time, "{sizes:?}");
        }
        let small = objects(&[MB / 64; 40]);
        let held = |room| at_once(&small, Some(room));
        assert_eq!([MB, 6 * MB, 64 * MB].map(held), [4, 12, 16]);
    }

    #[test]
    fn ranges_merge_when_close_and_stop_at_the_tail() {
        let got = coalesce(
            vec![
                10..20,
                0..4,
                21..30,
                2_000_000..2_000_100,
                5_000_000..6_000_000,
            ],
            5_500_000,
        );
        assert_eq!(got, vec![0..30, 2_000_000..2_000_100, 5_000_000..5_500_000]);
        assert!(coalesce(vec![10..10, 600..700], 500).is_empty());
    }

    #[test]
    fn a_profile_section_is_read_by_name() {
        let text = "[default]\naws_access_key_id = A\n\n[profile dev]\nregion = eu-west-1\n# c\n";
        assert_eq!(
            ini_section(text, "default"),
            vec![("aws_access_key_id".into(), "A".into())]
        );
        assert_eq!(
            ini_section(text, "profile dev"),
            vec![("region".into(), "eu-west-1".into())]
        );
        assert!(ini_section(text, "other").is_empty());
    }

    #[test]
    fn only_cloud_hosts_without_a_query_are_signed() {
        let u = |s: &str| url::Url::parse(s).unwrap();
        assert!(signable(&u("https://b.s3.us-east-1.amazonaws.com/k.csv")));
        assert!(signable(&u("https://acct.blob.core.windows.net/c/k.csv")));
        assert!(!signable(&u(
            "https://b.s3.amazonaws.com/k.csv?X-Amz-Signature=x"
        )));
        assert!(!signable(&u("https://example.com/k.csv")));
    }
}
