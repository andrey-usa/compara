//! Remote inputs: the same pair read from a local stand-in for object storage
//! (`tests/object_server.py`) must give the answer the local files give --
//! counts, column statistics and every exported row -- over S3 and plain HTTP,
//! gzip and zstd, Parquet fetched a column at a time, and a server that does
//! not do ranges. Skipped where there is no Python to run the server.
#![cfg(feature = "cloud")]

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

fn id() -> u32 {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn python() -> Option<&'static str> {
    ["python3", "python"].into_iter().find(|p| {
        Command::new(p)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    })
}

struct Server {
    child: Child,
    url: String,
    log: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn start(root: &Path, extra: &[&str]) -> Option<Server> {
        let py = python()?;
        let log = root.join(format!("requests-{}.jsonl", id()));
        let mut child = Command::new(py)
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/object_server.py"
            ))
            .arg("--root")
            .arg(root)
            .arg("--log")
            .arg(&log)
            .args(extra)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .ok()?;
        let mut line = String::new();
        BufReader::new(child.stdout.take()?)
            .read_line(&mut line)
            .ok()?;
        let url = line.trim().strip_prefix("LISTENING ")?.to_string();
        Some(Server { child, url, log })
    }

    /// Waits until every request the server has taken is in its log. It
    /// writes a request's line after the answer, so the compara that asked
    /// can have it all and exit first: on a macOS runner the last parts of a
    /// compare were counted against the `columns` run that followed it.
    fn settle(&self) {
        let host = self.url.strip_prefix("http://").unwrap();
        let mut s = std::net::TcpStream::connect(host).unwrap();
        write!(
            s,
            "GET /__settled HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut answer = String::new();
        s.read_to_string(&mut answer).unwrap();
        assert!(
            answer.starts_with("HTTP/1.1 200") || answer.starts_with("HTTP/1.0 200"),
            "the object server still had a request unlogged after 10 s: {answer}"
        );
    }

    /// What a server started with --timing had, and when, in ms after
    /// `since` (ms since the epoch): a line a request.
    fn timing(&self, since: u128) -> String {
        let host = self.url.strip_prefix("http://").unwrap();
        let mut s = std::net::TcpStream::connect(host).unwrap();
        write!(
            s,
            "GET /__timing HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut answer = String::new();
        s.read_to_string(&mut answer).unwrap();
        let body = answer.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        body.lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .map(|v| {
                format!(
                    "{:+} {} {} {} port {}",
                    v["t"].as_i64().unwrap_or(0) - since as i64,
                    v["event"].as_str().unwrap_or(""),
                    v["range"].as_str().unwrap_or("-"),
                    v["fault"].as_str().unwrap_or("-"),
                    v["port"]
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Each request's Range header (or what the log says in its place) and
    /// the bytes sent for it, from the server's log.
    fn requests(&self) -> Vec<(String, u64)> {
        self.settle();
        std::fs::read_to_string(&self.log)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .map(|v| {
                (
                    v["range"].as_str().unwrap_or("").to_string(),
                    v["sent"].as_u64().unwrap_or(0),
                )
            })
            .collect()
    }

    /// The bytes the server has sent, from its request log.
    fn sent(&self) -> u64 {
        self.settle();
        std::fs::read_to_string(&self.log)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .map(|v| v["sent"].as_u64().unwrap_or(0))
            .sum()
    }
}

fn unix_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn fixture(rows: &str, flags: &[&str]) -> Dir {
    let dir = std::env::temp_dir().join(format!("compara-remote-{}-{}", std::process::id(), id()));
    let bucket = dir.join("bkt");
    std::fs::create_dir_all(&bucket).unwrap();
    for f in [&[][..], flags] {
        let out = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
            .args(["--rows", rows, "--out-dir"])
            .arg(&bucket)
            .args(["--prefix", "t"])
            .args(f)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
    }
    Dir(dir)
}

/// Runs a comparison and returns (exit code, stderr, the summary without its
/// run facts, the exported rows).
fn compare(
    a: &str,
    b: &str,
    args: &[&str],
    env: &[(&str, &str)],
    stdin: Option<&[u8]>,
) -> (i32, String, String, String) {
    compare_by(
        Command::new(env!("CARGO_BIN_EXE_compara")),
        a,
        b,
        args,
        env,
        stdin,
    )
}

/// The program run where the system refuses every thread it asks for: each
/// asks for a stack (`RUST_MIN_STACK`) larger than the data limit.
fn without_threads() -> Command {
    with_stacks_of(8u64 << 30)
}

/// The program run where the system gives it about `n` threads and refuses
/// more: each asks for a stack of a little under 1/n of the data limit, which
/// leaves the rest of the process room for its heap.
fn with_threads(n: u64) -> Command {
    with_stacks_of((4u64 << 30) * 10 / (n * 10 + 6))
}

/// The program under a 4 GiB data limit, which thread stacks count against,
/// each thread asking for a stack of `bytes`.
fn with_stacks_of(bytes: u64) -> Command {
    let mut cmd = Command::new("bash");
    cmd.args(["-c", "ulimit -d 4194304; exec \"$0\" \"$@\""])
        .arg(env!("CARGO_BIN_EXE_compara"))
        .env("RUST_MIN_STACK", bytes.to_string());
    cmd
}

/// [`compare`], run as `cmd`.
fn compare_by(
    cmd: Command,
    a: &str,
    b: &str,
    args: &[&str],
    env: &[(&str, &str)],
    stdin: Option<&[u8]>,
) -> (i32, String, String, String) {
    compare_within(cmd, a, b, args, env, stdin, None)
}

/// [`compare_by`], killed if it has not exited within `limit`: exit -2, and
/// stderr says so.
fn compare_within(
    mut cmd: Command,
    a: &str,
    b: &str,
    args: &[&str],
    env: &[(&str, &str)],
    stdin: Option<&[u8]>,
    limit: Option<std::time::Duration>,
) -> (i32, String, String, String) {
    let out_dir = std::env::temp_dir().join(format!(
        "compara-remote-out-{}-{}",
        std::process::id(),
        id()
    ));
    let json = out_dir.join("summary.json");
    let export = out_dir.join("export");
    std::fs::create_dir_all(&out_dir).unwrap();
    cmd.args(["compare", a, b])
        .args(args)
        .arg("--json")
        .arg(&json)
        .arg("--export-dir")
        .arg(&export)
        .envs(env.iter().copied())
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    if let Some(bytes) = stdin {
        child.stdin.take().unwrap().write_all(bytes).unwrap();
    }
    let mut killed = None;
    if let Some(limit) = limit {
        let started = std::time::Instant::now();
        // The pipes are drained by wait_with_output after; a comparison's
        // stdout and stderr are a few lines, well inside a pipe's buffer.
        while child.try_wait().unwrap().is_none() {
            if started.elapsed() > limit {
                let _ = child.kill();
                killed = Some(limit);
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
    let mut out = child.wait_with_output().unwrap();
    let code = match killed {
        Some(limit) => {
            out.stderr
                .extend(format!("\n(killed: no exit within {limit:?})").bytes());
            -2
        }
        None => out.status.code().unwrap_or(-1),
    };
    let mut summary = String::new();
    let mut rows = String::new();
    if let Ok(text) = std::fs::read_to_string(&json) {
        let mut v: serde_json::Value = serde_json::from_str(&text).unwrap();
        v.as_object_mut().unwrap().remove("meta");
        summary = v.to_string();
        let mut names: Vec<_> = std::fs::read_dir(&export)
            .map(|d| d.filter_map(|e| e.ok().map(|e| e.path())).collect())
            .unwrap_or_default();
        names.sort();
        for n in names {
            rows.push_str(&std::fs::read_to_string(&n).unwrap());
        }
    }
    let _ = std::fs::remove_dir_all(&out_dir);
    (
        code,
        String::from_utf8_lossy(&out.stderr).into_owned(),
        summary,
        rows,
    )
}

fn s3_env(url: &str) -> Vec<(&'static str, String)> {
    vec![
        ("AWS_ENDPOINT_URL", url.to_string()),
        ("AWS_ACCESS_KEY_ID", "test".into()),
        ("AWS_SECRET_ACCESS_KEY", "test".into()),
        ("AWS_REGION", "us-east-1".into()),
    ]
}

fn borrowed<'a>(env: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
    env.iter().map(|(k, v)| (*k, v.as_str())).collect()
}

/// A case: A, B, the environment, and the local answer it must give.
type Case<'a> = (
    String,
    String,
    Vec<(&'a str, &'a str)>,
    &'a (i32, String, String, String),
);

const KEY: [&str; 4] = ["-k", "account_id,txn_id", "-i", "updated_at"];

/// Parquet in every layout the generator writes, over S3, a column at a time:
/// the answer is the local one, with each reader, and with only some columns.
#[test]
fn parquet_over_s3_is_the_local_answer() {
    for flags in [
        &["--format", "parquet", "--compression", "none"][..],
        &[
            "--format",
            "parquet",
            "--compression",
            "zstd",
            "--row-group-size",
            "512",
        ][..],
        &[
            "--format",
            "parquet",
            "--dict-limit",
            "175",
            "--row-group-size",
            "300",
        ][..],
        &["--format", "parquet", "--dict-limit", "1"][..],
    ] {
        let f = fixture("20k", flags);
        let Some(server) = Server::start(&f.0, &[]) else {
            eprintln!("skipping: no python to run the object server");
            return;
        };
        let env = s3_env(&server.url);
        let local = |n: &str| f.0.join("bkt").join(n).to_string_lossy().into_owned();
        for extra in [
            &[][..],
            &["-c", "amount,note"][..],
            &["--engine", "turbo"][..],
        ] {
            let args: Vec<&str> = KEY.iter().copied().chain(extra.iter().copied()).collect();
            let want = compare(
                &local("t_a.parquet"),
                &local("t_b.parquet"),
                &args,
                &[],
                None,
            );
            let got = compare(
                "s3://bkt/t_a.parquet",
                "s3://bkt/t_b.parquet",
                &args,
                &borrowed(&env),
                None,
            );
            assert_eq!(
                want.0, got.0,
                "{flags:?} {extra:?}: exit code; stderr {}",
                got.1
            );
            assert_eq!(want.2, got.2, "{flags:?} {extra:?}: summary");
            assert_eq!(want.3, got.3, "{flags:?} {extra:?}: exported rows");
            assert!(got.1.contains("downloaded"), "{}", got.1);
        }
        // Two compared columns of twenty: most of the file stays where it is.
        // Small row groups put the wanted chunks closer together than it pays
        // to skip, and are fetched nearly whole by design.
        if flags.contains(&"--row-group-size") {
            continue;
        }
        let before = server.sent();
        let args: Vec<&str> = ["-k", "account_id,txn_id", "-c", "amount"].to_vec();
        compare(
            "s3://bkt/t_a.parquet",
            "s3://bkt/t_b.parquet",
            &args,
            &borrowed(&env),
            None,
        );
        let size = std::fs::metadata(f.0.join("bkt/t_a.parquet"))
            .unwrap()
            .len()
            + std::fs::metadata(f.0.join("bkt/t_b.parquet"))
                .unwrap()
                .len();
        let sent = server.sent() - before;
        assert!(
            sent < size * 3 / 4,
            "{flags:?}: fetched {sent} of {size} bytes for three columns"
        );
    }
}

/// CSV and NDJSON over plain HTTP and S3, compressed and not, from a server
/// that does ranges and one that does not, and from standard input.
#[test]
fn text_over_http_and_s3_is_the_local_answer() {
    let f = fixture("20k", &["--format", "ndjson"]);
    let bucket = f.0.join("bkt");
    let csv_a = std::fs::read(bucket.join("t_a.csv")).unwrap();
    {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(&csv_a).unwrap();
        std::fs::write(bucket.join("t_a.csv.gz"), gz.finish().unwrap()).unwrap();
        let nd = std::fs::read(bucket.join("t_b.ndjson")).unwrap();
        std::fs::write(
            bucket.join("t_b.ndjson.zst"),
            zstd::stream::encode_all(&nd[..], 3).unwrap(),
        )
        .unwrap();
    }
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    let want_nd = compare(&local("t_a.ndjson"), &local("t_b.ndjson"), &KEY, &[], None);
    assert!(!want.2.is_empty());
    for extra in [&[][..], &["--no-ranges"][..]] {
        let Some(server) = Server::start(&f.0, extra) else {
            eprintln!("skipping: no python to run the object server");
            return;
        };
        let u = &server.url;
        let env = s3_env(u);
        let mut cases: Vec<Case> = vec![
            (
                format!("{u}/bkt/t_a.csv.gz"),
                format!("{u}/bkt/t_b.csv"),
                vec![],
                &want,
            ),
            (
                format!("{u}/bkt/t_a.ndjson"),
                format!("{u}/bkt/t_b.ndjson.zst"),
                vec![],
                &want_nd,
            ),
        ];
        // S3 always serves ranges; a server that does not is a plain HTTP one.
        if extra.is_empty() {
            cases.push((
                "s3://bkt/t_a.csv".into(),
                "s3://bkt/t_b.csv".into(),
                borrowed(&env),
                &want,
            ));
        }
        for (a, b, env, want) in cases {
            let got = compare(&a, &b, &KEY, &env, None);
            assert_eq!(want.0, got.0, "{extra:?} {a} {b}: exit; stderr {}", got.1);
            assert_eq!(want.2, got.2, "{extra:?} {a} {b}: summary");
            assert_eq!(want.3, got.3, "{extra:?} {a} {b}: rows");
            // A server without ranges sends the object whole: it goes to disk
            // as it comes, not into memory.
            if !extra.is_empty() && b.ends_with("t_b.csv") {
                assert!(
                    got.1.contains("whole (the server sends no ranges)"),
                    "{}",
                    got.1
                );
            }
        }
    }
    // Standard input, gzipped, against a local file.
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gz.write_all(&csv_a).unwrap();
    let got = compare(
        "-",
        &local("t_b.csv"),
        &KEY,
        &[],
        Some(&gz.finish().unwrap()),
    );
    assert_eq!(
        (want.0, &want.2, &want.3),
        (got.0, &got.2, &got.3),
        "stdin: {}",
        got.1
    );
}

/// Where the system refuses every thread, a URL is read on the calling thread
/// alone, to the local answer: over HTTP by a name, looked up on that thread
/// too, and over S3 by one. With threads, the runtime and the name lookup
/// would each have asked tokio for one, and tokio panics when refused.
#[test]
fn urls_are_read_on_one_thread_when_no_other_can_be_had() {
    if !cfg!(target_os = "linux") {
        eprintln!("skipping: thread stacks count against `ulimit -d` on Linux");
        return;
    }
    let f = fixture("20k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    assert!(!want.2.is_empty());
    let Some(server) = Server::start(&f.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let named = server.url.replace("127.0.0.1", "localhost");
    let env = s3_env(&named);
    let s3 = borrowed(&env);
    for (a, b, env) in [
        (format!("{named}/bkt/t_a.csv"), local("t_b.csv"), &[][..]),
        (
            "s3://bkt/t_a.csv".into(),
            "s3://bkt/t_b.csv".into(),
            &s3[..],
        ),
    ] {
        let got = compare_by(without_threads(), &a, &b, &KEY, env, None);
        assert_eq!(want.0, got.0, "{a} {b}: exit; stderr {}", got.1);
        assert_eq!(want.2, got.2, "{a} {b}: summary");
        assert_eq!(want.3, got.3, "{a} {b}: rows");
    }
}

/// Where the system gives some threads but not as many as the reads could
/// use, two URLs still read to the local answer, the transfers spread over
/// the threads there are: never a panic (exit 101, or 2 for B) or a hang. A
/// check that a runtime's threads could be had, then a multi-thread runtime
/// starting them, did all three: the check held none, so A's and B's both
/// passed and their runtimes then took more than was left; tokio panics when
/// refused a thread, and when refused one while the runtime is being built,
/// waits on unwinding for the workers it did start.
#[test]
fn urls_read_to_the_local_answer_under_a_partial_thread_budget() {
    if !cfg!(target_os = "linux") {
        eprintln!("skipping: thread stacks count against `ulimit -d` on Linux");
        return;
    }
    let f = fixture("20k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    assert!(!want.2.is_empty());
    let Some(server) = Server::start(&f.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    // By name, so each connection's lookup wants a thread too, over plain
    // HTTP and S3; in parts small enough that each read is spread over
    // several threads.
    let named = server.url.replace("127.0.0.1", "localhost");
    let part = ("COMPARA_FETCH_PART", "262144".to_string());
    let http = vec![part.clone()];
    let mut s3 = s3_env(&named);
    s3.push(part);
    let cases = [
        (
            format!("{named}/bkt/t_a.csv"),
            format!("{named}/bkt/t_b.csv"),
            borrowed(&http),
        ),
        (
            "s3://bkt/t_a.csv".to_string(),
            "s3://bkt/t_b.csv".to_string(),
            borrowed(&s3),
        ),
    ];
    for n in 6..=11 {
        for i in 0..3 {
            let (a, b, env) = &cases[i % 2];
            let got = compare_within(
                with_threads(n),
                a,
                b,
                &KEY,
                env,
                None,
                Some(std::time::Duration::from_secs(60)),
            );
            assert_eq!(
                want.0, got.0,
                "{a}, about {n} threads: exit; stderr {}",
                got.1
            );
            assert_eq!(want.2, got.2, "{a}, about {n} threads: summary");
            assert_eq!(want.3, got.3, "{a}, about {n} threads: rows");
        }
    }
}

/// Two URLs read a few megabytes above the heap they are started with
/// (`ulimit -d`, or a container's) answer as the local files do, or refuse
/// with what ran out: never signal 6. hyper grows each connection's read
/// buffer with the allocator's abort on failure, and with sixteen requests in
/// flight on each side every limit from 9 to 24 MB ended on "memory
/// allocation of 131072 bytes failed" or the like. One file is both sides, so
/// that the comparison after the reads has no rows to report: what is tested
/// is the reads.
#[test]
fn urls_near_the_heap_limit_answer_or_refuse_rather_than_aborting() {
    if !cfg!(target_os = "linux") {
        eprintln!("skipping: `ulimit -d` bounds the heap on Linux");
        return;
    }
    let f = fixture("20k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_a.csv"), &KEY, &[], None);
    assert_eq!(want.0, 0, "{}", want.1);
    let Some(server) = Server::start(&f.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let a = format!("{}/bkt/t_a.csv", server.url);
    // Parts of 64 KB: many requests in flight, each growing its buffer.
    let env = [("COMPARA_FETCH_PART", "65536")];
    let (mut failed, mut answered) = (Vec::new(), 0);
    for mb in 9..=24 {
        let kb = mb * 1024 + 512;
        let mut cmd = Command::new("bash");
        cmd.args(["-c", &format!("ulimit -d {kb}; exec \"$0\" \"$@\"")])
            .arg(env!("CARGO_BIN_EXE_compara"))
            .env_remove("COMPARA_MEMORY");
        let got = compare_within(
            cmd,
            &a,
            &a,
            &KEY,
            &env,
            None,
            Some(std::time::Duration::from_secs(60)),
        );
        match got.0 {
            c if c == want.0 && got.2 == want.2 && got.3 == want.3 => answered += 1,
            2 if got.1.contains("out of memory") => {}
            c => failed.push(format!(
                "{kb} KB: exit {c}: {}",
                got.1
                    .lines()
                    .find(|l| !l.contains(" downloaded "))
                    .unwrap_or("")
            )),
        }
    }
    assert!(
        failed.is_empty(),
        "{} of 16 runs neither answered as the local files do nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
    assert!(answered > 0, "no limit in the band was enough to answer");
}

/// `parquet` with `bytes` more in its footer, in a field no reader knows.
#[cfg(target_os = "linux")]
fn with_long_footer(parquet: &[u8], bytes: usize) -> Vec<u8> {
    let end = parquet.len() - 8;
    let len = u32::from_le_bytes(parquet[end..end + 4].try_into().unwrap()) as usize;
    // Before the byte that ends the footer: a string, its field's number (100)
    // and its length as varints.
    let mut out = parquet[..end - 1].to_vec();
    out.extend_from_slice(&[0x08, 0xC8, 0x01]);
    let mut n = bytes;
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
    out.resize(out.len() + bytes, b'x');
    out.push(0);
    let len = len + out.len() - end;
    out.extend_from_slice(&(len as u32).to_le_bytes());
    out.extend_from_slice(b"PAR1");
    out
}

/// A run of `args` under `ulimit -d` of `mb` MB: its exit and standard error.
#[cfg(target_os = "linux")]
fn run_under(mb: usize, args: &[&str], env: &[(&str, &str)]) -> (Option<i32>, String) {
    let limit = format!("ulimit -d {}; exec \"$0\" \"$@\"", mb * 1024);
    let out = Command::new("bash")
        .args(["-c", &limit, env!("CARGO_BIN_EXE_compara")])
        .args(args)
        .envs(env.iter().copied())
        .env_remove("COMPARA_MEMORY")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    (out.status.code(), err)
}

/// A remote Parquet object whose footer is megabytes long, alone or under a
/// prefix, is read or refused for it under a heap limit: the footer was held
/// twice, with no check, and ended the run on signal 6. One whose footer is
/// gigabytes long, which its own end says, is refused before it is fetched.
#[cfg(target_os = "linux")]
#[test]
fn a_long_footer_is_read_or_refused_under_a_heap_limit() {
    let f = fixture("1k", &["--format", "parquet"]);
    let bucket = f.0.join("bkt");
    std::fs::create_dir(bucket.join("parts")).unwrap();
    for (side, part) in [("a", "0"), ("b", "1")] {
        let file = std::fs::read(bucket.join(format!("t_{side}.parquet"))).unwrap();
        let long = with_long_footer(&file, 6 << 20);
        std::fs::write(bucket.join(format!("long_{side}.parquet")), &long).unwrap();
        let long = with_long_footer(&file, 3 << 20);
        std::fs::write(bucket.join(format!("parts/{part}.parquet")), long).unwrap();
    }
    // 3 GB, a hole but for its end, and all of it footer but its first bytes.
    let huge = std::fs::File::create(bucket.join("huge.parquet")).unwrap();
    huge.set_len(3 << 30).unwrap();
    let len = (3u32 << 30) - 12;
    let end = [&len.to_le_bytes()[..], b"PAR1"].concat();
    std::os::unix::fs::FileExt::write_all_at(&huge, &end, (3 << 30) - 8).unwrap();
    let Some(server) = Server::start(&f.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let env = s3_env(&server.url);
    let env = borrowed(&env);
    let long = ["s3://bkt/long_a.parquet", "s3://bkt/long_b.parquet"];
    let whole: Vec<&str> = [&["compare"], &long[..], &KEY[..]].concat();
    let one = ["columns", long[0]];
    let parts = ["columns", "s3://bkt/parts/"];
    for (args, want) in [(&whole[..], 1), (&one, 0), (&parts, 0)] {
        let mut refused = 0;
        for mb in [4, 6, 8, 10, 12, 128] {
            let (code, err) = run_under(mb, args, &env);
            let short =
                code == Some(2) && err.contains("out of memory") && err.contains("raise it");
            assert!(
                code == Some(want) || (short && mb < 128),
                "{args:?}, {mb} MB: {code:?}: {err}"
            );
            refused += usize::from(err.contains("out of memory: the parquet footer needs"));
        }
        assert!(refused > 0, "{args:?}");
    }
    let sent = server.sent();
    let (code, err) = run_under(64, &["columns", "s3://bkt/huge.parquet"], &env);
    assert_eq!(code, Some(2), "{err}");
    assert!(
        err.contains("huge.parquet: out of memory: the parquet footer needs 3071 MB"),
        "{err}"
    );
    assert!(server.sent() - sent < 1 << 20, "the footer was fetched");
}

/// The ends of a prefix's objects, 64 KB of each, are not all held until the
/// last one is there: 400 of them, 25 MB, are read under a limit of 24 MB.
#[cfg(target_os = "linux")]
#[test]
fn the_ends_of_a_prefixs_objects_are_not_all_held() {
    const OBJECTS: usize = 400;
    let f = fixture("1k", &["--format", "parquet", "--compression", "none"]);
    let bucket = f.0.join("bkt");
    let csv = format!("id,v\n{}", "1234567,7654321\n".repeat(4_500));
    std::fs::write(bucket.join("t_a.csv"), csv).unwrap();
    for format in ["csv", "parquet"] {
        let one = bucket.join(format!("t_a.{format}"));
        assert!(std::fs::metadata(&one).unwrap().len() > 64 << 10);
        std::fs::create_dir(bucket.join(format)).unwrap();
        for i in 0..OBJECTS {
            std::fs::hard_link(&one, bucket.join(format!("{format}/{i:03}.{format}"))).unwrap();
        }
    }
    let Some(server) = Server::start(&f.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let env = s3_env(&server.url);
    for format in ["csv", "parquet"] {
        let args = ["columns", &format!("s3://bkt/{format}/")];
        let (code, err) = run_under(24, &args, &borrowed(&env));
        assert_eq!(code, Some(0), "{format}: {err}");
    }
    // They are written as they come, so room for them is asked for before.
    let mut env = borrowed(&env);
    env.push(("COMPARA_MAX_DOWNLOAD", "8M"));
    for format in ["csv", "parquet"] {
        let side = format!("s3://bkt/{format}/");
        let before = server.sent();
        let (code, err) = run_under(128, &["compare", &side, &side, "-k", "id"], &env);
        assert_eq!(code, Some(2), "{format}: {err}");
        assert!(err.contains("refused before it began"), "{format}: {err}");
        let sent = server.sent() - before;
        assert!(sent < 8 << 20, "{format}: {sent} bytes were sent");
    }
}

/// The columns of a prefix of CSV are told by its objects' headers: no more is
/// read of one than its first 64 KB, beside the ends that came with the first's.
/// And one that has text and Parquet is refused, whichever comes first, with the
/// object that is not as the first.
#[test]
fn a_prefix_is_of_one_format_and_its_csv_columns_are_read_from_the_headers() {
    let f = fixture("1k", &["--format", "parquet"]);
    let bucket = f.0.join("bkt");
    let parquet = std::fs::read(bucket.join("t_a.parquet")).unwrap();
    let csv = format!("id,v\n{}", "1234567,7654321\n".repeat(20_000));
    for dir in ["csv", "first", "later"] {
        std::fs::create_dir(bucket.join(dir)).unwrap();
        for i in 0..6 {
            std::fs::write(bucket.join(format!("{dir}/{i}")), &csv).unwrap();
        }
    }
    std::fs::write(bucket.join("first/0"), &parquet).unwrap();
    std::fs::write(bucket.join("later/4"), &parquet).unwrap();
    let Some(server) = Server::start(&f.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let env = s3_env(&server.url);
    let columns = |dir: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .args(["columns", &format!("s3://bkt/{dir}/")])
            .envs(borrowed(&env))
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr).into_owned();
        (out.status.code(), err)
    };
    let (code, err) = columns("csv");
    assert_eq!(code, Some(0), "{err}");
    server.settle();
    let most = 2 * 6 * (64 << 10) + (16 << 10);
    assert!(server.sent() < most, "{} bytes, {most}", server.sent());
    for (dir, says) in [
        (
            "first",
            "s3://bkt/first/1 is not Parquet but s3://bkt/first/0 is Parquet",
        ),
        (
            "later",
            "s3://bkt/later/4 is Parquet but s3://bkt/later/0 is CSV",
        ),
    ] {
        let (code, err) = columns(dir);
        assert_eq!(code, Some(2), "{dir}: {err}");
        assert!(err.contains(says), "{dir}: {err}");
    }
}

/// `columns` says of an object what it says of a local copy, and of a CSV reads
/// no more than its header ends in: 64 KB, or as much again until it does. JSON
/// is read whole, for a later row can have more names, and so are lines that end
/// in a carriage return alone.
#[test]
fn columns_of_a_csv_object_are_read_from_its_start() {
    let dir = put_fixture();
    let bucket = dir.0.join("bkt");
    std::fs::create_dir_all(&bucket).unwrap();
    let wide: Vec<String> = (0..9_000).map(|i| format!("column_{i}")).collect();
    let wide = wide.join(";");
    // A name whose quote opens in the first 64 KB and closes after them.
    let across = format!("id,\"{}\nend\",v", "n".repeat(70 << 10));
    let rows = |row: &str| format!("{row}\n").repeat(3 << 20 >> row.len().ilog2());
    let (short, half, all) = (128 << 10, 512 << 10, u64::MAX);
    let cases = [
        ("plain.csv", format!("id,v\n{}", rows("1,2")), short),
        ("crlf.csv", format!("id,v\r\n{}", rows("1,2\r")), short),
        (
            "quoted.csv",
            format!("\"two\nlines\",v\n{}", rows("1,2")),
            short,
        ),
        ("bom.csv", format!("\u{feff}id,v\n{}", rows("1,2")), short),
        ("wide.csv", format!("{wide}\n{}", rows("1;2")), half),
        ("across.csv", format!("{across}\n{}", rows("1,2,3")), half),
        ("small.csv", "id,v".to_string(), short),
        ("cr.csv", format!("id,v\r{}", "1,2\r".repeat(100_000)), all),
        (
            "stray.csv",
            format!("\"id,v\n{}", "1,2\n".repeat(100_000)),
            all,
        ),
        (
            "late.json",
            format!("{}{{\"id\":1,\"late\":2}}\n", rows("{\"id\":1}")),
            all,
        ),
    ];
    for (name, text, _) in &cases {
        std::fs::write(bucket.join(name), text).unwrap();
    }
    let Some(server) = Server::start(&dir.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let env = s3_env(&server.url);
    let columns = |file: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .args(["columns", file])
            .envs(borrowed(&env))
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr).into_owned();
        (out.status.code(), out.stdout, err)
    };
    for (name, text, most) in &cases {
        let local = columns(bucket.join(name).to_str().unwrap());
        for url in [
            format!("s3://bkt/{name}"),
            format!("{}/bkt/{name}", server.url),
        ] {
            let before = server.requests().len();
            let remote = columns(&url);
            assert_eq!(remote.0, local.0, "{url}: {} {}", remote.2, local.2);
            assert!(remote.1 == local.1, "{url}: other names than {name}");
            let asked = server.requests().split_off(before);
            let sent: u64 = asked.iter().map(|(_, sent)| sent).sum();
            assert!(sent <= *most, "{url}: {sent} of {} bytes", text.len());
        }
    }
    let (code, names, err) = columns("s3://bkt/late.json");
    assert_eq!((code, &names[..]), (Some(0), &b"id\nlate\n"[..]), "{err}");

    // Under a prefix of more objects than are read together, each with a header
    // that ends past its first 64 KB, and the last then with another name.
    let many = bucket.join("many");
    std::fs::create_dir_all(&many).unwrap();
    for i in 0..300 {
        std::fs::write(many.join(format!("{i:03}")), format!("{wide}\n1;{i}\n")).unwrap();
    }
    let local = columns(many.to_str().unwrap());
    let remote = columns("s3://bkt/many/");
    assert_eq!(remote.0, Some(0), "{}", remote.2);
    assert!(remote.1 == local.1, "s3://bkt/many/: other names");
    std::fs::write(many.join("299"), format!("{wide}x\n")).unwrap();
    let (code, _, err) = columns("s3://bkt/many/");
    assert_eq!(code, Some(2), "{err}");
    assert!(
        err.contains("s3://bkt/many/299 has the header `column_0;"),
        "{err}"
    );
}

/// `head` shows the rows a local copy has, from no more of an object than they
/// are in: the start of text, or the first row groups of Parquet.
#[test]
fn head_reads_no_more_of_an_object_than_the_rows_it_shows() {
    let f = fixture("20k", &["--format", "parquet", "--row-group-size", "2000"]);
    let bucket = f.0.join("bkt");
    let size = |name: &str| std::fs::metadata(bucket.join(name)).unwrap().len();
    let group = size("t_a.parquet") / 10;
    let csv = |rows: usize| {
        let row = |i| format!("{i},\"two\nlines\",{:040}\n\n", i * 7);
        "id,t,v\n".to_string() + &(0..rows).map(row).collect::<String>()
    };
    let json = |rows: usize| {
        let row = |i| format!("{{\"id\":{i},\"v\":\"{:040}\"}}\n", i * 7);
        (0..rows).map(row).collect::<String>()
    };
    let late = json(9_000) + "{\"id\":1,\"late\":2}\n";
    // A line of white space alone is no row of JSON.
    let few = json(3).replacen('\n', "\n \t\r\n", 1);
    // Objects of 3 rows, then one of many, then one whose rows are not wanted.
    for (dir, few, many) in [("csv", csv(3), csv(9_000)), ("json", few, late.clone())] {
        for (i, text) in [&few, &few, &many, &many].into_iter().enumerate() {
            for part in ["flat", "day"] {
                let folder = match part {
                    "flat" => bucket.join(format!("flat-{dir}")),
                    _ => bucket.join(format!("part-{dir}/day={i}")),
                };
                std::fs::create_dir_all(&folder).unwrap();
                std::fs::write(folder.join(format!("{i}")), text).unwrap();
            }
        }
    }
    std::fs::create_dir_all(bucket.join("parts")).unwrap();
    for side in ["a", "b"] {
        let to = bucket.join(format!("parts/{side}"));
        std::fs::copy(bucket.join(format!("t_{side}.parquet")), to).unwrap();
    }
    std::fs::write(bucket.join("a.csv"), csv(9_000)).unwrap();
    std::fs::write(bucket.join("a.json"), &late).unwrap();
    std::fs::write(
        bucket.join("lines.json"),
        late.replace("{\"id\"", "{\n\"id\""),
    )
    .unwrap();
    let Some(server) = Server::start(&f.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let env = s3_env(&server.url);
    let head = |file: &str, rows: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .args(["head", "--csv", "-n", rows, file])
            .envs(borrowed(&env))
            .output()
            .unwrap();
        let [said, err] = [out.stdout, out.stderr].map(|b| String::from_utf8(b).unwrap());
        (out.status.code(), said, err)
    };
    let start = 128 << 10;
    let whole = size("a.csv");
    for (name, rows, most) in [
        ("a.csv", "0", start),
        ("a.csv", "10", start),
        ("a.csv", "5000", 640 << 10),
        ("a.csv", "20000", u64::MAX),
        ("a.json", "0", start),
        ("a.json", "10", start),
        ("a.json", "20000", u64::MAX),
        ("lines.json", "10", u64::MAX),
        ("flat-csv", "7", 4 * start),
        // All of the third object, and four rows of the last.
        ("flat-csv", "9010", whole + 3 * start),
        ("flat-csv", "20000", u64::MAX),
        ("part-csv", "7", 4 * start),
        ("flat-json", "7", 4 * start),
        ("part-json", "7", 4 * start),
        ("part-json", "9007", u64::MAX),
        ("t_a.parquet", "0", 2 * start),
        ("t_a.parquet", "2000", group * 3 / 2 + 2 * start),
        ("t_a.parquet", "2001", group * 5 / 2 + 2 * start),
        ("parts", "10", group * 3 / 2 + 3 * start),
        ("parts", "30000", u64::MAX),
    ] {
        let folder = bucket.join(name).is_dir();
        let local = head(bucket.join(name).to_str().unwrap(), rows);
        assert_eq!(local.0, Some(0), "{name} {rows}: {}", local.2);
        let before = server.sent();
        let remote = head(
            &format!("s3://bkt/{name}{}", ["", "/"][usize::from(folder)]),
            rows,
        );
        let sent = server.sent() - before;
        assert_eq!(remote.0, Some(0), "{name} {rows}: {}", remote.2);
        assert!(remote.1 == local.1, "{name} {rows}: other rows");
        assert!(sent <= most, "{name} {rows}: {sent} bytes, {most}");
    }
}

/// Text partitioned by its paths is downloaded whole, so of its objects' ends
/// no more are asked for than come with the first. The columns of text, so
/// partitioned or not, are those of all its objects: a name that only a later
/// one has is among them where they are JSON, and refused where they are CSV, as
/// one in Parquet is.
#[test]
fn partitioned_text_is_asked_for_once() {
    const OBJECTS: usize = 60;
    // As many requests as run at once: those of the ends on their way.
    const AHEAD: usize = 16;
    let f = fixture("1k", &["--format", "parquet"]);
    let bucket = f.0.join("bkt");
    let csv = format!("id,v\n{}", "1234567,7654321\n".repeat(3_000));
    for i in 0..OBJECTS {
        for dir in ["text", "mixed"] {
            let day = bucket.join(format!("{dir}/day={i:02}"));
            std::fs::create_dir_all(&day).unwrap();
            std::fs::write(day.join("f"), &csv).unwrap();
        }
    }
    let last = bucket.join(format!("mixed/day={}/f", OBJECTS - 1));
    std::fs::copy(bucket.join("t_a.parquet"), last).unwrap();
    for (dir, day, text) in [
        ("json", 1, "{\"id\":1,\"v\":2}\n"),
        ("json", 2, "{\"id\":1,\"v\":2,\"later\":3}\n"),
        ("unlike", 1, "id,v\n1,2\n"),
        ("unlike", 2, "id,v,later\n1,2,3\n"),
    ] {
        let day = bucket.join(format!("{dir}/day={day}"));
        std::fs::create_dir_all(&day).unwrap();
        std::fs::write(day.join("f"), text).unwrap();
        let flat = bucket.join(format!("flat-{dir}"));
        std::fs::create_dir_all(&flat).unwrap();
        // More of it than its start is read of, and all of JSON.
        let rows = text.lines().next_back().unwrap();
        let rows = format!("{rows}\n").repeat(if dir == "json" { 9_000 } else { 1 });
        std::fs::write(flat.join(day.file_name().unwrap()), format!("{text}{rows}")).unwrap();
    }
    let late = "{\"id\":1,\"v\":2,\"last\":3}\n";
    let first = bucket.join("flat-json/day=1");
    let text = std::fs::read_to_string(&first).unwrap();
    std::fs::write(&first, text + late).unwrap();
    let Some(server) = Server::start(&f.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let env = s3_env(&server.url);
    // What a run ends with and says, its requests, and the bytes sent for them.
    let run = |args: &[&str]| {
        let before = server.requests().len();
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .args(args)
            .envs(borrowed(&env))
            .output()
            .unwrap();
        let asked = server.requests().split_off(before);
        let sent = asked.iter().map(|(_, sent)| sent).sum::<u64>();
        let [said, err] = [out.stdout, out.stderr].map(|b| String::from_utf8(b).unwrap());
        (out.status.code(), said, err, asked.len(), sent)
    };
    let (text, mixed) = ("s3://bkt/text/", "s3://bkt/mixed/");
    let (code, _, err, asked, _) = run(&["compare", text, text, "-k", "day,id"]);
    assert_eq!(code, Some(0), "{err}");
    assert!(asked <= 2 * (1 + AHEAD + OBJECTS), "{asked} requests");

    let (code, said, err, asked, sent) = run(&["columns", text]);
    assert_eq!((code, said.as_str()), (Some(0), "id\nv\nday\n"), "{err}");
    assert!(asked <= 1 + AHEAD + OBJECTS, "{asked} requests");
    let most = (AHEAD + 1 + OBJECTS) as u64 * csv.len() as u64 + (32 << 10);
    assert!(sent < most, "{sent} bytes, {most}");

    for (dir, names) in [
        ("json", &["day", "id", "later", "v"][..]),
        ("flat-json", &["id", "last", "later", "v"]),
    ] {
        let (code, said, err, ..) = run(&["columns", &format!("s3://bkt/{dir}/")]);
        let mut found: Vec<&str> = said.lines().collect();
        found.sort_unstable();
        assert_eq!((code, &found[..]), (Some(0), names), "{dir}: {err}");
    }
    for (dir, header) in [("unlike", "id,v,later,day"), ("flat-unlike", "id,v,later")] {
        let (code, _, err, ..) = run(&["columns", &format!("s3://bkt/{dir}/")]);
        assert_eq!(code, Some(2), "{dir}: {err}");
        assert!(err.contains(&format!("has the header `{header}`")), "{err}");
    }

    for args in [
        &["columns", mixed][..],
        &["compare", mixed, text, "-k", "id"],
    ] {
        let (code, _, err, ..) = run(args);
        assert_eq!(code, Some(2), "{args:?}: {err}");
        let says = "s3://bkt/mixed/day=59/f is Parquet but s3://bkt/mixed/day=00/f is ";
        assert!(err.contains(says), "{args:?}: {err}");
    }
}

/// A Parquet object that says its footer is longer than it is itself, alone
/// or under a prefix, is refused for that, whatever length it says.
#[test]
fn a_footer_longer_than_its_object_is_refused() {
    let dir = std::env::temp_dir().join(format!("compara-remote-{}-{}", std::process::id(), id()));
    let f = Dir(dir);
    let bucket = f.0.join("bkt");
    std::fs::create_dir_all(bucket.join("p")).unwrap();
    let Some(server) = Server::start(&f.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let env = s3_env(&server.url);
    // 100 bytes: a footer of 89 leaves three for the four the file begins with.
    for len in [89, 1 << 20, u32::MAX] {
        let mut file = [&b"PAR1"[..], &[0; 88]].concat();
        file.extend_from_slice(&len.to_le_bytes());
        file.extend_from_slice(b"PAR1");
        std::fs::write(bucket.join("p/one.parquet"), file).unwrap();
        for spec in ["s3://bkt/p/one.parquet", "s3://bkt/p/"] {
            let out = Command::new(env!("CARGO_BIN_EXE_compara"))
                .args(["columns", spec])
                .envs(borrowed(&env))
                .output()
                .unwrap();
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(2), "{spec}, {len}: {err}");
            let says = format!("the parquet footer is longer than the file: {len} bytes");
            assert!(err.contains(&says), "{spec}, {len}: {err}");
            assert!(err.contains("write it again"), "{spec}, {len}: {err}");
        }
    }
}

/// An export sent to object storage under a heap limit that does not hold
/// eight of its parts beside the rest is sent as many at a time as fit, or
/// refused: a run that had compared its files ended on signal 6. And a part
/// takes no more than the file has left.
#[cfg(target_os = "linux")]
#[test]
fn an_upload_sends_as_many_parts_at_once_as_there_is_room_for() {
    let dir = std::env::temp_dir().join(format!("compara-remote-{}-{}", std::process::id(), id()));
    let f = Dir(dir);
    let bucket = f.0.join("bkt");
    std::fs::create_dir_all(&bucket).unwrap();
    let rows = |text: &str| {
        let text = text.repeat(990);
        (0..16_000).fold(String::from("id,v\n"), |all, i| {
            all + &format!("{i},{text}\n")
        })
    };
    let local = |n: &str| f.0.join(n).to_string_lossy().into_owned();
    let (a, b) = (local("a.csv"), local("b.csv"));
    std::fs::write(&a, rows("x")).unwrap();
    std::fs::write(&b, rows("y")).unwrap();
    // Every part is read slowly, so that all there is room for are in flight.
    let slow = ["--fault", "dribble", "--fault-puts", "--fault-every", "1"];
    let slow = [&slow[..], &["--rate", "32000000"]].concat();
    let Some(server) = Server::start(&f.0, &slow) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let export = |mb: usize, dest: &str, env: &[(&str, &str)]| {
        let args = ["compare", &a, &b, "-k", "id", "--engine", "turbo"];
        let args = [&args[..], &["--threads", "1", "--export-dir", dest]].concat();
        run_under(mb, &args, env)
    };
    let (code, err) = export(1024, &local("out"), &[]);
    assert_eq!(code, Some(1), "{err}");
    let want = std::fs::read(local("out/changed.csv")).unwrap();
    assert!(want.len() > 30 << 20);
    let mut env = s3_env(&server.url);
    env.push(("COMPARA_UPLOAD_ONE_SHOT", "1".into()));
    // Eight of these parts are not to be had at the first limit; the
    // last part is longer than its limit, and than the file.
    let parts = [("4000000", 36), ("4000000", 128), ("2000000000", 128)];
    for (part, mb) in parts {
        let env = [&borrowed(&env)[..], &[("COMPARA_UPLOAD_PART", part)]].concat();
        let up = format!("up-{part}-{mb}");
        let (code, err) = export(mb, &format!("s3://bkt/{up}/"), &env);
        if code == Some(1) {
            let sent = std::fs::read(bucket.join(up).join("changed.csv")).unwrap();
            assert!(sent == want, "parts of {part}, {mb} MB: another file");
        } else {
            let short = code == Some(2) && err.contains("out of memory");
            assert!(
                short && mb < 128,
                "parts of {part}, {mb} MB: {code:?}: {err}"
            );
        }
    }
}

/// A prefix, a pattern or a Delta table in object storage of so many objects
/// that their list does not fit the heap limit is refused for that, as a
/// directory's is: their names are kept several times over, and the store's
/// client reads a thousand of them at a time, and both ended the run on
/// signal 6. Where the list fits, the run goes on to read the objects, which
/// this server refuses: what is tested is the list.
#[cfg(target_os = "linux")]
#[test]
fn a_list_of_objects_too_long_for_the_heap_limit_is_refused() {
    // Few objects with long names: an object costs the time, its name the
    // memory.
    const OBJECTS: usize = 3_000;
    let below: Vec<String> = (0..4)
        .map(|i| format!("k{i}={}", "x".repeat(200)))
        .collect();
    let below = below.join("/");
    let dir = std::env::temp_dir().join(format!("compara-remote-{}-{}", std::process::id(), id()));
    let f = Dir(dir);
    let table = f.0.join("bkt/t");
    let parts = table.join("data").join(&below);
    std::fs::create_dir_all(&parts).unwrap();
    let mut commit = String::new();
    for i in 0..OBJECTS {
        let part = format!("part-{i:05}.csv");
        std::fs::write(parts.join(&part), "id,v\n1,1\n").unwrap();
        commit.push_str(&format!(
            "{{\"add\":{{\"path\":\"data/{below}/{part}\"}}}}\n"
        ));
    }
    std::fs::create_dir(table.join("_delta_log")).unwrap();
    std::fs::write(table.join(format!("_delta_log/{:020}.json", 0)), commit).unwrap();
    let csv = f.0.join("none-of-them.csv");
    std::fs::write(&csv, "id,v\nx,1\n").unwrap();
    let refuses = ["--fault", "http-403", "--fault-every", "1"];
    let Some(server) = Server::start(&f.0, &refuses) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let env = s3_env(&server.url);
    let lists = |spec: &str| {
        let mut refusals = 0;
        for mb in (8..=24).step_by(4).chain([128]) {
            let out = Command::new("bash")
                .args([
                    "-c",
                    &format!("ulimit -d {}; exec \"$0\" \"$@\"", mb * 1024),
                ])
                .args([env!("CARGO_BIN_EXE_compara"), "compare", spec])
                .arg(&csv)
                .args(["-k", "id", "--summary"])
                .envs(borrowed(&env))
                .env_remove("COMPARA_MEMORY")
                .output()
                .unwrap();
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(2), "{spec}, {mb} MB: {err}");
            let listed = err.contains("lacked the necessary privileges");
            assert!(
                listed || (mb < 128 && err.contains("out of memory")),
                "{spec}, {mb} MB: {err}"
            );
            refusals += usize::from(err.contains("the list of the files"));
        }
        assert!(refusals > 0, "{spec}");
    };
    std::thread::scope(|s| {
        s.spawn(|| lists("s3://bkt/t/data/"));
        s.spawn(|| lists("s3://bkt/t/data/**/part-0000*.csv"));
        s.spawn(|| lists("s3://bkt/t"));
    });
}

/// What goes wrong says what it is: a missing object, a refused one, a
/// compression this does not read.
#[test]
fn remote_failures_name_the_problem() {
    let f = fixture("1k", &[]);
    let Some(server) = Server::start(&f.0, &[]) else {
        return;
    };
    let u = server.url.clone();
    let (code, err, ..) = compare(
        &format!("{u}/bkt/missing.csv"),
        &format!("{u}/bkt/t_b.csv"),
        &KEY,
        &[],
        None,
    );
    assert_eq!(code, 2, "{err}");
    assert!(
        err.contains("not found") && err.contains("missing.csv"),
        "{err}"
    );
    let env = s3_env(&u);
    let (code, err, ..) = compare(
        "s3://bkt/missing.parquet",
        &format!("{u}/bkt/t_b.csv"),
        &KEY,
        &borrowed(&env),
        None,
    );
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("not found"), "{err}");
    drop(server);
    let Some(private) = Server::start(&f.0, &["--private"]) else {
        return;
    };
    let (code, err, ..) = compare(
        &format!("{}/bkt/t_a.csv", private.url),
        &format!("{}/bkt/t_b.csv", private.url),
        &KEY,
        &[],
        None,
    );
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("403"), "{err}");
}

/// `columns` on a remote Parquet object reads its footer and nothing else.
#[test]
fn columns_of_a_remote_parquet_file_read_only_the_footer() {
    let f = fixture("20k", &["--format", "parquet"]);
    let Some(server) = Server::start(&f.0, &[]) else {
        return;
    };
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(["columns", &format!("{}/bkt/t_a.parquet", server.url)])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let names = String::from_utf8_lossy(&out.stdout);
    assert!(names.lines().any(|l| l == "txn_id"), "{names}");
    assert!(
        server.sent() < 70_000,
        "columns fetched {} bytes",
        server.sent()
    );
}

/// A server that gives no end of an object by `bytes=-n` is read from its
/// start, then in ranges that name their first byte, to the local answer:
/// one that answers 501 (Fastly, in front of GitHub's release assets) or 416
/// with no size. They had been an error (501, after three more tries) and an
/// empty file (416). Parquet still fetches its footer and the columns asked
/// for, not the file. One that sends the whole object is a download, as
/// before. A server that refuses every range says so, and what to do; one
/// that claims to send more than was asked is not read on.
#[test]
fn a_server_that_takes_no_suffix_range_is_read_in_ranges() {
    let f = fixture("20k", &["--format", "parquet"]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    assert!(std::fs::metadata(bucket.join("t_a.csv")).unwrap().len() > 4 << 16);
    // Parts of 64 KB: a whole answer is then larger than a part.
    let env = [("COMPARA_FETCH_PART", "65536")];
    for mode in ["suffix-501", "suffix-416", "suffix-200"] {
        let Some(server) = Server::start(&f.0, &["--fault", mode]) else {
            eprintln!("skipping: no python to run the object server");
            return;
        };
        let u = &server.url;
        let got = compare_urls(
            &format!("{u}/bkt/t_a.csv"),
            &format!("{u}/bkt/t_b.csv"),
            &env,
        );
        assert_eq!(
            (want.0, &want.2, &want.3),
            (got.0, &got.2, &got.3),
            "{mode}: {}",
            got.1
        );
        let ranged = server
            .requests()
            .iter()
            .filter(|(range, sent)| {
                range.starts_with("bytes=") && !range.starts_with("bytes=-") && *sent > 0
            })
            .count();
        if mode != "suffix-200" {
            assert!(ranged >= 8, "{mode}: {ranged} ranges by their first byte");
        }
        let start = server.requests().len();
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .args(["columns", &format!("{u}/bkt/t_a.parquet")])
            .output()
            .unwrap();
        assert!(out.status.success(), "{mode}: {out:?}");
        let names = String::from_utf8_lossy(&out.stdout);
        assert!(names.lines().any(|l| l == "txn_id"), "{mode}: {names}");
        let sent: u64 = server.requests()[start..].iter().map(|r| r.1).sum();
        let size = std::fs::metadata(bucket.join("t_a.parquet")).unwrap().len();
        // The start and the end, 64 KB each; a whole answer is the file.
        if mode != "suffix-200" {
            assert!(
                sent < 140_000,
                "{mode}: columns fetched {sent} of {size} bytes"
            );
        }
    }
    let Some(server) = Server::start(&f.0, &["--fault", "ranges-501"]) else {
        return;
    };
    let u = &server.url;
    let (code, err, ..) = compare_urls(
        &format!("{u}/bkt/t_a.csv"),
        &format!("{u}/bkt/t_b.csv"),
        &[],
    );
    assert_eq!(code, 2, "{err}");
    assert!(
        err.contains("/bkt/t_")
            && err.contains("bytes=-65536")
            && err.contains("HTTP 501")
            && err.contains("download it first"),
        "{err}"
    );
    // Not asked again: 501 says the server does not do it.
    assert!(server.requests().len() <= 4, "{:?}", server.requests());
    drop(server);
    let Some(server) = Server::start(&f.0, &["--fault", "wide"]) else {
        return;
    };
    let u = &server.url;
    let (code, err, ..) = compare_urls(
        &format!("{u}/bkt/t_a.csv"),
        &format!("{u}/bkt/t_b.csv"),
        &[],
    );
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("more than the 65536 bytes asked for"), "{err}");
}

/// An object store that gives no end of an object by `bytes=-n` (a 501, as
/// Fastly answers it: an S3-compatible endpoint behind it) is read as a
/// plain HTTP server is, from its start and then in ranges by their first
/// byte, to the local answer, CSV and Parquet, one object or the parts under
/// a prefix. object_store had asked again after the 501 ten times, for
/// seconds to minutes by its random backoff, and then the read was an error.
/// Once refused, a store is not asked for another object's end that way.
/// A store that refuses every range says so at once, and what to do.
#[test]
fn a_store_that_takes_no_suffix_range_is_read_in_ranges() {
    let f = fixture("20k", &["--format", "parquet"]);
    let bucket = f.0.join("bkt");
    for side in ["a", "b"] {
        let csv = std::fs::read_to_string(bucket.join(format!("t_{side}.csv"))).unwrap();
        let (header, rows) = csv.split_once('\n').unwrap();
        let rows: Vec<&str> = rows.lines().collect();
        let dir = bucket.join(format!("parts-{side}"));
        std::fs::create_dir_all(&dir).unwrap();
        for (i, chunk) in rows.chunks(rows.len().div_ceil(4)).enumerate() {
            let body = format!("{header}\n{}\n", chunk.join("\n"));
            std::fs::write(dir.join(format!("p{i}.csv")), body).unwrap();
        }
    }
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let Some(server) = Server::start(&f.0, &["--fault", "suffix-501"]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let env = s3_env(&server.url);
    let env = borrowed(&env);
    // One object at a time, so that each is asked after the one before.
    let one_by_one = [&env[..], &[("COMPARA_FETCH_CONCURRENCY", "1")]].concat();
    let limit = Some(std::time::Duration::from_secs(30));
    for (a, b, extra) in [
        ("t_a.csv", "t_b.csv", &[][..]),
        ("t_a.parquet", "t_b.parquet", &["-c", "amount"][..]),
        ("parts-a", "parts-b", &[][..]),
    ] {
        let args = [&KEY[..], extra].concat();
        let want = compare(&local(a), &local(b), &args, &[], None);
        let start = server.requests().len();
        let started = std::time::Instant::now();
        let prefix = a.starts_with("parts");
        let slash = if prefix { "/" } else { "" };
        let got = compare_within(
            Command::new(env!("CARGO_BIN_EXE_compara")),
            &format!("s3://bkt/{a}{slash}"),
            &format!("s3://bkt/{b}{slash}"),
            &args,
            if prefix { &one_by_one } else { &env },
            None,
            limit,
        );
        assert_eq!(
            (want.0, &want.2, &want.3),
            (got.0, &got.2, &got.3),
            "{a}: {}",
            got.1
        );
        // A suffix refused is not asked again, nor asked of the next part:
        // A's first and B's.
        let refused = server.requests()[start..]
            .iter()
            .filter(|(range, _)| range.starts_with("bytes=-"))
            .count();
        assert!(refused <= 2, "{a}: {refused} suffix ranges asked");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(20),
            "{a}: {:?}",
            started.elapsed()
        );
    }
    drop(server);
    let Some(server) = Server::start(&f.0, &["--fault", "ranges-501"]) else {
        return;
    };
    let env = s3_env(&server.url);
    let (code, err, ..) = compare_within(
        Command::new(env!("CARGO_BIN_EXE_compara")),
        "s3://bkt/t_a.csv",
        "s3://bkt/t_b.csv",
        &KEY,
        &borrowed(&env),
        None,
        limit,
    );
    assert_eq!(code, 2, "{err}");
    assert!(
        err.contains("s3://bkt/t_")
            && err.contains("bytes=-65536")
            && err.contains("bytes=0-65535")
            && err.contains("HTTP 501")
            && err.contains("download it first"),
        "{err}"
    );
    // The end and the start of each file, each asked once.
    assert!(server.requests().len() <= 4, "{:?}", server.requests());
    // Under a prefix the listing gave the size: the end by its first byte.
    let (code, err, ..) = compare_within(
        Command::new(env!("CARGO_BIN_EXE_compara")),
        "s3://bkt/parts-a/",
        "s3://bkt/parts-b/",
        &KEY,
        &borrowed(&env),
        None,
        limit,
    );
    assert_eq!(code, 2, "{err}");
    assert!(
        err.contains("end by its first byte") && err.contains("download it first"),
        "{err}"
    );
}

/// A URL whose first request is redirected (GitHub sends a release asset to
/// a signed URL on its CDN) has its parts asked where it was sent, not each
/// redirected again, to the local answer; once that refuses them, as a
/// signed URL does when it expires, the URL itself is asked again.
#[test]
fn a_redirected_url_is_read_where_it_was_sent() {
    let f = fixture("20k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    // Parts of 64 KB: about sixty a file.
    let env = [("COMPARA_FETCH_PART", "65536")];
    for extra in [&[][..], &["--expire-after", "20"][..]] {
        let args = [&["--redirect"][..], extra].concat();
        let Some(server) = Server::start(&f.0, &args) else {
            eprintln!("skipping: no python to run the object server");
            return;
        };
        let u = &server.url;
        let got = compare_urls(
            &format!("{u}/go/bkt/t_a.csv"),
            &format!("{u}/go/bkt/t_b.csv"),
            &env,
        );
        assert_eq!(
            (want.0, &want.2, &want.3),
            (got.0, &got.2, &got.3),
            "{extra:?}: {}",
            got.1
        );
        let log = std::fs::read_to_string(&server.log).unwrap();
        let redirected = log.lines().filter(|l| l.contains("\"/go/")).count();
        if extra.is_empty() {
            // The first request of each file.
            assert_eq!(redirected, 2, "{log}");
        } else {
            // Refused where they were sent, then sent there again.
            let refused = log
                .lines()
                .filter(|l| l.contains("signed=") && l.contains("\"sent\": 0"))
                .count();
            assert!(refused > 0 && redirected > 2, "{log}");
        }
    }
}

/// A made-up credential, in the URLs [`no_credential_in_a_url_is_shown`]
/// reads; its `)` is one a query string can hold, where a message that
/// cut a URL at the first `)` showed the rest.
const SECRET: &str = "x)SECRETnot-a-real-key";

/// `compara compare a b` with the report and the summary written, and
/// everything it said: exit code, then stdout, stderr, the summary and the
/// report, one after the other.
fn said_all(a: &str, b: &str, env: &[(&str, &str)]) -> (i32, String) {
    let dir = std::env::temp_dir().join(format!("compara-said-{}-{}", std::process::id(), id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(["compare", a, b])
        .args(KEY)
        .arg("--json")
        .arg(dir.join("summary.json"))
        .arg("-o")
        .arg(dir.join("report.html"))
        .arg("--no-compress")
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = std::time::Instant::now();
    while child.try_wait().unwrap().is_none() && started.elapsed().as_secs() < 60 {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let _ = child.kill();
    let out = child.wait_with_output().unwrap();
    let mut all = String::from_utf8_lossy(&out.stdout).into_owned();
    all.push_str(&String::from_utf8_lossy(&out.stderr));
    for name in ["summary.json", "report.html"] {
        all.push_str(&std::fs::read_to_string(dir.join(name)).unwrap_or_default());
    }
    let _ = std::fs::remove_dir_all(&dir);
    (out.status.code().unwrap_or(-1), all)
}

/// A credential in a URL is never shown: not in an error, a step line, the
/// summary or the report. A redirect to a signed URL (`?sig=…`) whose parts
/// then fail -- a reset connection, a body cut short, a stall, a 403, a 500
/// -- names the URL given; so does a URL given with a token in its query or
/// a password before its host, read or not found, a proxy's with one, and
/// an output URL that refuses the upload. The reset had shown the
/// signature's end (`error sending request<rest>): …`), and every URL given
/// was shown whole.
#[test]
fn no_credential_in_a_url_is_shown() {
    let f = fixture("20k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let quick = [
        ("COMPARA_FETCH_PART", "65536"),
        ("COMPARA_READ_TIMEOUT", "1"),
    ];
    let secret = SECRET.trim_start_matches("x)");
    // Every case is run before any is failed, so a failure lists them all.
    let mut shown: Vec<(String, String)> = Vec::new();
    let mut check = |case: &str, all: &str| {
        if all.contains(secret) {
            shown.push((case.to_string(), all.to_string()));
        }
    };
    for fault in ["reset", "drop", "stall", "http-403", "http-500"] {
        let Some(server) = Server::start(
            &f.0,
            &[
                "--redirect",
                "--secret",
                SECRET,
                "--fault",
                fault,
                "--fault-at",
                "1",
                "--fault-every",
                "1",
            ],
        ) else {
            eprintln!("skipping: no python to run the object server");
            return;
        };
        let given = format!("{}/go/bkt/t_a.csv", server.url);
        // A short read timeout only for the stall: under it the resets
        // too end as a stall, which names no URL.
        let env = if fault == "stall" {
            &quick[..]
        } else {
            &quick[..1]
        };
        let (code, all) = said_all(&given, &local("t_b.csv"), env);
        assert_eq!(code, 2, "{fault}: {all}");
        assert!(all.contains(&given), "{fault}: {all}");
        check(fault, &all);
    }
    let Some(server) = Server::start(&f.0, &["--redirect", "--secret", SECRET]) else {
        return;
    };
    let u = &server.url;
    let host = u.strip_prefix("http://").unwrap();
    let (code, all) = said_all(&format!("{u}/go/bkt/t_a.csv"), &local("t_b.csv"), &quick);
    assert_eq!(code, 1, "{all}");
    check("redirected, read", &all);
    for (case, a, code) in [
        ("query, read", format!("{u}/bkt/t_a.csv?token={SECRET}"), 1),
        (
            "password, read",
            format!("http://u:{secret}@{host}/bkt/t_a.csv"),
            1,
        ),
        (
            "query, not found",
            format!("{u}/bkt/nope.csv?token={SECRET}"),
            2,
        ),
        (
            "password, not found",
            format!("http://u:{secret}@{host}/bkt/nope.csv"),
            2,
        ),
    ] {
        let (got, all) = said_all(&a, &local("t_b.csv"), &quick);
        assert_eq!(got, code, "{a}: {all}");
        assert!(all.contains(&format!("{host}/bkt/")), "{a}: {all}");
        check(case, &all);
    }
    let proxy = format!("http://u:{secret}@127.0.0.1:9");
    let (code, all) = said_all(
        &format!("{u}/bkt/t_a.csv"),
        &local("t_b.csv"),
        &[
            ("NO_PROXY", ""),
            ("no_proxy", ""),
            ("HTTP_PROXY", &proxy),
            ("HTTPS_PROXY", &proxy),
        ],
    );
    assert_eq!(code, 2, "{all}");
    assert!(all.contains("a proxy is set: http://"), "{all}");
    check("proxy", &all);
    drop(server);
    let Some(server) = Server::start(
        &f.0,
        &["--fault", "http-403", "--fault-every", "1", "--fault-puts"],
    ) else {
        return;
    };
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(["compare", &local("t_a.csv"), &local("t_b.csv")])
        .args(KEY)
        .args([
            "--json",
            &format!("{}/out/summary.json?sig={SECRET}", server.url),
        ])
        .output()
        .unwrap();
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(out.status.code(), Some(2), "{all}");
    assert!(all.contains("403"), "{all}");
    check("output URL", &all);
    let cases: Vec<&str> = shown.iter().map(|(case, _)| case.as_str()).collect();
    let all: Vec<String> = shown.iter().map(|(c, all)| format!("{c}: {all}")).collect();
    assert!(
        shown.is_empty(),
        "shown in {} cases: {}\n{}",
        cases.len(),
        cases.join("; "),
        all.join("\n---\n")
    );
}

/// Outputs to object storage: the report, the summary and the export land in
/// the bucket as they would on disk, in one request or as a multipart upload;
/// `--json -` is the summary on standard output.
#[test]
fn outputs_reach_object_storage_and_stdout() {
    let f = fixture("20k", &[]);
    let Some(server) = Server::start(&f.0, &[]) else {
        return;
    };
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    for (one_shot, part) in [("", ""), ("1000", "200000")] {
        let mut env = s3_env(&server.url);
        if !one_shot.is_empty() {
            env.push(("COMPARA_UPLOAD_ONE_SHOT", one_shot.into()));
            env.push(("COMPARA_UPLOAD_PART", part.into()));
        }
        let prefix = format!("out{}", id());
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .args(["compare", &local("t_a.csv"), &local("t_b.csv")])
            .args(KEY)
            .args(["-o", &format!("s3://bkt/{prefix}/report.html")])
            .args(["--json", &format!("s3://bkt/{prefix}/summary.json")])
            .args(["--export-dir", &format!("s3://bkt/{prefix}/export/")])
            .envs(borrowed(&env))
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(want.0), "{out:?}");
        let up = bucket.join(&prefix);
        assert!(std::fs::metadata(up.join("report.html")).unwrap().len() > 1000);
        let mut v: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(up.join("summary.json")).unwrap())
                .unwrap();
        v.as_object_mut().unwrap().remove("meta");
        assert_eq!(v.to_string(), want.2, "{one_shot}: summary");
        let mut rows = String::new();
        for n in ["added.csv", "changed.csv", "removed.csv"] {
            rows.push_str(&std::fs::read_to_string(up.join("export").join(n)).unwrap());
        }
        assert_eq!(rows, want.3, "{one_shot}: exported rows");
    }
    // The summary alone on stdout; the counts line on stderr.
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(["compare", &local("t_a.csv"), &local("t_b.csv")])
        .args(KEY)
        .args(["--json", "-"])
        .output()
        .unwrap();
    let mut v: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("stdout is the summary");
    v.as_object_mut().unwrap().remove("meta");
    assert_eq!(v.to_string(), want.2);
    assert!(String::from_utf8_lossy(&out.stderr).contains("matched"));
}

/// A multipart upload where the system gives some threads but not as many
/// as the upload could send its parts from lands whole, its parts sent from
/// the threads there are or from the calling thread: never a panic or a
/// hang.
#[test]
fn a_multipart_upload_lands_whole_under_a_partial_thread_budget() {
    if !cfg!(target_os = "linux") {
        eprintln!("skipping: thread stacks count against `ulimit -d` on Linux");
        return;
    }
    let f = fixture("20k", &[]);
    let Some(server) = Server::start(&f.0, &[]) else {
        return;
    };
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    // By name, so the connections' lookups want threads too; parts small
    // enough that each export is a dozen or more.
    let mut env = s3_env(&server.url.replace("127.0.0.1", "localhost"));
    env.push(("COMPARA_UPLOAD_ONE_SHOT", "1".into()));
    env.push(("COMPARA_UPLOAD_PART", "4096".into()));
    for n in [2, 4, 6, 8, 10] {
        let prefix = format!("out{}", id());
        let mut cmd = with_threads(n);
        cmd.args(["compare", &local("t_a.csv"), &local("t_b.csv")])
            .args(KEY)
            .args(["--export-dir", &format!("s3://bkt/{prefix}/")])
            .envs(borrowed(&env))
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = cmd.spawn().unwrap();
        let started = std::time::Instant::now();
        while child.try_wait().unwrap().is_none() {
            if started.elapsed() > std::time::Duration::from_secs(60) {
                let _ = child.kill();
                panic!("about {n} threads: no exit within 60 s");
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let out = child.wait_with_output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(want.0), "about {n} threads: {err}");
        let mut rows = String::new();
        for name in ["added.csv", "changed.csv", "removed.csv"] {
            rows.push_str(&std::fs::read_to_string(bucket.join(&prefix).join(name)).unwrap());
        }
        assert_eq!(rows, want.3, "about {n} threads: exported rows");
    }
}

/// A server that drops some ranged requests is retried through; an object
/// overwritten part-way through the download is an error, not a file stitched
/// together from two versions.
#[test]
fn transient_failures_are_retried_and_an_overwrite_is_caught() {
    let f = fixture("200k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    let Some(flaky) = Server::start(&f.0, &["--flaky", "3"]) else {
        return;
    };
    let u = &flaky.url;
    // Small parts, so there are enough requests for some to fail.
    let env = [("COMPARA_FETCH_CONCURRENCY", "2")];
    let got = compare(
        &format!("{u}/bkt/t_a.csv"),
        &format!("{u}/bkt/t_b.csv"),
        &KEY,
        &env,
        None,
    );
    assert_eq!(
        (want.0, &want.2, &want.3),
        (got.0, &got.2, &got.3),
        "flaky: {}",
        got.1
    );
    drop(flaky);
    let Some(changing) = Server::start(&f.0, &["--overwrite-after", "2"]) else {
        return;
    };
    let u = &changing.url;
    let (code, err, ..) = compare(
        &format!("{u}/bkt/t_a.csv"),
        &local("t_b.csv"),
        &KEY,
        &[],
        None,
    );
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("changed while it was being read"), "{err}");
}

/// `compare_within` a minute, of the program as it is, over `a` and `b`.
fn compare_urls(a: &str, b: &str, env: &[(&str, &str)]) -> (i32, String, String, String) {
    compare_within(
        Command::new(env!("CARGO_BIN_EXE_compara")),
        a,
        b,
        &KEY,
        env,
        None,
        Some(std::time::Duration::from_secs(60)),
    )
}

/// A server that stops answering is given up on after the read timeout (1 s
/// here) and asked again: a part whose answer never comes, or stops after
/// its headers, still reads to the local answer, over HTTP and S3, where it
/// had hung for good, and so does a transfer whose every request in flight
/// stalls once. One that stalls every time is an error once it has sent
/// nothing for twice the timeout, however many requests and tries that is
/// (it had been each request's four tries), that names the URL, says it
/// stalled and what to do. One that keeps sending, if only 1 KB a second, is
/// waited for: the timeout is the wait for each piece, not for the whole.
#[test]
fn a_stalled_server_is_asked_again_and_a_slow_one_waited_for() {
    let f = fixture("20k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    let quick = [
        ("COMPARA_READ_TIMEOUT", "1"),
        ("COMPARA_FETCH_PART", "65536"),
    ];
    for (mode, s3) in [
        ("stall", false),
        ("silent", false),
        ("stall", true),
        ("silent", true),
    ] {
        let Some(server) = Server::start(&f.0, &["--fault", mode, "--fault-at", "10"]) else {
            eprintln!("skipping: no python to run the object server");
            return;
        };
        let u = &server.url;
        let mut env = if s3 { s3_env(u) } else { Vec::new() };
        env.extend(quick.iter().map(|(k, v)| (*k, v.to_string())));
        let (a, b) = if s3 {
            (
                "s3://bkt/t_a.csv".to_string(),
                "s3://bkt/t_b.csv".to_string(),
            )
        } else {
            (format!("{u}/bkt/t_a.csv"), format!("{u}/bkt/t_b.csv"))
        };
        let got = compare_urls(&a, &b, &borrowed(&env));
        assert_eq!(
            (want.0, &want.2, &want.3),
            (got.0, &got.2, &got.3),
            "{mode}, s3 {s3}: {}",
            got.1
        );
    }

    // A over the URL, B local: after A's end, its first sixteen parts, all
    // in flight together, each stalled once. Silent for the timeout and the
    // pause before the next try, inside the budget of twice the timeout: the
    // next try has the timeout, less that pause, to answer. 6 s here, room for
    // a slow runner: at 3 s a Windows runner once ran past it. HTTP and S3 at
    // once, so the wait is paid once; a failure says when the server had
    // each request, to tell a client that asked late from a server that
    // answered late.
    let b = local("t_b.csv");
    let runs = std::thread::scope(|scope| {
        let runs: Vec<_> = [false, true]
            .into_iter()
            .map(|s3| {
                let (f, b) = (&f, &b);
                scope.spawn(move || {
                    let server = Server::start(
                        &f.0,
                        &[
                            "--fault",
                            "stall",
                            "--fault-at",
                            "1",
                            "--fault-every",
                            "1",
                            "--fault-max",
                            "16",
                            "--timing",
                        ],
                    )?;
                    let u = &server.url;
                    let mut env = if s3 { s3_env(u) } else { Vec::new() };
                    env.push(("COMPARA_READ_TIMEOUT", "6".into()));
                    env.push(("COMPARA_FETCH_PART", "65536".into()));
                    let a = if s3 {
                        "s3://bkt/t_a.csv".to_string()
                    } else {
                        format!("{u}/bkt/t_a.csv")
                    };
                    let asked = unix_ms();
                    let got = compare_urls(&a, b, &borrowed(&env));
                    let times = server.timing(asked);
                    Some((s3, got, times))
                })
            })
            .collect();
        runs.into_iter()
            .map(|r| r.join().unwrap())
            .collect::<Option<Vec<_>>>()
    });
    let Some(runs) = runs else {
        return;
    };
    for (s3, got, times) in runs {
        assert_eq!(
            (want.0, &want.2, &want.3),
            (got.0, &got.2, &got.3),
            "every request stalled once, s3 {s3}: {}\nthe server's times, in ms after compara started:\n{times}",
            got.1
        );
    }

    for (at, s3) in [("0", false), ("10", false), ("0", true), ("10", true)] {
        let Some(server) = Server::start(
            &f.0,
            &["--fault", "stall", "--fault-at", at, "--fault-every", "1"],
        ) else {
            return;
        };
        let u = &server.url;
        let mut env = if s3 { s3_env(u) } else { Vec::new() };
        env.extend(quick.iter().map(|(k, v)| (*k, v.to_string())));
        let (a, b) = if s3 {
            (
                "s3://bkt/t_a.csv".to_string(),
                "s3://bkt/t_b.csv".to_string(),
            )
        } else {
            (format!("{u}/bkt/t_a.csv"), format!("{u}/bkt/t_b.csv"))
        };
        let started = std::time::Instant::now();
        let (code, err, ..) = compare_urls(&a, &b, &borrowed(&env));
        assert_eq!(code, 2, "from {at}, s3 {s3}: {err}");
        assert!(
            err.contains("t_") && err.contains("sent nothing for 2 s on any request"),
            "from {at}, s3 {s3}: {err}"
        );
        assert!(err.contains("COMPARA_READ_TIMEOUT"), "{err}");
        // Twice the timeout, and the time to see it; it had been four tries
        // (HTTP), or the store's own retries for three minutes (S3).
        assert!(
            started.elapsed().as_secs() < 10,
            "from {at}, s3 {s3}: {:?}",
            started.elapsed()
        );
    }

    let small = fixture("30", &[]);
    let bucket = small.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    for s3 in [false, true] {
        // About 6 KB a side: 6 s at 1 KB a second, twice the timeout.
        let Some(server) = Server::start(&small.0, &["--fault", "dribble", "--fault-every", "1"])
        else {
            return;
        };
        let u = &server.url;
        let mut env = if s3 { s3_env(u) } else { Vec::new() };
        env.push(("COMPARA_READ_TIMEOUT", "3".into()));
        let (a, b) = if s3 {
            (
                "s3://bkt/t_a.csv".to_string(),
                "s3://bkt/t_b.csv".to_string(),
            )
        } else {
            (format!("{u}/bkt/t_a.csv"), format!("{u}/bkt/t_b.csv"))
        };
        let got = compare_urls(&a, &b, &borrowed(&env));
        assert_eq!(
            (want.0, &want.2, &want.3),
            (got.0, &got.2, &got.3),
            "dribble, s3 {s3}: {}",
            got.1
        );
    }
}

/// Files for the PUT tests, in a directory the object server serves: `a.csv`
/// with no rows, so that `compare a.csv <b> -k id --export-dir URL` sends
/// B's rows first, as `added.csv`; `small.csv` (6.6 KB of rows),
/// `medium.csv` (205 KB) and `big.csv` (8.4 MB).
fn put_fixture() -> Dir {
    let dir =
        Dir(std::env::temp_dir().join(format!("compara-put-{}-{}", std::process::id(), id())));
    std::fs::create_dir_all(dir.0.join("bkt")).unwrap();
    std::fs::write(dir.0.join("a.csv"), "id,v\n").unwrap();
    let rows = |n: usize| {
        let mut text = String::from("id,v\n");
        for i in 0..n {
            text.push_str(&format!("{i:08},{:032}\n", i * 7));
        }
        text
    };
    std::fs::write(dir.0.join("small.csv"), rows(160)).unwrap();
    std::fs::write(dir.0.join("medium.csv"), rows(5_000)).unwrap();
    std::fs::write(dir.0.join("big.csv"), rows(200_000)).unwrap();
    dir
}

/// `compare a.csv <b> -k id --export-dir URL`, the object server failing
/// every PUT with `mode` (and `extra` arguments), within a minute: the exit,
/// the error, the file the server wrote, how long it took, and the URL.
fn put_export(
    root: &Dir,
    b: &str,
    mode: &str,
    timeout: &str,
    extra: &[&str],
) -> (
    std::process::ExitStatus,
    String,
    Option<Vec<u8>>,
    std::time::Duration,
    String,
) {
    let server = Server::start(
        &root.0,
        &[
            &["--fault", mode, "--fault-puts", "--fault-every", "1"],
            extra,
        ]
        .concat(),
    )
    .unwrap();
    let name = format!("{mode}{}", id());
    let dest = format!("{}/bkt/{name}/", server.url);
    let started = std::time::Instant::now();
    let mut child = Command::new(env!("CARGO_BIN_EXE_compara"))
        .arg("compare")
        .arg(root.0.join("a.csv"))
        .arg(root.0.join(b))
        .args(["-k", "id", "--export-dir", &dest])
        .env("COMPARA_READ_TIMEOUT", timeout)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    while child.try_wait().unwrap().is_none() && started.elapsed().as_secs() < 60 {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let _ = child.kill();
    let out = child.wait_with_output().unwrap();
    let written = std::fs::read(root.0.join("bkt").join(&name).join("added.csv")).ok();
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    (out.status, err, written, started.elapsed(), dest)
}

/// A plain PUT whose connection the server resets, or closes half-way, under
/// a body of megabytes is an error that names the URL and says so: the
/// process had been killed by SIGPIPE, exit 141 and no word.
#[test]
fn a_put_whose_connection_the_server_closes_is_an_error() {
    if python().is_none() {
        eprintln!("skipping: no python to run the object server");
        return;
    }
    let root = put_fixture();
    // The write that meets the reset fails with ECONNRESET or, after it,
    // with EPIPE, which raised the SIGPIPE: most runs, not all, so four.
    for mode in ["reset", "reset", "reset", "reset", "drop"] {
        let (status, err, _, _, dest) = put_export(&root, "big.csv", mode, "1", &[]);
        // Not a signal.
        assert_eq!(status.code(), Some(2), "{mode}: {status:?} {err}");
        assert!(
            err.contains(&format!("cannot write {dest}added.csv")),
            "{mode}: {err}"
        );
    }
}

/// A plain PUT to a server that stops -- never reading it, or reading it all
/// and never answering -- ends in an error that names the URL, says what
/// happened, the pace it gives up below and what to do, within the read
/// timeout and the time the body would take at 16 KB/s, where it had waited
/// for good. One reading 32 KB a second is waited for, and has the whole
/// file; one reading 1 KB a second is given up on, and told why.
#[test]
fn a_put_to_a_stopped_server_ends_and_a_slow_one_is_waited_for() {
    if python().is_none() {
        eprintln!("skipping: no python to run the object server");
        return;
    }
    let root = put_fixture();
    let local = root.0.join("local");
    let status = Command::new(env!("CARGO_BIN_EXE_compara"))
        .arg("compare")
        .arg(root.0.join("a.csv"))
        .arg(root.0.join("medium.csv"))
        .args(["-k", "id", "--export-dir"])
        .arg(&local)
        .output()
        .unwrap()
        .status;
    assert_eq!(status.code(), Some(1));
    let want = std::fs::read(local.join("added.csv")).unwrap();
    assert!(want.len() > 200_000, "{}", want.len());
    let floor = "compara gives up on a server taking less than 16 KB/s";

    for mode in ["silent", "stall"] {
        let (status, err, _, took, dest) = put_export(&root, "small.csv", mode, "1", &[]);
        assert_eq!(status.code(), Some(2), "{mode}: {status:?} {err}");
        assert!(
            err.contains(&format!("cannot write {dest}added.csv")),
            "{mode}: {err}"
        );
        assert!(
            err.contains("no answer")
                && err.contains(floor)
                && err.contains("COMPARA_READ_TIMEOUT"),
            "{mode}: {err}"
        );
        // 1 s, and 6.6 KB at 16 KB/s.
        assert!(took.as_secs() < 20, "{mode}: {took:?}");
    }
    // 205 KB at 32 KB a second: about 7 s, seven times the timeout.
    let (status, err, written, took, _) =
        put_export(&root, "medium.csv", "dribble", "1", &["--rate", "32768"]);
    assert_eq!(status.code(), Some(1), "32 KB/s: {status:?} {err}");
    assert_eq!(written.as_deref(), Some(&want[..]), "32 KB/s: {err}");
    assert!(took.as_secs() >= 5, "{took:?}");
    // 6.6 KB at 1 KB a second, under the floor.
    let (status, err, _, took, _) = put_export(&root, "small.csv", "dribble", "1", &[]);
    assert_eq!(status.code(), Some(2), "1 KB/s: {status:?} {err}");
    assert!(err.contains(floor), "1 KB/s: {err}");
    assert!(took.as_secs() < 6, "1 KB/s: {took:?}");
}

/// The first request, for the end of the object, is asked again when its
/// connection drops part-way through the answer or closes before it, as any
/// later range is: one such drop had failed the compare (exit 2, "error
/// decoding response body", or "connection closed before message
/// completed").
#[test]
fn the_end_of_an_object_is_asked_again_when_its_connection_drops() {
    let f = fixture("20k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    for mode in ["drop", "reset"] {
        // The first ranged request: A's end or B's.
        let Some(server) = Server::start(&f.0, &["--fault", mode]) else {
            eprintln!("skipping: no python to run the object server");
            return;
        };
        let u = &server.url;
        let got = compare_urls(
            &format!("{u}/bkt/t_a.csv"),
            &format!("{u}/bkt/t_b.csv"),
            &[],
        );
        assert_eq!(
            (want.0, &want.2, &want.3),
            (got.0, &got.2, &got.3),
            "{mode}: {}",
            got.1
        );
    }
}

/// An object overwritten part-way through the read, on a server that does
/// not check If-Match, is an error over HTTP and S3, as on one that does:
/// each part's ETag, and the object's size its range came with, are the
/// end's or the part is of another version. It had been read as one file
/// stitched from two (exit 1, thousands of keys changed, added and
/// duplicated). With no ETag at all, a size that changed is caught the same
/// way; the same size under no validator cannot be told apart.
#[test]
fn an_overwrite_is_caught_where_the_server_does_not_check_if_match() {
    let f = fixture("20k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    for (extra, s3) in [
        (&[][..], false),
        (&[][..], true),
        (&["--no-etag", "--grow"][..], false),
    ] {
        let mut args = vec!["--overwrite-after", "10", "--ignore-if-match"];
        args.extend(extra);
        let Some(server) = Server::start(&f.0, &args) else {
            eprintln!("skipping: no python to run the object server");
            return;
        };
        let u = &server.url;
        let mut env = if s3 { s3_env(u) } else { Vec::new() };
        env.push(("COMPARA_FETCH_PART", "65536".into()));
        let a = if s3 {
            "s3://bkt/t_a.csv".to_string()
        } else {
            format!("{u}/bkt/t_a.csv")
        };
        let (code, err, ..) = compare_urls(&a, &local("t_b.csv"), &borrowed(&env));
        assert_eq!(code, 2, "{extra:?}, s3 {s3}: {err}");
        assert!(
            err.contains("t_a.csv: the object changed while it was being read"),
            "{extra:?}, s3 {s3}: {err}"
        );
    }
}

/// An answer that runs 1,000 bytes past the range asked is asked for again,
/// and nothing of it written: not over the next part, which had kept the
/// extra bytes when it was in first (a wrong answer, at 8 of 15 requests
/// tried), and not for the end of the object, whose bytes are placed by
/// their count, so all of them landed 1,000 bytes early (A 199,955 rows of
/// 200,000). Over HTTP and S3, for the end (request 0) and for parts.
#[test]
fn an_answer_past_its_range_is_asked_for_again_and_never_written() {
    let f = fixture("20k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    for (at, s3) in [
        ("0", false),
        ("5", false),
        ("20", false),
        ("40", false),
        ("0", true),
        ("20", true),
    ] {
        let Some(server) = Server::start(&f.0, &["--fault", "overlong", "--fault-at", at]) else {
            eprintln!("skipping: no python to run the object server");
            return;
        };
        let u = &server.url;
        let mut env = if s3 { s3_env(u) } else { Vec::new() };
        env.push(("COMPARA_FETCH_PART", "65536".into()));
        let (a, b) = if s3 {
            (
                "s3://bkt/t_a.csv".to_string(),
                "s3://bkt/t_b.csv".to_string(),
            )
        } else {
            (format!("{u}/bkt/t_a.csv"), format!("{u}/bkt/t_b.csv"))
        };
        let got = compare_urls(&a, &b, &borrowed(&env));
        assert_eq!(
            (want.0, &want.2, &want.3),
            (got.0, &got.2, &got.3),
            "request {at}, s3 {s3}: {}",
            got.1
        );
    }
}

/// Objects of one side whose columns are in another order each, as files under
/// a prefix and as a Delta table: every column is matched by its name, also
/// where only a few columns' ranges are fetched. One cell in 20 differs, so a
/// column read as another could not look the same.
#[test]
fn parquet_objects_with_their_columns_in_another_order_are_one_table() {
    use compara::gendata::parquet::{Compression, Writer};
    let dir = std::env::temp_dir().join(format!("compara-remote-{}-{}", std::process::id(), id()));
    let d = Dir(dir);
    let names = ["id", "v", "w", "x"];
    let table = d.0.join("bkt/table");
    let mut log = String::from(concat!(
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
        "{\"metaData\":{\"id\":\"t\",\"partitionColumns\":[\"day\"],\"configuration\":{}}}\n",
    ));
    let mut flat = String::from("day,id,v,w,x\n");
    let orders = [[0, 1, 2, 3], [3, 1, 0, 2], [2, 3, 1, 0], [0, 1, 2, 3]];
    for (part, order) in orders.iter().enumerate() {
        let path = format!("day={part}/0.parquet");
        std::fs::create_dir_all(table.join(format!("day={part}"))).unwrap();
        let columns: Vec<&str> = order.iter().map(|&c| names[c]).collect();
        // Several row groups a file.
        let mut out = Writer::create(&table.join(&path), &columns, Compression::Zstd, 70).unwrap();
        for row in 0..200 {
            let id = part * 1000 + row;
            let cells = [id, id * 7, id * 11, id * 13].map(|n| n.to_string());
            out.write_row(order.iter().map(|&c| cells[c].as_str()))
                .unwrap();
            let [id, v, w, x] = cells;
            let w = if row % 20 == 0 { "other" } else { &w };
            flat.push_str(&format!("{part},{id},{v},{w},{x}\n"));
        }
        out.finish().unwrap();
        log.push_str(&format!(
            "{{\"add\":{{\"path\":\"{path}\",\"partitionValues\":{{\"day\":\"{part}\"}},\"size\":1}}}}\n"
        ));
    }
    let csv = d.0.join("flat.csv");
    std::fs::write(&csv, &flat).unwrap();
    let csv = csv.to_string_lossy().into_owned();
    let delta = d.0.join("bkt/delta");
    for part in 0..orders.len() {
        let to = delta.join(format!("day={part}"));
        std::fs::create_dir_all(&to).unwrap();
        std::fs::copy(
            table.join(format!("day={part}/0.parquet")),
            to.join("0.parquet"),
        )
        .unwrap();
    }
    std::fs::create_dir(delta.join("_delta_log")).unwrap();
    std::fs::write(delta.join(format!("_delta_log/{:020}.json", 0)), log).unwrap();
    // The first file alone has the first's order: its rows against all.
    let one = d.0.join("bkt/one/day=0");
    std::fs::create_dir_all(&one).unwrap();
    std::fs::copy(table.join("day=0/0.parquet"), one.join("0.parquet")).unwrap();
    let Some(server) = Server::start(&d.0, &[]) else {
        eprintln!("skipping: no python to run the object server");
        return;
    };
    let env = s3_env(&server.url);
    let env = borrowed(&env);
    for engine in ["auto", "turbo"] {
        for side in ["s3://bkt/table/", "s3://bkt/delta"] {
            for (more, changed) in [(&[][..], 40), (&["-c", "w"], 40), (&["-c", "v,x"], 0)] {
                let args = [&["-k", "day,id", "--engine", engine][..], more].concat();
                let got = compare(side, &csv, &args, &env, None);
                let what = format!("{side} {args:?}: {} {}", got.1, got.2);
                assert!(got.2.contains("\"matched\":800"), "{what}");
                let says = format!("\"changed\":{changed},");
                assert!(got.2.contains(&says), "{what}");
                assert_eq!(got.0, i32::from(changed > 0), "{what}");
            }
            // Parquet on both sides, which the columnar path reads.
            let args = ["-k", "day,id", "--engine", engine];
            let got = compare(side, "s3://bkt/one/", &args, &env, None);
            let what = format!("{side} {args:?}: {} {}", got.1, got.2);
            for says in ["\"matched\":200", "\"changed\":0,", "\"removed\":600"] {
                assert!(got.2.contains(says), "{what}");
            }
        }
    }
}

/// A prefix, a glob, or a name that is a prefix rather than an object reads
/// every part under it as one table, the local directory's answer; Parquet
/// parts only as far as the comparison reads them, gzip parts expanded.
#[test]
fn parts_under_a_prefix_are_one_table() {
    let dir = std::env::temp_dir().join(format!(
        "compara-remote-many-{}-{}",
        std::process::id(),
        id()
    ));
    let d = Dir(dir.clone());
    let gen_dir = d.0.join("gen");
    for (p, rows, seed) in [("p", "30k", "1"), ("q", "10k", "2")] {
        for extra in [
            &[][..],
            // Uncompressed, so a column's chunk is worth not fetching.
            &["--format", "parquet", "--compression", "none"][..],
        ] {
            let out = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
                .args(["--rows", rows, "--seed", seed, "--prefix", p, "--out-dir"])
                .arg(&gen_dir)
                .args(extra)
                .output()
                .unwrap();
            assert!(out.status.success(), "{out:?}");
        }
    }
    let bucket = d.0.join("bkt");
    for side in ["a", "b"] {
        for fmt in ["csv", "parquet"] {
            for (n, p) in [(1, "p"), (2, "q")] {
                let to = bucket.join(format!("{fmt}-{side}/date=2026-10-0{n}/part-0.{fmt}"));
                std::fs::create_dir_all(to.parent().unwrap()).unwrap();
                std::fs::copy(gen_dir.join(format!("{p}_{side}.{fmt}")), &to).unwrap();
            }
            std::fs::write(bucket.join(format!("{fmt}-{side}/_SUCCESS")), "").unwrap();
        }
        // The CSV parts again, gzipped, in the same partitions.
        for (n, p) in [(1, "p"), (2, "q")] {
            let to = bucket.join(format!("gz-{side}/date=2026-10-0{n}/part-0.csv.gz"));
            std::fs::create_dir_all(to.parent().unwrap()).unwrap();
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            gz.write_all(&std::fs::read(gen_dir.join(format!("{p}_{side}.csv"))).unwrap())
                .unwrap();
            std::fs::write(&to, gz.finish().unwrap()).unwrap();
        }
    }
    let local = |p: &str| bucket.join(p).to_string_lossy().into_owned();
    let want = compare(&local("csv-a"), &local("csv-b"), &KEY, &[], None);
    assert_eq!(want.0, 1, "{}", want.1);
    let Some(server) = Server::start(&d.0, &[]) else {
        return;
    };
    let env = s3_env(&server.url);
    let env = borrowed(&env);
    for (a, b) in [
        ("s3://bkt/csv-a/", "s3://bkt/csv-b/"),
        ("s3://bkt/parquet-a", "s3://bkt/parquet-b"),
        (
            "s3://bkt/parquet-a/date=*/*.parquet",
            "s3://bkt/csv-b/**/part-?.csv",
        ),
        ("s3://bkt/gz-a/", "s3://bkt/gz-b/**/*.csv.gz"),
        // Partitioned text, read whole and given its column on the way.
        ("s3://bkt/csv-a/", "s3://bkt/gz-b/"),
    ] {
        let got = compare(a, b, &KEY, &env, None);
        assert_eq!(
            (got.0, &got.2, &got.3),
            (want.0, &want.2, &want.3),
            "{a} {b}: {}",
            got.1
        );
    }
    // A row with a value past the last column is named by its line in its own object, with
    // partitions and without.
    for (set, folder) in [("long", "date=2026-10-0"), ("flat", "")] {
        for n in 1..=2 {
            let to = bucket.join(format!("{set}/{folder}{n}/part-0.csv"));
            std::fs::create_dir_all(to.parent().unwrap()).unwrap();
            let last = ["9,w,7", "9,w, x,7"][n - 1];
            std::fs::write(&to, format!("id,name,v\n{n},\"a\nb\",5\n{last}\n")).unwrap();
        }
        let side = format!("s3://bkt/{set}/");
        let got = compare(&side, &side, &["-k", "id"], &env, None);
        assert_eq!(got.0, 2, "{}", got.1);
        let want = format!("line 4 of {side}{folder}2/part-0.csv has 1 field more");
        assert!(got.1.contains(&want), "{}", got.1);
    }
    // Files that mean different things by the types they share, or store a column in other types,
    // each read by its own schema.
    let formats = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/formats");
    for (set, files) in [("kinds", 2), ("stores", 3)] {
        std::fs::create_dir_all(bucket.join(set)).unwrap();
        for name in (1..=files).map(|n| format!("{set}_{n}.parquet")) {
            std::fs::copy(formats.join(&name), bucket.join(set).join(&name)).unwrap();
        }
        let text = formats
            .join(format!("{set}.csv"))
            .to_string_lossy()
            .into_owned();
        let got = compare(
            &format!("s3://bkt/{set}/"),
            &text,
            &["-k", "id"],
            &env,
            None,
        );
        assert_eq!(got.0, 0, "{set}: {} {}", got.1, got.2);
    }
    // One compared column, far from the key, of the Parquet parts: their footers and three
    // columns' chunks, not the parts.
    let total: u64 = ["a", "b"]
        .iter()
        .flat_map(|s| (1..=2).map(move |n| format!("parquet-{s}/date=2026-10-0{n}/part-0.parquet")))
        .map(|p| std::fs::metadata(bucket.join(p)).unwrap().len())
        .sum();
    let before = server.sent();
    let narrow = [&KEY[..], &["-c", "risk_flag"]].concat();
    let got = compare(
        "s3://bkt/parquet-a/",
        "s3://bkt/parquet-b/",
        &narrow,
        &env,
        None,
    );
    let local_narrow = compare(&local("parquet-a"), &local("parquet-b"), &narrow, &[], None);
    assert_eq!(
        (got.0, &got.2),
        (local_narrow.0, &local_narrow.2),
        "{}",
        got.1
    );
    let sent = server.sent() - before;
    assert!(sent < total / 2, "sent {sent} of {total}: {}", got.1);
    for (spec, says) in [
        ("s3://bkt/nothing/", "no objects under"),
        ("s3://bkt/csv-a/*.parquet", "no objects match"),
        ("s3://bkt/nothing", "not found"),
    ] {
        let got = compare(spec, &local("csv-b"), &KEY, &env, None);
        assert_eq!(got.0, 2, "{spec}: {}", got.1);
        assert!(got.1.contains(says), "{spec}: {}", got.1);
    }
}

/// Runs `compara compare` with the environment cleared of every credential
/// the test process may carry, and `env` set; exit code and stderr.
fn compare_bare(a: &str, b: &str, env: &[(&str, &str)]) -> (i32, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_compara"));
    cmd.args(["compare", a, b]).args(KEY);
    for (k, _) in std::env::vars() {
        if k.starts_with("AWS_") || k.starts_with("AZURE_") || k.starts_with("GOOGLE_") {
            cmd.env_remove(k);
        }
    }
    let out = cmd
        .env("HOME", std::env::temp_dir().join("compara-no-home"))
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .envs(env.iter().copied())
        .output()
        .unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// With no credentials anywhere, a public bucket is read unsigned and says
/// so; a private one still fails on the credentials. A profile whose keys come
/// from a `credential_process` -- what SSO and assumed roles reduce to -- is
/// run for them.
#[test]
fn public_buckets_need_no_credentials_and_profiles_run_their_process() {
    let f = fixture("20k", &[]);
    let bucket = f.0.join("bkt");
    let local = |n: &str| bucket.join(n).to_string_lossy().into_owned();
    let want = compare(&local("t_a.csv"), &local("t_b.csv"), &KEY, &[], None);
    let Some(public) = Server::start(&f.0, &[]) else {
        return;
    };
    let endpoint = [
        ("AWS_ENDPOINT_URL", public.url.as_str()),
        ("AWS_REGION", "us-east-1"),
    ];
    let (code, err) = compare_bare("s3://bkt/t_a.csv", "s3://bkt/t_b.csv", &endpoint);
    assert_eq!(code, want.0, "{err}");
    assert!(err.contains("unsigned"), "{err}");
    drop(public);

    let Some(private) = Server::start(&f.0, &["--private"]) else {
        return;
    };
    let endpoint = [
        ("AWS_ENDPOINT_URL", private.url.as_str()),
        ("AWS_REGION", "us-east-1"),
    ];
    let (code, err) = compare_bare("s3://bkt/t_a.csv", "s3://bkt/t_b.csv", &endpoint);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("no usable credentials"), "{err}");

    let home = f.0.join("home");
    std::fs::create_dir_all(home.join(".aws")).unwrap();
    std::fs::write(
        home.join(".aws/config"),
        "[profile ci]\nregion = us-east-1\ncredential_process = echo '{\"Version\": 1, \
         \"AccessKeyId\": \"AKIDEXAMPLE\", \"SecretAccessKey\": \"secret\"}'\n",
    )
    .unwrap();
    let home = home.to_string_lossy().into_owned();
    let env = [
        ("AWS_ENDPOINT_URL", private.url.as_str()),
        ("AWS_PROFILE", "ci"),
        ("HOME", home.as_str()),
    ];
    if cfg!(unix) {
        let (code, err) = compare_bare("s3://bkt/t_a.csv", "s3://bkt/t_b.csv", &env);
        assert_eq!(code, want.0, "{err}");
        assert!(!err.contains("unsigned"), "{err}");
    }
}

/// A table at a cloud metadata address (where a machine's credentials come
/// from) is refused: given directly, or reached by a redirect.
#[test]
fn metadata_addresses_are_not_read() {
    let run = |url: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .args(["head", url])
            .env_remove("COMPARA_ALLOW_LINK_LOCAL")
            .output()
            .expect("run compara");
        (
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).to_string(),
        )
    };
    let (code, err) = run("http://169.254.169.254/latest/meta-data/x.csv");
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("link-local"), "{err}");
    // A server of our own that sends every request there.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let mut buf = [0u8; 4096];
            let _ = std::io::Read::read(&mut stream, &mut buf);
            let _ = stream.write_all(
                b"HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/latest/x.csv\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
    });
    let (code, err) = run(&format!("http://127.0.0.1:{port}/redir.csv"));
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("link-local"), "{err}");
    // Through a proxy, which would look the name up itself and answer from
    // the metadata service: refused before the proxy hears of it.
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_url = format!("http://127.0.0.1:{}", proxy.local_addr().unwrap().port());
    let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = asked.clone();
    std::thread::spawn(move || {
        for mut stream in proxy.incoming().flatten() {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut buf = [0u8; 4096];
            let _ = std::io::Read::read(&mut stream, &mut buf);
            let _ = stream.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nkey\nsec\n",
            );
        }
    });
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args([
            "head",
            "http://metadata.google.internal/computeMetadata/v1/x.csv",
        ])
        .env_remove("COMPARA_ALLOW_LINK_LOCAL")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env("HTTP_PROXY", &proxy_url)
        .env("HTTPS_PROXY", &proxy_url)
        .output()
        .expect("run compara");
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{err}");
    assert!(err.contains("link-local"), "{err}");
    assert_eq!(
        asked.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the proxy was asked"
    );
}

/// A server on a thread of its own that answers every request with `head`
/// and then `body` bytes, `piece` at a time as HTTP/1.1 chunks where
/// `chunked`; then holds the connection for `hold`. Its URL, with a user,
/// a password and a signature for the error to leave out, and the body
/// bytes it has sent.
fn raw_server(
    head: &'static str,
    body: u64,
    chunked: bool,
    hold: std::time::Duration,
) -> (String, std::sync::Arc<std::sync::atomic::AtomicU64>) {
    use std::sync::atomic::{AtomicU64, Ordering};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let sent = std::sync::Arc::new(AtomicU64::new(0));
    let counted = sent.clone();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let counted = counted.clone();
            std::thread::spawn(move || {
                let mut buf = [0u8; 4096];
                let _ = std::io::Read::read(&mut stream, &mut buf);
                if stream.write_all(head.as_bytes()).is_err() {
                    return;
                }
                let mut piece = String::from("id,v\n");
                let mut row = 0;
                while piece.len() < 64 << 10 {
                    piece.push_str(&format!("{row},x\n"));
                    row += 1;
                }
                let mut left = body;
                while left > 0 {
                    let n = (piece.len() as u64).min(left) as usize;
                    let wrote = if chunked {
                        stream
                            .write_all(format!("{n:x}\r\n").as_bytes())
                            .and_then(|()| stream.write_all(&piece.as_bytes()[..n]))
                            .and_then(|()| stream.write_all(b"\r\n"))
                    } else {
                        stream.write_all(&piece.as_bytes()[..n])
                    };
                    if wrote.is_err() {
                        return;
                    }
                    counted.fetch_add(n as u64, Ordering::SeqCst);
                    left -= n as u64;
                }
                if chunked {
                    let _ = stream.write_all(b"0\r\n\r\n");
                }
                std::thread::sleep(hold);
            });
        }
    });
    (
        format!("http://user:PASSWORD@127.0.0.1:{port}/a.csv?sig=SIGNATURE"),
        sent,
    )
}

/// `compara head` of `url` under `env`, killed after `limit`: its exit code
/// (-2 if killed) and stderr.
fn head_within(url: &str, env: &[(&str, &str)], limit: std::time::Duration) -> (i32, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(["head", url])
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = std::time::Instant::now();
    let mut killed = false;
    while child.try_wait().unwrap().is_none() {
        if started.elapsed() > limit {
            let _ = child.kill();
            killed = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let out = child.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    if killed {
        return (-2, format!("{err}\n(killed: no exit within {limit:?})"));
    }
    (out.status.code().unwrap_or(-1), err)
}

/// Compares `a` and `b`, one of them `-`, given a bzip2 file's first bytes,
/// which compara refuses once standard input ends: when `began` says the
/// other side's download is under way. Its exit code (-2 if it had to be
/// killed, 20 s later) and stderr, with nothing left in the TMPDIR it is
/// given, `tmp`.
fn refused_beside(
    [a, b]: [&str; 2],
    env: &[(&str, &str)],
    tmp: &Path,
    began: impl Fn() -> bool,
) -> (i32, String) {
    std::fs::create_dir_all(tmp).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(["compare", a, b, "-k", "id"])
        .envs(env.iter().copied())
        .envs(["TMPDIR", "TMP", "TEMP"].map(|name| (name, tmp)))
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"BZh91AY&SY").unwrap();
    let pause = || std::thread::sleep(std::time::Duration::from_millis(10));
    let started = std::time::Instant::now();
    while !began() {
        assert!(started.elapsed().as_secs() < 60, "no download began");
        pause();
    }
    drop(stdin);
    let refused = std::time::Instant::now();
    let mut killed = false;
    while child.try_wait().unwrap().is_none() {
        if refused.elapsed().as_secs() >= 20 {
            let _ = child.kill();
            killed = true;
            break;
        }
        pause();
    }
    let out = child.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    if killed {
        return (-2, err);
    }
    let left: Vec<_> = std::fs::read_dir(tmp).unwrap().flatten().collect();
    assert!(left.is_empty(), "left {left:?}: {err}");
    (out.status.code().unwrap_or(-1), err)
}

/// Once one side is refused, the other's download stops, and the refusal is
/// said then: the run had waited for every byte of it first. Whichever side
/// it is, and however it is read: a body sent whole, or in ranges on several
/// threads. Both servers fall silent part way, for longer than the test
/// waits, so a run that does not stop its download fails here.
#[test]
fn a_download_stops_once_the_other_side_is_refused() {
    let f = fixture("20k", &[]);
    let tmp = f.0.join("tmp");
    let check = |a_first: bool, url: &str, env: &[(&str, &str)], began: &dyn Fn() -> bool| {
        let sides = if a_first { ["-", url] } else { [url, "-"] };
        let (code, err) = refused_beside(sides, env, &tmp, began);
        assert_eq!(code, 2, "{sides:?}: {err}");
        assert!(err.contains("error: - is bzip2-compressed"), "{err}");
    };
    for a_first in [true, false] {
        let (url, sent) = raw_server(
            "HTTP/1.1 200 OK\r\nContent-Length: 67108864\r\nConnection: close\r\n\r\n",
            1 << 20,
            false,
            std::time::Duration::from_secs(120),
        );
        let began = || sent.load(std::sync::atomic::Ordering::SeqCst) > 0;
        check(a_first, &url, &[], &began);

        // The end of the object is answered; every part of the rest stalls.
        let stalls = ["--fault", "stall", "--fault-at", "1", "--fault-every", "1"];
        let mut flags = stalls.to_vec();
        flags.extend(["--fault-max", "0", "--timing"]);
        let Some(server) = Server::start(&f.0, &flags) else {
            eprintln!("skipping: no python to run the object server");
            return;
        };
        let began = || server.timing(0).contains(" stalled ");
        let url = format!("{}/bkt/t_a.csv", server.url);
        check(a_first, &url, &[("COMPARA_FETCH_PART", "65536")], &began);
    }
}

/// A body of no stated length from a server that takes no ranges is
/// stopped at the download's cap (COMPARA_MAX_DOWNLOAD here): exit 2, the
/// error naming the URL without its credentials, the size reached, the cap,
/// TMPDIR and the variable. It had been downloaded to the end however long
/// it was: an endless one filled TMPDIR's disk. This one ends after 64 MB,
/// so that a build without the cap fails here rather than filling a disk.
#[test]
fn an_endless_body_is_stopped_at_the_download_cap() {
    let (url, sent) = raw_server(
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
        64 << 20,
        true,
        std::time::Duration::ZERO,
    );
    let (code, err) = head_within(
        &url,
        &[("COMPARA_MAX_DOWNLOAD", "1M")],
        std::time::Duration::from_secs(60),
    );
    assert_eq!(code, 2, "{err}");
    for said in [
        "127.0.0.1",
        "download stopped at 1.0 MB (",
        "over the cap of 1.0 MB (1048576 bytes)",
        "COMPARA_MAX_DOWNLOAD=1M",
        "TMPDIR",
    ] {
        assert!(err.contains(said), "no {said:?} in: {err}");
    }
    assert!(
        !err.contains("PASSWORD") && !err.contains("SIGNATURE"),
        "{err}"
    );
    // What the connection's buffers held past the cap, no more.
    let sent = sent.load(std::sync::atomic::Ordering::SeqCst);
    assert!(sent < 32 << 20, "the server sent {sent} bytes");
}

/// A Content-Length over the cap is refused before a byte of the body is
/// read: this server sends none, and the refusal comes at once, where the
/// body was waited for until the read timeout.
#[test]
fn a_content_length_over_the_download_cap_is_refused_before_the_body() {
    let (url, sent) = raw_server(
        "HTTP/1.1 200 OK\r\nContent-Length: 1073741824\r\n\r\n",
        0,
        false,
        std::time::Duration::from_secs(30),
    );
    let (code, err) = head_within(
        &url,
        &[
            ("COMPARA_MAX_DOWNLOAD", "1M"),
            ("COMPARA_READ_TIMEOUT", "20"),
        ],
        std::time::Duration::from_secs(15),
    );
    assert_eq!(code, 2, "{err}");
    for said in [
        "127.0.0.1",
        "download refused before it began: the server announces 1.0 GB (Content-Length)",
        "over the cap of 1.0 MB set by COMPARA_MAX_DOWNLOAD=1M",
        "TMPDIR",
    ] {
        assert!(err.contains(said), "no {said:?} in: {err}");
    }
    assert!(
        !err.contains("PASSWORD") && !err.contains("SIGNATURE"),
        "{err}"
    );
    assert_eq!(sent.load(std::sync::atomic::Ordering::SeqCst), 0);
    // A cap that is not a size is an error, not no cap.
    let (code, err) = head_within(
        &url,
        &[("COMPARA_MAX_DOWNLOAD", "lots")],
        std::time::Duration::from_secs(15),
    );
    assert_eq!(code, 2, "{err}");
    assert!(
        err.contains("COMPARA_MAX_DOWNLOAD must be a size such as 512M or 8G, got: lots"),
        "{err}"
    );
}
