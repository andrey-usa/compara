//! Files built to break a reader, not to be compared.
//!
//! compara decodes Parquet itself, so every length, count and offset in a file
//! is the file's word until checked. Each case here is one way that word was
//! trusted -- found by mutating the fixtures in `formats/` and `fold/`, or
//! written by hand from the format -- and each must end the run with exit 2
//! and a message, quickly: not a panic (101), not an abort, not a hang, and not
//! gigabytes of memory on the way to a refusal.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_compara");

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

/// A file of this test's own, removed when it goes out of scope.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str, bytes: &[u8]) -> Scratch {
        let path =
            std::env::temp_dir().join(format!("compara-hostile-{}-{name}", std::process::id()));
        std::fs::write(&path, bytes).expect("write a scratch file");
        Scratch(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Runs compara and insists on a refusal within `limit`.
fn refused(args: &[&Path], extra: &[&str], limit: Duration) -> String {
    let mut child = Command::new(BIN)
        .args(args)
        .args(extra)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run compara");
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait for compara") {
            break status;
        }
        if started.elapsed() > limit {
            let _ = child.kill();
            panic!("compara {args:?} {extra:?} was still running after {limit:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut stderr = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().expect("stderr"), &mut stderr)
        .expect("read stderr");
    assert_eq!(
        status.code(),
        Some(2),
        "compara {args:?} {extra:?}: {status}, stderr: {stderr}"
    );
    // After a line per side that is several files, where one is.
    let said = stderr.lines().any(|l| l.starts_with("error: "));
    assert!(said, "no message: {stderr}");
    assert!(
        !stderr.contains("internal:"),
        "a panic, reported as an error: {stderr}"
    );
    stderr
}

/// Every way in that reads rows: the first rows, and both compare paths with
/// the file on either side.
fn refused_reading(file: &Path) {
    let mate = fixture("formats/b_dict_snappy.parquet");
    let limit = Duration::from_secs(20);
    refused(&[Path::new("head"), file], &[], limit);
    for engine in ["auto", "turbo"] {
        refused(
            &[Path::new("compare"), file, &mate],
            &["-k", "id", "--summary", "--engine", engine],
            limit,
        );
        refused(
            &[Path::new("compare"), &mate, file],
            &["-k", "id", "--summary", "--engine", engine],
            limit,
        );
    }
}

/// `refused_reading`, and `columns` too: for a file whose footer is the problem.
fn refused_everywhere(file: &Path) {
    refused(&[Path::new("columns"), file], &[], Duration::from_secs(20));
    refused_reading(file);
}

/// Where the footer of the Parquet file `data` gives column `name`'s codec: a
/// byte, after the path in its schema, a list of that one name.
fn codec_at(data: &[u8], name: &str) -> usize {
    let mut before = vec![0x19, 0x18, name.len() as u8];
    before.extend(name.as_bytes());
    before.push(0x15);
    let at = data.windows(before.len()).rposition(|w| w == before);
    at.expect("the column's chunk") + before.len()
}

/// The sizes a footer gives column `name`'s chunk, uncompressed then
/// compressed, replaced by `sizes` (`None` keeps one).
fn with_sizes(data: &[u8], name: &str, sizes: [Option<i64>; 2]) -> Vec<u8> {
    let varint_end = |mut at: usize| {
        while data[at] & 0x80 != 0 {
            at += 1;
        }
        at + 1
    };
    // The codec, then num_values, each a varint behind its field's header.
    let mut at = varint_end(codec_at(data, name));
    assert_eq!(data[at], 0x16);
    at = varint_end(at + 1);
    let mut out = data[..at].to_vec();
    for size in sizes {
        assert_eq!(data[at], 0x16);
        let end = varint_end(at + 1);
        out.push(0x16);
        match size {
            Some(n) => out.extend(varint(((n << 1) ^ (n >> 63)) as u64)),
            None => out.extend(&data[at + 1..end]),
        }
        at = end;
    }
    let footer_end = data.len() - 8;
    let len = u32::from_le_bytes(data[footer_end..footer_end + 4].try_into().unwrap()) as usize;
    out.extend(&data[at..footer_end]);
    let meta = out.len() - (footer_end - len);
    out.extend((meta as u32).to_le_bytes());
    out.extend(b"PAR1");
    out
}

/// The compressed size a footer gives column `name`'s chunk.
fn compressed_size(data: &[u8], name: &str) -> i64 {
    // The codec, then num_values and the two sizes, varints behind a header.
    let mut at = codec_at(data, name);
    let mut last = 0u64;
    for _ in 0..4 {
        let from = at;
        while data[at] & 0x80 != 0 {
            at += 1;
        }
        last = (from..=at).rfold(0, |n, i| n << 7 | u64::from(data[i] & 0x7F));
        at += 2;
    }
    (last >> 1) as i64
}

/// A side of two files, the fixture `first` and these bytes, each a partition
/// of its own, so that under [`PART_KEY`] no row of one repeats a key of the
/// other and what is read of either shows in the answer.
fn mixed(tag: &str, first: &str, second: &[u8]) -> ScratchDir {
    let dir = ScratchDir(std::env::temp_dir().join(format!(
        "compara-hostile-{}-mixed-{tag}",
        std::process::id()
    )));
    for (part, bytes) in [
        ("part=0", &std::fs::read(fixture(first)).unwrap()[..]),
        ("part=1", second),
    ] {
        let part = dir.0.join(part);
        std::fs::create_dir_all(&part).expect("make the directory");
        std::fs::write(part.join("p.parquet"), bytes).expect("write the file");
    }
    dir
}

const PART_KEY: &str = "part,id";

/// [`mixed`] of one fixture twice: the sound side the others are compared with.
fn twice(tag: &str, name: &str) -> ScratchDir {
    mixed(tag, name, &std::fs::read(fixture(name)).unwrap())
}

/// `a` against `b`, refused by the readers of both engines.
fn refused_by_both(a: &Path, b: &Path, key: &str) {
    for engine in ["auto", "turbo"] {
        let said = refused(
            &[Path::new("compare"), a, b],
            &["-k", key, "--summary", "--engine", engine],
            Duration::from_secs(20),
        );
        assert!(said.contains("reading the Parquet files: "), "{said}");
    }
}

#[test]
fn a_footer_that_names_another_codec_than_its_pages_is_refused() {
    // Alone, and as the second file of a side whose first is sound: an
    // uncompressed column was read in place without its pages' sizes looked
    // at, so gzip pages a footer called uncompressed were read as booleans.
    let mate = fixture("formats/mix_b.parquet");
    let mates = twice("codec-mate", "formats/mix_b.parquet");
    let codecs = [("none", 0), ("snappy", 1), ("gzip", 2), ("zstd", 6)];
    for (real, _) in codecs {
        let sound = std::fs::read(fixture(&format!("formats/mix_{real}.parquet"))).unwrap();
        for (claimed, id) in codecs.into_iter().filter(|c| c.0 != real) {
            for column in ["id", "label", "note", "qty", "price", "flag"] {
                let mut lie = sound.clone();
                lie[codec_at(&sound, column)] = id * 2;
                let what = format!("{real}-as-{claimed}-{column}");
                let alone = Scratch::new(&what, &lie);
                let first = if claimed == "none" { "zstd" } else { "none" };
                let side = mixed(&what, &format!("formats/mix_{first}.parquet"), &lie);
                refused_by_both(&alone.0, &mate, "id");
                refused_by_both(&side.0, &mates.0, PART_KEY);
            }
        }
    }
}

/// A chunk's pages end where its footer says its bytes do. A damaged page
/// header that moved its page along was read as other values where they still
/// decoded. The one thing let past is what parquet-mr until 1.2.9 left out of
/// a chunk's size, the header of its dictionary page, to the byte.
#[test]
fn a_page_that_runs_past_its_column_chunk_is_refused() {
    let answer = |a: &Path, b: &Path, engine: &str| {
        let out = Command::new(BIN)
            .args(["compare", "-k", "id", "--engine", engine])
            .args([a, b])
            .output()
            .expect("run compara");
        let said = String::from_utf8_lossy(&out.stdout).into_owned();
        let counts = said.split(" | engine").next().unwrap().to_string();
        (out.status.code(), counts)
    };
    for (name, mate, column, dictionary) in [
        ("a_dict_v2", "b_dict_snappy", "status", true),
        ("a_plain_none", "b_dict_snappy", "status", false),
        ("words_a_v2", "words_b", "small", true),
        ("words_a_plain", "words_b_plain", "small", false),
    ] {
        let mate = fixture(&format!("formats/{mate}.parquet"));
        let sound = fixture(&format!("formats/{name}.parquet"));
        let data = std::fs::read(&sound).unwrap();
        let size = |by: i64| {
            let at = compressed_size(&data, column);
            let less = with_sizes(&data, column, [None, Some(at - by)]);
            Scratch::new(&format!("chunk-end-{name}-{by}"), &less)
        };
        for engine in ["auto", "turbo"] {
            let want = answer(&sound, &mate, engine);
            assert_eq!(answer(&size(0).0, &mate, engine), want, "{name}, {engine}");
            let read = (1..=40)
                .filter(|&by| {
                    let got = answer(&size(by).0, &mate, engine);
                    assert!(got == want || got.0 == Some(2), "{name}, {by}: {got:?}");
                    got == want
                })
                .count();
            assert_eq!(read, usize::from(dictionary), "{name}, {engine}");
        }
    }
}

#[test]
fn a_page_in_a_second_chunk_that_does_not_expand_to_its_size_is_refused() {
    let mates = twice("page-mate", "formats/b_dict_snappy.parquet");
    let names = [
        "a_plain_none",
        "a_dict_snappy",
        "a_dict_gzip",
        "a_plain_zstd",
        "a_plain_lz4",
    ];
    for (i, name) in names.iter().enumerate() {
        // The first page of `id`, from its header's start: the page's type,
        // then its uncompressed size, whose lowest bits come first. Its
        // second bit is one byte more or less.
        let mut page = std::fs::read(fixture(&format!("formats/{name}.parquet"))).unwrap();
        assert_eq!([page[4], page[6]], [0x15, 0x15], "{name}");
        page[7] ^= 2;
        let first = format!("formats/{}.parquet", names[(i + 1) % names.len()]);
        let side = mixed(name, &first, &page);
        refused_by_both(&side.0, &mates.0, PART_KEY);
    }
}

#[test]
fn a_second_chunk_whose_sizes_do_not_hold_is_refused_or_read_and_never_panics() {
    // What a chunk expands to is the footer's word, and sizes the buffer every
    // chunk of a compressed column shares: below zero it is refused, too small
    // it is only a hint, and the pages, held to their own sizes, are read.
    let mates = twice("size-mate", "formats/mix_b.parquet");
    let run = |side: &Path, engine: &str| {
        Command::new(BIN)
            .arg("compare")
            .args([side, &mates.0])
            .args(["-k", PART_KEY, "--summary", "--engine", engine])
            .args(["--threads", "4"])
            .output()
            .expect("run compara")
    };
    for (first, second) in [("none", "zstd"), ("zstd", "none"), ("snappy", "gzip")] {
        let sound = std::fs::read(fixture(&format!("formats/mix_{second}.parquet"))).unwrap();
        let first = format!("formats/mix_{first}.parquet");
        let whole = mixed(&format!("{second}-sound"), &first, &sound);
        let counts = |out: &std::process::Output| {
            let text = String::from_utf8_lossy(&out.stdout).into_owned();
            text.split(" | engine").next().unwrap_or("").to_string()
        };
        let want = run(&whole.0, "turbo");
        assert_eq!(want.status.code(), Some(1), "{want:?}");
        for column in ["label", "note"] {
            // (uncompressed, compressed, refused)
            for (i, (sizes, refuse)) in [
                ([Some(-1), None], true),
                ([Some(i64::MIN), None], true),
                ([Some(i64::MAX), None], true),
                ([Some(1), None], false),
                ([None, Some(-1)], true),
                // Less than its first page, which then runs past it: refused
                // by pyarrow too, though `note`'s one page holds every value.
                ([None, Some(3)], true),
            ]
            .into_iter()
            .enumerate()
            {
                let what = format!("{second}, {column}, {sizes:?}");
                let lie = with_sizes(&sound, column, sizes);
                let side = mixed(&format!("{second}-{column}-{i}"), &first, &lie);
                let out = run(&side.0, "auto");
                let said = String::from_utf8_lossy(&out.stderr);
                assert!(!said.contains("internal:"), "{what}: {said}");
                if refuse {
                    assert_eq!(out.status.code(), Some(2), "{what}: {out:?}");
                    assert!(said.contains("error: "), "{what}: {said}");
                } else {
                    assert_eq!(out.status.code(), Some(1), "{what}: {out:?}");
                    assert_eq!(counts(&out), counts(&want), "{what}");
                }
            }
        }
    }
}

/// A bit-packed run that claims more than its page has left is damage. `auto`
/// took the page's end for the run's and values past it for zeros, so one
/// changed byte in a run's header was an answer with every row changed, or
/// every key gone, and no word of it.
#[test]
fn a_run_that_ends_past_its_page_is_refused() {
    refused_by_both(
        &fixture("hostile/run_past_page.parquet"),
        &fixture("formats/mix_b.parquet"),
        "id",
    );
    for (name, mate, at, was, now) in [
        // A run of 301 ones, as levels, made a packed run of no bytes: every
        // key null, then every `status`.
        ("a_plain_none", "b_dict_snappy", 50, 218, 255),
        ("a_plain_none", "b_dict_snappy", 3110, 218, 255),
        // A packed run of 32 groups, made one of 40: `price`'s levels and
        // `qty`'s dictionary indices.
        ("mix_none", "mix_b", 4889, 65, 81),
        ("mix_none", "mix_b", 4768, 65, 81),
    ] {
        let mut data = std::fs::read(fixture(&format!("formats/{name}.parquet"))).unwrap();
        assert_eq!(data[at], was, "{name} is not the file this was written for");
        data[at] = now;
        let file = Scratch::new(&format!("run-{at}.parquet"), &data);
        let mate = fixture(&format!("formats/{mate}.parquet"));
        refused_by_both(&file.0, &mate, "id");
    }
}

/// A column's type is in the footer twice, in the schema and beside each of
/// its chunks. `auto` read the pages by the second and `turbo` by the first,
/// so where one of them was damaged, one of the two compared other values.
#[test]
fn a_chunk_of_another_type_than_its_schema_s_is_refused() {
    let sound = std::fs::read(fixture("formats/mix_snappy.parquet")).unwrap();
    let mate = fixture("formats/mix_b.parquet");
    // `id`, an INT64 (2, so 4 in zigzag): in the schema it is followed by its
    // repetition and name, in the chunk by its encodings and path.
    let schema = b"\x15\x04\x25\x00\x18\x02id";
    let chunk = b"\x15\x04\x19\x15\x00\x19\x18\x02id";
    for (place, before) in [("schema", &schema[..]), ("chunk", &chunk[..])] {
        let at = sound.windows(before.len()).rposition(|w| w == before);
        let at = at.expect("the column's type") + 1;
        for (ty, zigzag) in [("BOOLEAN", 0), ("DOUBLE", 10)] {
            let mut data = sound.clone();
            data[at] = zigzag;
            let file = Scratch::new(&format!("type-{place}-{ty}.parquet"), &data);
            refused_by_both(&file.0, &mate, "id");
        }
    }
}

fn varint(mut n: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let b = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            out.push(b);
            return out;
        }
        out.push(b | 0x80);
    }
}

/// A Parquet file of nothing but this footer.
fn with_footer(meta: &[u8]) -> Vec<u8> {
    let mut out = b"PAR1".to_vec();
    out.extend_from_slice(meta);
    out.extend_from_slice(&(meta.len() as u32).to_le_bytes());
    out.extend_from_slice(b"PAR1");
    out
}

#[test]
fn a_footer_nested_past_any_writer_does_not_overflow_the_stack() {
    // Field 10 of the file metadata, unknown to the reader, holding a struct
    // in a struct, 200,000 deep. Skipping it recursed once per level.
    let depth = 200_000;
    let mut meta = vec![0xAC];
    meta.extend(std::iter::repeat_n(0x1C, depth));
    meta.extend(std::iter::repeat_n(0x00, depth + 1));
    let file = Scratch::new("deep.parquet", &with_footer(&meta));
    refused_everywhere(&file.0);
}

#[test]
fn a_list_of_bools_cannot_spin_without_reading() {
    // A thousand lists of two billion bools each. A bool in a list takes a
    // byte, but the skip took none, so this looped for hours on a few bytes.
    let mut meta = vec![0xA9, 0xF9];
    meta.extend(varint(1000));
    for _ in 0..1000 {
        meta.push(0xF1);
        meta.extend(varint(1 << 31));
    }
    meta.push(0x00);
    let file = Scratch::new("bools.parquet", &with_footer(&meta));
    refused_everywhere(&file.0);
}

#[test]
fn a_row_group_count_the_footer_cannot_hold_sizes_nothing() {
    // version 1, then field 4 (row groups): a list of 2^32 - 1 structs, in a
    // 14-byte footer. The columnar reader allocated 100 GB for it and aborted.
    let mut meta = vec![0x15, 0x02, 0x39, 0xFC];
    meta.extend(varint(0xFFFF_FFFF));
    meta.push(0x00);
    let file = Scratch::new("groups.parquet", &with_footer(&meta));
    refused_everywhere(&file.0);
}

#[test]
fn a_string_length_that_wraps_the_cursor_is_refused() {
    let mut meta = vec![0xA8];
    meta.extend(varint(u64::MAX - 1));
    meta.push(0x00);
    let file = Scratch::new("wrap.parquet", &with_footer(&meta));
    refused_everywhere(&file.0);
}

#[test]
fn a_negative_page_size_does_not_wrap_the_bounds_check() {
    // A mutant of b_dict_snappy.parquet: a page header whose compressed size
    // is negative, which cast to usize wrapped past the check that the page
    // fits in the file.
    let mate = fixture("formats/a_dict_snappy.parquet");
    let file = fixture("hostile/negative_page_size.parquet");
    refused(
        &[Path::new("compare"), &file, &mate],
        &["-k", "id", "--summary"],
        Duration::from_secs(20),
    );
}

#[test]
fn a_delta_header_claiming_billions_of_values_sizes_nothing() {
    // A mutant of a_delta_v2.parquet whose DELTA_BINARY_PACKED header asks
    // for a miniblock of 10^16 values: the reader reserved it and aborted.
    refused_reading(&fixture("hostile/delta_header.parquet"));
}

#[test]
fn a_zstd_page_cannot_expand_past_its_header() {
    // One page of 36 KB that its header says decompresses to 36 KB, and whose
    // zstd frame decompresses to 256 MB of zeros. The reader decompressed all
    // of it before comparing the length with the header's.
    let stderr = refused(
        &[Path::new("head"), &fixture("hostile/zstd_bomb.parquet")],
        &[],
        Duration::from_secs(20),
    );
    assert!(
        !stderr.contains("268435456"),
        "the whole bomb was decompressed: {stderr}"
    );
}

#[test]
fn a_gzip_bomb_is_refused_before_it_fills_the_disk() {
    // 18 gzip members of 64 MiB of zeros each: 1.1 MiB that expands to 1.1 GiB,
    // a thousand times and more. It was expanded whole before reading.
    use std::io::Write;
    let mut member = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    let zeros = vec![0u8; 1 << 20];
    for _ in 0..64 {
        member.write_all(&zeros).unwrap();
    }
    let member = member.finish().unwrap();
    let mut bomb = Vec::new();
    for _ in 0..18 {
        bomb.extend_from_slice(&member);
    }
    let file = Scratch::new("bomb.csv.gz", &bomb);
    let stderr = refused(&[Path::new("head"), &file.0], &[], Duration::from_secs(60));
    assert!(stderr.contains("decompression bomb"), "{stderr}");
}

#[test]
fn a_page_that_claims_more_values_than_its_bytes_hold_is_refused() {
    // Found by fuzzing: 9.7 KB whose data page claims 1.47 billion values in
    // 1.5 KB. Both engines sized their per-value buffers from that count, and
    // 2.8 GB was reserved before the page turned out to be short. Refused
    // now as the decompression bomb it is, before anything is allocated.
    refused_reading(&fixture("hostile/page_values_bomb.parquet"));
    // That file's footer is damaged too, and refused for it. The same claim
    // in a file with nothing else wrong.
    let page = PageV2 {
        values: 1_470_000_000,
        uncompressed: 1500,
        encoding: 0,
        def_bytes: 0,
        rep_bytes: 0,
        compressed: false,
        body: vec![0; 1500],
    };
    let file = Scratch::new("values-bomb.parquet", &four_rows(6, false, 0, &page));
    for engine in ["auto", "turbo"] {
        let stderr = refused(
            &[Path::new("compare"), &file.0, &file.0],
            &["-k", "id", "--summary", "--engine", engine],
            Duration::from_secs(20),
        );
        assert!(stderr.contains("decompression bomb"), "{engine}: {stderr}");
    }
}

#[test]
fn a_snappy_stream_is_held_to_the_size_its_page_header_gives() {
    // Found by fuzzing: 2.8 KB with a snappy page of 11 bytes, by its header,
    // whose stream opens with "11.5 GB follow". The columnar reader took the
    // stream's word and asked for the room: an abort under a memory limit,
    // "out of memory" where the machine refused, and where it did not, 11 GB
    // of address space on the way to "will not decompress".
    // Compared with itself, so that every column is read: the page is not in
    // the key column, and a mate without that column never opens it.
    let file = fixture("hostile/snappy_length.parquet");
    let limit = Duration::from_secs(20);
    refused(&[Path::new("head"), &file], &[], limit);
    refused(
        &[Path::new("compare"), &file, &file],
        &["-k", "id", "--summary", "--engine", "turbo"],
        limit,
    );
    let stderr = refused(
        &[Path::new("compare"), &file, &file],
        &["-k", "id", "--summary"],
        limit,
    );
    assert!(
        stderr.contains("declares 11542724607 bytes where its header says 11"),
        "{stderr}"
    );
}

#[test]
fn a_bit_width_wider_than_its_values_is_refused() {
    // Found by fuzzing: a page whose packed values claim 110 bits each. The
    // shift past 64 panicked in a debug build and, in a release one, read
    // garbage; a delta page's widths past 32 also lost their high bits.
    let file = fixture("hostile/bit_width_overflow.parquet");
    refused_reading(&file);
    let stderr = refused(
        &[Path::new("compare"), &file, &file],
        &["-k", "id", "--summary", "--engine", "turbo"],
        Duration::from_secs(20),
    );
    assert!(stderr.contains("bits wide"), "{stderr}");
}

#[test]
fn a_dictionary_index_past_the_dictionary_is_refused() {
    // The Parquet engine looks a pair's dictionary ids up unchecked: the
    // decoder's range check on every index is what keeps those reads inside
    // the dictionary, so a file that breaks it must stop at the decoder.
    // Compared with itself: against another file it shares only `id` with,
    // the broken column is never read.
    let file = fixture("hostile/dict_index_past_end.parquet");
    refused(&[Path::new("head"), &file], &[], Duration::from_secs(20));
    for engine in ["auto", "turbo"] {
        let stderr = refused(
            &[Path::new("compare"), &file, &file],
            &["-k", "id", "--summary", "--engine", engine],
            Duration::from_secs(20),
        );
        assert!(stderr.contains("dictionary"), "{stderr}");
    }
}

/// Keys built to share one hash under the FNV the engines used before
/// `keyhash`: a second word that cancels the first (`w2 = f(w1) ^ C`). Every
/// row landed in one probe chain, and 40,000 rows took 40 s.
fn colliding_keys(n: usize) -> Vec<[u8; 16]> {
    const PRIME: u64 = 0x100_0000_01b3;
    const BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    let f = |h: u64, w: u64| {
        let h = (h ^ w).wrapping_mul(PRIME);
        h ^ (h >> 29)
    };
    let c = f(BASIS, u64::from_le_bytes(*b"AAAAAAAA")) ^ u64::from_le_bytes(*b"BBBBBBBB");
    let fits = |b: &[u8; 8]| {
        b.iter()
            .all(|&x| (0x21..=0xfe).contains(&x) && x != b',' && x != b'"')
    };
    let mut out = Vec::with_capacity(n);
    for i in 0u64.. {
        if out.len() == n {
            break;
        }
        let w1: [u8; 8] = std::array::from_fn(|k| b'A' + ((i >> (4 * k)) & 15) as u8);
        let w2 = (f(BASIS, u64::from_le_bytes(w1)) ^ c).to_le_bytes();
        if fits(&w2) {
            let mut key = [0u8; 16];
            key[..8].copy_from_slice(&w1);
            key[8..].copy_from_slice(&w2);
            out.push(key);
        }
    }
    out
}

#[test]
fn keys_built_to_collide_do_not_make_a_compare_quadratic() {
    let keys = colliding_keys(20_000);
    let file = |changed: bool| {
        let mut b = b"id,v\n".to_vec();
        for (i, k) in keys.iter().enumerate() {
            b.extend_from_slice(k);
            b.extend_from_slice(
                format!(",{}\n", i + usize::from(changed && i % 100 == 0)).as_bytes(),
            );
        }
        b
    };
    let (a, b) = (
        Scratch::new("flood_a.csv", &file(false)),
        Scratch::new("flood_b.csv", &file(true)),
    );
    // turbo, the default: these keys aren't UTF-8, which the native engine
    // refuses before hashing; it hashes by the same `keyhash`.
    let started = Instant::now();
    let out = Command::new(BIN)
        .args(["compare", "-k", "id", "--engine", "turbo"])
        .arg(&a.0)
        .arg(&b.0)
        .output()
        .expect("run compara");
    let took = started.elapsed();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("matched 20,000 (changed 200)"), "{stdout}");
    // Ordinary keys: well under a second, debug build included. Hashed the
    // old way these rows took about 10 s in a release build.
    assert!(took < Duration::from_secs(5), "took {took:?}");
}

/// A JSON file whose comparison would touch more cells than a file of its
/// size may is refused for that, quickly, with the count and the way
/// through. Its columns are all its objects' keys, so 150,000 objects with a
/// key of their own each are 150,001 columns and 22.5 billion cells in 4 MB
/// of file: minutes of work. Naming the columns to compare is the way
/// through, and is said.
#[test]
fn a_json_file_too_costly_to_compare_is_refused_by_its_cells() {
    let table = |value: &str| {
        let mut text = String::new();
        for i in 0..150_000 {
            text.push_str(&format!("{{\"id\":\"{i}\",\"k{i}\":\"{value}\"}}\n"));
        }
        text
    };
    let a = Scratch::new("scattered-a.ndjson", table("x").as_bytes());
    let b = Scratch::new("scattered-b.ndjson", table("y").as_bytes());
    let said = refused(
        &[Path::new("compare"), &a.0, &b.0],
        &["-k", "id"],
        Duration::from_secs(20),
    );
    assert!(said.contains("22.5 billion cells"), "{said}");
    assert!(said.contains("--compare"), "{said}");

    // With the columns named there is a table to compare, and it is.
    let out = Command::new(BIN)
        .args(["compare", "-k", "id", "-c", "k5,k7"])
        .args([&a.0, &b.0])
        .output()
        .expect("run compara");
    assert_eq!(out.status.code(), Some(1));
    let counts = String::from_utf8_lossy(&out.stdout);
    assert!(counts.contains("(changed 2)"), "{counts}");
}

/// A sparse JSON table is compared whole when that costs seconds, however few
/// of its columns any one object has: the refusal was once by shape (over
/// 1,024 columns and 256 cells a byte), and a table of 10,000 objects with a
/// key of its own each, 100 million cells, could not be compared at all, not
/// even with every column named.
#[test]
fn a_sparse_json_table_that_costs_seconds_is_compared() {
    let table = |changed: usize| {
        let mut text = String::new();
        for i in 0..10_000 {
            let value = if i == changed { "y" } else { "x" };
            text.push_str(&format!("{{\"id\":\"{i}\",\"k{i}\":\"{value}\"}}\n"));
        }
        text
    };
    let a = Scratch::new("sparse-a.ndjson", table(usize::MAX).as_bytes());
    let b = Scratch::new("sparse-b.ndjson", table(5).as_bytes());
    let out = Command::new(BIN)
        .args(["compare", "-k", "id"])
        .args([&a.0, &b.0])
        .output()
        .expect("run compara");
    let counts = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        out.status.code(),
        Some(1),
        "{counts}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(counts.contains("matched 10,000 (changed 1)"), "{counts}");
}

/// The names a JSON file's later objects bring are held to one budget for
/// the file, whatever the thread count, and to a quarter of `--memory` when
/// that is less: each thread had a 64 MB ceiling of its own, so a file's
/// names could take 64 MB a core, and `--memory` was not asked. Eight names
/// of a megabyte each: four pieces of two fit under any one thread's share of
/// a 4 MB budget, and only the file's total says it does not.
#[test]
fn a_json_file_s_key_names_have_one_budget_across_threads() {
    let pad = "Q".repeat(1 << 20);
    let mut text = String::new();
    for i in 0..8 {
        text.push_str(&format!("{{\"id\":{i},\"{pad}{i}\":1}}\n"));
    }
    let file = Scratch::new("big-names.ndjson", text.as_bytes());
    for threads in ["1", "4"] {
        let said = refused(
            &[Path::new("compare"), &file.0, &file.0],
            &["-k", "id", "--threads", threads, "--memory", "16M"],
            Duration::from_secs(20),
        );
        assert!(said.contains("4 MB of different keys"), "{said}");
        assert!(said.contains("--memory"), "{said}");
    }
    // Under the ceiling a file's own budget allows, the same file compares.
    let out = Command::new(BIN)
        .args(["compare", "-k", "id", "--threads", "4"])
        .args([&file.0, &file.0])
        .output()
        .expect("run compara");
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Whether a JSON file's later key names fit their budget does not depend
/// on the thread count. Each thread's piece holds the names new to it, so a
/// name in every piece was charged once a piece: this sparse table, a
/// thousand names of a kilobyte (1.1 MB held once) in each of four pieces,
/// compared at --threads 1 and was refused at 4 under a 4 MB budget.
#[test]
fn a_json_file_s_key_names_get_one_answer_at_every_thread_count() {
    let pad = "Q".repeat(1000);
    let mut text = String::new();
    for i in 0..8000 {
        text.push_str(&format!("{{\"id\":{i},\"{pad}{}\":1}}\n", i % 1000));
    }
    assert!(
        text.len() > 4 << 20,
        "{} bytes: too few to split",
        text.len()
    );
    let file = Scratch::new("names-every-piece.ndjson", text.as_bytes());
    for threads in ["1", "4"] {
        let out = Command::new(BIN)
            .args([
                "compare",
                "-k",
                "id",
                "--threads",
                threads,
                "--memory",
                "16M",
            ])
            .args([&file.0, &file.0])
            .output()
            .expect("run compara");
        assert_eq!(
            out.status.code(),
            Some(0),
            "--threads {threads}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

/// A table of twenty thousand columns is compared in the time its bytes
/// take: each column's name used to be searched for in the list of all of
/// them, at five places, so the time grew with the square of the width (17
/// seconds at sixty thousand columns and one row).
#[test]
fn a_very_wide_table_is_not_quadratic_in_its_columns() {
    let width = 20_000;
    let header: Vec<String> = (0..width).map(|i| format!("c{i}")).collect();
    let row = |v: &str| vec![v; width].join(",");
    let a = Scratch::new(
        "wide-a.csv",
        format!("id,{}\n1,{}\n", header.join(","), row("x")).as_bytes(),
    );
    let b = Scratch::new(
        "wide-b.csv",
        format!("id,{}\n1,{}\n", header.join(","), row("y")).as_bytes(),
    );
    let started = Instant::now();
    let out = Command::new(BIN)
        .args(["compare", "-k", "id"])
        .args([&a.0, &b.0])
        .output()
        .expect("run compara");
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stdout).contains("(changed 1)"));
    // Two seconds at the old cost on a fast machine; a tenth of one now.
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
}

/// A directory of this test's own, removed when it goes out of scope.
struct ScratchDir(PathBuf);

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A Parquet footer whose schema is `groups` optional groups, each holding
/// the next, above one optional leaf: the shape of a Delta checkpoint's
/// schema, nested as deep as asked.
fn nested_schema(groups: usize) -> Vec<u8> {
    let zigzag = |n: i64| varint(((n << 1) ^ (n >> 63)) as u64);
    // FileMetaData field 2, a list of SchemaElement structs.
    let mut meta = vec![0x29, 0xFC];
    meta.extend(varint(groups as u64 + 2));
    // The root: name (field 4), num_children (field 5).
    meta.extend([0x48, 6]);
    meta.extend(b"schema");
    meta.push(0x15);
    meta.extend(zigzag(1));
    meta.push(0x00);
    for _ in 0..groups {
        // repetition_type (field 3) optional, name, num_children 1.
        meta.push(0x35);
        meta.extend(zigzag(1));
        meta.extend([0x18, 1, b'g', 0x15]);
        meta.extend(zigzag(1));
        meta.push(0x00);
    }
    meta.push(0x35);
    meta.extend(zigzag(1));
    meta.extend([0x18, 1, b'v', 0x00]);
    // num_rows (field 3) and the row groups (4): none of either.
    meta.extend([0x16, 0, 0x19, 0x0C, 0x00]);
    with_footer(&meta)
}

#[test]
fn a_delta_checkpoint_nested_past_any_writer_is_refused_on_either_side() {
    // A checkpoint's schema walked by recursion: 20,000 levels overflowed the
    // thread that opens B, 80,000 the main thread that opens A.
    let csv = Scratch::new("one.csv", b"id,v\n1,2\n");
    for groups in [20_000, 80_000] {
        let table = ScratchDir(std::env::temp_dir().join(format!(
            "compara-hostile-{}-delta-{groups}",
            std::process::id()
        )));
        let log = table.0.join("_delta_log");
        std::fs::create_dir_all(&log).expect("make the log");
        std::fs::write(
            log.join("00000000000000000000.checkpoint.parquet"),
            nested_schema(groups),
        )
        .expect("write the checkpoint");
        for (a, b) in [(&table.0, &csv.0), (&csv.0, &table.0)] {
            let err = refused(
                &[Path::new("compare"), a, b],
                &["-k", "id"],
                Duration::from_secs(20),
            );
            assert!(err.contains("nests deeper than 128 levels"), "{err}");
        }
    }
}

/// A plain data page that its header says holds `values` values in
/// `uncompressed` bytes, and that stores `body`.
fn data_page(values: i64, uncompressed: i64, body: &[u8]) -> Vec<u8> {
    page_of(0, 0, values, uncompressed, body)
}

/// [`data_page`] of `encoding`, or of `kind` 2 a dictionary page.
fn page_of(kind: i64, encoding: i64, values: i64, uncompressed: i64, body: &[u8]) -> Vec<u8> {
    let zigzag = |n: i64| varint(((n << 1) ^ (n >> 63)) as u64);
    // PageHeader: type (field 1), uncompressed and compressed size (2, 3),
    // DataPageHeader (5) or DictionaryPageHeader (7): num_values (1),
    // encoding (2), and a data page's levels' two (3, 4), RLE.
    let mut page = vec![0x15];
    page.extend(zigzag(kind));
    page.push(0x15);
    page.extend(zigzag(uncompressed));
    page.push(0x15);
    page.extend(zigzag(body.len() as i64));
    page.extend([if kind == 2 { 0x4C } else { 0x2C }, 0x15]);
    page.extend(zigzag(values));
    page.push(0x15);
    page.extend(zigzag(encoding));
    if kind == 0 {
        page.extend([0x15, 6, 0x15, 6]);
    }
    page.extend([0x00, 0x00]);
    page.extend_from_slice(body);
    page
}

/// A version-2 data page: what its header says, and what it stores.
#[derive(Clone)]
struct PageV2 {
    values: i64,
    uncompressed: i64,
    encoding: i64,
    def_bytes: i64,
    rep_bytes: i64,
    compressed: bool,
    body: Vec<u8>,
}

impl PageV2 {
    /// The page's bytes, its header first.
    fn bytes(&self) -> Vec<u8> {
        // PageHeader: type (field 1), uncompressed and compressed size (2, 3),
        // DataPageHeaderV2 (8): num_values, num_nulls, num_rows, encoding, the
        // lengths of the definition and the repetition levels (1 to 6) and
        // is_compressed (7).
        let mut page = Vec::new();
        for n in [3, self.uncompressed, self.body.len() as i64] {
            page.push(0x15);
            page.extend(zigzag(n));
        }
        page.push(0x5C);
        let (rows, levels) = (self.values, [self.def_bytes, self.rep_bytes]);
        for n in [rows, 0, rows, self.encoding, levels[0], levels[1]] {
            page.push(0x15);
            page.extend(zigzag(n));
        }
        page.extend([if self.compressed { 0x11 } else { 0x12 }, 0x00, 0x00]);
        page.extend_from_slice(&self.body);
        page
    }
}

fn zigzag(n: i64) -> Vec<u8> {
    varint(((n << 1) ^ (n >> 63)) as u64)
}

/// A Parquet file of four rows: `id`, the texts 1 to 4, and `v`, a column of
/// the physical type `ty` in a chunk of `codec`, stored as this one `page`.
fn four_rows(ty: u8, optional: bool, codec: u8, page: &PageV2) -> Vec<u8> {
    let ids: Vec<u8> = (b'1'..=b'4').flat_map(|c| [1, 0, 0, 0, c]).collect();
    let ids = data_page(4, ids.len() as i64, &ids);
    let page = page.bytes();
    // FileMetaData: version (field 1), the schema (2), of a root and two
    // columns: type (1), repetition_type (3), name (4).
    let mut meta = vec![0x15, 2, 0x19, 0x3C, 0x48, 6];
    meta.extend(b"schema");
    meta.extend([0x15, 4, 0x00]);
    meta.extend([0x15, 6 * 2, 0x25, 0, 0x18, 2, b'i', b'd', 0x00]);
    meta.extend([0x15, ty * 2, 0x25, u8::from(optional) * 2]);
    meta.extend([0x18, 1, b'v', 0x00]);
    // num_rows (3) and one row group (4) of two chunks (1), each a file_offset
    // (2) and a ColumnMetaData (3): type (1), encodings (2), path (3), codec
    // (4), num_values (5), its sizes (6, 7) and data_page_offset (9).
    meta.extend([0x16, 8, 0x19, 0x1C, 0x19, 0x2C]);
    let chunks = [
        ("id", 6, 0, 4, ids.len()),
        ("v", ty, codec, 4 + ids.len(), page.len()),
    ];
    for (name, ty, codec, at, len) in chunks {
        meta.extend([0x26, 0, 0x1C, 0x15, ty * 2, 0x19, 0x15, 0]);
        meta.extend([0x19, 0x18, name.len() as u8]);
        meta.extend(name.as_bytes());
        meta.extend([0x15, codec * 2, 0x16, 8]);
        for (field, n) in [(0x16, len), (0x16, len), (0x26, at)] {
            meta.push(field);
            meta.extend(zigzag(n as i64));
        }
        meta.extend([0x00, 0x00]);
    }
    // The group's total_byte_size (2) and num_rows (3).
    meta.extend([0x16, 0, 0x16, 8, 0x00, 0x00]);
    let mut file = b"PAR1".to_vec();
    file.extend(ids);
    file.extend(page);
    file.extend_from_slice(&with_footer(&meta)[4..]);
    file
}

/// What a version-2 page says of its levels and of its size is held to the
/// page, by either engine. The levels are outside the compressed part, their
/// lengths in the header: one below zero was taken for none at all, and a page
/// that says its values are not compressed was read whatever size it gave,
/// which made an answer of what Arrow wrote before 3.0, compressed values
/// under a header that says they are not.
#[test]
fn a_version_2_page_is_held_to_its_header() {
    const TEXT: u8 = 6;
    const INT32: u8 = 1;
    const SNAPPY: u8 = 1;
    // x, null, y, z: a packed run of one group of levels, 1011 from the low
    // bit up, then three texts.
    let text = |last: u8| {
        let mut body = vec![3, 0b1101];
        for c in [b'x', b'y', last] {
            body.extend([1, 0, 0, 0, c]);
        }
        PageV2 {
            values: 4,
            uncompressed: body.len() as i64,
            encoding: 0,
            def_bytes: 2,
            rep_bytes: 0,
            compressed: false,
            body,
        }
    };
    let sound = text(b'z');
    // The same, its values one snappy literal.
    let mut snappy = sound.clone();
    snappy.compressed = true;
    snappy.body.splice(2..2, [15, 14 << 2]);
    // 1, 2, 3, 4 and no nulls, so no levels.
    let ints = PageV2 {
        values: 4,
        uncompressed: 16,
        encoding: 0,
        def_bytes: 0,
        rep_bytes: 0,
        compressed: false,
        body: (1..=4i32).flat_map(i32::to_le_bytes).collect(),
    };
    // Four nulls and not a byte of values, said to be compressed.
    let nulls = PageV2 {
        values: 4,
        uncompressed: 2,
        encoding: 0,
        def_bytes: 2,
        rep_bytes: 0,
        compressed: true,
        body: vec![4 << 1, 0],
    };

    let columns = [
        ("text", TEXT, true, 0, &sound),
        ("snappy", TEXT, true, SNAPPY, &snappy),
        ("raw in snappy", TEXT, true, SNAPPY, &sound),
        ("ints", INT32, false, 0, &ints),
        ("raw ints in snappy", INT32, false, SNAPPY, &ints),
        ("nulls", TEXT, true, SNAPPY, &nulls),
        ("null ints", INT32, true, SNAPPY, &nulls),
    ];
    let mates = [
        (TEXT, four_rows(TEXT, true, 0, &text(b'q'))),
        (INT32, {
            let mut other = ints.clone();
            other.body[12] = 5;
            four_rows(INT32, false, 0, &other)
        }),
    ];
    let mates = mates.map(|(ty, bytes)| (ty, Scratch::new(&format!("v2-mate-{ty}"), &bytes)));
    let mate = |ty: u8| &mates.iter().find(|m| m.0 == ty).unwrap().1.0;

    // Each as it should be, first: a refusal below is then of what was changed.
    for (what, ty, optional, codec, page) in columns {
        let file = Scratch::new("v2-sound.parquet", &four_rows(ty, optional, codec, page));
        // Against x, null, y, q or 1, 2, 3, 5.
        let changed = match what {
            "nulls" => 3,
            "null ints" => 4,
            _ => 1,
        };
        for engine in ["auto", "turbo"] {
            let out = Command::new(BIN)
                .args(["compare", "-k", "id", "--engine", engine])
                .args([&file.0, mate(ty)])
                .output()
                .expect("run compara");
            let said = String::from_utf8_lossy(&out.stdout);
            assert!(
                said.contains(&format!("matched 4 (changed {changed})")),
                "{what}, {engine}: {said}{}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
    }

    type Damage = fn(&mut PageV2);
    let damages: [(&str, Damage); 14] = [
        ("definition levels of -1 bytes", |p| p.def_bytes = -1),
        ("repetition levels of -1 bytes", |p| p.rep_bytes = -1),
        ("lengths that cancel out", |p| {
            (p.def_bytes, p.rep_bytes) = (p.def_bytes + 1, -1);
        }),
        ("the least length there is", |p| {
            p.def_bytes = i32::MIN.into();
        }),
        ("levels past the page", |p| {
            p.def_bytes = p.body.len() as i64 + 1;
        }),
        ("levels past the page together", |p| {
            (p.def_bytes, p.rep_bytes) = (p.body.len() as i64, 1);
        }),
        ("the most the lengths can be", |p| {
            (p.def_bytes, p.rep_bytes) = (i64::MAX, i64::MAX);
        }),
        ("levels past the expanded size", |p| {
            (p.def_bytes, p.uncompressed) = (p.def_bytes + 1, p.def_bytes);
        }),
        ("a byte more than the values are", |p| p.uncompressed += 1),
        ("a byte less than the values are", |p| p.uncompressed -= 1),
        ("no size", |p| p.uncompressed = 0),
        ("a size below zero", |p| p.uncompressed = -1),
        ("more values than there are bytes for", |p| p.values = 9),
        ("values below zero", |p| p.values = -4),
    ];
    for (what, ty, optional, codec, page) in columns {
        for (how, damage) in damages {
            let mut page = page.clone();
            damage(&mut page);
            let file = Scratch::new("v2-damaged.parquet", &four_rows(ty, optional, codec, &page));
            for engine in ["auto", "turbo"] {
                let out = Command::new(BIN)
                    .args(["compare", "-k", "id", "--engine", engine])
                    .args([&file.0, mate(ty)])
                    .output()
                    .expect("run compara");
                let said = String::from_utf8_lossy(&out.stderr);
                assert_eq!(
                    out.status.code(),
                    Some(2),
                    "{what}, {how}, {engine}: {said}"
                );
                assert!(
                    said.contains("reading the Parquet files: ") && !said.contains("internal:"),
                    "{what}, {how}, {engine}: {said}"
                );
            }
        }
    }

    // Values compressed under a header that says they are not.
    let mut lie = snappy.clone();
    lie.compressed = false;
    let file = Scratch::new("v2-lie.parquet", &four_rows(TEXT, true, SNAPPY, &lie));
    refused_by_both(&file.0, mate(TEXT), "id");
}

/// Booleans stored as runs have their length before them, held to the page by
/// either engine, and runs are read as booleans in a column of them alone.
#[test]
fn booleans_as_runs_are_held_to_their_length() {
    const BOOLEAN: u8 = 0;
    const INT32: u8 = 1;
    // Yes, no, yes, yes, or the last one no.
    let page = |bits: u8, length: u32, at: usize| {
        let mut body = length.to_le_bytes().to_vec();
        body.extend([3, bits]);
        body.truncate(at);
        PageV2 {
            values: 4,
            uncompressed: body.len() as i64,
            encoding: 3,
            def_bytes: 0,
            rep_bytes: 0,
            compressed: false,
            body,
        }
    };
    let file =
        |name: &str, ty: u8, page: &PageV2| Scratch::new(name, &four_rows(ty, false, 0, page));
    let mate = file("runs-mate.parquet", BOOLEAN, &page(0b0101, 2, 6));
    let sound = file("runs-sound.parquet", BOOLEAN, &page(0b1101, 2, 6));
    for engine in ["auto", "turbo"] {
        let out = Command::new(BIN)
            .args(["compare", "-k", "id", "--engine", engine])
            .args([&sound.0, &mate.0])
            .output()
            .expect("run compara");
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(said.contains("matched 4 (changed 1)"), "{engine}: {said}");
    }
    for (length, at) in [
        (3, 6),
        (1, 6),
        (0, 6),
        (u32::MAX, 6),
        (2, 5),
        (2, 3),
        (2, 0),
    ] {
        let damaged = file("runs-damaged.parquet", BOOLEAN, &page(0b1101, length, at));
        refused_by_both(&damaged.0, &mate.0, "id");
    }
    let ints = file("runs-ints.parquet", INT32, &page(0b1101, 2, 6));
    refused_by_both(&ints.0, &ints.0, "id");
}

/// A value of Thrift's compact protocol, for a file whose fields a test takes
/// out one at a time.
#[derive(Clone)]
enum Thrift {
    I32(i64),
    I64(i64),
    Bool(bool),
    Bytes(&'static [u8]),
    I32s(Vec<i64>),
    Structs(Vec<Fields>),
    Struct(Fields),
}
use Thrift::{Bool, Bytes, I32, I32s, I64, Struct, Structs};

/// A Thrift struct: its fields by number.
type Fields = Vec<(i64, Thrift)>;

fn compact(fields: &Fields) -> Vec<u8> {
    let list = |element: u8, n: usize| [(n as u8) << 4 | element];
    let (mut out, mut last) = (Vec::new(), 0);
    for (id, value) in fields {
        let (ty, bytes) = match value {
            Bool(true) => (1, Vec::new()),
            Bool(false) => (2, Vec::new()),
            I32(n) => (5, zigzag(*n)),
            I64(n) => (6, zigzag(*n)),
            Bytes(b) => (8, [&varint(b.len() as u64), *b].concat()),
            I32s(l) => {
                let each = l.iter().flat_map(|&n| zigzag(n));
                (9, list(5, l.len()).into_iter().chain(each).collect())
            }
            Structs(l) => {
                let each = l.iter().flat_map(compact);
                (9, list(12, l.len()).into_iter().chain(each).collect())
            }
            Struct(s) => (12, compact(s)),
        };
        // The number as its distance from the last one, or in full.
        match id - last {
            step @ 1..=15 => out.push((step as u8) << 4 | ty),
            _ => {
                out.push(ty);
                out.extend(zigzag(*id));
            }
        }
        out.extend(bytes);
        last = *id;
    }
    out.push(0);
    out
}

/// The struct that holds the field at the end of `path`, whose steps are the
/// fields' numbers, a list's followed by the place in it.
fn holder<'a>(fields: &'a mut Fields, path: &[i64]) -> &'a mut Fields {
    let [id, rest @ ..] = path else {
        unreachable!("an empty path")
    };
    if rest.is_empty() {
        return fields;
    }
    let field = fields.iter_mut().find(|f| f.0 == *id).expect("the field");
    match &mut field.1 {
        Struct(s) => holder(s, rest),
        Structs(l) => holder(&mut l[rest[0] as usize], &rest[1..]),
        _ => unreachable!("a path through a value"),
    }
}

/// Every field a reader uses is there, once and of its type, or the file is
/// refused by the field's name, whichever engine reads it. One damaged byte in
/// a footer moves what follows out of step, and where that still parsed, a row
/// count that was gone was read as no rows (`auto`), and a name as an empty
/// one, each engine with an answer of its own.
#[test]
fn a_file_without_a_field_its_readers_use_is_refused() {
    const TEXT: i64 = 6;
    const FIXED: i64 = 7;
    // `id`, the texts 1 to 4 on a dictionary, and `v`, decimals in 2 bytes.
    let words: Vec<u8> = (b'1'..=b'4').flat_map(|c| [1, 0, 0, 0, c]).collect();
    let page = |kind: i64, header: (i64, Fields), len: usize| -> Fields {
        let sizes = [(2, I32(len as i64)), (3, I32(len as i64))];
        let mut page = vec![(1, I32(kind))];
        page.extend(sizes);
        page.push((header.0, Struct(header.1)));
        page
    };
    let dictionary = page(2, (7, vec![(1, I32(4)), (2, I32(0))]), words.len());
    // Bits of two, 0 to 3, in one group of eight.
    let indices = [2, 3, 0b1110_0100, 0];
    let levels = [(3, I32(3)), (4, I32(3))];
    let data = |encoding: i64| [vec![(1, I32(4)), (2, I32(encoding))], levels.to_vec()].concat();
    let first = page(0, (5, data(8)), indices.len());
    let values = [0, 1, 0, 2, 0, 3, 0, 4];
    let v2 = vec![
        (1, I32(4)),
        (2, I32(0)),
        (3, I32(4)),
        (4, I32(0)),
        (5, I32(0)),
        (6, I32(0)),
        (7, Bool(false)),
    ];
    let second = page(3, (8, v2), values.len());
    let pages = [dictionary, first, second];
    let bodies: [&[u8]; 3] = [&words, &indices, &values];
    // The file of these pages, and of the footer that `change` was made to.
    let file = |pages: &[Fields; 3], change: &dyn Fn(&mut Fields)| -> Vec<u8> {
        let mut out = b"PAR1".to_vec();
        let mut at = Vec::new();
        for (header, body) in pages.iter().zip(bodies) {
            at.push(out.len() as i64);
            out.extend(compact(header));
            out.extend_from_slice(body);
        }
        at.push(out.len() as i64);
        let chunk = |ty: i64, encodings: Vec<i64>, from: usize, data: usize, to: usize| {
            let size = at[to] - at[from];
            let mut meta = vec![
                (1, I32(ty)),
                (2, I32s(encodings)),
                (4, I32(0)),
                (5, I64(4)),
                (6, I64(size)),
                (7, I64(size)),
                (9, I64(at[data])),
            ];
            if data > from {
                meta.push((11, I64(at[from])));
            }
            vec![(2, I64(0)), (3, Struct(meta))]
        };
        let decimal = vec![(5, Struct(vec![(1, I32(1)), (2, I32(4))]))];
        let schema = vec![
            vec![(4, Bytes(b"schema")), (5, I32(2))],
            vec![(1, I32(TEXT)), (3, I32(0)), (4, Bytes(b"id"))],
            vec![
                (1, I32(FIXED)),
                (2, I32(2)),
                (3, I32(0)),
                (4, Bytes(b"v")),
                (10, Struct(decimal)),
            ],
        ];
        let columns = vec![
            chunk(TEXT, vec![0, 3, 8], 0, 1, 2),
            chunk(FIXED, vec![0, 3], 2, 2, 3),
        ];
        let group = vec![(1, Structs(columns)), (2, I64(0)), (3, I64(4))];
        let mut footer = vec![
            (1, I32(2)),
            (2, Structs(schema)),
            (3, I64(4)),
            (4, Structs(vec![group])),
        ];
        change(&mut footer);
        out.extend_from_slice(&with_footer(&compact(&footer))[4..]);
        out
    };
    let sound = Scratch::new("fields-sound.parquet", &file(&pages, &|_| ()));
    let reads_the_same = |other: &Scratch| {
        for engine in ["auto", "turbo"] {
            let out = Command::new(BIN)
                .args(["compare", "-k", "id", "--engine", engine])
                .args([&sound.0, &other.0])
                .output()
                .expect("run compara");
            let said = String::from_utf8_lossy(&out.stdout);
            assert!(said.contains("matched 4 (changed 0)"), "{engine}: {out:?}");
        }
    };
    reads_the_same(&sound);
    // The field by which a run says how the file a chunk is from has the
    // column, in a file from elsewhere: it says nothing here, as it does
    // anywhere else. `v` would be of another type, or nullable.
    for mark in [
        Bytes(&[0; 16]),
        Bytes(&[0xFF; 16]),
        Bytes(b"\0\0\0\0\0\0\0\0\x0F\0\0\0\0\0\0\0"),
        Bytes(&[0; 8]),
        Bytes(b""),
        I64(0),
    ] {
        let marked = file(&pages, &|footer| {
            holder(footer, &[4, 0, 1, 1, 3]).push((0x6370, mark.clone()));
        });
        reads_the_same(&Scratch::new("fields-marked.parquet", &marked));
    }

    let refused_by_name = |bytes: &[u8], name: &str| {
        let damaged = Scratch::new("fields-damaged.parquet", bytes);
        for engine in ["auto", "turbo"] {
            let said = refused(
                &[Path::new("compare"), &damaged.0, &sound.0],
                &["-k", "id", "--engine", engine],
                Duration::from_secs(20),
            );
            assert!(said.contains(name), "{name}, {engine}: {said}");
        }
    };
    // Taken out, or of another type, or there twice.
    let ways: [fn(&mut Fields, i64); 3] = [
        |held, id| held.retain(|f| f.0 != id),
        |held, id| {
            held.iter_mut()
                .filter(|f| f.0 == id)
                .for_each(|f| f.1 = Struct(Vec::new()))
        },
        |held, id| {
            let twice = held.iter().find(|f| f.0 == id).expect("the field").clone();
            held.push(twice);
        },
    ];
    let column = |id: i64| vec![4, 0, 1, 0, 3, id];
    for (path, name) in [
        (vec![2], "schema"),
        (vec![3], "num_rows"),
        (vec![4], "row_groups"),
        (vec![2, 1, 4], "name"),
        (vec![2, 2, 10, 5, 1], "scale"),
        (vec![4, 0, 1], "columns"),
        (vec![4, 0, 3], "num_rows"),
        (vec![4, 0, 1, 0, 3], "meta_data"),
        (column(1), "type"),
        (column(2), "encodings"),
        (column(4), "codec"),
        (column(5), "num_values"),
        (column(6), "total_uncompressed_size"),
        (column(7), "total_compressed_size"),
        (column(9), "data_page_offset"),
    ] {
        for (way, change) in ways.iter().enumerate() {
            // An empty struct is a `meta_data` of its type, without its fields.
            let name = if way == 1 && name == "meta_data" {
                "type"
            } else {
                name
            };
            let id = path[path.len() - 1];
            let bytes = file(&pages, &|footer| change(holder(footer, &path), id));
            refused_by_name(&bytes, name);
        }
    }
    for (which, path, name) in [
        (0, vec![1], "type"),
        (0, vec![2], "uncompressed_page_size"),
        (1, vec![3], "compressed_page_size"),
        (0, vec![7, 1], "num_values"),
        (0, vec![7, 2], "encoding"),
        (1, vec![5, 1], "num_values"),
        (1, vec![5, 2], "encoding"),
        (1, vec![5, 3], "definition_level_encoding"),
        (2, vec![8, 1], "num_values"),
        (2, vec![8, 4], "encoding"),
        (2, vec![8, 5], "definition_levels_byte_length"),
        (2, vec![8, 6], "repetition_levels_byte_length"),
    ] {
        for change in ways {
            let mut pages = pages.clone();
            change(holder(&mut pages[which], &path), path[path.len() - 1]);
            refused_by_name(&file(&pages, &|_| ()), name);
        }
    }
    // A page with no header of its own kind, a length that is no length, and
    // row counts that disagree.
    let mut other = pages.clone();
    other[1].retain(|f| f.0 != 5);
    refused_by_name(&file(&other, &|_| ()), "not of the page's type");
    let no_length = file(&pages, &|footer| {
        holder(footer, &[2, 2, 2]).retain(|f| f.0 != 2);
    });
    refused_by_name(&no_length, "gives it no length");
    // Each decimal written out with two billion zeros, or minus as many.
    for scale in [77, 2_000_000_000, -2_000_000_000] {
        let zeros = file(&pages, &|footer| {
            for field in holder(footer, &[2, 2, 10, 5, 1]) {
                if field.0 == 1 {
                    field.1 = I32(scale);
                }
            }
        });
        refused_by_name(&zeros, &format!("v is of decimals of scale {scale}"));
    }
    let more = file(&pages, &|footer| footer[2].1 = I64(5));
    refused_by_name(&more, "5 rows");
}

/// A Delta checkpoint of one column, `add.path`, whose footer lists `groups`
/// row groups of `rows` rows, every one of them these `pages` of `codec`.
fn checkpoint(codec: i64, groups: u64, rows: i64, pages: &[u8]) -> Vec<u8> {
    let zigzag = |n: i64| varint(((n << 1) ^ (n >> 63)) as u64);
    // FileMetaData field 2, three SchemaElements: the root, `add` and `path`,
    // the last two optional.
    let mut meta = vec![0x29, 0x3C, 0x48, 6];
    meta.extend(b"schema");
    meta.extend([0x15, 2, 0x00]);
    meta.extend([0x35, 2, 0x18, 3]);
    meta.extend(b"add");
    meta.extend([0x15, 2, 0x00]);
    meta.extend([0x35, 2, 0x18, 4]);
    meta.extend(b"path");
    meta.push(0x00);
    // num_rows (field 3), then field 4, the row groups, each of one chunk: its
    // ColumnMetaData (field 3) with type (1), encodings (2), codec (4),
    // num_values (5), its sizes (6, 7) and data_page_offset (9), just past the
    // file's magic. Then the group's own num_rows (3).
    let mut group = vec![0x19, 0x1C, 0x3C, 0x15, 12, 0x19, 0x15, 0, 0x25];
    group.extend(zigzag(codec));
    group.push(0x16);
    group.extend(zigzag(rows));
    for _ in 0..2 {
        group.push(0x16);
        group.extend(zigzag(pages.len() as i64));
    }
    group.push(0x26);
    group.extend(zigzag(4));
    group.extend([0x00, 0x00, 0x26]);
    group.extend(zigzag(rows));
    group.push(0x00);
    meta.push(0x16);
    meta.extend(zigzag(rows.saturating_mul(groups as i64)));
    meta.extend([0x19, 0xFC]);
    meta.extend(varint(groups));
    for _ in 0..groups {
        meta.extend_from_slice(&group);
    }
    meta.push(0x00);
    let mut file = b"PAR1".to_vec();
    file.extend_from_slice(pages);
    file.extend_from_slice(&with_footer(&meta)[4..]);
    file
}

/// A Delta table of this test's own that is `checkpoint` and nothing after it.
fn delta_table(name: &str, checkpoint: &[u8]) -> ScratchDir {
    let table = ScratchDir(std::env::temp_dir().join(format!(
        "compara-hostile-{}-delta-{name}",
        std::process::id()
    )));
    let log = table.0.join("_delta_log");
    std::fs::create_dir_all(&log).expect("make the log");
    std::fs::write(
        log.join("00000000000000000000.checkpoint.parquet"),
        checkpoint,
    )
    .expect("write the checkpoint");
    table
}

#[test]
fn a_delta_checkpoint_page_is_held_to_what_any_other_page_is() {
    // The checkpoint's reader has a page walk of its own, which sized its
    // buffers from the header alone: a page of 1 KB that claimed a trillion
    // values had 4 TB asked for them, and the run ended on signal 6.
    let csv = Scratch::new("one-of-two.csv", b"id,v\n1,2\n");
    let most = 1i64 << 40;
    for (case, codec, values, uncompressed, claims) in [
        // As it is stored, and zstd.
        ("values", 0, most, 1024, "claims 1099511627776 values"),
        ("bytes", 6, 1, most, "claims 1.0 TB"),
    ] {
        let page = data_page(values, uncompressed, &[0; 1024]);
        let table = delta_table(&format!("page-{case}"), &checkpoint(codec, 1, 1, &page));
        let err = refused(
            &[Path::new("compare"), &table.0, &csv.0],
            &["-k", "id"],
            Duration::from_secs(20),
        );
        assert!(
            err.contains("a Parquet page ") && err.contains("decompression bomb"),
            "{case}: {err}"
        );
        assert!(err.contains(claims), "{case}: {err}");
    }
}

/// A checkpoint's reader takes a version-2 page apart as the others do: a
/// length below zero, or a size its uncompressed values do not have, is
/// refused there too.
#[test]
fn a_delta_checkpoint_s_version_2_page_is_held_to_its_header() {
    let csv = Scratch::new("one-of-four.csv", b"id,v\n1,2\n");
    // One path, "p", under levels of two bytes: a run of one 2.
    let page = PageV2 {
        values: 1,
        uncompressed: 7,
        encoding: 0,
        def_bytes: 2,
        rep_bytes: 0,
        compressed: false,
        body: vec![1 << 1, 2, 1, 0, 0, 0, b'p'],
    };
    type Damage = fn(&mut PageV2);
    let cases: [(&str, Damage, &str); 6] = [
        // Read: the file it names is not there, which is the refusal.
        ("sound", |_| {}, "names p, which is no longer there"),
        ("def", |p| p.def_bytes = -1, "levels of a negative length"),
        ("rep", |p| p.rep_bytes = -1, "levels of a negative length"),
        ("past", |p| p.rep_bytes = 6, "ends inside its levels"),
        ("more", |p| p.uncompressed += 1, "where its header says"),
        ("less", |p| p.uncompressed -= 1, "where its header says"),
    ];
    for (case, damage, want) in cases {
        let mut page = page.clone();
        damage(&mut page);
        let table = delta_table(&format!("v2-{case}"), &checkpoint(0, 1, 1, &page.bytes()));
        let err = refused(
            &[Path::new("compare"), &table.0, &csv.0],
            &["-k", "id"],
            Duration::from_secs(20),
        );
        assert!(err.contains(want), "{case}: {err}");
    }
}

/// A page of nulls alone in a checkpoint has no paths to read, so its encoding
/// is not asked: a column the actions leave empty, by a writer that uses the
/// delta encodings, is as empty as one of plain values. Such a table was
/// refused for an encoding no value of it is in.
#[test]
fn a_delta_checkpoint_s_page_of_nulls_alone_is_read_whatever_its_encoding() {
    let csv = Scratch::new("one-of-none.csv", b"id,v\n1,2\n");
    let said = |case: &str, encoding: i64, level: u8| {
        let page = PageV2 {
            values: 1,
            uncompressed: 2,
            encoding,
            def_bytes: 2,
            rep_bytes: 0,
            compressed: false,
            body: vec![1 << 1, level],
        };
        let table = delta_table(case, &checkpoint(0, 1, 1, &page.bytes()));
        let args = [Path::new("compare"), &table.0, &csv.0];
        refused(&args, &["-k", "id"], Duration::from_secs(20))
            .replace(&*table.0.to_string_lossy(), "the table")
    };
    let plain = said("nulls-plain", 0, 0);
    // DELTA_BYTE_ARRAY, first of no value, then of one.
    assert_eq!(said("nulls-delta", 7, 0), plain);
    assert!(plain.contains("has no files"), "{plain}");
    let one = said("one-delta", 7, 2);
    assert!(one.contains("this parquet string encoding"), "{one}");
}

#[test]
fn a_delta_checkpoint_s_row_count_is_held_to_its_pages() {
    // The footer's row count sized a list before a page was read: a file of
    // 200 bytes that claimed 2^40 rows had 26 TB asked for them, and the run
    // ended on signal 6. A count off by one, past or short, was not seen.
    let csv = Scratch::new("one-of-three.csv", b"id,v\n1,2\n");
    // Two rows, both null: a length of two bytes, then a run of two zeros.
    let page = data_page(2, 6, &[2, 0, 0, 0, 2 << 1, 0]);
    for rows in [1 << 40, i64::MAX, 3, 1, -1] {
        let table = delta_table(&format!("rows{rows}"), &checkpoint(0, 1, rows, &page));
        for (a, b) in [(&table.0, &csv.0), (&csv.0, &table.0)] {
            let err = refused(
                &[Path::new("compare"), a, b],
                &["-k", "id"],
                Duration::from_secs(20),
            );
            assert!(
                err.contains(&format!(
                    "{}: a column of 00000000000000000000.checkpoint.parquet holds 2 values \
                     where its footer says {rows}",
                    table.0.display()
                )) && err.contains("compare an export of the table"),
                "{rows}: {err}"
            );
        }
    }
}

#[test]
fn a_delta_checkpoint_does_not_read_one_chunk_once_a_row_group() {
    // Twenty thousand row groups that are all the same 256 KB of paths: 1 MB
    // of file, and 5 GB of paths read from it.
    let path = "p".repeat(252);
    let mut body = vec![3, 0, 0, 0];
    body.extend(varint(1024 << 1));
    body.push(2);
    for _ in 0..1024 {
        body.extend(252u32.to_le_bytes());
        body.extend(path.as_bytes());
    }
    let page = data_page(1024, body.len() as i64, &body);
    let table = delta_table("overlap", &checkpoint(0, 20_000, 1024, &page));
    let csv = Scratch::new("one-of-four.csv", b"id,v\n1,2\n");
    let err = refused(
        &[Path::new("compare"), &table.0, &csv.0],
        &["-k", "id"],
        Duration::from_secs(20),
    );
    assert!(
        err.contains("column chunks") && err.contains("overlap"),
        "{err}"
    );
}

/// compara under a heap limit of `mb` megabytes, on Linux; without one
/// elsewhere.
fn under_heap_limit(mb: usize) -> Command {
    if !cfg!(target_os = "linux") {
        return Command::new(BIN);
    }
    let mut sh = Command::new("sh");
    sh.arg("-c")
        .arg(format!(
            "ulimit -c 0; ulimit -d {}; exec \"$0\" \"$@\"",
            mb * 1024
        ))
        .arg(BIN)
        .env_remove("COMPARA_CONTAIN");
    sh
}

/// A checkpoint too large for the heap limit is refused for that, wherever in
/// its reading the limit is met: its columns and the table's list of files
/// grow with its paths, and what says which rows have one with how often that
/// changes. Limits from 20 to 40 MB aborted on the first of these.
#[test]
fn a_delta_checkpoint_too_large_for_the_heap_limit_is_refused() {
    // A hundred thousand paths.
    const FILES: u32 = 100_000;
    let mut levels = varint(u64::from(FILES) << 1);
    levels.push(2);
    let mut body = (levels.len() as u32).to_le_bytes().to_vec();
    body.extend(levels);
    for i in 0..FILES {
        let path = format!("part-{i:05}-{:056x}-c000.parquet", i ^ 77);
        body.extend((path.len() as u32).to_le_bytes());
        body.extend(path.as_bytes());
    }
    let paths = data_page(i64::from(FILES), body.len() as i64, &body);
    // Two million rows, every other one null and the rest one path: the levels
    // packed 2, 0, 2, 0, a dictionary of the path, and one run of its index.
    const ROWS: usize = 2_000_000;
    let mut levels = varint((ROWS as u64 / 8) << 1 | 1);
    levels.extend(std::iter::repeat_n(0b0010_0010, ROWS / 4));
    let mut body = (levels.len() as u32).to_le_bytes().to_vec();
    body.extend(levels);
    body.push(1);
    body.extend(varint(ROWS as u64));
    body.push(0);
    let mut every_other = page_of(2, 0, 1, 10, b"\x06\0\0\0part-x");
    every_other.extend(page_of(0, 8, ROWS as i64, body.len() as i64, &body));

    let csv = Scratch::new("one-of-five.csv", b"id,v\n1,2\n");
    for (case, rows, pages) in [
        ("paths", i64::from(FILES), paths),
        ("every-other", ROWS as i64, every_other),
    ] {
        let table = delta_table(case, &checkpoint(0, 1, rows, &pages));
        let mut refusals = 0;
        for mb in (8..=80).step_by(4) {
            let out = under_heap_limit(mb)
                .args([Path::new("compare"), &table.0, &csv.0])
                .args(["-k", "id"])
                .output()
                .expect("run compara");
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(2), "{case}, {mb} MB: {err}");
            // Read whole, its files are found not to be there.
            let whole = err.contains("version 0 names part-");
            assert!(
                whole || (mb < 80 && err.contains("out of memory")),
                "{case}, {mb} MB: {err}"
            );
            refusals += usize::from(!whole);
        }
        assert!(refusals > 0 || !cfg!(target_os = "linux"), "{case}");
    }
}

/// A side of so many files that their names do not fit the heap limit is
/// refused for that, named as a directory, by a pattern or as a Delta table:
/// the names are kept several times over, each a small allocation that ended
/// the run when it failed. Linux alone: it has the limit, and room for a path
/// this long, where macOS stops at 1,024 bytes.
#[cfg(target_os = "linux")]
#[test]
fn a_list_of_files_too_long_for_the_heap_limit_is_refused() {
    // Few files with long paths: a file costs the time, its path the memory.
    const FILES: usize = 600;
    let below: Vec<String> = (0..12)
        .map(|i| format!("k{i}={}", "x".repeat(200)))
        .collect();
    let below = below.join("/");
    let table = ScratchDir(
        std::env::temp_dir().join(format!("compara-hostile-{}-files", std::process::id())),
    );
    let parts = table.0.join("data").join(&below);
    std::fs::create_dir_all(&parts).expect("make the directories");
    let mut commit = String::new();
    for i in 0..FILES {
        let part = format!("part-{i:05}.csv");
        std::fs::write(parts.join(&part), format!("id,v\n{i},1\n")).expect("write a part");
        commit.push_str(&format!(
            "{{\"add\":{{\"path\":\"data/{below}/{part}\"}}}}\n"
        ));
    }
    let csv = Scratch::new("none-of-them.csv", b"id,v\nx,1\n");
    let lists = |spec: &Path, how: &str| {
        let mut refusals = 0;
        for mb in (6..=30).step_by(4).chain([128]) {
            let out = under_heap_limit(mb)
                .args([Path::new("compare"), spec, &csv.0])
                .args(["-k", "id", "--summary"])
                .output()
                .expect("run compara");
            let err = String::from_utf8_lossy(&out.stderr);
            let read = out.status.code() == Some(1) || out.status.code() == Some(0);
            assert!(
                read || (mb < 128 && out.status.code() == Some(2) && err.contains("out of memory")),
                "{how}, {mb} MB: {:?} {err}",
                out.status
            );
            refusals += usize::from(err.contains("the list of the files"));
        }
        assert!(refusals > 0, "{how}");
    };
    let log = table.0.join("_delta_log");
    std::fs::create_dir(&log).expect("make the log");
    std::fs::write(log.join(format!("{:020}.json", 0)), commit).expect("write the commit");
    let data = table.0.join("data");
    std::thread::scope(|s| {
        s.spawn(|| lists(&data, "directory"));
        s.spawn(|| lists(&data.join("k0=*/**/*.csv"), "pattern"));
        s.spawn(|| lists(&table.0, "Delta table"));
    });
}

/// A Parquet file of four rows: `id`, the texts 1 to 4, and as many columns
/// of the text `value` as `names` has.
fn four_wide_rows<N: AsRef<[u8]>>(names: &[N], value: u8) -> Vec<u8> {
    let page = |texts: [u8; 4]| {
        let body: Vec<u8> = texts.iter().flat_map(|&c| [1, 0, 0, 0, c]).collect();
        data_page(4, body.len() as i64, &body)
    };
    let columns: Vec<(&[u8], Vec<u8>)> = std::iter::once((&b"id"[..], page(*b"1234")))
        .chain(names.iter().map(|n| (n.as_ref(), page([value; 4]))))
        .collect();
    plain_columns(6, 4, &columns)
}

/// A Parquet file of `rows` rows: the columns, by name, each of the physical
/// type `ty`, required and stored as one page in a chunk of no codec.
fn plain_columns(ty: u8, rows: i64, columns: &[(&[u8], Vec<u8>)]) -> Vec<u8> {
    let count = |n: usize| [vec![0xFC], varint(n as u64)].concat();
    let text = |field: u8, s: &[u8]| [&[field][..], &varint(s.len() as u64), s].concat();
    // What [`four_rows`] has, with the lists' counts after their headers.
    let mut meta = [vec![0x15, 2, 0x19], count(columns.len() + 1)].concat();
    meta.extend(
        [
            text(0x48, b"schema"),
            vec![0x15],
            zigzag(columns.len() as i64),
            vec![0],
        ]
        .concat(),
    );
    for (name, _) in columns {
        meta.extend([vec![0x15, ty * 2, 0x25, 0], text(0x18, name), vec![0]].concat());
    }
    meta.push(0x16);
    meta.extend(zigzag(rows));
    meta.extend([vec![0x19, 0x1C, 0x19], count(columns.len())].concat());
    let mut file = b"PAR1".to_vec();
    for (name, page) in columns {
        meta.extend([0x26, 0, 0x1C, 0x15, ty * 2, 0x19, 0x15, 0, 0x19]);
        meta.extend([text(0x18, name), vec![0x15, 0, 0x16], zigzag(rows)].concat());
        for (field, n) in [(0x16, page.len()), (0x16, page.len()), (0x26, file.len())] {
            meta.push(field);
            meta.extend(zigzag(n as i64));
        }
        meta.extend([0x00, 0x00]);
        file.extend(page);
    }
    meta.extend([vec![0x16, 0, 0x16], zigzag(rows), vec![0x00, 0x00]].concat());
    file.extend_from_slice(&with_footer(&meta)[4..]);
    file
}

/// Plain numbers of a Parquet pair are read or refused under a heap limit:
/// the list a page's values are read into, as long as the page, was taken with
/// no check. Linux alone: it has the limit.
#[cfg(target_os = "linux")]
#[test]
fn a_parquet_page_of_plain_numbers_is_read_or_refused_under_a_heap_limit() {
    const ROWS: i64 = 100_000;
    let names: Vec<String> = (0..4).map(|i| format!("n{i}")).collect();
    let file = |add: i64| {
        let page = |of: &dyn Fn(i64) -> i64| {
            let body: Vec<u8> = (0..ROWS).flat_map(|r| of(r).to_le_bytes()).collect();
            data_page(ROWS, body.len() as i64, &body)
        };
        let columns: Vec<(&[u8], Vec<u8>)> = std::iter::once((&b"id"[..], page(&|r| r)))
            .chain(names.iter().map(|n| (n.as_bytes(), page(&|r| r * 3 + add))))
            .collect();
        plain_columns(2, ROWS, &columns)
    };
    let a = Scratch::new("plain-numbers-a.parquet", &file(0));
    let b = Scratch::new("plain-numbers-b.parquet", &file(1));
    let mut ends = [0; 2];
    for kb in (4_000..40_000).step_by(500) {
        let mut sh = Command::new("sh");
        let out = sh
            .arg("-c")
            .arg(format!("ulimit -c 0; ulimit -d {kb}; exec \"$0\" \"$@\""))
            .args([Path::new(BIN), Path::new("compare"), &a.0, &b.0])
            .args(["-k", "id", "--engine", "auto", "--threads", "1"])
            .env_remove("COMPARA_CONTAIN")
            .output()
            .expect("run compara");
        let err = String::from_utf8_lossy(&out.stderr);
        let short = out.status.code() == Some(2) && err.contains("out of memory");
        assert!(
            out.status.code() == Some(1) || short,
            "{kb} KB: {:?} {err}",
            out.status
        );
        ends[usize::from(short)] += 1;
    }
    assert!(ends.iter().all(|&n| n > 0), "answers, refusals: {ends:?}");
}

/// A Parquet pair of thousands of columns with long names is compared or
/// refused under a heap limit, by either engine, one column of it or all: each
/// reading of a footer copied every name, a small allocation that nothing
/// checked, and ended the run on signal 6 where one failed, as the columnar
/// path's lists of an entry a compared column did. Linux alone: it has the
/// limit.
#[cfg(target_os = "linux")]
#[test]
fn many_long_column_names_are_read_or_refused_under_a_heap_limit() {
    let names: Vec<String> = (0..2_000)
        .map(|i| format!("c{i:04}{}", "n".repeat(995)))
        .collect();
    let a = Scratch::new("long-names-a.parquet", &four_wide_rows(&names, b'x'));
    let b = Scratch::new("long-names-b.parquet", &four_wide_rows(&names, b'y'));
    let limits = &|engine: &str, columns: &[&str]| {
        let mut refusals = 0;
        for mb in (3..=16).chain([64]) {
            let out = under_heap_limit(mb)
                .args([Path::new("compare"), &a.0, &b.0])
                .args(["-k", "id", "--engine", engine])
                .args(columns)
                .output()
                .expect("run compara");
            let err = String::from_utf8_lossy(&out.stderr);
            let short = out.status.code() == Some(2)
                && err.contains("out of memory")
                && err.contains("raise it");
            assert!(
                out.status.code() == Some(1) || (short && mb < 64),
                "{engine} {}, {mb} MB: {:?} {err}",
                columns.len(),
                out.status
            );
            refusals += usize::from(short);
        }
        assert!(refusals > 0, "{engine} {}", columns.len());
    };
    let one = ["-c", names[1_000].as_str()];
    std::thread::scope(|s| {
        for engine in ["auto", "turbo"] {
            s.spawn(move || limits(engine, &one));
            s.spawn(move || limits(engine, &[]));
        }
    });
}

/// So is the preview of such a file, or of a CSV one, as a table and as CSV:
/// `head` copied its names twice, made each cell and then each line of what it
/// printed in one piece, none of it checked.
#[cfg(target_os = "linux")]
#[test]
fn a_preview_of_many_long_column_names_is_shown_or_refused_under_a_heap_limit() {
    let names: Vec<String> = (0..2_000)
        .map(|i| format!("c{i:04}{}", "n".repeat(995)))
        .collect();
    let parquet = Scratch::new("preview.parquet", &four_wide_rows(&names, b'x'));
    let row = "x,".repeat(names.len());
    let text = format!("{}\n{}\n", names.join(","), &row[..row.len() - 1]);
    let csv = Scratch::new("preview.csv", text.as_bytes());
    std::thread::scope(|s| {
        for file in [&parquet, &csv] {
            s.spawn(move || {
                for form in [&["head"][..], &["head", "--csv"]] {
                    let mut shown = Vec::new();
                    for mb in (3..=16).chain([64]) {
                        let out = under_heap_limit(mb)
                            .args(form)
                            .arg(&file.0)
                            .output()
                            .expect("run compara");
                        let err = String::from_utf8_lossy(&out.stderr);
                        let what =
                            format!("{form:?} {}, {mb} MB: {:?}", file.0.display(), out.status);
                        if out.status.code() == Some(0) {
                            shown.push(out.stdout);
                        } else {
                            let short = err.contains("out of memory") && err.contains("raise it");
                            assert!(
                                out.status.code() == Some(2) && short && mb < 64,
                                "{what} {err}"
                            );
                            assert!(out.stdout.is_empty(), "{what}: a part was shown");
                        }
                    }
                    assert!(shown.len() < 15, "{form:?} {}", file.0.display());
                    assert!(shown.windows(2).all(|two| two[0] == two[1]), "{form:?}");
                }
            });
        }
    });
}

/// Two newline-delimited JSON files of the columns `names` and two rows each,
/// their last value different.
fn wide_json(stem: &str, names: &[String]) -> [Scratch; 2] {
    ["1", "2"].map(|last| {
        let members: Vec<String> = names.iter().map(|n| format!(",\"{n}\":\"v\"")).collect();
        let row =
            |id: u8, last: &str| format!("{{\"id\":{id}{},\"z\":{last}}}\n", members.concat());
        let text = format!("{}{}", row(1, "0"), row(2, last));
        Scratch::new(&format!("{stem}{last}.ndjson"), text.as_bytes())
    })
}

/// A JSON file of many long names, or of very many short ones, is shown,
/// compared or refused under a heap limit: each thread reading a piece of it
/// for its names spelled every one of them again, and took that, its lookup of
/// them and its counts unchecked, as the row parser took its table.
#[cfg(target_os = "linux")]
#[test]
fn many_json_names_are_read_or_refused_under_a_heap_limit() {
    for (count, long) in [(2_000, 995), (20_000, 0)] {
        let names: Vec<String> = (0..count)
            .map(|i| format!("c{i:04}{}", "n".repeat(long)))
            .collect();
        let [a, b] = wide_json(&format!("wide{count}"), &names);
        let (a, b) = (a.0.as_os_str(), b.0.as_os_str());
        let [compare, key, id] = ["compare", "-k", "id"].map(std::ffi::OsStr::new);
        for args in [&["head".as_ref(), a][..], &[compare, a, b, key, id]] {
            let mut answered = 0;
            for mb in (3..=24).chain([64]) {
                let out = under_heap_limit(mb).args(args).output();
                let out = out.expect("run compara");
                let err = String::from_utf8_lossy(&out.stderr);
                match out.status.code() {
                    Some(0 | 1) => answered += 1,
                    Some(2) if err.contains("out of memory") && mb < 64 => {}
                    _ => panic!("{args:?}, {mb} MB: {:?} {err}", out.status),
                }
            }
            assert!((1..23).contains(&answered), "{args:?}: {answered}");
        }
    }
}

/// Reading a JSON file's names takes time in line with how many there are,
/// also where they begin and end alike: each was looked for in the list of
/// those before it, and names of one beginning and end shared a hash.
#[test]
fn a_json_file_of_many_names_is_read_in_line_with_their_number() {
    for (stem, end) in [("plain", ""), ("alike", "_amount_usd")] {
        let took = [30_000, 120_000].map(|count| {
            let names: Vec<String> = (0..count)
                .map(|i| format!("customer_{i:06}{end}"))
                .collect();
            let [a, b] = wide_json(&format!("{stem}{count}"), &names);
            let since = Instant::now();
            for args in [vec!["head"], vec!["compare", "-k", "id"]] {
                let out = Command::new(BIN)
                    .args(&args)
                    .args([&a.0, &b.0].into_iter().take(args.len()))
                    .output()
                    .expect("run compara");
                let code = i32::from(args.len() > 1);
                assert_eq!(out.status.code(), Some(code), "{stem} {count} {args:?}");
            }
            since.elapsed()
        });
        // Four times the names: sixteen times the work, were each looked for
        // among the others.
        let most = took[0] * 8 + Duration::from_secs(2);
        assert!(took[1] < most, "{stem}: {took:?}");
    }
}

/// A table of many columns is compared, or refused, in time in line with their
/// number: the columnar path searched the header some ten times for each
/// column, `turbo` the header for each name that is not UTF-8, and a refusal
/// one file's names, or the names asked for, for each of the other's.
#[test]
fn many_columns_take_time_in_line_with_their_number() {
    let dir = std::env::temp_dir().join(format!("compara-hostile-{}-parts", std::process::id()));
    std::fs::create_dir_all(&dir).expect("make a directory");
    let dir = ScratchDir(dir);
    let names = |start: &[u8], count: usize| -> Vec<Vec<u8>> {
        let name = |i| [start, format!("{i:06}").as_bytes()].concat();
        (0..count).map(name).collect()
    };
    let compared = |start: &'static [u8], engine: &'static str| {
        move |count: usize| {
            let [a, b] = b"xy".map(|value| {
                let file = four_wide_rows(&names(start, count), value);
                Scratch::new(&format!("{engine}{count}{value}.parquet"), &file)
            });
            let mut run = Command::new(BIN);
            run.args([Path::new("compare"), &a.0, &b.0]);
            run.args(["-k", "id", "--engine", engine]);
            (run, vec![a, b], 1)
        }
    };
    let parts = |count: usize| {
        for (part, start) in [("0.parquet", b"a"), ("1.parquet", b"b")] {
            let file = four_wide_rows(&names(start, count), b'x');
            std::fs::write(dir.0.join(part), file).expect("write a part");
        }
        let mut run = Command::new(BIN);
        run.args([Path::new("compare"), &dir.0, &dir.0])
            .args(["-k", "id"]);
        (run, vec![], 2)
    };
    let misspelled = |count: usize| {
        let list = |start: &[u8]| {
            let names = names(start, count).into_iter();
            let names: Vec<String> = names
                .map(|n| String::from_utf8(n).expect("UTF-8"))
                .collect();
            names
        };
        let header = format!("id,{}\n", list(b"a").join(","));
        let file = Scratch::new("header.csv", header.as_bytes());
        let asked = list(b"b").join("\", \"");
        let asked = format!("[profiles.p]\nkey = [\"id\"]\ncompare = [\"{asked}\"]\n");
        let asked = Scratch::new("asked.toml", asked.as_bytes());
        let mut run = Command::new(BIN);
        run.args([Path::new("compare"), &file.0, &file.0]);
        run.args(["-p", "p", "--config"]).arg(&asked.0);
        (run, vec![file, asked], 2)
    };
    type Case<'c> = &'c dyn Fn(usize) -> (Command, Vec<Scratch>, i32);
    let cases: [(&str, usize, Case); 4] = [
        ("auto", 15_000, &compared(b"c", "auto")),
        ("turbo, not UTF-8", 10_000, &compared(b"\xFF", "turbo")),
        ("two parts", 15_000, &parts),
        ("names not found", 6_000, &misspelled),
    ];
    for (what, few, case) in cases {
        let took = [few, 4 * few].map(|count| {
            let (mut run, _files, code) = case(count);
            let since = Instant::now();
            let out = run.output().expect("run compara");
            let took = since.elapsed();
            assert_eq!(out.status.code(), Some(code), "{what}, {count} columns");
            took
        });
        // Four times the columns: sixteen times the work, were each searched
        // for among the others.
        let most = took[0] * 8 + Duration::from_secs(2);
        assert!(took[1] < most, "{what}: {took:?}");
    }
}

/// A column whose name is not UTF-8 is called what the name reads as with its
/// damage marked, and is found by that among a few or among many, by either
/// engine.
#[test]
fn a_column_name_that_is_not_utf_8_is_found_as_it_is_shown() {
    let mut names = vec![b"v".to_vec(), b"\xFFv".to_vec(), b"v\xC3".to_vec()];
    names.extend((0..12).map(|i| format!("w{i}").into_bytes()));
    let a = Scratch::new("odd-names-a.parquet", &four_wide_rows(&names, b'x'));
    let b = Scratch::new("odd-names-b.parquet", &four_wide_rows(&names, b'y'));
    for engine in ["auto", "turbo"] {
        for (columns, compared) in [(&["-c", "\u{FFFD}v,v\u{FFFD}"][..], 2), (&[], names.len())] {
            let out = Command::new(BIN)
                .args([Path::new("compare"), &a.0, &b.0])
                .args(["-k", "id", "--engine", engine, "--json", "-"])
                .args(columns)
                .output()
                .expect("run compara");
            assert_eq!(out.status.code(), Some(1), "{engine}: {out:?}");
            let said: serde_json::Value = serde_json::from_slice(&out.stdout).expect("JSON");
            let said = said["columns"].as_array().expect("the columns");
            // Every row of every column differs, so none was read as absent.
            assert!(said.iter().all(|c| c["changed"] == 4), "{said:?}");
            assert_eq!(said.len(), compared, "{said:?}");
            for odd in ["\u{FFFD}v", "v\u{FFFD}"] {
                assert!(said.iter().any(|c| c["name"] == odd), "{said:?}");
            }
        }
    }
}

/// A checkpoint is mostly nulls -- a row is one action, and every column of
/// the other kinds is null in it -- and a run of nulls is a few bytes however
/// long. So a file of 200 bytes can honestly stand for a billion rows, and
/// reading it costs what its bytes do: a list of an entry a row was 24 GB.
#[test]
fn a_delta_checkpoint_of_a_billion_mostly_null_rows_is_read_in_little_memory() {
    const NULLS: u64 = (1 << 30) - 3;
    let paths = ["part-0.csv", "part-1.csv"];
    // One page, by its header the largest a page may be: a path, the nulls,
    // the other path, and a null at the end.
    let mut levels = vec![1 << 1, 2];
    levels.extend(varint(NULLS << 1));
    levels.extend([0, 1 << 1, 2, 1 << 1, 0]);
    let mut body = (levels.len() as u32).to_le_bytes().to_vec();
    body.extend(levels);
    for path in paths {
        body.extend((path.len() as u32).to_le_bytes());
        body.extend(path.as_bytes());
    }
    let page = data_page(1 << 30, body.len() as i64, &body);
    let file = checkpoint(0, 1, 1 << 30, &page);
    assert!(file.len() < 200, "{} bytes", file.len());
    let table = delta_table("nulls", &file);
    std::fs::write(table.0.join(paths[0]), "id,v\n1,x\n").expect("write a part");
    std::fs::write(table.0.join(paths[1]), "id,v\n2,y\n").expect("write a part");
    let csv = Scratch::new("both.csv", b"id,v\n1,x\n2,y\n");
    // Under a heap limit where there is one, so that an entry a row is a
    // failure here and not the machine's memory.
    let started = Instant::now();
    let out = under_heap_limit(64)
        .args([Path::new("compare"), &table.0, &csv.0])
        .args(["-k", "id"])
        .output()
        .expect("run compara");
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let counts = String::from_utf8_lossy(&out.stdout);
    assert!(counts.contains("matched 2 (changed 0)"), "{counts}");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn a_delta_commit_that_is_not_json_is_placed_by_its_line() {
    // Each line of a commit is parsed alone, so serde_json's own position
    // said "line 1" whichever line it was.
    let csv = Scratch::new("one-mate.csv", b"id,v\n1,2\n");
    let head = concat!(
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
        "{\"metaData\":{\"id\":\"x\",\"configuration\":{}}}\n",
        "{\"add\":{\"path\":\"part-0.parquet\",\"size\":1}}\n",
    );
    let deep = format!("{{\"add\":{}\n", "[".repeat(100_000));
    for (case, commit, line) in [
        ("deep", format!("{head}{deep}"), 4),
        ("cut", format!("{head}\n{{\"add\":{{\"path\":\"p\n"), 5),
    ] {
        let table = ScratchDir(std::env::temp_dir().join(format!(
            "compara-hostile-{}-delta-line-{case}",
            std::process::id()
        )));
        let log = table.0.join("_delta_log");
        std::fs::create_dir_all(&log).expect("make the log");
        std::fs::write(log.join("00000000000000000000.json"), commit).expect("write the commit");
        let err = refused(
            &[Path::new("compare"), &table.0, &csv.0],
            &["-k", "id"],
            Duration::from_secs(20),
        );
        assert!(
            err.contains("00000000000000000000.json is not a Delta commit: ")
                && err.contains(&format!(" at line {line} column "))
                && err.contains(
                    "; the table's log cannot be read here: compare an export of the table"
                ),
            "{case}: {err}"
        );
    }
}
