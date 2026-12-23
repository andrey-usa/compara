//! Damaged Parquet files, read by both of the readers compara has.
//!
//! `auto` reads a pair of Parquet files a column at a time and `turbo` a row at
//! a time, each with page walks and decoders of its own. One may refuse a
//! damaged file that the other reads, since each looks at bytes the other has
//! no use for. But two answers for one file, or an answer that is not the sound
//! file's where the other reader says the file is damaged, mean that a reader
//! took damage for data and said nothing. A bit-packed run read past its page
//! as zeros was the second; a footer whose row count was gone, read as a table
//! of no rows, was the first.
//!
//! The damage is a byte or a few changed in a fixture, picked by a generator
//! with a fixed seed, so every run is of the same files. The readers are called
//! in this process: starting the program twice a file would take most of the
//! time.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use compara::contract::CompareResult;
use compara::engine::compare;
use compara::options::Options;

/// How many damaged files are read: enough that each of the two faults above,
/// put back, shows in several.
const CASES: u64 = 16_000;

/// The fixtures damaged most, half of the time: a page or a footer of theirs is
/// a few dozen bytes, so that a byte picked at random is likely one that a
/// reader's walk depends on. They are of one table.
const TINY: [&str; 4] = [
    "tiny_dict_v1",
    "tiny_dict_v2",
    "tiny_plain_v1",
    "tiny_plain_v2",
];

/// Each other fixture damaged, compressed or of several row groups or types,
/// and the one it is compared with.
const PAIRS: [(&str, &str); 11] = [
    ("a_dict_gzip", "b_dict_snappy"),
    ("a_dict_row_groups", "b_dict_snappy"),
    ("a_dict_snappy", "b_dict_snappy"),
    ("a_dict_v2", "b_dict_snappy"),
    ("a_plain_lz4", "b_dict_snappy"),
    ("a_plain_zstd", "b_dict_snappy"),
    ("mix_b", "mix_none"),
    ("mix_none", "mix_b"),
    ("mix_snappy", "mix_b"),
    ("mix_zstd", "mix_b"),
    ("typed", "typed"),
];

fn fixture(name: &str) -> PathBuf {
    Path::new("tests/fixtures/formats").join(format!("{name}.parquet"))
}

/// xorshift64*.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: usize) -> usize {
        ((self.next() >> 32) as usize) % n
    }
}

/// Changes a byte, or up to four, of a Parquet file: half of the time in its
/// footer, which is a small part of it and says how all of it is read. What
/// was changed: where, from what, to what.
fn damage(file: &mut [u8], rng: &mut Rng) -> Vec<(usize, u8, u8)> {
    let end = file.len() - 8;
    let length = u32::from_le_bytes(file[end..end + 4].try_into().unwrap()) as usize;
    let footer = end - length;
    let mut changed = Vec::new();
    for _ in 0..[1, 1, 1, 2, 4][rng.below(5)] {
        let at = if rng.below(2) == 0 {
            4 + rng.below(footer - 4)
        } else {
            footer + rng.below(length)
        };
        let was = file[at];
        file[at] = match rng.below(4) {
            0 | 1 => was ^ (1 << rng.below(8)),
            2 => rng.next() as u8,
            _ => [0, 255][rng.below(2)],
        };
        changed.push((at, was, file[at]));
    }
    changed
}

fn run(engine: &str, a: &Path, b: &Path) -> compara::Result<CompareResult> {
    let mut opt = Options::with_key(["id"]);
    opt.engine = engine.to_string();
    opt.threads = Some(1);
    compare(a, b, &mut opt)
}

/// All a comparison says of the two tables: the counts, the columns' and the
/// rows shown.
fn answer(r: &CompareResult) -> String {
    let rows = [&r.changed, &r.added, &r.removed, &r.dup_a, &r.dup_b];
    serde_json::to_string(&(&r.counts, &r.columns, rows)).expect("the result serialises")
}

/// What is wrong with what the two readers say of the damaged file at `file`,
/// `sound` being the undamaged one's answer.
fn fault(file: &Path, other: &Path, sound: &str, changed: usize) -> Option<String> {
    // Where the columnar path hands the pair over, or refuses it, `turbo` is
    // all there is to ask.
    let auto = run("auto", file, other).ok()?;
    if auto.meta.engine != "parquet" {
        return None;
    }
    let auto = answer(&auto);
    let cut = |s: &str| s.chars().take(600).collect::<String>();
    match run("turbo", file, other) {
        Ok(turbo) => {
            let turbo = answer(&turbo);
            (auto != turbo).then(|| format!("  auto  {}\n  turbo {}", cut(&auto), cut(&turbo)))
        }
        // Of several changed bytes one may change a value, which nothing can
        // tell, and another be what `turbo` refuses.
        Err(e) => (changed == 1 && auto != sound).then(|| {
            let (auto, sound) = (cut(&auto), cut(sound));
            format!("  auto  {auto}\n  sound {sound}\n  turbo {e}")
        }),
    }
}

#[test]
fn no_damaged_file_is_read_as_another_table_by_one_reader_alone() {
    let tiny = TINY.map(|name| (name, TINY[0]));
    let files: Vec<_> = (tiny.iter().chain(&PAIRS))
        .map(|&(name, other)| {
            let other = fixture(other);
            let sound = run("auto", &fixture(name), &other).expect(name);
            let bytes = fs::read(fixture(name)).expect(name);
            (name, bytes, other, answer(&sound))
        })
        .collect();
    let next = AtomicU64::new(0);
    let one = |seed: u64, scratch: &Path| -> Option<String> {
        let mut rng = Rng((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        rng.next();
        let which = match rng.below(2) {
            0 => rng.below(TINY.len()),
            _ => TINY.len() + rng.below(PAIRS.len()),
        };
        let (name, bytes, other, sound) = &files[which];
        let mut file = bytes.clone();
        let changed = damage(&mut file, &mut rng);
        fs::write(scratch, &file).expect("write a damaged file");
        fault(scratch, other, sound, changed.len()).map(|what| {
            let other = other.display();
            format!("{name}.parquet, (at, was, is) {changed:?}, against {other}:\n{what}")
        })
    };
    let workers = std::thread::available_parallelism().map_or(2, |n| n.get());
    let found: Vec<String> = std::thread::scope(|scope| {
        let running: Vec<_> = (0..workers)
            .map(|worker| {
                let (next, one) = (&next, &one);
                scope.spawn(move || {
                    let scratch = std::env::temp_dir()
                        .join(format!("compara-damaged-{}-{worker}", std::process::id()));
                    let found: Vec<String> = std::iter::from_fn(|| {
                        Some(next.fetch_add(1, Relaxed)).filter(|&seed| seed < CASES)
                    })
                    .filter_map(|seed| one(seed, &scratch))
                    .collect();
                    let _ = fs::remove_file(&scratch);
                    found
                })
            })
            .collect();
        running
            .into_iter()
            .flat_map(|w| w.join().expect("a reader panicked on a damaged file"))
            .collect()
    });
    assert!(
        found.is_empty(),
        "{} of {CASES} damaged files are read as another table:\n{}",
        found.len(),
        found[..found.len().min(5)].join("\n")
    );
}
