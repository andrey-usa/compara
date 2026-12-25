//! Damaged Parquet files and what must hold of the two readers' answers for
//! them: what tests/damaged.rs and the fuzz target `parquet_compare` share.
//! The fuzz crate is of an older edition than this one.

use std::path::{Path, PathBuf};

use compara::contract::CompareResult;
use compara::engine::compare;
use compara::options::Options;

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
const PAIRS: [(&str, &str); 14] = [
    ("a_dict_gzip", "b_dict_snappy"),
    ("a_dict_row_groups", "b_dict_snappy"),
    ("a_dict_snappy", "b_dict_snappy"),
    ("a_dict_v2", "b_dict_snappy"),
    ("a_plain_lz4", "b_dict_snappy"),
    ("a_plain_zstd", "b_dict_snappy"),
    ("half_delta", "half"),
    ("mix_b", "mix_none"),
    ("mix_none", "mix_b"),
    ("mix_snappy", "mix_b"),
    ("mix_zstd", "mix_b"),
    ("typed", "typed"),
    ("uuid_a_delta", "uuid_b"),
    ("uuid_a_plain", "uuid_b_plain"),
];

/// A sound file to damage.
pub struct Fixture {
    pub name: &'static str,
    pub bytes: Vec<u8>,
    /// The file it is compared with.
    pub other: PathBuf,
    /// What the two compared say, undamaged.
    pub answer: String,
}

/// Every fixture damaged, read from the repository's directory.
pub fn fixtures() -> Vec<Fixture> {
    // The crate this is built into is the repository or a directory of it.
    let formats = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .map(|dir| dir.join("tests/fixtures/formats"))
        .find(|dir| dir.is_dir())
        .expect("the fixtures, in the repository");
    let path = |name: &str| formats.join(format!("{name}.parquet"));
    let tiny = TINY.map(|name| (name, TINY[0]));
    (tiny.iter().chain(&PAIRS))
        .map(|&(name, other)| {
            let other = path(other);
            let answer = said(&run("auto", &path(name), &other, "id").expect(name));
            let bytes = std::fs::read(path(name)).expect(name);
            Fixture {
                name,
                bytes,
                other,
                answer,
            }
        })
        .collect()
}

/// xorshift64*.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        let mut rng = Rng((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        rng.next();
        rng
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    pub fn below(&mut self, n: usize) -> usize {
        ((self.next() >> 32) as usize) % n
    }
}

/// One of `fixtures`, the tiny ones half of the time.
pub fn pick<'f>(fixtures: &'f [Fixture], rng: &mut Rng) -> &'f Fixture {
    &fixtures[match rng.below(2) {
        0 => rng.below(TINY.len()),
        _ => TINY.len() + rng.below(PAIRS.len()),
    }]
}

/// Changes a byte, or up to four, of a Parquet file: half of the time in its
/// footer, which is a small part of it and says how all of it is read. What
/// was changed: where, from what, to what.
pub fn damage(file: &mut [u8], rng: &mut Rng) -> Vec<(usize, u8, u8)> {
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

pub fn run(engine: &str, a: &Path, b: &Path, key: &str) -> compara::Result<CompareResult> {
    let mut opt = Options::with_key([key]);
    opt.engine = engine.to_string();
    opt.threads = Some(1);
    compare(a, b, &mut opt)
}

/// All a comparison says of the two tables: the counts, the columns' and the
/// rows shown.
fn said(r: &CompareResult) -> String {
    let rows = [&r.changed, &r.added, &r.removed, &r.dup_a, &r.dup_b];
    format!("{:?} {:?} {rows:?}", r.counts, r.columns)
}

/// What is wrong with what the two readers say of one damaged file, if
/// anything is. `sound` is the undamaged one's answer, given where one byte was
/// changed: of several, one may change a value, which nothing can tell, and
/// another be what `turbo` refuses.
pub fn fault(
    auto: compara::Result<CompareResult>,
    turbo: impl FnOnce() -> compara::Result<CompareResult>,
    sound: Option<&str>,
) -> Option<String> {
    // Where the columnar path hands the pair over, or refuses it, `turbo` is
    // all there is to ask.
    let auto = auto.ok().filter(|r| r.meta.engine == "parquet")?;
    let auto = said(&auto);
    let cut = |s: &str| s.chars().take(600).collect::<String>();
    match turbo() {
        Ok(turbo) => {
            let turbo = said(&turbo);
            (auto != turbo).then(|| format!("  auto  {}\n  turbo {}", cut(&auto), cut(&turbo)))
        }
        Err(e) => sound.filter(|sound| auto != *sound).map(|sound| {
            let (auto, sound) = (cut(&auto), cut(sound));
            format!("  auto  {auto}\n  sound {sound}\n  turbo {e}")
        }),
    }
}
