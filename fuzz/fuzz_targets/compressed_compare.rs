#![no_main]
// Text inputs compressed with gzip or zstd. The first byte says how (`Shape`), then A, 0xFF
// separator, B, as text_compare. Two things are checked: a compressed pair compares as the plain
// one does, and no input that is read expanded past the bound (src/source.rs), which a fuzz build
// holds from 64 KB of output rather than 1 GB: an input of 64 KB seldom gets that far, and a run
// that did would take seconds.
#[path = "hook.rs"]
mod hook;
use compara::source::{expansion_bound, Source, Want};
use libfuzzer_sys::fuzz_target;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Once;

/// More than any text compresses to by chance, so only repeats are refused; well under gzip's
/// most, 1032 times, so both formats reach it.
const RATIO: &str = "100";
const FLOOR: &str = "65536";
/// The most plain bytes compressed here: past the bound for what they compress to.
const MOST: usize = 4 << 20;

struct Shape {
    gzip: bool,
    /// The bytes are the compressed file already: its headers and blocks are fuzzed.
    raw: bool,
    /// Two members (gzip) or frames (zstd), cut in the middle.
    split: bool,
    /// Each side is repeated 4 to the power of this.
    repeats: u32,
}

impl Shape {
    fn of(b: u8) -> Shape {
        Shape {
            gzip: b & 1 == 0,
            raw: b & 2 != 0,
            split: b & 4 != 0,
            repeats: u32::from(b >> 3 & 7),
        }
    }

    fn file(&self, plain: &[u8]) -> Vec<u8> {
        if self.raw {
            // The magic number kept, or a change to it makes this text_compare again.
            let magic: &[u8] = if self.gzip {
                &[0x1f, 0x8b, 8]
            } else {
                &[0x28, 0xb5, 0x2f, 0xfd]
            };
            let rest = plain.get(magic.len()..).unwrap_or_default();
            return [magic, rest].concat();
        }
        if self.split {
            let (a, b) = plain.split_at(plain.len() / 2);
            return [self.member(a), self.member(b)].concat();
        }
        self.member(plain)
    }

    fn member(&self, plain: &[u8]) -> Vec<u8> {
        if self.gzip {
            let mut w = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            w.write_all(plain).unwrap();
            w.finish().unwrap()
        } else {
            zstd::bulk::compress(plain, 1).unwrap()
        }
    }
}

fn dir() -> PathBuf {
    static INIT: Once = Once::new();
    let d = PathBuf::from(format!("/tmp/fz-packed-{}", std::process::id()));
    INIT.call_once(|| {
        // Before anything of compara's runs, and never again: no other thread reads them yet.
        std::env::set_var("COMPARA_MAX_EXPANSION", RATIO);
        std::env::set_var("COMPARA_FUZZ_EXPANSION_FLOOR", FLOOR);
        let _ = std::fs::create_dir_all(&d);
    });
    d
}

/// The compressed file read as a run reads it, and held to the bound; `None` when it is refused.
fn opened(path: &Path) -> Option<Source> {
    let stored = std::fs::metadata(path).unwrap().len();
    let source = Source::open(path.to_str().unwrap(), &Want::all()).ok()?;
    let expanded = std::fs::metadata(source.path()).unwrap().len();
    let bound = expansion_bound(stored).expect("a bound is set");
    assert!(
        expanded <= bound,
        "{stored} bytes were let expand to {expanded}, past {bound}"
    );
    Some(source)
}

/// What a comparison answers, less the names of its files; an error is only that.
fn answer(a: &Path, b: &Path) -> Option<String> {
    let mut o = compara::Options::default();
    o.threads = Some(1);
    let shape = compara::engine::turbo::shape(a, &o).ok()?;
    o.key = vec![shape.columns.first()?.clone()];
    let r = compara::compare(a, b, &mut o).ok()?;
    Some(format!(
        "{:?}",
        (r.counts, r.columns, r.changed, r.added, r.removed, r.dup_a, r.dup_b)
    ))
}

fuzz_target!(|data: &[u8]| {
    hook::arm("compressed_compare", data);
    let d = dir();
    let Some((&first, data)) = data.split_first() else {
        return;
    };
    let shape = Shape::of(first);
    // A compressed file holds 0xFF bytes of its own: raw, both sides are the one file.
    let (a, b) = match data.iter().position(|&c| c == 0xFF) {
        Some(i) if !shape.raw => (&data[..i], &data[i + 1..]),
        _ => (data, data),
    };
    let mut plain = Vec::new();
    let mut packed = Vec::new();
    for (name, side) in [("a", a), ("b", b)] {
        let times = 4usize.pow(shape.repeats).min(MOST / side.len().max(1));
        let side = if shape.raw {
            side.to_vec()
        } else {
            side.repeat(times.max(1))
        };
        let path = d.join(format!("{name}.packed"));
        std::fs::write(&path, shape.file(&side)).unwrap();
        let Some(source) = opened(&path) else { return };
        packed.push(source);
        if !shape.raw {
            let read = std::fs::read(packed.last().unwrap().path()).unwrap();
            assert!(
                read == side,
                "side {name}: {} bytes compressed, {} read back, not the same",
                side.len(),
                read.len()
            );
            // Named without an ending, as the expanded one is: the format is told by content.
            let path = d.join(name);
            std::fs::write(&path, &side).unwrap();
            plain.push(path);
        }
    }
    // A repeated input is there for the bound; compared, each would take a second.
    if shape.repeats > 1 && !shape.raw {
        return;
    }
    let read = answer(packed[0].path(), packed[1].path());
    if !shape.raw {
        assert_eq!(
            read,
            answer(&plain[0], &plain[1]),
            "compressed against plain"
        );
    }
});
