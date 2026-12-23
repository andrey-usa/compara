#![no_main]
// Parquet footer + pages, read by both of the readers compara has. The input is
// one file, compared with a sound fixture of its columns; the two rules of
// tests/damaged.rs must hold of the answers.
#[path = "hook.rs"] mod hook;
#[path = "../../tests/damage/mod.rs"] mod damage;
use damage::{damage, fault, fixtures, pick, run, Fixture, Rng};
use libfuzzer_sys::{fuzz_mutator, fuzz_target, fuzzer_mutate};
use std::cmp::Reverse;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

static FIXTURES: LazyLock<Vec<Fixture>> = LazyLock::new(fixtures);

fn columns(path: &Path) -> Option<Vec<String>> {
    let shape = compara::engine::turbo::shape(path, &compara::Options::default()).ok()?;
    (shape.format == "parquet").then_some(shape.columns)
}

/// Every sound file of the formats, and its columns.
static OTHERS: LazyLock<Vec<(PathBuf, Vec<String>)>> = LazyLock::new(|| {
    let files = std::fs::read_dir(FIXTURES[0].other.parent().unwrap()).unwrap();
    let mut files: Vec<_> = files.map(|f| f.unwrap().path())
        .filter_map(|f| columns(&f).map(|c| (f, c))).collect();
    files.sort();
    files
});

fuzz_target!(|data: &[u8]| {
    hook::arm("parquet_compare", data);
    let d = PathBuf::from(format!("/tmp/fz-pq-{}", std::process::id())); let _ = std::fs::create_dir_all(&d);
    let pa = d.join("a.parquet");
    std::fs::write(&pa, data).unwrap();
    let Some(columns) = columns(&pa) else { return };
    let Some(first) = columns.first().map(String::as_str) else { return };
    // A fixture with one byte changed has a sound answer to hold it to.
    let sound = FIXTURES.iter().find(|f| {
        f.bytes.len() == data.len() && f.bytes.iter().zip(data).filter(|(a, b)| a != b).take(2).count() < 2
    });
    let (other, key) = match sound {
        Some(f) => (&f.other, "id"),
        // Else the last of the files with the most of its columns and the
        // fewest others; itself, where none has the key.
        None => OTHERS.iter().filter(|(_, has)| has.iter().any(|c| c == first))
            .max_by_key(|(_, has)| (columns.iter().filter(|c| has.contains(c)).count(), Reverse(has.len())))
            .map_or((&pa, first), |(path, _)| (path, first)),
    };
    // Both run whatever the other says: a panic is a fault too.
    let (auto, turbo) = (run("auto", &pa, other, key), run("turbo", &pa, other, key));
    if let Some(what) = fault(auto, || turbo, sound.map(|f| f.answer.as_str())) {
        let from = sound.map_or("not a byte from a fixture".into(), |f| format!("{}.parquet with one byte changed", f.name));
        panic!("one file, two tables ({from}), against {}, key {key}:\n{what}", other.display());
    }
});

// Half of the inputs are made as tests/damaged.rs makes its files, which the
// second rule needs; the rest as libFuzzer does.
fuzz_mutator!(|data: &mut [u8], size: usize, max_size: usize, seed: u32| {
    let mut rng = Rng::new(seed.into());
    if rng.below(2) == 0 {
        let sound = &pick(&FIXTURES, &mut rng).bytes;
        if sound.len() <= max_size {
            data[..sound.len()].copy_from_slice(sound);
            damage(&mut data[..sound.len()], &mut rng);
            return sound.len();
        }
    }
    fuzzer_mutate(data, size, max_size)
});
