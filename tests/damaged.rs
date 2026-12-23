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
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

mod damage;
use damage::{Rng, damage, fault, fixtures, pick, run};

/// How many damaged files are read: enough that each of the two faults above,
/// put back, shows in several.
const CASES: u64 = 16_000;

#[test]
fn no_damaged_file_is_read_as_another_table_by_one_reader_alone() {
    let files = fixtures();
    let next = AtomicU64::new(0);
    let one = |seed: u64, scratch: &Path| -> Option<String> {
        let mut rng = Rng::new(seed);
        let sound = pick(&files, &mut rng);
        let mut file = sound.bytes.clone();
        let changed = damage(&mut file, &mut rng);
        fs::write(scratch, &file).expect("write a damaged file");
        let read = |engine| run(engine, scratch, &sound.other, "id");
        let answer = (changed.len() == 1).then_some(sound.answer.as_str());
        fault(read("auto"), || read("turbo"), answer).map(|what| {
            let (name, other) = (sound.name, sound.other.display());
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
