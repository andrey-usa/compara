#![no_main]
// Delta checkpoint (_delta_log/*.checkpoint.parquet): the input is its bytes. Read alone,
// then with a commit after it that adds a file and removes one.
#[path = "hook.rs"] mod hook;
use libfuzzer_sys::fuzz_target;
use compara::source::{Source, Want};
use std::path::PathBuf;
fuzz_target!(|data: &[u8]| {
    hook::arm("delta_checkpoint", data);
    let t = PathBuf::from(format!("/tmp/fz-checkpoint-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&t);
    let log = t.join("tbl/_delta_log"); std::fs::create_dir_all(&log).unwrap();
    std::fs::write(log.join(format!("{:020}.checkpoint.parquet", 0)), data).unwrap();
    std::fs::write(log.join(format!("{:020}.json", 1)),
        "{\"add\":{\"path\":\"p=0/new.csv\"}}\n{\"remove\":{\"path\":\"p=0/old.csv\"}}\n").unwrap();
    let spec = t.join("tbl").to_string_lossy().into_owned();
    let _ = Source::open(&format!("{spec}@v0"), &Want::all());
    let _ = Source::open(&spec, &Want::all());
});
