//! CSV rows with fewer or more fields than their header.

use std::fs;
use std::path::PathBuf;
use std::process::Command;

const ENGINES: [&str; 4] = ["auto", "turbo", "sortmerge", "native"];

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let dir =
            std::env::temp_dir().join(format!("compara-uneven-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("temp dir");
        Dir(dir)
    }

    fn file(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::create_dir_all(path.parent().expect("a parent")).expect("dir");
        fs::write(&path, text).expect("write");
        path
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cli(args: &[&str]) -> (Option<i32>, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(args)
        .output()
        .expect("run compara");
    let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    (out.status.code(), text(&out.stdout), text(&out.stderr))
}

/// The values of `day=…/` stand in their column whatever the row, where a
/// short row had them in the one it lacked, and a row with a separator at its
/// end, or any row between two lone quotes, had none.
#[test]
fn a_folder_of_partitions_gives_every_row_its_values() {
    let dir = Dir::new("parts");
    let rows = "id,name,v\n1,x,5\n2,y\n3,z,7,\n4,5\" nail,8\n5,w,9\n6,7\" pipe,1\n";
    let whole: String =
        "id,name,v,day\n1,x,5,D\n2,y,,D\n3,z,7,D\n4,5\" nail,8,D\n5,w,9,D\n6,7\" pipe,1,D\n"
            .replace("D", "2026-10-01");
    dir.file("a/day=2026-10-01/p.csv", rows);
    let (a, b) = (dir.0.join("a"), dir.file("b.csv", &whole));
    for engine in ENGINES {
        let args = [
            "compare",
            a.to_str().expect("path"),
            b.to_str().expect("path"),
            "-k",
            "id,day",
            "--engine",
            engine,
        ];
        let (code, out, err) = cli(&args);
        assert_eq!(code, Some(0), "{engine}: {out}{err}");
        assert!(out.contains("matched 6 (changed 0)"), "{engine}: {out}");
    }
}

/// A file of a folder that has the partition's column itself keeps the one: a
/// byte order mark before its name hid it, and it was given twice, with the
/// next file refused for the columns it had.
#[test]
fn a_partition_column_after_a_byte_order_mark_is_found() {
    let dir = Dir::new("mark");
    dir.file("a/day=1/p.csv", "\u{feff}day,id,v\nx,1,5\n");
    dir.file("a/day=2/p.csv", "day,id,v\nx,2,6\n");
    let b = dir.file("b.csv", "day,id,v\n1,1,5\n2,2,6\n");
    let a = dir.0.join("a");
    for engine in ENGINES {
        let args = [
            "compare",
            a.to_str().expect("path"),
            b.to_str().expect("path"),
            "-k",
            "id",
            "--engine",
            engine,
        ];
        let (code, out, err) = cli(&args);
        assert_eq!(code, Some(0), "{engine}: {out}{err}");
        assert!(!err.contains("only in"), "{engine}: {err}");
    }
}
