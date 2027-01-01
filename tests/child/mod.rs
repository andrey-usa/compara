//! A child process of a test, its pipes read while it runs.
//!
//! A pipe holds 64 KB. A child that writes more waits until someone reads, so
//! a test that looks at the pipe only after the child's exit waits for ever.
#![allow(dead_code)] // Each test file that has this module calls a part of it.

use std::io::Read;
use std::process::{Child, Output};
use std::thread::{JoinHandle, sleep, spawn};
use std::time::{Duration, Instant};

/// The most kept of what a child writes: past it the pipe is closed on it.
const MOST: u64 = 64 << 20;

fn read(pipe: Option<impl Read + Send + 'static>) -> JoinHandle<Vec<u8>> {
    spawn(move || {
        let mut all = Vec::new();
        if let Some(pipe) = pipe {
            let _ = pipe.take(MOST).read_to_end(&mut all);
        }
        all
    })
}

/// How `child` ended and what it wrote, `look` called until it has: it does
/// the waiting between two looks, and may kill.
pub fn looked_at(mut child: Child, mut look: impl FnMut(&mut Child)) -> Output {
    let (stdout, stderr) = (read(child.stdout.take()), read(child.stderr.take()));
    let status = loop {
        match child.try_wait().expect("a child") {
            Some(status) => break status,
            None => look(&mut child),
        }
    };
    Output {
        status,
        stdout: stdout.join().expect("its output"),
        stderr: stderr.join().expect("its output"),
    }
}

/// What `child` wrote when it ended within `limit`, or as an error what it had
/// written when it was killed then.
pub fn within(child: Child, limit: Duration) -> Result<Output, Output> {
    let (started, mut late) = (Instant::now(), false);
    // Most runs end within milliseconds: the first looks come soon.
    let mut pause = Duration::from_millis(1);
    let out = looked_at(child, |child| {
        if started.elapsed() > limit {
            late = true;
            let _ = child.kill();
        }
        sleep(pause);
        pause = (pause * 2).min(Duration::from_millis(20));
    });
    if late { Err(out) } else { Ok(out) }
}

/// What a run of `command` wrote, and the most kilobytes of data mappings
/// (`VmData`) seen while it ran.
///
/// While the kernel moves a block that grows, it counts the block at its old
/// place and at its new one, which no limit counts and `VmPeak` does not keep
/// (`move_vma`): a size over the last `VmPeak` read was such a moment, and is
/// left out.
#[cfg(target_os = "linux")]
pub fn watched(command: &mut std::process::Command) -> (Output, u64) {
    let child = command.spawn().expect("compara runs");
    let status = format!("/proc/{}/status", child.id());
    let (mut seen, mut peak) = (Vec::new(), 0);
    let out = looked_at(child, |_| {
        let text = std::fs::read_to_string(&status).unwrap_or_default();
        let kilobytes = |name: &str| -> Option<u64> {
            let line = text.lines().find(|l| l.starts_with(name))?;
            line.split_whitespace().nth(1)?.parse().ok()
        };
        if let (Some(size), Some(data), Some(most)) = (
            kilobytes("VmSize:"),
            kilobytes("VmData:"),
            kilobytes("VmPeak:"),
        ) {
            seen.push((size, data));
            peak = most;
        }
        sleep(Duration::from_micros(200));
    });
    let held = seen.iter().filter(|(size, _)| *size <= peak);
    (out, held.map(|(_, data)| *data).max().unwrap_or(0))
}
