// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! End-to-end 9P qualification in fresh Linux guests. Construct grants before
//! timing and verify the host file after the guest has retired.
use super::{Context, Job, Unkernel};
use anyhow::{ensure, Context as _, Result};
use std::fs;

pub(super) const COUNTS: [usize; 3] = [1, 16, 96];
pub(super) const CASES: [&str; 3] = ["metadata", "read", "write"];
const BYTES: usize = 65536;

struct Fixture {
    job: Job,
    expected: Vec<u8>,
    directory: Option<tempfile::TempDir>,
}

#[allow(clippy::disallowed_methods)] // Disposable host exports in the blocking domain.
fn fixture(case: &str, count: usize) -> Result<Fixture> {
    ensure!(COUNTS.contains(&count));
    let mut input = Vec::new();
    let mut payload = Vec::with_capacity(BYTES);
    for i in 0..count {
        let start = payload.len();
        payload.extend((start..(i + 1) * BYTES / count).map(|n| (n + 23 * i) as u8));
        input.push((
            format!("tree/files/f{i:03}"),
            bytes::Bytes::copy_from_slice(&payload[start..]),
        ));
    }
    let script = |body: &str| Job::new(["sh", "-ec", body]).max_output_bytes(BYTES + 1);
    match case {
        "metadata" => {
            let job = script("cd /mnt/input/tree/files; test ! -e missing; for f in *; do test -f \"$f\"; done; ls -1").read_only_inputs(input)?;
            let expected = (0..count)
                .flat_map(|i| format!("f{i:03}\n").into_bytes())
                .collect();
            Ok(Fixture {
                job,
                expected,
                directory: None,
            })
        }
        "read" => {
            let job = script("cd /mnt/input/tree/files; cat f*").read_only_inputs(input)?;
            Ok(Fixture {
                job,
                expected: payload,
                directory: None,
            })
        }
        "write" => {
            let dir = tempfile::tempdir()?;
            fs::create_dir_all(dir.path().join("tree/files"))?;
            let mut grants = Vec::new();
            for (path, data) in input {
                fs::write(dir.path().join(&path), data)?;
                grants.push(path);
            }
            fs::write(dir.path().join("tree/result"), [])?;
            fs::write(dir.path().join("tree/hidden"), b"outside")?;
            grants.push("tree/result".to_owned());
            let job =
                script("cd /mnt/input/tree; test ! -e hidden; cat files/f* >result; cat result")
                    .host_files(&fs::File::open(dir.path())?, &grants, true)?;
            Ok(Fixture {
                job,
                expected: payload,
                directory: Some(dir),
            })
        }
        _ => anyhow::bail!("unknown 9P case"),
    }
}

#[allow(clippy::disallowed_methods)] // Verify host files outside the guest after retirement.
pub(super) async fn measure(runtime: &Unkernel, context: &Context, name: &str) -> Result<u128> {
    let (case, count) = name.split_once('-').context("missing 9P count")?;
    let count = count.parse()?;
    let case = case.to_owned();
    let Fixture {
        job,
        expected,
        directory,
    } = cellule::asyncrt::try_blocking(move || fixture(&case, count))?.await??;
    let start = cellule::asyncrt::instant();
    let result = runtime.run(context, job).await?;
    let elapsed = start.elapsed().as_micros();
    ensure!(
        result.exit_code == 0 && result.stderr.is_empty() && result.stdout == expected,
        "9P guest mismatch for {name}, exit {}: {}",
        result.exit_code,
        String::from_utf8_lossy(&result.stderr)
    );
    ensure!(runtime.active_guests() == 0, "9P guest still active");
    if let Some(dir) = directory {
        cellule::asyncrt::try_blocking(move || -> Result<()> {
            ensure!(fs::read(dir.path().join("tree/result"))? == expected);
            ensure!(fs::read(dir.path().join("tree/hidden"))? == b"outside");
            dir.close()?;
            Ok(())
        })?
        .await??;
    }
    Ok(elapsed)
}
