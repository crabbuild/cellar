// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Local diagnostics for an explicitly trusted release. This protocol has no
//! application request, factory invocation, selector write or fleet client.
use super::*;
use anyhow::ensure;
use std::{fs, process::Stdio};
use tokio::{io::AsyncReadExt, process::Command};

pub(crate) const FLAG: &str = "--cellule-check-registrations";
const MAX_PACKAGE: u64 = 16 * 1024 * 1024;

fn regular(path: &Path) -> Result<fs::File> {
    ensure!(
        fs::symlink_metadata(path)?.is_file(),
        "expected a regular staged file"
    );
    Ok(fs::File::open(path)?)
}

fn package_bytes(path: &Path) -> Result<(Vec<u8>, String)> {
    let mut bytes = Vec::new();
    regular(path)?
        .take(MAX_PACKAGE + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= MAX_PACKAGE,
        "candidate package exceeds 16 MiB"
    );
    let digest = format!("{:x}", Sha256::digest(&bytes));
    Ok((bytes, digest))
}

pub(crate) fn read_package(path: &Path) -> Result<(Package, String)> {
    let (bytes, digest) = package_bytes(path)?;
    Ok((serde_json::from_slice(&bytes)?, digest))
}

struct Candidate {
    directory: tempfile::TempDir,
    report: serde_json::Value,
}

fn stage(root: &Path, pin: &str) -> Result<Candidate> {
    let (bytes, digest) = package_bytes(&root.join("package.json"))?;
    ensure!(digest == pin, "candidate package SHA-256 mismatch");
    let package: Package = serde_json::from_slice(&bytes)?;
    package.validate()?;
    let mut selected = None;
    let mut registrations = Vec::new();
    for manifest in std::iter::once(&package.primary).chain(&package.cohosted) {
        let native = manifest
            .native
            .as_ref()
            .context("native manifest required")?;
        let artifact = native
            .artifacts
            .iter()
            .find(|entry| entry.target == current_target())
            .context("candidate does not contain the current target")?;
        ensure!(
            *selected.get_or_insert(artifact) == artifact,
            "cohosted candidate executables differ"
        );
        assets::load_staged(manifest, root)?;
        images::load_staged(manifest, root)?;
        python_environment::load_staged(manifest, root)?;
        node_environment::load_staged(manifest, root)?;
        registrations.push(serde_json::json!({
            "script_name": manifest.script_name,
            "version": manifest.version,
            "application_version": native.application_version,
        }));
    }
    let artifact = selected.context("candidate executable missing")?;
    // Execute only the private copy we hashed. Never chmod or reopen the
    // caller's mutable staging path after verification.
    let mut staging = tempfile::Builder::new();
    staging.prefix("cellule-candidate-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        staging.permissions(fs::Permissions::from_mode(0o700));
    }
    let directory = staging.tempdir()?;
    let executable = directory.path().join("candidate");
    let mut input = regular(&root.join(&artifact.sha256))?;
    ensure!(
        input.metadata()?.len() == artifact.bytes,
        "candidate executable size mismatch"
    );
    let mut output = fs::File::create_new(&executable)?;
    std::io::copy(&mut Read::take(&mut input, artifact.bytes), &mut output)?;
    drop(output);
    ensure!(
        executable_identity(&executable, current_target())? == *artifact,
        "candidate executable SHA-256 mismatch"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o500))?;
    }
    fs::write(directory.path().join("package.json"), bytes)?;
    Ok(Candidate {
        directory,
        report: serde_json::json!({
            "package_sha256":digest, "executable_sha256":artifact.sha256,
            "target":artifact.target, "registrations":registrations,
        }),
    })
}

async fn probe(directory: &Path, pin: &str) -> Result<()> {
    let mut command = Command::new(directory.join("candidate"));
    command
        .arg(FLAG)
        .arg("package.json")
        .current_dir(directory)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    crate::dev::own_child_command(&mut command);
    let mut child = command
        .spawn()
        .context("start candidate registration check")?;
    let mut group = dev::ProcessGroup(child.id());
    let mut stdout = child
        .stdout
        .take()
        .context("missing candidate output")?
        .take(256);
    let mut reply = Vec::new();
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        stdout.read_to_end(&mut reply).await?;
        ensure!(
            reply == format!("cellule-candidate-v1 {pin}\n").as_bytes(),
            "candidate did not confirm the pinned registrations"
        );
        let status = child.wait().await?;
        group.0 = None;
        ensure!(status.success(), "candidate registration check failed");
        Ok::<_, anyhow::Error>(())
    })
    .await;
    drop(group);
    if child.id().is_some() {
        let _ = child.kill().await;
    }
    result.context("candidate registration check timed out")?
}

pub(super) async fn run(arguments: Vec<String>) -> Result<()> {
    let [directory, flag, pin] = arguments.as_slice() else {
        bail!("usage: cellule candidate DIRECTORY --package-sha256 HEX");
    };
    ensure!(
        flag == "--package-sha256"
            && pin.len() == 64
            && pin
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "expected --package-sha256 with a lowercase SHA-256 digest"
    );
    let root = PathBuf::from(directory);
    let digest = pin.clone();
    let candidate = crate::asyncrt::try_blocking(move || stage(&root, &digest))?.await??;
    probe(candidate.directory.path(), pin).await?;
    crate::cli_output::Output::new(crate::cli_output::Format::Json)
        .line(format_args!("{}", candidate.report))
}
