// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Build and inspect offline unkernel root disks. The packager is compiled
//! into the CLI so an installed binary does not need a source checkout.
use crate::cli_output::{Format, Output};
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

const HELP: &str = "cellule image build DOCKERFILE_OR_DIRECTORY --name NAME [OPTIONS]
cellule image build --from LOCAL_IMAGE --name NAME [OPTIONS]
cellule image build --pull --from REGISTRY/REPO@sha256:DIGEST --name NAME [OPTIONS]
cellule image inspect NAME_OR_DIRECTORY [--json]

Build a linux/arm64 unkernel root with Docker and Python 3.10+.
  --pull               Pull a digest-pinned source using Docker registry settings
  --bootstrap-kernel FILE  Install the pinned kernel BusyBox as /bin/sh for shell-less roots
  --verify-key FILE    Require a Cosign signature before pulling (requires --pull)
  --output DIRECTORY   New bundle directory (default .cellule/images/NAME)
  --size-mib N         ext4 disk size, 32 to 2048 (default 256)
  --builder IMAGE      Local builder containing mke2fs (default debian:bookworm-slim)
  --json               Print one JSON record
Inspect verifies the disk offline. Use ./PATH for an explicit relative directory.";

const MIB: u64 = 1024 * 1024;
const ROOT: &str = "root.ext4";
const MANIFEST: &str = "image.json";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: u8,
    name: String,
    platform: String,
    filesystem: String,
    bytes: u64,
    sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    registry_source: Option<String>,
}

fn check_name(name: &str) -> Result<()> {
    let valid = (1..=128).contains(&name.len())
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b));
    ensure!(valid, "invalid image name, use up to 128 letters, digits, dots, hyphens or underscores starting with a letter or digit");
    Ok(())
}

fn named(name: &str) -> PathBuf {
    Path::new(".cellule/images").join(name)
}

fn regular(path: &Path, max: u64) -> Result<fs::File> {
    let meta = path
        .symlink_metadata()
        .with_context(|| format!("open {}", path.display()))?;
    ensure!(
        meta.is_file() && meta.len() <= max,
        "invalid image file or size at {}",
        path.display()
    );
    Ok(fs::File::open(path)?)
}

fn metadata(dir: &Path) -> Result<Manifest> {
    let mut bytes = Vec::new();
    regular(&dir.join(MANIFEST), 16384)?
        .take(16385)
        .read_to_end(&mut bytes)?;
    let image: Manifest = serde_json::from_slice(&bytes).context("invalid image.json")?;
    check_name(&image.name)?;
    if let Some(reference) = &image.registry_source {
        validate_reference(reference)?;
    }
    ensure!(
        image.format == 1
            && image.platform == "linux/arm64"
            && image.filesystem == "ext4"
            && (32 * MIB..=2048 * MIB).contains(&image.bytes)
            && image.bytes.is_multiple_of(MIB)
            && image.sha256.len() == 64
            && image
                .sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
        "invalid unkernel image manifest"
    );
    Ok(image)
}

fn verify(dir: &Path, image: &Manifest) -> Result<()> {
    let path = dir.join(ROOT);
    let mut file = regular(&path, image.bytes)?;
    ensure!(
        file.metadata()?.len() == image.bytes,
        "root disk size mismatch"
    );
    // The unkernel initramfs locates its root by the kwroot volume label.
    let mut header = [0; 4096];
    file.read_exact(&mut header)?;
    ensure!(
        header[1080..1082] == 0xef53u16.to_le_bytes() && &header[1144..1151] == b"kwroot\0",
        "expected an ext4 kwroot disk"
    );
    let mut hash = Sha256::new();
    hash.update(header);
    let mut buffer = vec![0; 64 * 1024];
    let mut count = header.len() as u64;
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        count += n as u64;
        ensure!(count <= image.bytes, "root disk grew during inspection");
        hash.update(&buffer[..n]);
    }
    ensure!(
        count == image.bytes && hex::encode(hash.finalize()) == image.sha256,
        "root disk checksum mismatch"
    );
    Ok(())
}

/// Read a local `cellule image build` bundle at host startup. Pass both values
/// to `Image::with_rootfs` to verify the disk. Trust the manifest separately.
pub fn read_unkernel_root(directory: &Path) -> Result<(Vec<u8>, String)> {
    let image = metadata(directory)?;
    let mut file = regular(&directory.join(ROOT), image.bytes)?;
    ensure!(
        file.metadata()?.len() == image.bytes,
        "root disk size mismatch"
    );
    let mut disk = vec![0; image.bytes as usize];
    file.read_exact(&mut disk)?;
    Ok((disk, image.sha256))
}

fn build_dockerfile(input: &Path, work: &Path) -> Result<String> {
    let input = input
        .canonicalize()
        .context("locate Dockerfile or build context")?;
    let file = if input.is_dir() {
        input.join("Dockerfile")
    } else {
        input
    };
    ensure!(file.is_file(), "missing Dockerfile at {}", file.display());
    let context = file.parent().context("missing Docker build context")?;
    let id = work.join("iid");
    let status = Command::new("docker")
        .args(["build", "--platform", "linux/arm64", "--load", "--iidfile"])
        .arg(&id)
        .arg("--file")
        .arg(&file)
        .arg(context)
        .stdout(Stdio::from(std::io::stderr()))
        .status()
        .context("start Docker build")?;
    ensure!(status.success(), "Docker build failed ({status})");
    let image = fs::read_to_string(&id)?;
    let image = image.trim();
    ensure!(
        image.starts_with("sha256:")
            && image.len() == 71
            && image[7..].bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid Docker image ID"
    );
    fs::remove_file(id)?;
    Ok(image.to_owned())
}

fn validate_reference(reference: &str) -> Result<()> {
    let (repo, digest) = reference
        .split_once("@sha256:")
        .context("expected a pinned registry digest")?;
    let (registry, path) = repo
        .split_once('/')
        .context("expected registry and repository")?;
    ensure!(
        reference.len() <= 512
            && !registry.starts_with('-')
            && !registry.is_empty()
            && (registry.contains('.') || registry.contains(':') || registry == "localhost")
            && registry
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".:-".contains(&b))
            && path.split('/').all(|part| !part.is_empty()
                && part.as_bytes()[0].is_ascii_alphanumeric()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_.".contains(&b)))
            && digest.len() == 64
            && digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
        "expected REGISTRY/REPOSITORY@sha256:DIGEST"
    );
    Ok(())
}

fn pull_image(reference: &str, key: Option<&str>) -> Result<()> {
    if let Some(key) = key {
        let key = Path::new(key)
            .canonicalize()
            .context("locate Cosign public key")?;
        ensure!(key.is_file(), "expected local Cosign public key");
        let status = Command::new("cosign")
            .args(["verify", "--key"])
            .arg(key)
            .arg(reference)
            .stdout(Stdio::null())
            .status()
            .context("start Cosign verification")?;
        ensure!(status.success(), "registry signature verification failed");
    }
    let status = Command::new("docker")
        .args(["pull", "--platform", "linux/arm64", reference])
        .stdout(Stdio::from(std::io::stderr()))
        .status()
        .context("start Docker registry pull")?;
    ensure!(status.success(), "registry pull failed ({status})");
    Ok(())
}

fn build(args: Vec<String>) -> Result<(PathBuf, Manifest)> {
    let mut name = None;
    let mut output = None;
    let mut from = None;
    let mut pull = false;
    let mut verification_key = None;
    let mut bootstrap_kernel = None;
    let mut source = None;
    let mut size = None;
    let mut builder = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let dest = match arg.as_str() {
            "--name" => &mut name,
            "--output" => &mut output,
            "--from" => &mut from,
            "--verify-key" => &mut verification_key,
            "--bootstrap-kernel" => &mut bootstrap_kernel,
            "--pull" => {
                ensure!(!pull, "duplicate --pull");
                pull = true;
                continue;
            }
            "--size-mib" => &mut size,
            "--builder" => &mut builder,
            _ if !arg.starts_with('-') => {
                ensure!(
                    source.replace(arg).is_none(),
                    "expected one Dockerfile or directory"
                );
                continue;
            }
            _ => bail!("unknown image build option {arg}"),
        };
        let value = args
            .next()
            .filter(|v| !v.is_empty() && !v.starts_with('-'))
            .with_context(|| format!("{arg} requires a value"))?;
        ensure!(dest.replace(value).is_none(), "duplicate {arg}");
    }
    let name = name.context("image build requires --name")?;
    check_name(&name)?;
    ensure!(
        source.is_some() != from.is_some(),
        "supply a Dockerfile or --from LOCAL_IMAGE"
    );
    ensure!(
        verification_key.is_none() || pull,
        "--verify-key requires --pull"
    );
    let registry_source = if pull {
        let reference = from.as_ref().context("--pull requires --from")?;
        validate_reference(reference)?;
        Some(reference.clone())
    } else {
        None
    };
    let size: u64 = size
        .as_deref()
        .unwrap_or("256")
        .parse()
        .context("invalid --size-mib")?;
    ensure!((32..=2048).contains(&size), "--size-mib must be 32 to 2048");
    let dir = output.map(PathBuf::from).unwrap_or_else(|| named(&name));
    ensure!(
        !dir.try_exists()?,
        "image output already exists at {}",
        dir.display()
    );
    let parent = dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let stage = tempfile::Builder::new()
        .prefix(".cellule-image-")
        .tempdir_in(parent)?;
    if let Some(reference) = &registry_source {
        pull_image(reference, verification_key.as_deref())?;
    }
    let image = match source {
        Some(path) => build_dockerfile(Path::new(&path), stage.path())?,
        None => from.context("missing local image")?,
    };
    let mut pack = Command::new("python3");
    pack.args(["-I", "-c", include_str!("pack_oci.py")])
        .arg(image)
        .arg(stage.path().join(ROOT))
        .arg("--size-mib")
        .arg(size.to_string())
        .arg("--builder")
        .arg(builder.as_deref().unwrap_or("debian:bookworm-slim"));
    if let Some(kernel) = bootstrap_kernel {
        pack.arg("--bootstrap-kernel").arg(kernel);
    }
    let result = pack
        .stderr(Stdio::inherit())
        .output()
        .context("start Python 3 for OCI packaging")?;
    ensure!(
        result.status.success(),
        "OCI packaging failed ({})",
        result.status
    );
    let image = Manifest {
        format: 1,
        name,
        platform: "linux/arm64".into(),
        filesystem: "ext4".into(),
        bytes: size * MIB,
        registry_source,
        sha256: String::from_utf8(result.stdout)?.trim().into(),
    };
    verify(stage.path(), &image)?;
    fs::write(
        stage.path().join(MANIFEST),
        serde_json::to_vec_pretty(&image)?,
    )?;
    ensure!(!dir.try_exists()?, "image destination already exists");
    fs::rename(stage.path(), &dir).context("publish image directory")?;
    Ok((dir, image))
}

pub(super) fn run(mut args: Vec<String>) -> Result<()> {
    if args.is_empty()
        || args[0] == "help"
        || args
            .iter()
            .any(|arg| matches!(arg.as_str(), "--help" | "-h"))
    {
        return Output::new(Format::Text).help(HELP);
    }
    let count = args.iter().filter(|arg| arg.as_str() == "--json").count();
    ensure!(count <= 1, "duplicate --json");
    let json = count == 1;
    args.retain(|arg| arg != "--json");
    let (dir, image) = match args.first().map(String::as_str) {
        Some("build") => build(args.into_iter().skip(1).collect())?,
        Some("inspect") => {
            ensure!(
                args.len() == 2,
                "usage: cellule image inspect NAME_OR_DIRECTORY [--json]"
            );
            let arg = &args[1];
            ensure!(!arg.starts_with('-'), "unknown image inspect option {arg}");
            let by_name = check_name(arg).is_ok();
            let dir = if by_name {
                named(arg)
            } else {
                PathBuf::from(arg)
            };
            let image = metadata(&dir)?;
            ensure!(!by_name || *arg == image.name, "image name mismatch");
            verify(&dir, &image)?;
            (dir, image)
        }
        _ => bail!("unknown image command, run cellule image --help"),
    };
    let root = dir.join(ROOT);
    if json {
        let mut record = serde_json::to_value(image)?;
        record["rootfs"] = serde_json::to_value(&root)?;
        Output::new(Format::Json).line(format_args!("{record}"))
    } else {
        Output::new(Format::Text).line(format_args!(
            "{}  {}  {}  {} MiB\nRoot disk  {}\nSHA-256    {}",
            image.name,
            image.platform,
            image.filesystem,
            image.bytes / MIB,
            root.display(),
            image.sha256
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_sources_exclude_tags_credentials_and_flags() {
        let pin = "a".repeat(64);
        assert!(
            validate_reference(&format!("registry.example:5000/team/app@sha256:{pin}")).is_ok()
        );
        for bad in [
            "--config/repo",
            "user@registry.example/repo",
            "registry.example/repo:latest",
            "registry.example/../app",
            "registry.example//repo",
            "https://registry.example/app",
        ] {
            assert!(validate_reference(&format!("{bad}@sha256:{pin}")).is_err());
        }
    }

    #[test]
    fn rejects_invalid_build_arguments_before_starting_docker() {
        for args in [
            "build . --name ../bad",
            "build . --bootstrap-kernel x --bootstrap-kernel y --name bad",
            "build . --pull --name bad",
            "build --from example.org/repo:latest --pull --name bad",
            "build --from repo --verify-key key --name bad",
            "build --from repo --pull --pull --name bad",
            "build . --name pdf --name other",
            "build . --name pdf --size-mib 2049",
            "build . --name pdf --from debian",
            "build --name pdf",
            "inspect --unknown",
        ] {
            assert!(
                run(args.split_whitespace().map(String::from).collect()).is_err(),
                "{args}"
            );
        }
    }

    #[test]
    fn inspect_checks_manifest_and_disk_before_reporting_success() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path();
        let mut manifest = Manifest {
            format: 1,
            name: "pdf-worker".into(),
            platform: "linux/amd64".into(),
            filesystem: "ext4".into(),
            bytes: 32 * MIB,
            sha256: "0".repeat(64),
            registry_source: None,
        };
        fs::write(path.join(MANIFEST), serde_json::to_vec(&manifest)?)?;
        assert!(metadata(path).is_err());
        manifest.platform = "linux/arm64".into();
        fs::write(path.join(MANIFEST), serde_json::to_vec(&manifest)?)?;
        let image = metadata(path)?;
        let root = path.join(ROOT);
        fs::write(&root, b"small")?;
        assert!(read_unkernel_root(path).is_err());
        fs::File::create(&root)?.set_len(image.bytes)?;
        assert!(verify(path, &image)
            .unwrap_err()
            .to_string()
            .contains("kwroot"));
        Ok(())
    }
}
