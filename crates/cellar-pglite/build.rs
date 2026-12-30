// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#[cfg(not(feature = "native"))]
fn main() {}

#[cfg(feature = "native")]
// Build scripts read the Cargo-selected distribution outside the runtime.
#[allow(clippy::disallowed_methods)]
fn main() -> std::io::Result<()> {
    use std::{
        env,
        fs::File,
        io::{self, Write},
        path::Path,
        process::Command,
    };
    let mut output = io::stdout().lock();
    let target = env::var("TARGET").unwrap();
    let package = format!("pglite-rs-lib-{target}");
    // The 0.2.7 distribution contains .zst files, but reports DEP_*_ROOT
    // only for uncompressed artifacts. Resolve the Cargo-selected source,
    // including vendored builds, without downloading a second distribution.
    let metadata = Command::new(env::var_os("CARGO").unwrap())
        .args([
            "metadata",
            "--format-version=1",
            "--locked",
            "--offline",
            "--features",
            "native",
            "--filter-platform",
            &target,
        ])
        .output()
        .expect("locate pinned PGlite distribution");
    assert!(
        metadata.status.success(),
        "cargo metadata: {}",
        String::from_utf8_lossy(&metadata.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&metadata.stdout).unwrap();
    let artifact = value["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["name"] == package && p["version"] == "0.2.7")
        .unwrap_or_else(|| panic!("unsupported PGlite helper target {target}"));
    let lib = Path::new(artifact["manifest_path"].as_str().unwrap())
        .parent()
        .unwrap()
        .join("lib");
    let out = std::path::PathBuf::from(env::var_os("OUT_DIR").unwrap());
    writeln!(output, "cargo:rerun-if-changed=build.rs")?;
    for name in ["libpglite.a", "pglite-runtime.tar"] {
        let src = lib.join(format!("{name}.zst"));
        writeln!(output, "cargo:rerun-if-changed={}", src.display())?;
        let mut input = ruzstd::decoding::StreamingDecoder::new(File::open(src)?).unwrap();
        io::copy(&mut input, &mut File::create(out.join(name))?)?;
    }
    writeln!(output, "cargo:rerun-if-changed=helper/buffers.c")?;
    writeln!(output, "cargo:rerun-if-changed=helper/relation_io.c")?;
    // Only the helper supplies the fault callback and embeds PostgreSQL.
    // Never propagate libc interposition into a host or test executable.
    cc::Build::new()
        .cargo_metadata(false)
        .file("helper/buffers.c")
        .file("helper/relation_io.c")
        .compile("cellar_pglite_buffers");
    writeln!(
        output,
        "cargo:rustc-link-arg-bin=cellar-pglite={}",
        out.join("libcellar_pglite_buffers.a").display()
    )?;
    writeln!(output, "cargo:rustc-link-search=native={}", out.display())?;
    writeln!(output, "cargo:rustc-env=CELLAR_PGLITE_TARGET={target}")?;
    Ok(())
}
