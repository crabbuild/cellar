// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A Raft voter for the digest-bound V8 storage guest.
#![allow(clippy::disallowed_methods)]

mod javascript_voter;
mod voter;

use anyhow::{ensure, Context as _, Result};
use cellar_javascript::{JavaScriptRuntime, Source};
use sha2::{Digest, Sha256};
use std::path::PathBuf;

fn source() -> Result<Source> {
    let expected = option_env!("CELLAR_PRIMITIVE_V8_BUNDLE_SHA256")
        .context("V8 storage voter requires a build-bound CELLAR_PRIMITIVE_V8_BUNDLE_SHA256")?;
    let path = std::env::var_os("CELLAR_PRIMITIVE_JAVASCRIPT_BUNDLE")
        .map(PathBuf::from)
        .context("set CELLAR_PRIMITIVE_JAVASCRIPT_BUNDLE to the built app.bundle.js")?;
    let bytes = std::fs::read(&path)
        .with_context(|| format!("read V8 storage bundle at {}", path.display()))?;
    ensure!(
        format!("{:x}", Sha256::digest(&bytes)) == expected,
        "V8 storage bundle SHA-256 does not match this voter"
    );
    let code = String::from_utf8(bytes).context("V8 storage bundle must be UTF-8")?;
    javascript_voter::register(Source::new(code, "primitive-guest-storage.bundle.js"))
}

fn main() -> Result<()> {
    let voter = voter::Voter::from_env("V8")?;
    JavaScriptRuntime::run(
        javascript_voter::options(voter.admission_limit()),
        source()?,
        move |application| {
            let stop = application.clone();
            voter.run(application, javascript_voter::admission_usage, |host| {
                host.run_until(async move { stop.stopped().await })
            })
        },
    )
}
