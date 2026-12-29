// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

/// Entry point for the Cellule CLI. Compiled application executables host nodes;
/// this executable builds and manages their artifacts and invokes fleet tools.
pub fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if arguments.first().is_some_and(|command| command == "raft") {
        crate::raft_cli::entry(arguments.into_iter().skip(1).collect());
    }
    if arguments.first().is_some_and(|command| {
        matches!(
            command.as_str(),
            "cell"
                | "sql"
                | "kv"
                | "queue"
                | "event"
                | "outbox"
                | "stream"
                | "subscription"
                | "blob"
                | "diagnose"
                | "connect"
                | "credentials"
                | "token"
                | "disconnect"
        )
    }) {
        return crate::daemon::NativeDaemon::fleet().run();
    }
    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();
    // A watchdog polls one child and one probe; it needs no host worker pool.
    // The application executable owns its separate native execution domains.
    let mut builder = if arguments
        .first()
        .is_some_and(|command| command == "supervise")
    {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    };
    let runtime = builder.enable_all().build()?;
    runtime.block_on(async {
        crate::asyncrt::set_host_handle(tokio::runtime::Handle::current());
        run(arguments).await
    })
}

pub async fn run(arguments: Vec<String>) -> Result<()> {
    let mut arguments = arguments.into_iter();
    let command = arguments.next().unwrap_or_else(|| "help".into());
    if matches!(command.as_str(), "--version" | "-V") {
        crate::cli_output::Output::new(crate::cli_output::Format::Text)
            .line(format_args!("cellule {}", env!("CARGO_PKG_VERSION")))?;
        return Ok(());
    }
    if command == "candidate" {
        return candidate::run(arguments.collect()).await;
    }
    if command == "dev" {
        return super::dev::run(arguments.collect()).await;
    }
    if command == "sandbox" {
        return super::sandbox::run(arguments.collect()).await;
    }
    if command == "image" {
        return super::unkernel_image::run(arguments.collect());
    }
    if command == "rpc" {
        return super::rpc::run(arguments.collect());
    }
    if command == "supervise" {
        #[cfg(unix)]
        return crate::supervise::run(arguments.collect()).await;
        #[cfg(not(unix))]
        bail!("process supervision requires Unix process groups");
    }
    if matches!(command.as_str(), "help" | "--help" | "-h") {
        crate::cli_output::Output::new(crate::cli_output::Format::Text).line(format_args!(
            "cellule build PROJECT.json --output DIRECTORY\n\
             cellule sandbox --endpoint URL [--epoch N] ACTION NAME [ARGS...]\n\
             cellule image build DOCKERFILE_OR_DIRECTORY --name NAME [OPTIONS]\n\
             cellule image inspect NAME_OR_DIRECTORY [--json]\n\
             cellule dev PROJECT.json [--host IP] [--port PORT] [--logs] [--no-watch]\n\
             cellule supervise --health-url URL [OPTIONS] -- PROGRAM [ARG...]\n\
             cellule candidate DIRECTORY --package-sha256 HEX\n\
             cellule deploy DIRECTORY --bucket NAME [--endpoint URL] [--region REGION]\n\
             cellule install DIRECTORY --bucket NAME --output EXECUTABLE [--target TRIPLE] [--python-root PREFIX] [--node-root PREFIX]\n\n\
             cellule rpc check --descriptor FILE --inventory FILE [--catalog FILE]\n\n\
             Build compiles Rust with explicitly selected runtime adapters. Deploy publishes\n\
             verified executables, assets and configuration. Install verifies downloaded code and\n\
             writes a new executable path; use your process supervisor to activate it.\n\n\
             cellule cell|sql|kv|queue|outbox|stream|subscription|blob COMMAND [OPTIONS]\n\
             cellule diagnose|connect|credentials|token|disconnect [OPTIONS]\n\
             cellule raft fleet COMMAND [--admin-url URL] [--fleet ID] [OPTIONS]\n\
             Run a compiled application executable to start a Cellule node."
        ))?;
        return Ok(());
    }
    let input = PathBuf::from(
        arguments
            .next()
            .context("native command requires a project file or package directory")?,
    );
    let mut output = None;
    let mut python_root = None;
    let mut node_root = None;
    let mut bucket = None;
    let mut endpoint = None;
    let mut region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into());
    let mut target = current_target().to_string();
    while let Some(flag) = arguments.next() {
        let value = arguments
            .next()
            .with_context(|| format!("{flag} requires a value"))?;
        match flag.as_str() {
            "--output" => output = Some(PathBuf::from(value)),
            "--python-root" => python_root = Some(PathBuf::from(value)),
            "--node-root" => node_root = Some(PathBuf::from(value)),
            "--bucket" => bucket = Some(value),
            "--endpoint" => endpoint = Some(value),
            "--region" => region = value,
            "--target" => target = value,
            _ => bail!("unknown native command option {flag}"),
        }
    }
    if command == "watch-roots" {
        crate::cli_output::Output::new(crate::cli_output::Format::Json).line(format_args!(
            "{}",
            serde_json::to_string(&Project::watch_roots(&input)?)?
        ))?;
        return Ok(());
    }
    if matches!(command.as_str(), "build" | "build-dev") {
        let output = output.context("native build requires --output")?;
        let package = if command == "build-dev" {
            Project::build_dev(&input, &output)?
        } else {
            Project::build(&input, &output)?
        };
        crate::cli_output::Output::new(crate::cli_output::Format::Json).line(format_args!(
            "{}",
            serde_json::json!({
                "script_name": package.primary.script_name, "version": package.primary.version,
            })
        ))?;
        return Ok(());
    }
    let package: Package = serde_json::from_slice(&std::fs::read(input.join("package.json"))?)?;
    package.validate()?;
    let bucket = crate::fleet::bucket_client(
        &bucket.context("native command requires --bucket")?,
        endpoint.as_deref(),
        &region,
    )?;
    match command.as_str() {
        "deploy" => {
            package.publish_staged(&bucket, &input).await?;
        }
        "install" => {
            package
                .install_with_runtimes(
                    &bucket,
                    &target,
                    &output.context("native install requires --output")?,
                    python_root.as_deref(),
                    node_root.as_deref(),
                )
                .await?
        }
        _ => bail!("unknown native command {command}"),
    }
    Ok(())
}
