// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Client for an application-authorized Linux sandbox cell.
use crate::{
    cli_output::{Format, Output},
    sdk::linux_sandbox::{Command, Outcome, Reply, Request, MAX_MESSAGE, MAX_PAYLOAD},
};
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use std::{
    fs,
    io::{Read, Write},
    path::PathBuf,
    time::Duration,
};

const HELP: &str = "cellar sandbox --endpoint URL [--epoch N] ACTION NAME [ARGS...]

  create NAME
  exec NAME -- PROGRAM [ARG...]
  upload NAME LOCAL_FILE GUEST_PATH
  download NAME GUEST_PATH NEW_LOCAL_FILE
  fork NAME DESTINATION
  inspect NAME
  hibernate NAME
  destroy NAME

Use a trusted HTTPS endpoint or an HTTP loopback address.
Set CELLAR_SANDBOX_TOKEN for bearer authentication. Output is JSON.
Files and combined command output are limited to 512 KiB.
An interrupted command may already have committed. Inspect before retrying.";

struct Call {
    endpoint: url::Url,
    request: Request,
    download: Option<PathBuf>,
}

fn parse(args: Vec<String>) -> Result<Call> {
    let mut args = args.into_iter().peekable();
    ensure!(args.next().as_deref() == Some("--endpoint"), HELP);
    let endpoint = url::Url::parse(&args.next().context(HELP)?)?;
    let local = match endpoint.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    ensure!(
        endpoint.host().is_some()
            && endpoint.username().is_empty()
            && endpoint.password().is_none()
            && endpoint.fragment().is_none()
            && (endpoint.scheme() == "https" || (local && endpoint.scheme() == "http")),
        "expected HTTPS or a numeric HTTP loopback endpoint without credentials"
    );
    let expected_epoch = if args.peek().is_some_and(|a| a == "--epoch") {
        args.next();
        Some(args.next().context(HELP)?.parse()?)
    } else {
        None
    };
    let action = args.next().context(HELP)?;
    let name = args.next().context(HELP)?;
    let mut download = None;
    let command = match action.as_str() {
        "create" => Command::Create,
        "inspect" => Command::Inspect,
        "destroy" => Command::Destroy,
        "hibernate" => Command::Hibernate,
        "fork" => Command::Fork {
            destination: args.next().context(HELP)?,
        },
        "exec" => {
            ensure!(
                args.next().as_deref() == Some("--") && args.peek().is_some(),
                HELP
            );
            Command::Exec {
                argv: args.by_ref().collect(),
            }
        }
        "upload" => {
            let local = args.next().context(HELP)?;
            let path = args.next().context(HELP)?;
            let mut bytes = Vec::new();
            let file = fs::File::open(local)?;
            ensure!(file.metadata()?.is_file(), "expected a regular file");
            file.take((MAX_PAYLOAD + 1) as u64)
                .read_to_end(&mut bytes)?;
            ensure!(bytes.len() <= MAX_PAYLOAD, "file exceeds sandbox limit");
            Command::Upload {
                path,
                base64: STANDARD.encode(bytes),
            }
        }
        "download" => {
            let path = args.next().context(HELP)?;
            download = Some(PathBuf::from(args.next().context(HELP)?));
            Command::Download { path }
        }
        _ => bail!(HELP),
    };
    ensure!(args.next().is_none(), HELP);
    Ok(Call {
        endpoint,
        request: Request {
            name,
            expected_epoch,
            command,
        },
        download,
    })
}

pub(super) async fn run(args: Vec<String>) -> Result<()> {
    let output = Output::new(Format::Text);
    if args.is_empty() || matches!(args[0].as_str(), "--help" | "-h" | "help") {
        return output.help(HELP);
    }
    let call = parse(args)?;
    let body = serde_json::to_vec(&call.request)?;
    ensure!(body.len() <= MAX_MESSAGE, "command exceeds sandbox limit");
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(90))
        .build()?;
    let mut request = client
        .post(call.endpoint)
        .header("content-type", "application/json")
        .body(body);
    if let Some(token) = std::env::var_os("CELLAR_SANDBOX_TOKEN") {
        let token = token.to_str().context("invalid sandbox token")?;
        ensure!(!token.is_empty(), "empty sandbox token");
        request = request.bearer_auth(token);
    }
    let mut response = request
        .send()
        .await
        .context("sandbox response lost, inspect state before retrying")?;
    ensure!(
        response.status().is_success(),
        "sandbox returned {}, inspect state before retrying",
        response.status()
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            chunk.len() <= MAX_MESSAGE - bytes.len(),
            "oversized sandbox response"
        );
        bytes.extend_from_slice(&chunk);
    }
    let mut reply: Reply = serde_json::from_slice(&bytes)?;
    let expected = match &call.request.command {
        Command::Fork { destination } => destination,
        _ => &call.request.name,
    };
    ensure!(
        reply.name == *expected && call.request.expected_epoch.is_none_or(|e| reply.epoch == e),
        "sandbox acknowledgement mismatch"
    );
    match (&call.request.command, &mut reply.result) {
        (Command::Download { .. }, Outcome::File { base64 }) => {
            let data = STANDARD.decode(base64.as_bytes())?;
            ensure!(data.len() <= MAX_PAYLOAD, "oversized file");
            let mut file = fs::File::create_new(call.download.context("missing destination")?)?;
            file.write_all(&data)?;
            file.sync_all()?;
            return output.line(format_args!("{}",serde_json::json!({"name":reply.name,"epoch":reply.epoch,"generation":reply.generation,"bytes":data.len()})));
        }
        (Command::Destroy, Outcome::Destroyed)
        | (Command::Exec { .. }, Outcome::Executed { .. })
        | (
            Command::Create
            | Command::Upload { .. }
            | Command::Inspect
            | Command::Fork { .. }
            | Command::Hibernate,
            Outcome::Ready,
        ) => {}
        _ => bail!("unexpected sandbox acknowledgement"),
    }
    output.line(format_args!("{}", serde_json::to_string(&reply)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sandbox_arguments_preserve_argv_and_refuse_unsafe_destinations() -> Result<()> {
        let parse_line = |s: &str| parse(s.split_whitespace().map(str::to_owned).collect());
        let call =
            parse_line("--endpoint http://127.0.0.1:9000/x --epoch 9 exec one -- echo --epoch 8")?;
        assert_eq!(call.request.expected_epoch, Some(9));
        assert!(matches!(call.request.command,Command::Exec{argv} if argv==["echo","--epoch","8"]));
        for args in [
            "--endpoint http://example.org create x",
            "--endpoint https://key@example.org inspect x",
            "--endpoint https://example.org destroy one two",
            "--endpoint https://example.org exec one --",
        ] {
            assert!(parse_line(args).is_err());
        }
        Ok(())
    }
}
