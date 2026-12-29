// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Client for an application-authorized Linux sandbox cell.
use crate::{
    cli_output::{Format, Output},
    sdk::linux_sandbox::{Client, Command, Outcome, Request, MAX_PAYLOAD},
};
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use std::{
    fs,
    io::{Read, Write},
    path::PathBuf,
};

const HELP: &str = "cellule sandbox --endpoint URL [--epoch N] ACTION NAME [ARGS...]

  create NAME
  exec NAME -- PROGRAM [ARG...]
  upload NAME LOCAL_FILE GUEST_PATH
  download NAME GUEST_PATH NEW_LOCAL_FILE
  fork NAME DESTINATION
  inspect NAME
  hibernate NAME
  destroy NAME

Use a trusted HTTPS endpoint or an HTTP loopback address.
Set CELLULE_SANDBOX_TOKEN for bearer authentication. Output is JSON.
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
    Client::validate_endpoint(&endpoint)?;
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
    let token = std::env::var_os("CELLULE_SANDBOX_TOKEN");
    let token = token
        .as_ref()
        .map(|value| value.to_str().context("invalid sandbox token"))
        .transpose()?;
    let reply = Client::new(call.endpoint, token)?
        .execute(&call.request)
        .await?;
    if let Outcome::File { base64 } = &reply.result {
        let data = STANDARD.decode(base64.as_bytes())?;
        let mut file = fs::File::create_new(call.download.context("missing destination")?)?;
        file.write_all(&data)?;
        file.sync_all()?;
        return output.line(format_args!("{}",serde_json::json!({"name":reply.name,"epoch":reply.epoch,"generation":reply.generation,"bytes":data.len()})));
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
