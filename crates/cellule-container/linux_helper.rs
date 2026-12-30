// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Reuse the existing image-local Vercel helper without changing its persisted
// identity. Its ASCII NDJSON frames also survive Daytona's text transport.
use crate::{named_remote, remote_http::CONTROL_BYTES, Limits, Operation};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Value};

pub(crate) const PROGRAM: &str = include_str!("vercel/helper.py");

// Read at most the requested limit plus a sentinel, and only from a regular file.
pub(crate) const READ: &str = r#"
import os, stat, sys
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_NONBLOCK)
with os.fdopen(fd, "rb") as source:
    if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
        raise ValueError("expected regular file")
    remaining = int(sys.argv[2]) + 1
    while remaining:
        data = source.read(min(remaining, 65536))
        if not data:
            break
        sys.stdout.buffer.write(data)
        remaining -= len(data)
"#;

pub(crate) fn file_request(operation: Operation, mut input: Value) -> Value {
    input["format"] = json!(1);
    input["operation"] = json!(match operation {
        Operation::WriteFile => "write",
        Operation::StatFile => "stat",
        Operation::ListFiles => "list",
        _ => unreachable!("only helper-backed file operations"),
    });
    input
}

pub(crate) fn exec_request(input: &Value, deadline_ms: u64) -> Result<Value> {
    let options = &input["options"];
    let mut args = json!({"cmd":options["cmd"], "env":named_remote::environment(&options["env"])?});
    if let Some(cwd) = options["cwd"].as_str() {
        args["cwd"] = json!(cwd);
    }
    Ok(
        json!({"format":1,"operation":"exec","options":args,"max_bytes":input["max_bytes"],"deadline_ms":deadline_ms}),
    )
}

pub(crate) fn budget(operation: Operation, input: &Value, limits: &Limits) -> usize {
    match operation {
        Operation::ExecOutput | Operation::ReadFile | Operation::ListFiles => {
            input["max_bytes"].as_u64().expect("validated byte limit") as usize
        }
        Operation::StatFile => limits.max_body_bytes.min(CONTROL_BYTES),
        _ => 4, // JSON null
    }
}

pub(crate) fn wire_budget(payload: usize) -> usize {
    // JSON escaping, base64 framing and record overhead are separate from the
    // caller's decoded payload limit. The helper also checks its own byte budget.
    payload.saturating_mul(8).saturating_add(CONTROL_BYTES)
}

pub(crate) fn decode(
    output: &[u8],
    operation: Operation,
    maximum: usize,
    combined: bool,
) -> Result<Value> {
    let mut exit = None;
    let mut result = None;
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    // The Daytona command API may trim the trailing newline from its text result.
    for line in output
        .strip_suffix(b"\n")
        .unwrap_or(output)
        .split(|byte| *byte == b'\n')
    {
        ensure!(exit.is_none(), "helper data received after exit");
        let frame: Value = serde_json::from_slice(line)?;
        let object = frame.as_object().context("invalid helper frame")?;
        if let Some(code) = object.get("end").filter(|_| object.len() == 1) {
            exit = Some(
                code.as_i64()
                    .filter(|code| i32::try_from(*code).is_ok())
                    .context("invalid helper exit code")?,
            );
        } else if operation == Operation::ExecOutput && object.len() == 2 {
            let channel = frame["stream"].as_str().context("missing helper stream")?;
            ensure!(
                matches!(channel, "stdout" | "stderr"),
                "unknown helper stream"
            );
            let data = frame["data"].as_str().context("missing helper output")?;
            let remaining = maximum - stdout.len() - stderr.len();
            ensure!(
                data.len() <= remaining.div_ceil(3).saturating_mul(4),
                "helper output exceeds limit"
            );
            let decoded = STANDARD.decode(data)?;
            ensure!(decoded.len() <= remaining, "helper output exceeds limit");
            if channel == "stdout" || combined {
                stdout.extend(decoded);
            } else {
                stderr.extend(decoded);
            }
        } else if operation != Operation::ExecOutput && object.len() == 1 && result.is_none() {
            result = object.get("result").cloned();
            ensure!(
                result.is_some(),
                "helper failed; submitted effects may have occurred"
            );
        } else {
            anyhow::bail!(
                "helper failed or returned an invalid reply; submitted effects may have occurred"
            );
        }
    }
    let code = exit.context("helper output ended before final status")?;
    if operation == Operation::ExecOutput {
        Ok(
            json!({"exit_code":code,"stdout":STANDARD.encode(stdout),"stderr":STANDARD.encode(stderr)}),
        )
    } else {
        ensure!(code == 0, "file helper failed");
        let result = result.context("file helper returned no result")?;
        ensure!(
            serde_json::to_vec(&result)?.len() <= maximum,
            "file helper result exceeds limit"
        );
        Ok(result)
    }
}

pub(crate) fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

pub(crate) fn shell_command(
    python: &str,
    timeout_ms: u64,
    operation: Operation,
    input: &Value,
) -> Result<String> {
    let request = if operation == Operation::ExecOutput {
        exec_request(input, timeout_ms.saturating_sub(500))?
    } else {
        file_request(operation, input.clone())
    };
    // The API passes a shell command as one argument. Quote every value and
    // stay below Linux's per-argument limit, including the helper source.
    let command = format!(
        "printf %s {} | {} -I -c {}",
        shell_quote(&request.to_string()),
        shell_quote(python),
        shell_quote(PROGRAM)
    );
    ensure!(
        command.len() <= 96 * 1024,
        "command or file write exceeds provider input limit"
    );
    Ok(command)
}
