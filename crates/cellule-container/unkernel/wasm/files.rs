// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{tty, vsock::Client};
use crate::{values::field, Operation};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Value};

// Replace the shell with the final utility after all checks. On write
// sh -e must still observe cat's status before changing permissions.
pub(in crate::unkernel) const READ: &str = r#"test -f "$1"; test ! -L "$1"; exec "$0" cat "$1""#;
pub(in crate::unkernel) const WRITE: &str = r#"test ! -L "$1"; if test -e "$1"; then test -f "$1"; fi; umask 077; "$0" cat > "$1"; exec "$0" chmod "$2" "$1""#;

// The pinned initramfs supplies a static BusyBox even under a distro
// overlay. Use it for the shell and both utilities, independent of PATH.
// Pass its path as $0 and keep guest file names out of shell source.
pub(in crate::unkernel) fn command<'a>(
    distro: bool,
    script: &'a str,
    path: &'a str,
    mode: &'a str,
) -> [&'a str; 7] {
    let tool = if distro {
        "/run/kw-lower/bin/busybox"
    } else {
        "/bin/busybox"
    };
    [tool, "sh", "-ec", script, tool, path, mode]
}

async fn transfer(client: &Client, command: &[&str], input: &[u8], max: usize) -> Result<Vec<u8>> {
    let options = json!({"cmd":command});
    let (out, _, code) = tty::output(client, &tty::Env::new(), &options, input, max).await?;
    ensure!(code == 0, "guest file operation failed");
    Ok(out)
}

impl super::Guest {
    pub(in crate::unkernel) async fn write_file(&self, path: &str, data: &[u8]) -> Result<()> {
        let _admission = self.pending.try_acquire().context("guest busy")?;
        self.env.get().context("guest not started")?;
        transfer(
            &self.client,
            &command(self.verify_root, WRITE, path, "600"),
            data,
            8192,
        )
        .await?;
        Ok(())
    }

    pub(in crate::unkernel) async fn read_file(&self, path: &str, max: usize) -> Result<Vec<u8>> {
        let _admission = self.pending.try_acquire().context("guest busy")?;
        self.env.get().context("guest not started")?;
        transfer(
            &self.client,
            &command(self.verify_root, READ, path, ""),
            &[],
            max,
        )
        .await
    }
}

pub(super) async fn execute(
    guest: &super::Guest,
    op: Operation,
    input: &Value,
    limit: usize,
) -> Result<Value> {
    use Operation::*;
    let path = field(input, "path")?;
    let max = limit * 2 + 8192;
    match op {
        ReadFile => {
            let max = input["max_bytes"].as_u64().context("missing limit")? as usize;
            let bytes = transfer(
                &guest.client,
                &command(guest.verify_root, READ, path, ""),
                &[],
                max,
            )
            .await?;
            Ok(Value::String(STANDARD.encode(bytes)))
        }
        WriteFile => {
            let data = STANDARD.decode(field(input, "data")?)?;
            let mode = format!("{:o}", input["mode"].as_u64().context("missing mode")?);
            transfer(
                &guest.client,
                &command(guest.verify_root, WRITE, path, &mode),
                &data,
                max,
            )
            .await?;
            Ok(Value::Null)
        }
        StatFile | ListFiles => {
            let stat = r#"stat -c "%f %s %Y" "$p"; printf "%s\0" "$p"; if test -L "$p"; then readlink -n "$p"; fi; printf "\0""#;
            let script = if op == StatFile {
                format!(r#"p="$1"; {stat}"#)
            } else {
                format!(
                    r#"test -d "$1"; test ! -L "$1"; for p in "$1"/* "$1"/.[!.]* "$1"/..?*; do if test -e "$p" || test -L "$p"; then {stat}; fi; done"#
                )
            };
            let out = transfer(
                &guest.client,
                &["/bin/sh", "-ec", &script, "file", path],
                &[],
                max,
            )
            .await?;
            metadata(&out, op == ListFiles)
        }
        _ => anyhow::bail!("invalid file operation"),
    }
}

fn metadata(data: &[u8], list: bool) -> Result<Value> {
    let mut records = std::str::from_utf8(data)?.split_terminator('\0');
    let mut entries = Vec::new();
    while let Some(record) = records.next() {
        let (fields, path) = record.split_once('\n').context("invalid guest stat")?;
        let mut fields = fields.split_whitespace();
        let mode = u32::from_str_radix(fields.next().context("missing mode")?, 16)?;
        let size = fields.next().context("missing size")?.parse::<u64>()?;
        let time = fields
            .next()
            .context("missing time")?
            .parse::<i64>()?
            .checked_mul(1000)
            .context("invalid mtime")?;
        let kind = match mode >> 12 {
            8 => "file",
            4 => "directory",
            10 => "symlink",
            _ => "other",
        };
        let name = if path == "/" {
            path
        } else {
            path.rsplit('/').next().context("missing name")?
        };
        let target = records.next().context("missing link target")?;
        entries.push(json!({"name":name,"kind":kind,"size":size,"mode":mode&0o777,"modified_ms":time,"link_target":(!target.is_empty()).then_some(target)}));
        ensure!(entries.len() <= 4096, "too many files");
    }
    if list {
        Ok(Value::Array(entries))
    } else {
        ensure!(entries.len() == 1, "invalid stat result");
        Ok(entries.remove(0))
    }
}
