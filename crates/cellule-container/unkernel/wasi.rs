// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! WASI Preview 1 commands interpreted entirely in disposable Linux.
use super::Job;
use crate::Validation;
use anyhow::{ensure, Result};
use bytes::Bytes;
use sha2::{Digest, Sha256};

/// A trusted, digest-pinned, static Linux ARM64 WAMR iwasm executable.
/// Compile or obtain it separately. The host never executes this binary.
#[derive(Clone)]
pub struct WasiRuntime(Bytes);

impl WasiRuntime {
    /// Verify the interpreter once at application startup. The expected digest
    /// must come from the host's release configuration.
    pub fn iwasm(binary: Bytes, digest: [u8; 32]) -> Result<Self> {
        ensure!(
            (64..=16 << 20).contains(&binary.len())
                && binary.starts_with(b"\x7fELF\x02\x01\x01")
                && binary[18..20] == 183u16.to_le_bytes()
                && <[u8; 32]>::from(Sha256::digest(&binary)) == digest,
            Validation
        );
        let phoff = usize::try_from(u64::from_le_bytes(binary[32..40].try_into()?))?;
        let count = usize::from(u16::from_le_bytes(binary[56..58].try_into()?));
        ensure!(
            binary[54..56] == 56u16.to_le_bytes()
                && (1..=128).contains(&count)
                && phoff <= binary.len()
                && count * 56 <= binary.len() - phoff,
            Validation
        );
        let mut load = false;
        for header in &binary[phoff..].as_chunks::<56>().0[..count] {
            let kind = u32::from_le_bytes(header[..4].try_into()?);
            ensure!(kind != 3, "iwasm requires a dynamic loader");
            load |= kind == 1;
        }
        ensure!(load, Validation);
        Ok(Self(binary))
    }

    /// Stage a core Wasm command and its interpreter on the read-only 9P mount.
    /// No preopened directories, environment or network grants are requested.
    /// Arguments follow the module name and are never interpreted as shell text.
    pub fn command(
        &self,
        module: Bytes,
        args: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Job> {
        ensure!(module.starts_with(b"\0asm\x01\0\0\0"), Validation);
        let script = r#"umask 077
dir=$(mktemp -d /tmp/cellule-wasi.XXXXXX)
cp /mnt/input/iwasm "$dir/iwasm"
chmod 700 "$dir/iwasm"
exec "$dir/iwasm" /mnt/input/program.wasm "$@""#;
        let command = ["sh", "-ec", script, "cellule-wasi"]
            .into_iter()
            .map(String::from)
            .chain(args.into_iter().map(Into::into));
        Job::new(command).read_only_inputs([
            ("iwasm".into(), self.0.clone()),
            ("program.wasm".into(), module),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_digest_architecture_and_static_executable() -> Result<()> {
        let mut binary = vec![0; 120];
        binary[..7].copy_from_slice(b"\x7fELF\x02\x01\x01");
        binary[18] = 183;
        binary[32] = 64;
        binary[54] = 56;
        binary[56] = 1;
        binary[64] = 1;
        let check = |data: &[u8]| {
            WasiRuntime::iwasm(Bytes::copy_from_slice(data), Sha256::digest(data).into())
        };
        assert!(WasiRuntime::iwasm(binary.clone().into(), [0; 32]).is_err());
        let runtime = check(&binary)?;
        assert!(runtime
            .command(Bytes::from_static(b"invalid"), ["a"])
            .is_err());
        let job = runtime.command(Bytes::from_static(b"\0asm\x01\0\0\0"), ["a b", "$HOME"])?;
        let command = job.prepare()?;
        assert_eq!(command["options"]["cmd"][4], "a b");
        assert_eq!(command["options"]["cmd"][5], "$HOME");
        for (offset, value) in [(18, 62), (32, 65), (54, 0), (56, 0), (64, 3)] {
            let mut changed = binary.clone();
            changed[offset] = value;
            assert!(check(&changed).is_err());
        }
        Ok(())
    }
}
