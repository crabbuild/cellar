// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Reject malformed work before claiming a head or removing its warm VM.
use crate::unkernel::{volume, Job};
use anyhow::{ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::{
    containers::FilePath,
    linux_sandbox::{Command, Request, MAX_MESSAGE, MAX_PAYLOAD},
};
use std::io::{self, Write};

pub(super) enum Prepared {
    Create,
    Inspect,
    Exec(Box<Job>),
    Upload { path: String, bytes: Vec<u8> },
    Download { path: String },
    Fork { destination: String },
    Hibernate,
    Destroy,
}

// Apply the wire bound to direct SDK callers without allocating a second
// serialized copy of a potentially large input.
struct Budget(usize);

impl Write for Budget {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(buf.len())
            .ok_or(io::ErrorKind::FileTooLarge)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn prepare(request: Request) -> Result<(String, Prepared)> {
    volume::validate(&request.name)?;
    serde_json::to_writer(Budget(MAX_MESSAGE), &request)?;
    let Request { name, command, .. } = request;
    let ready = match command {
        Command::Create => Prepared::Create,
        Command::Inspect => Prepared::Inspect,
        Command::Exec { argv } => {
            let job = Job::new(argv).max_output_bytes(MAX_PAYLOAD);
            job.validate_workspace()?;
            Prepared::Exec(Box::new(job))
        }
        Command::Upload { path, base64 } => {
            FilePath::new(&path)?;
            ensure!(path != "/", "invalid upload destination");
            ensure!(
                base64.len() <= MAX_PAYLOAD.div_ceil(3) * 4,
                "oversized sandbox file"
            );
            let bytes = STANDARD.decode(base64)?;
            ensure!(bytes.len() <= MAX_PAYLOAD, "oversized sandbox file");
            Prepared::Upload { path, bytes }
        }
        Command::Download { path } => {
            FilePath::new(&path)?;
            ensure!(path != "/", "invalid file path");
            Prepared::Download { path }
        }
        Command::Fork { destination } => {
            volume::validate(&destination)?;
            ensure!(destination != name, "fork requires a distinct destination");
            Prepared::Fork { destination }
        }
        Command::Hibernate => Prepared::Hibernate,
        Command::Destroy => Prepared::Destroy,
    };
    Ok((name, ready))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(command: Command) -> Request {
        Request {
            name: "source".into(),
            expected_epoch: None,
            command,
        }
    }

    #[test]
    fn sandbox_admission_checks_raw_and_encoded_lengths() {
        let upload = |len| {
            request(Command::Upload {
                path: "/tmp/data".into(),
                base64: STANDARD.encode(vec![0; len]),
            })
        };
        assert!(prepare(upload(MAX_PAYLOAD)).is_ok());
        // The next byte still fits in the same padded base64 length.
        assert!(prepare(upload(MAX_PAYLOAD + 1)).is_err());
        let mut exact = request(Command::Exec {
            argv: vec!["echo".into(), String::new()],
        });
        let overhead = serde_json::to_vec(&exact).unwrap().len();
        let Command::Exec { argv } = &mut exact.command else {
            unreachable!()
        };
        argv[1] = "a".repeat(MAX_MESSAGE - overhead);
        assert!(serde_json::to_writer(Budget(MAX_MESSAGE), &exact).is_ok());
        assert!(serde_json::to_writer(Budget(MAX_MESSAGE - 1), &exact).is_err());
    }

    #[test]
    fn sandbox_admission_rejects_invalid_operations() {
        for bad in [
            Command::Upload {
                path: "/tmp/a".into(),
                base64: "!!".into(),
            },
            Command::Download { path: "/".into() },
            Command::Fork {
                destination: "source".into(),
            },
            Command::Exec { argv: vec![] },
        ] {
            assert!(prepare(request(bad)).is_err());
        }
    }
}
