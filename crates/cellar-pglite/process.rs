// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Synchronous client for one private native helper. The Cellar adapter
//! executes these operations on the execution domain's blocking pool.

use crate::limits::StorageLimits;
use crate::{receive, send, wal::Cluster, Command, Outcome, Position, Reply, Request, PROTOCOL};
use anyhow::{bail, ensure, Context, Result};
use std::{
    io::{BufReader, BufWriter, Write},
    os::{fd::OwnedFd, unix::net::UnixStream},
    path::Path,
    process::{Child, Command as Spawn, Stdio},
    time::Duration,
};

/// Read an authorized range by its index in this one verified snapshot.
pub type LoadPage = Box<dyn Fn(u32) -> Result<std::sync::Arc<[u8]>> + Send + Sync>;

fn read_reply(
    reader: &mut BufReader<UnixStream>,
    writer: &mut BufWriter<UnixStream>,
    pager: Option<&LoadPage>,
) -> Result<Reply> {
    loop {
        let reply: Reply = receive(reader)?;
        let Reply {
            sequence: 0,
            result: Outcome::Page { index },
        } = reply
        else {
            return Ok(reply);
        };
        let bytes = pager.context("unrequested PostgreSQL page")?(index)?;
        ensure!(
            bytes.len() == crate::archive::PIECE_SIZE,
            "incomplete PostgreSQL page reply"
        );
        writer.write_all(&bytes)?;
        writer.flush()?;
    }
}

pub struct Session {
    pager: Option<LoadPage>,
    child: Child,
    reader: BufReader<UnixStream>,
    writer: BufWriter<UnixStream>,
    sequence: u64,
    usable: bool,
    cluster: Cluster,
    position: Position,
}

impl Session {
    /// Initialize only after conditional creation of a new history.
    pub fn init(binary: &Path, root: &Path) -> Result<Self> {
        Self::init_with_limits(binary, root, StorageLimits::default())
    }

    pub fn init_with_limits(binary: &Path, root: &Path, limits: StorageLimits) -> Result<Self> {
        Self::spawn(binary, root, None, limits, None)
    }

    /// Open only a private reconstruction of the complete authoritative prefix.
    pub fn recover(
        binary: &Path,
        root: &Path,
        cluster: &Cluster,
        expected: Position,
    ) -> Result<Self> {
        Self::recover_with_limits(binary, root, cluster, expected, StorageLimits::default())
    }

    pub fn recover_with_limits(
        binary: &Path,
        root: &Path,
        cluster: &Cluster,
        expected: Position,
        limits: StorageLimits,
    ) -> Result<Self> {
        Self::spawn(binary, root, Some((cluster, expected)), limits, None)
    }

    pub fn recover_paged(
        binary: &Path,
        root: &Path,
        cluster: &Cluster,
        expected: Position,
        limits: StorageLimits,
        pager: LoadPage,
    ) -> Result<Self> {
        Self::spawn(binary, root, Some((cluster, expected)), limits, Some(pager))
    }

    pub fn is_paged(&self) -> bool {
        self.pager.is_some()
    }

    fn spawn(
        binary: &Path,
        root: &Path,
        expected: Option<(&Cluster, Position)>,
        limits: StorageLimits,
        pager: Option<LoadPage>,
    ) -> Result<Self> {
        limits.validate()?;
        ensure!(
            binary.is_absolute() && root.is_absolute(),
            "PGlite requires absolute private paths"
        );
        let (host, peer) = UnixStream::pair()?;
        host.set_read_timeout(Some(Duration::from_secs(120)))?;
        host.set_write_timeout(Some(Duration::from_secs(10)))?;
        let mut reader = BufReader::new(host.try_clone()?);
        let mut writer = BufWriter::new(host);
        let mut process = Spawn::new(binary);
        process
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .current_dir(root)
            .arg(if pager.is_some() {
                "lazy"
            } else if expected.is_some() {
                "open"
            } else {
                "init"
            })
            .arg(root);
        if let Some((cluster, _)) = expected {
            // The helper must reject physical incompatibility before it
            // starts PostgreSQL, even for a disposable reconstruction.
            process.arg(&cluster.build);
        }
        process.arg(serde_json::to_string(&limits)?);
        let mut child = process
            // Both directions use one private full-duplex socket. PostgreSQL
            // owns standard output for its standalone startup banner.
            .stdin(Stdio::from(OwnedFd::from(peer)))
            .stdout(Stdio::piped())
            .spawn()
            .context("start native cellar-pglite helper")?;
        let greeting = (|| {
            let Reply {
                sequence: 0,
                result:
                    Outcome::Ready {
                        protocol: PROTOCOL,
                        cluster,
                        position,
                    },
            } = read_reply(&mut reader, &mut writer, pager.as_ref())?
            else {
                bail!("incompatible PGlite helper handshake")
            };
            if let Some((identity, cut)) = expected {
                ensure!(
                    &cluster == identity
                        && position.ticket == cut.ticket
                        && position.flushed >= cut.flushed,
                    "PostgreSQL did not recover the requested history and ticket"
                );
            } else {
                ensure!(
                    position.ticket == 0,
                    "new PGlite cluster has an existing history"
                );
            }
            reader
                .get_ref()
                .set_read_timeout(Some(Duration::from_secs(15)))?;
            Ok((cluster, position))
        })();
        let (cluster, position) = match greeting {
            Ok(v) => v,
            Err(error) => {
                terminate(&mut child);
                return Err(error);
            }
        };
        Ok(Self {
            child,
            pager,
            reader,
            writer,
            sequence: 0,
            usable: true,
            cluster,
            position,
        })
    }

    /// Probe an idle backend without issuing SQL or touching its slot.
    pub fn check_alive(&mut self) -> Result<()> {
        ensure!(self.usable, "PGlite session fenced");
        if let Some(status) = self.child.try_wait()? {
            self.usable = false;
            bail!("PGlite backend exited ({status})");
        }
        Ok(())
    }

    pub fn cluster(&self) -> &Cluster {
        &self.cluster
    }

    pub fn position(&self) -> Position {
        self.position
    }

    /// Any lost reply or inconsistent boundary poisons the connection.
    /// Callers must fence the activation, never retry a dispatched mutation.
    pub fn call(&mut self, command: Command) -> Result<Outcome> {
        ensure!(self.usable, "PGlite session fenced");
        if self.pager.is_some() {
            ensure!(
                matches!(&command,Command::Query(q) if q.read_only)
                    || matches!(
                        &command,
                        Command::Migrations | Command::Materialize | Command::Shutdown
                    ),
                "PostgreSQL mutation requires a materialized base"
            );
        }
        self.usable = false;
        self.sequence = self
            .sequence
            .checked_add(1)
            .context("PGlite request sequence exhausted")?;
        let write = matches!(&command, Command::Script { .. })
            || matches!(&command,Command::Query(q) if !q.read_only);
        // A full checkpoint can spend much longer in the kernel than an
        // application statement, especially after a bulk load. Keep the
        // ordinary request timeout independent of maintenance.
        let maintenance = matches!(
            command,
            Command::Checkpoint | Command::StartBackup | Command::FinishBackup | Command::Shutdown
        );
        if maintenance {
            self.reader
                .get_ref()
                .set_read_timeout(Some(Duration::from_secs(120)))?;
        }
        let request = Request {
            sequence: self.sequence,
            command,
        };
        send(&mut self.writer, &request)?;
        let reply: Reply = read_reply(&mut self.reader, &mut self.writer, self.pager.as_ref())
            .context("PGlite lost reply, commit outcome unknown")?;
        // A terminal reply can race the backend closing its socket.
        // There is no next request whose timeout needs to be restored.
        if maintenance && !matches!(request.command, Command::Shutdown) {
            self.reader
                .get_ref()
                .set_read_timeout(Some(Duration::from_secs(15)))?;
        }
        ensure!(reply.sequence == self.sequence, "mismatched PGlite reply");
        match (&request.command, &reply.result) {
            (Command::Query(_) | Command::Script { .. }, Outcome::Applied { position, .. }) => {
                let prev = self.position;
                ensure!(
                    position.ticket
                        == prev
                            .ticket
                            .checked_add(u64::from(write))
                            .context("ticket exhausted")?
                        && position.flushed >= prev.flushed
                        && (!write || position.flushed > prev.flushed),
                    "inconsistent PGlite transaction boundary"
                );
                self.position = *position;
            }
            (Command::FinishBackup, Outcome::BackupFinished { position, .. }) => {
                ensure!(
                    position.ticket == self.position.ticket
                        && position.flushed >= self.position.flushed,
                    "invalid backup boundary"
                );
                self.position = *position;
            }
            (Command::Advance { through }, Outcome::Advanced { through: actual }) => {
                ensure!(
                    actual == through,
                    "PGlite retention did not reach the requested boundary"
                );
            }
            (Command::Query(_) | Command::Script { .. }, Outcome::Refused { rebuild, .. }) => {
                self.usable = !*rebuild;
                return Ok(reply.result);
            }
            (
                Command::FlushBuffers { pages, .. },
                Outcome::Flushed {
                    pages: done,
                    remaining,
                },
            ) => {
                ensure!(
                    done <= pages && *remaining <= 2048,
                    "invalid PostgreSQL flush result"
                );
            }
            (Command::Materialize, Outcome::Materialized) if self.pager.is_some() => {
                self.pager = None;
            }
            (Command::Migrations, Outcome::History(_))
            | (Command::StartBackup, Outcome::BackupStarted { .. })
            | (Command::Checkpoint, Outcome::Checkpointed) => {}
            (Command::Shutdown, Outcome::Closed) => return Ok(Outcome::Closed),
            _ => bail!("unexpected PGlite response"),
        }
        self.usable = true;
        Ok(reply.result)
    }
}

fn terminate(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

impl Drop for Session {
    fn drop(&mut self) {
        terminate(&mut self.child);
    }
}
