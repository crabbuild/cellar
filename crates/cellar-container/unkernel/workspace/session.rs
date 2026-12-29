// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! An activation may keep a private VM between requests. Each operation
//! needs fresh event authority. No handle owns a Context or a durable grant.
use super::{Base, Job, JobGuest, Sandbox, Workspace, WorkspaceFenced};
use crate::{
    unkernel::{wasm, CommandTimeout, Run},
    Validation,
};
use anyhow::{ensure, Context as _, Result};
use cellar::{asyncrt, sdk::Context};
use std::{
    future::Future,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{OwnedSemaphorePermit, Semaphore},
};

const HANDLES: usize = 8;
const CHUNK: usize = 64 * 1024;

struct Live {
    workspace: Workspace,
    guest: Arc<JobGuest>,
    base: Option<Arc<Base>>,
    slots: Arc<Semaphore>,
    timeout: Duration,
}

// Dropping a pending operation can leave an unknown amount of input
// consumed. Never reuse its VM or commit an ambiguous partial operation.
struct Attempt<'a>(Option<&'a Run>);

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if let Some(run) = self.0.take() {
            run.cancel();
        }
    }
}

impl Live {
    fn run(&self) -> Result<&Run> {
        self.guest
            .run
            .get()
            .map(Arc::as_ref)
            .context(WorkspaceFenced)
    }

    async fn checked<T>(&self, ctx: &Context, op: impl Future<Output = Result<T>>) -> Result<T> {
        let run = self.run()?;
        let mut attempt = Attempt(Some(run));
        ensure!(run.running(), WorkspaceFenced);
        self.workspace.storage(ctx)?;
        ctx.container_provider_authority()?
            .before_effect(ctx)
            .await?;
        self.workspace.storage(ctx)?;
        run.wasm()?.check_cpu()?;
        let result = asyncrt::timeout(self.timeout, op)
            .await
            .context(CommandTimeout)??;
        self.workspace.storage(ctx)?;
        ensure!(run.running(), WorkspaceFenced);
        run.wasm()?.check_cpu()?;
        attempt.0 = None;
        Ok(result)
    }
}

/// A private, offline Linux session. Store on the owning activation. Dropping
/// it discards uncommitted work. Commit consumes the session and requires all
/// processes to have exited and all TCP handles to have been closed.
pub struct ManagedSession(Arc<Live>, Retire);

struct Retire(Weak<Run>);

impl Drop for Retire {
    fn drop(&mut self) {
        if let Some(run) = self.0.upgrade() {
            run.cancel();
        }
    }
}

impl Sandbox<'_> {
    /// Start an offline session with an operation deadline. The provider's
    /// absolute guest lifetime still applies across calls and idle periods.
    pub async fn session(self, timeout: Duration) -> Result<ManagedSession> {
        ensure!(
            !timeout.is_zero() && timeout <= Duration::from_secs(3600),
            Validation
        );
        let ctx = self.context;
        let mut workspace = self.workspace;
        let db = workspace.storage(ctx)?;
        ctx.container_provider_authority()?
            .before_effect(ctx)
            .await?;
        let (guest, base) = workspace.acquire(ctx, &db).await?;
        workspace.session(ctx, &guest).await?;
        workspace.storage(ctx)?;
        let retire = Retire(Arc::downgrade(guest.run.get().context(WorkspaceFenced)?));
        Ok(ManagedSession(
            Arc::new(Live {
                workspace,
                guest,
                base,
                timeout,
                slots: Arc::new(Semaphore::new(HANDLES)),
            }),
            retire,
        ))
    }
}

impl ManagedSession {
    /// Launch an argv with separate binary pipes. Drain stdout and stderr
    /// concurrently for commands which may fill either bounded pipe.
    pub async fn spawn(
        &self,
        ctx: &Context,
        argv: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<GuestProcess> {
        self.launch(ctx, Job::new(argv), None).await
    }

    /// Attach stdin and merged stdout/stderr to a guest xterm PTY. Window
    /// dimensions are in character cells. Read the terminal through stdout.
    pub async fn terminal(
        &self,
        ctx: &Context,
        argv: impl IntoIterator<Item = impl Into<String>>,
        rows: u16,
        cols: u16,
    ) -> Result<GuestProcess> {
        ensure!(rows != 0 && cols != 0, Validation);
        self.launch(ctx, Job::new(argv), Some((rows, cols))).await
    }

    async fn launch(
        &self,
        ctx: &Context,
        job: Job,
        terminal: Option<(u16, u16)>,
    ) -> Result<GuestProcess> {
        let mut command = job.prepare()?;
        if let Some((rows, cols)) = terminal {
            command["options"]["pty"] = serde_json::json!({"rows":rows, "cols":cols});
        }
        let slot = self
            .0
            .slots
            .clone()
            .try_acquire_owned()
            .context("session handle limit")?;
        let vm = self.0.run()?.wasm()?;
        let process = self
            .0
            .checked(ctx, vm.open_process(&command["options"]))
            .await?;
        Ok(GuestProcess {
            owner: Arc::downgrade(&self.0),
            process,
            _slot: slot,
            waited: false,
        })
    }

    /// The readiness handshake becomes the data connection. No host port
    /// is opened and no guest address other than loopback can be supplied.
    pub async fn connect_tcp(&self, ctx: &Context, port: u16) -> Result<GuestTcp> {
        ensure!(port != 0, Validation);
        let slot = self
            .0
            .slots
            .clone()
            .try_acquire_owned()
            .context("session handle limit")?;
        let stream = self
            .0
            .checked(ctx, self.0.run()?.wasm()?.open_tcp(port))
            .await?;
        Ok(GuestTcp {
            owner: Arc::downgrade(&self.0),
            stream,
            _slot: slot,
            closed: false,
        })
    }

    /// Check whether all handles have been released. The kernel must also
    /// acknowledge a quiescent checkpoint before publication.
    pub fn quiescent(&self) -> bool {
        self.0.slots.available_permits() == HANDLES
    }

    /// Snapshot this offline VM into a new durable workspace without committing
    /// or stopping the parent. A detached Linux task can continue independently
    /// in each machine. Finish all host pipes and TCP handles before capture.
    /// This also copies secrets and user-space random state. Only fork trusted
    /// workloads. Inspect the destination after a lost acknowledgment.
    pub async fn fork_live(&mut self, ctx: &Context, name: &str) -> Result<Workspace> {
        super::super::volume::validate(name)?;
        ensure!(self.quiescent(), "live process or TCP handle");
        let live = &self.0;
        let source = &live.workspace;
        let commit = live
            .checked(ctx, source.capture(ctx, &live.guest, live.base.clone()))
            .await?;
        // Revalidate after encoding. The source remains private and its
        // committed generation stays untouched, even for a brand new session.
        let authority = ctx.container_provider_authority()?;
        authority.before_effect(ctx).await?;
        let db = source.storage(ctx)?;
        let head = source.head.fork_capture(&db, name, &commit)?;
        db.sync().await?;
        authority.check(ctx)?;
        head.check(&db)?;
        if let Some(g) = &source.provider.host.config.governor {
            let mut metrics = g.metrics.lock().unwrap();
            metrics.forks = metrics.forks.saturating_add(1);
        }
        Ok(Workspace {
            provider: source.provider.clone(),
            identity: source.identity.clone(),
            domain: source.domain.clone(),
            head,
            warm: None,
            stats: Some(commit.stats),
            base: Arc::downgrade(&commit.base),
        })
    }

    /// Publish once. Failure consumes the private guest. After a lost
    /// acknowledgement, inspect the durable head before starting more work.
    pub async fn commit(self, ctx: &Context) -> Result<Workspace> {
        ensure!(self.quiescent(), "live process or TCP handle");
        let _retire = self.1;
        let Live {
            mut workspace,
            guest,
            base,
            timeout,
            ..
        } = Arc::try_unwrap(self.0).map_err(|_| WorkspaceFenced)?;
        let authority = ctx.container_provider_authority()?;
        workspace.storage(ctx)?;
        authority.before_effect(ctx).await?;
        let captured = asyncrt::timeout(timeout, workspace.capture(ctx, &guest, base)).await;
        Workspace::stop(&guest).await?;
        let commit = captured.context(CommandTimeout)??;
        let db = workspace.storage(ctx)?;
        workspace.head.publish(&db, &commit)?;
        db.sync().await?;
        authority.check(ctx)?;
        workspace.acknowledge(&commit);
        workspace.storage(ctx)?;
        Ok(workspace)
    }

    /// Discard all changes and join the guest.
    pub async fn abort(self) -> Result<()> {
        Workspace::stop(&self.0.guest).await
    }
}

/// A process bound to one activation and VM. Dropping without waiting
/// invalidates the entire attempt. Signals are HUP, INT, KILL or TERM.
pub struct GuestProcess {
    owner: Weak<Live>,
    process: wasm::Process,
    _slot: OwnedSemaphorePermit,
    waited: bool,
}

impl GuestProcess {
    /// A PTY uses the guest line discipline. Closing stdin sends EOT.
    pub fn is_terminal(&self) -> bool {
        self.process.tty
    }

    /// Set the live window size. Only valid for a terminal process.
    pub async fn resize(&self, ctx: &Context, rows: u16, cols: u16) -> Result<()> {
        ensure!(self.is_terminal() && rows != 0 && cols != 0, Validation);
        let size = serde_json::json!({"rows":rows,"cols":cols});
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.resize(&size))
            .await
    }

    pub async fn write_stdin(&self, ctx: &Context, data: &[u8]) -> Result<()> {
        ensure!(data.len() <= CHUNK, Validation);
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.write(data))
            .await
    }

    pub async fn close_stdin(&self, ctx: &Context) -> Result<()> {
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.close())
            .await
    }

    /// Empty indicates EOF.
    pub async fn stdout(&self, ctx: &Context) -> Result<Vec<u8>> {
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.read(false, CHUNK))
            .await
    }

    /// Empty indicates EOF.
    pub async fn stderr(&self, ctx: &Context) -> Result<Vec<u8>> {
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.read(true, CHUNK))
            .await
    }

    pub async fn signal(&self, ctx: &Context, signal: u64) -> Result<()> {
        ensure!(matches!(signal, 1 | 2 | 9 | 15), Validation);
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.signal(signal))
            .await
    }

    pub async fn wait(mut self, ctx: &Context) -> Result<i64> {
        let code = self
            .owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.wait())
            .await?;
        self.waited = true;
        Ok(code)
    }
}

impl Drop for GuestProcess {
    fn drop(&mut self) {
        if !self.waited {
            if let Some(live) = self.owner.upgrade() {
                if let Ok(run) = live.run() {
                    run.cancel();
                }
            }
        }
    }
}

/// A persistent, binary guest connection. Each operation is capped at
/// 64 KiB. An interrupted write invalidates the owning session.
pub struct GuestTcp {
    owner: Weak<Live>,
    stream: wasm::TcpStream,
    _slot: OwnedSemaphorePermit,
    closed: bool,
}

impl GuestTcp {
    pub async fn write_all(&mut self, ctx: &Context, data: &[u8]) -> Result<()> {
        ensure!(!self.closed && data.len() <= CHUNK, Validation);
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, async {
                self.stream.write_all(data).await?;
                Ok(())
            })
            .await
    }

    pub async fn read_chunk(&mut self, ctx: &Context) -> Result<Vec<u8>> {
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, async {
                let mut bytes = vec![0; CHUNK];
                let n = AsyncReadExt::read(&mut self.stream, &mut bytes).await?;
                bytes.truncate(n);
                Ok(bytes)
            })
            .await
    }

    pub async fn shutdown_write(&mut self, ctx: &Context) -> Result<()> {
        ensure!(!self.closed, Validation);
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.stream.end_write())
            .await?;
        self.closed = true;
        Ok(())
    }

    pub fn close(self) {}
}
