// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An activation may keep a private VM between requests. Each operation
//! needs fresh event authority. No handle owns a Context or a durable grant.
use super::{Base, Job, JobGuest, Sandbox, Terminal, WindowSize, Workspace, WorkspaceFenced};
use crate::{
    unkernel::{wasm, CommandTimeout, Run, MAX_BYTES},
    Validation,
};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    asyncrt,
    sdk::{containers::FilePath, Context},
};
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
    files: wasm::SessionFiles,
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
/// processes to have exited and all console and TCP handles to have been closed.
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
                files: wasm::SessionFiles::default(),
            }),
            retire,
        ))
    }
}

impl super::Config {
    /// Permit input and resize on the system console of native sessions.
    /// The base image runs a privileged Linux shell there. Enable only
    /// for callers trusted to control the entire guest.
    pub fn allow_interactive_console(mut self) -> Result<Self> {
        ensure!(self.runtime.image().is_some(), Validation);
        self.interactive_console = true;
        Ok(self)
    }
}

impl ManagedSession {
    async fn shared_file(
        &self,
        ctx: &Context,
        file: impl FnOnce() -> Result<wasm::SharedFile>,
    ) -> Result<Vec<u8>> {
        let _slot = self.0.slots.try_acquire().context("session handle limit")?;
        let vm = self.0.run()?.wasm()?;
        vm.require_shared_files()?;
        let file = file()?;
        self.0.checked(ctx, vm.shared_file(file)).await
    }

    /// Exclusively create a zero-filled Linux /dev/shm file, mode 0600.
    /// Requires Image::with_shared_files. Supply a single name and a size
    /// up to 16 MiB. A guest error or interrupted call retires the session.
    pub async fn create_shared_file(&self, ctx: &Context, name: &str, size: usize) -> Result<()> {
        self.shared_file(ctx, || wasm::SharedFile::create(name, size))
            .await?;
        Ok(())
    }

    /// Copy an exact range from a named /dev/shm file. Each call reopens
    /// the file, copies at most 1 MiB, and releases the kernel's page pins.
    /// Coordinate writers in the guest to avoid reading concurrent changes.
    pub async fn read_shared_file_at(
        &self,
        ctx: &Context,
        name: &str,
        offset: usize,
        len: usize,
    ) -> Result<Vec<u8>> {
        self.shared_file(ctx, || wasm::SharedFile::read(name, offset, len))
            .await
    }

    /// Replace up to 1 MiB in an existing /dev/shm file without resizing it.
    /// The guest sees the bytes before commit. Synchronize concurrent access
    /// in the application. Only a committed session persists these writes.
    pub async fn write_shared_file_at(
        &self,
        ctx: &Context,
        name: &str,
        offset: usize,
        data: &[u8],
    ) -> Result<()> {
        self.shared_file(ctx, || wasm::SharedFile::write(name, offset, data))
            .await?;
        Ok(())
    }

    /// Write up to 1 MiB in the private guest with mode 0600. The parent
    /// directory must exist. Only commit publishes the session's changes.
    /// A failed or interrupted transfer retires the session.
    pub async fn write_file(&self, ctx: &Context, path: &str, bytes: &[u8]) -> Result<()> {
        ensure!(path != "/" && bytes.len() <= MAX_BYTES, Validation);
        let path = FilePath::new(path).context(Validation)?;
        let _slot = self.0.slots.try_acquire().context("session handle limit")?;
        let vm = self.0.run()?.wasm()?;
        self.0
            .checked(ctx, self.0.files.write(vm, path.as_str(), bytes))
            .await
    }

    /// Read a regular file without publishing a generation. The maximum is
    /// 1 MiB. A failed transfer, including output overflow, retires the session.
    pub async fn read_file(&self, ctx: &Context, path: &str, max_bytes: usize) -> Result<Vec<u8>> {
        ensure!(max_bytes <= MAX_BYTES, Validation);
        let path = FilePath::new(path).context(Validation)?;
        let _slot = self.0.slots.try_acquire().context("session handle limit")?;
        let vm = self.0.run()?.wasm()?;
        self.0
            .checked(ctx, self.0.files.read(vm, path.as_str(), max_bytes))
            .await
    }

    /// Attach the Linux console. Only one attachment may be active per VM.
    /// Drop the tap before publishing or forking this session.
    pub async fn console(&self, ctx: &Context) -> Result<GuestConsole> {
        let slot = self
            .0
            .slots
            .clone()
            .try_acquire_owned()
            .context("session handle limit")?;
        let vm = self.0.run()?.wasm()?;
        // An occupied tap is a local conflict, not an ambiguous guest operation.
        let subscription = self
            .0
            .checked(ctx, async { Ok(vm.observe_console()) })
            .await??;
        Ok(GuestConsole {
            owner: Arc::downgrade(&self.0),
            subscription,
            _slot: slot,
        })
    }

    /// Run argv on a resizable pseudoterminal. Read merged binary output
    /// through stdout and wait for exit before committing. No implicit shell.
    pub async fn terminal_with(
        &self,
        ctx: &Context,
        argv: impl IntoIterator<Item = impl Into<String>>,
        terminal: Terminal,
    ) -> Result<GuestProcess> {
        self.launch(ctx, Job::new(argv), Some(terminal)).await
    }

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
        self.terminal_with(
            ctx,
            argv,
            Terminal::new(WindowSize::new(cols, rows)?).term("xterm")?,
        )
        .await
    }

    async fn launch(
        &self,
        ctx: &Context,
        job: Job,
        terminal: Option<Terminal>,
    ) -> Result<GuestProcess> {
        let mut command = job.prepare()?;
        if let Some(terminal) = terminal {
            command["options"]["pty"] = terminal.value();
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
            terminal_tail: tokio::sync::Mutex::default(),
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

    /// Check whether all handles, including console taps, have been released. The kernel must also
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
        ensure!(self.quiescent(), "live process, console or TCP handle");
        let live = &self.0;
        let source = &live.workspace;
        let commit = live
            .checked(ctx, async {
                live.files.close().await?;
                source.capture(ctx, &live.guest, live.base.clone()).await
            })
            .await?;
        // Revalidate after encoding. The source remains private and its
        // committed generation stays untouched, even for a brand new session.
        let authority = ctx.container_provider_authority()?;
        authority.before_effect(ctx).await?;
        let db = source.storage(ctx)?;
        let start = asyncrt::instant();
        let head = source.head.fork_capture(&db, name, &commit)?;
        let publication = commit.sync(&db, start).await?;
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
            publication: Some(publication),
            base: Arc::downgrade(&commit.base),
        })
    }

    /// Publish once. Failure consumes the private guest. After a lost
    /// acknowledgement, inspect the durable head before starting more work.
    pub async fn commit(self, ctx: &Context) -> Result<Workspace> {
        ensure!(self.quiescent(), "live process, console or TCP handle");
        let _retire = self.1;
        let Live {
            mut workspace,
            guest,
            base,
            files,
            timeout,
            ..
        } = Arc::try_unwrap(self.0).map_err(|_| WorkspaceFenced)?;
        let authority = ctx.container_provider_authority()?;
        workspace.storage(ctx)?;
        authority.before_effect(ctx).await?;
        if !guest.run.get().is_some_and(|run| run.running()) {
            Workspace::stop(&guest).await?;
            return Err(WorkspaceFenced.into());
        }
        let captured = asyncrt::timeout(timeout, async {
            files.close().await?;
            workspace.capture(ctx, &guest, base).await
        })
        .await;
        Workspace::stop(&guest).await?;
        let commit = captured.context(CommandTimeout)??;
        let db = workspace.storage(ctx)?;
        let start = asyncrt::instant();
        workspace.head.publish(&db, &commit)?;
        let publication = commit.sync(&db, start).await?;
        authority.check(ctx)?;
        workspace.acknowledge(&commit, publication);
        workspace.storage(ctx)?;
        Ok(workspace)
    }

    /// Discard all changes and join the guest.
    pub async fn abort(self) -> Result<()> {
        Workspace::stop(&self.0.guest).await
    }
}

/// A console bound to one VM and activation. Console data
/// may include sensitive kernel diagnostics. Never log it automatically.
pub struct GuestConsole {
    owner: Weak<Live>,
    subscription: wasm::Subscription,
    _slot: OwnedSemaphorePermit,
}

impl GuestConsole {
    fn interactive(&self) -> Result<Arc<Live>> {
        let live = self.owner.upgrade().context(WorkspaceFenced)?;
        ensure!(
            live.workspace.provider.host.config.interactive_console,
            "interactive console disabled"
        );
        Ok(live)
    }

    /// Queue an entire input chunk for Linux's system console. The queue
    /// holds 4096 bytes and rejects overflow without consuming a prefix.
    /// Linux may echo input. Dropping the attachment discards only bytes
    /// still in the host queue.
    pub async fn write_input(&self, ctx: &Context, bytes: &[u8]) -> Result<()> {
        self.interactive()?
            .checked(ctx, async { Ok(self.subscription.enqueue(bytes)) })
            .await?
    }

    /// Set the system console geometry in character cells. The default
    /// geometry is 24 rows by 80 columns when detached.
    pub async fn resize(&self, ctx: &Context, rows: u16, cols: u16) -> Result<()> {
        ensure!(rows != 0 && cols != 0, Validation);
        self.interactive()?
            .checked(ctx, async {
                self.subscription.resize(rows, cols);
                Ok(())
            })
            .await
    }

    /// Wait for output under the session deadline and return the current
    /// tail and loss count. As with process reads, cancellation or timeout
    /// discards this attempt. Use `read` for a nonblocking poll.
    pub async fn next_output(&self, ctx: &Context) -> Result<(Vec<u8>, u64)> {
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, async { Ok(self.subscription.next_output().await) })
            .await
    }

    /// Drain up to the last 64 KiB and the number of older bytes discarded
    /// since the preceding read. Empty means no new data. Never waits for I/O.
    pub async fn read(&self, ctx: &Context) -> Result<(Vec<u8>, u64)> {
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, async { Ok(self.subscription.take()) })
            .await
    }
}

/// A process bound to one activation and VM. Dropping without waiting
/// invalidates the entire attempt.
pub struct GuestProcess {
    owner: Weak<Live>,
    process: wasm::Process,
    _slot: OwnedSemaphorePermit,
    waited: bool,
    terminal_tail: tokio::sync::Mutex<bytes::Bytes>,
}

impl GuestProcess {
    /// Report whether the process uses a terminal with merged output.
    pub fn is_terminal(&self) -> bool {
        self.process.tty
    }

    /// Set the live window size in character cells.
    pub async fn resize(&self, ctx: &Context, rows: u16, cols: u16) -> Result<()> {
        self.resize_window(ctx, WindowSize::new(cols, rows)?).await
    }

    /// Deliver a new window size to a PTY. Pipe processes reject this call.
    pub async fn resize_window(&self, ctx: &Context, size: WindowSize) -> Result<()> {
        ensure!(self.is_terminal(), Validation);
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.resize(&size.value()))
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

    /// On a terminal this sends Ctrl-D. Its interpretation depends on the
    /// guest's line discipline. A pipe receives an ordinary half-close.
    pub async fn close_stdin(&self, ctx: &Context) -> Result<()> {
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.close())
            .await
    }

    /// Empty indicates EOF.
    pub async fn stdout(&self, ctx: &Context) -> Result<Vec<u8>> {
        if self.is_terminal() {
            return self.read_terminal(ctx, CHUNK).await;
        }
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.read(false, CHUNK))
            .await
    }

    /// Read up to 64 KiB of merged PTY output. Return as soon as one
    /// frame is available. Smaller reads preserve the remainder for either
    /// this method or `stdout`. An empty result indicates EOF.
    pub async fn read_terminal(&self, ctx: &Context, max_bytes: usize) -> Result<Vec<u8>> {
        ensure!(
            self.is_terminal() && (1..=CHUNK).contains(&max_bytes),
            Validation
        );
        Ok(self.terminal_bytes(ctx, max_bytes).await?.into())
    }

    /// Read a merged PTY frame into a reusable, nonempty buffer of at most
    /// 64 KiB. A short buffer preserves the remaining bytes. Zero means EOF.
    pub async fn read_terminal_into(&self, ctx: &Context, buf: &mut [u8]) -> Result<usize> {
        ensure!(
            self.is_terminal() && (1..=CHUNK).contains(&buf.len()),
            Validation
        );
        let bytes = self.terminal_bytes(ctx, buf.len()).await?;
        buf[..bytes.len()].copy_from_slice(&bytes);
        Ok(bytes.len())
    }

    async fn terminal_bytes(&self, ctx: &Context, max_bytes: usize) -> Result<bytes::Bytes> {
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, async {
                let mut tail = self.terminal_tail.lock().await;
                if tail.is_empty() {
                    *tail = self.process.read(false, CHUNK).await?.into();
                }
                let take = tail.len().min(max_bytes);
                Ok(tail.split_to(take))
            })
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

    /// Queue a signal by its Linux number (1–15 or 17–31). These are
    /// guest numbers even when the host runs macOS. Delivery to kwtty
    /// does not imply that the process handled the signal.
    pub async fn signal(&self, ctx: &Context, signal: u64) -> Result<()> {
        let name = super::terminal::signal_name(signal).ok_or(Validation)?;
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, self.process.send_signal(name))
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

    /// Read a fixed-size binary record under one session deadline, leaving
    /// following records on the stream. Premature EOF fails the session.
    pub async fn read_exact(&mut self, ctx: &Context, length: usize) -> Result<Vec<u8>> {
        ensure!((1..=CHUNK).contains(&length), Validation);
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, async {
                let mut bytes = vec![0; length];
                self.stream.read_exact(&mut bytes).await?;
                Ok(bytes)
            })
            .await
    }

    pub async fn read_chunk(&mut self, ctx: &Context) -> Result<Vec<u8>> {
        let mut bytes = vec![0; CHUNK];
        let n = self.read_into(ctx, &mut bytes).await?;
        bytes.truncate(n);
        Ok(bytes)
    }

    /// Read into a reusable buffer of 1–65536 bytes. Zero means peer EOF.
    pub async fn read_into(&mut self, ctx: &Context, buf: &mut [u8]) -> Result<usize> {
        ensure!((1..=CHUNK).contains(&buf.len()), Validation);
        self.owner
            .upgrade()
            .context(WorkspaceFenced)?
            .checked(ctx, async {
                Ok(AsyncReadExt::read(&mut self.stream, buf).await?)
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
