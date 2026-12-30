// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Provider-owned process sessions. A session's custody task alone reads its
//! output, writes its stdin and applies its controls, so closing and joining
//! that task ends every effect of the session. Output stays in bounded
//! positional windows; controls are sequenced and applied at most once.
use super::super::protocol::{Answer, Control, OutputStream, Refusal, SessionCall, SessionResult};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::{
    asyncrt::{ExecutionDomain, TaskHandle},
    sdk::{
        containers::{ExecutionClaim, ExecutionControllerFailure},
        HandlerFuture,
    },
};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf},
    sync::{mpsc, Notify},
};
use tokio_util::sync::CancellationToken;

const CHUNK: usize = 64 * 1024;
/// Engine polls for an exit whose streams a detached child may hold open.
const EXIT_POLL_MS: u64 = 250;
const LEASE_MS: u64 = 90_000;
const RELAY_JOIN_MS: u64 = 3_000;

pub(super) enum Custody {
    Invocation(u64),
    InvocationRelay(u64),
    Leased {
        token: [u8; 32],
        expires: AtomicU64,
        lifetime_ms: u64,
    },
}

impl Custody {
    pub fn leased(token: [u8; 32]) -> Self {
        // End byte custody early enough to join the original relay within
        // the same inactivity window. A renewal refreshes both budgets.
        Self::leased_with_lifetime(token, LEASE_MS - RELAY_JOIN_MS)
    }

    fn leased_with_lifetime(token: [u8; 32], lifetime_ms: u64) -> Self {
        Self::Leased {
            token,
            expires: AtomicU64::new(cellule::asyncrt::mono_ms().saturating_add(lifetime_ms)),
            lifetime_ms,
        }
    }

    fn deadline(&self) -> u64 {
        match self {
            Self::Invocation(deadline) | Self::InvocationRelay(deadline) => *deadline,
            Self::Leased { expires, .. } => expires.load(Ordering::Acquire),
        }
    }

    fn is_leased(&self) -> bool {
        matches!(self, Self::Leased { .. })
    }

    fn is_relay(&self) -> bool {
        !matches!(self, Self::Invocation(_))
    }

    fn expire(&self) -> bool {
        let now = cellule::asyncrt::mono_ms();
        match self {
            Self::Invocation(deadline) | Self::InvocationRelay(deadline) => now >= *deadline,
            Self::Leased { expires, .. } => expires
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |deadline| {
                    (now >= deadline).then_some(0)
                })
                .is_ok(),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Scope<'a> {
    All,
    Binding(&'a str),
    Invocations(&'a str),
}

/// Engine observations and effects for one exec process. Implementations
/// recheck the provider fence before every effect.
pub(super) trait Process: Send + Sync {
    /// The exit status, or None while the process runs.
    fn exit(&self) -> HandlerFuture<Option<i64>>;

    fn resize(&self, cols: u16, rows: u16) -> HandlerFuture<()>;

    /// Signal the verified PID; a process that already exited is a no-op.
    fn signal(&self, pid: u32, signal: u32) -> HandlerFuture<()>;

    /// Stop the privately identified relay if closing its Engine stream
    /// leaves it waiting on the peer.
    fn close_relay(&self) -> HandlerFuture<()> {
        Box::pin(async { Ok(()) })
    }
}

/// Verify physical exit before acknowledging cleanup or admitting a new term.
pub(super) async fn join_relay(process: &dyn Process) -> Result<()> {
    cellule::asyncrt::timeout(Duration::from_millis(RELAY_JOIN_MS), async {
        if process.exit().await?.is_none() {
            process.close_relay().await?;
        }
        while process.exit().await?.is_none() {
            cellule::asyncrt::sleep(Duration::from_millis(EXIT_POLL_MS)).await;
        }
        Ok(())
    })
    .await
    .map_err(|_| anyhow::anyhow!("relay process did not exit"))?
}

/// Every binding's live sessions, bounded by the provider's declared limit.
pub(super) struct Sessions {
    max: usize,
    window: usize,
    table: Mutex<BTreeMap<String, Entry>>,
}

#[derive(Default)]
struct Entry {
    reserved: usize,
    sessions: BTreeMap<[u8; 16], Arc<Session>>,
}

/// One binding's charge for a live session. Taken before the opening is
/// journaled, so exhausted capacity refuses before any provider effect.
pub(super) struct Reservation {
    sessions: std::sync::Weak<Sessions>,
    key: String,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let Some(sessions) = self.sessions.upgrade() else {
            return;
        };
        let Ok(mut table) = sessions.table.lock() else {
            return;
        };
        if let Some(entry) = table.get_mut(&self.key) {
            entry.reserved = entry.reserved.saturating_sub(1);
            if entry.reserved == 0 && entry.sessions.is_empty() {
                table.remove(&self.key);
            }
        }
    }
}

/// What the opening learned before handing the stream to custody.
pub(super) struct Opened {
    pub claim: ExecutionClaim,
    pub key: String,
    pub opening: [u8; 16],
    pub pid: Option<u32>,
    pub terminal: bool,
    pub combined: bool,
    pub custody: Custody,
    /// Output the PID handshake read past its header line.
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

impl Sessions {
    pub fn new(max: usize, window: usize) -> Arc<Self> {
        Arc::new(Self {
            max,
            window,
            table: Mutex::new(BTreeMap::new()),
        })
    }

    pub fn reserve(self: &Arc<Self>, key: &str) -> Result<Reservation> {
        let mut table = self
            .table
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?;
        let entry = table.entry(key.to_owned()).or_default();
        let now = cellule::asyncrt::mono_ms();
        // Consumed sessions answer lost-reply retries until their deadline
        // but hold no stream and no charge. Keep cancelled entries for join.
        entry.sessions.retain(|_, session| {
            session.cancel.is_cancelled()
                || now < session.custody_policy.deadline()
                || session
                    .state()
                    .is_ok_and(|state| state.ended.is_none() || state.relay_unjoined)
        });
        ensure!(
            entry.reserved < self.max,
            ExecutionControllerFailure::Capacity
        );
        entry.reserved += 1;
        Ok(Reservation {
            sessions: Arc::downgrade(self),
            key: key.to_owned(),
        })
    }

    /// Start custody of an opened exec stream. The task is owned before the
    /// session becomes reachable, so a join can never miss it.
    pub async fn start<S>(
        self: &Arc<Self>,
        domain: &ExecutionDomain,
        reservation: Reservation,
        opened: Opened,
        process: Arc<dyn Process>,
        stream: S,
    ) -> Result<Arc<Session>>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        ensure!(
            reservation.key == opened.key
                && std::sync::Weak::ptr_eq(&reservation.sessions, &Arc::downgrade(self)),
            "session reservation belongs to another binding"
        );
        let (commands, receiver) = mpsc::channel(1);
        let session = Arc::new(Session {
            claim: opened.claim,
            key: opened.key,
            opening: opened.opening,
            pid: opened.pid,
            terminal: opened.terminal,
            combined: opened.combined,
            custody_policy: opened.custody,
            window: self.window,
            state: Mutex::new(State {
                stdout: Window::with(opened.stdout),
                stderr: Window::with(opened.stderr),
                next: 1,
                ..State::default()
            }),
            changed: Notify::new(),
            cancel: CancellationToken::new(),
            commands,
            process,
            custody: Mutex::new(None),
            reservation: Mutex::new(Some(reservation)),
        });
        let custody = domain.spawn(session.clone().custody(self.clone(), stream, receiver))?;
        *session
            .custody
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)? = Some(custody);
        let inserted = self
            .table
            .lock()
            .map_err(|_| anyhow::anyhow!(ExecutionControllerFailure::Unavailable))
            .and_then(|mut table| {
                let entry = table.entry(session.key.clone()).or_default();
                ensure!(
                    !entry.sessions.contains_key(&session.opening),
                    ExecutionControllerFailure::ConflictingRequest
                );
                entry.sessions.insert(session.opening, session.clone());
                Ok(())
            });
        if let Err(error) = inserted {
            session.join().await?;
            return Err(error);
        }
        Ok(session)
    }

    pub fn get(&self, key: &str, opening: &[u8; 16]) -> Result<Option<Arc<Session>>> {
        let table = self
            .table
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?;
        Ok(table
            .get(key)
            .and_then(|entry| entry.sessions.get(opening))
            .filter(|session| cellule::asyncrt::mono_ms() < session.custody_policy.deadline())
            .cloned())
    }

    fn remove(&self, session: &Arc<Session>) {
        if let Ok(mut table) = self.table.lock() {
            if let Some(entry) = table.get_mut(&session.key) {
                if entry
                    .sessions
                    .get(&session.opening)
                    .is_some_and(|current| Arc::ptr_eq(current, session))
                {
                    entry.sessions.remove(&session.opening);
                }
                if entry.reserved == 0 && entry.sessions.is_empty() {
                    table.remove(&session.key);
                }
            }
        }
    }

    fn matching(&self, scope: Scope<'_>, forget: bool) -> Result<Vec<Arc<Session>>> {
        let mut table = self
            .table
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?;
        let mut found = Vec::new();
        for (key, entry) in table.iter_mut() {
            let matches = |session: &Session| match scope {
                Scope::All => true,
                Scope::Binding(binding) => binding == key,
                Scope::Invocations(binding) => {
                    binding == key && !session.custody_policy.is_leased()
                }
            };
            if forget {
                found.extend(
                    entry
                        .sessions
                        .extract_if(.., |_, session| matches(session))
                        .map(|(_, session)| session),
                );
            } else {
                found.extend(
                    entry
                        .sessions
                        .values()
                        .filter(|session| matches(session))
                        .cloned(),
                );
            }
        }
        table.retain(|_, entry| entry.reserved != 0 || !entry.sessions.is_empty());
        Ok(found)
    }

    /// Refuse new calls on one binding's sessions, or all, and stop their
    /// custody. An interrupted control is answered as uncertain.
    pub fn close(&self, scope: Scope<'_>) -> Result<()> {
        for session in self.matching(scope, false)? {
            session.cancel.cancel();
        }
        Ok(())
    }

    /// Close, forget and join custody. Closing a session releases its Engine
    /// stream independently of the process that was using it.
    pub async fn join(&self, scope: Scope<'_>) -> Result<()> {
        let mut result = Ok(());
        for session in self.matching(scope, true)? {
            let joined = session.join().await.and_then(|()| {
                // A term-only fence cannot admit the successor with an old
                // relay still connected. A full fence also joins the namespace.
                ensure!(
                    !matches!(scope, Scope::Invocations(_)) || !session.state()?.relay_unjoined,
                    ExecutionControllerFailure::RecoveryPending
                );
                Ok(())
            });
            result = result.and(joined);
        }
        result
    }
}

#[derive(Default)]
struct Window {
    base: u64,
    bytes: VecDeque<u8>,
    eof: bool,
    failed: bool,
    drained: bool,
}

impl Window {
    fn with(prelude: Vec<u8>) -> Self {
        Self {
            bytes: prelude.into(),
            ..Self::default()
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Ended {
    /// Every byte read and the exit observed; retries are still answered.
    Consumed,
    /// Revoked, expired or shut down: further calls refuse.
    Closed,
}

#[derive(Default)]
struct State {
    stdout: Window,
    stderr: Window,
    ended: Option<Ended>,
    exit: Option<i64>,
    next: u64,
    pending: Option<(u64, [u8; 32])>,
    answered: Option<(u64, [u8; 32], Answer)>,
    relay_unjoined: bool,
}

impl State {
    fn window(&mut self, stream: OutputStream) -> &mut Window {
        match stream {
            OutputStream::Stdout => &mut self.stdout,
            OutputStream::Stderr => &mut self.stderr,
        }
    }

    fn consumed(&self) -> bool {
        self.stdout.drained && self.stderr.drained && self.exit.is_some()
    }

    fn answer(&mut self, sequence: u64, answer: Answer) {
        if let Some((pending, digest)) = self.pending.filter(|(pending, _)| *pending == sequence) {
            self.pending = None;
            self.answered = Some((pending, digest, answer));
        }
    }
}

enum Command {
    Write(Vec<u8>),
    CloseStdin,
    Close,
    Resize { cols: u16, rows: u16 },
    Signal(u32),
}

type Applying<S> = Pin<Box<dyn Future<Output = (Answer, Option<WriteHalf<S>>)> + Send>>;

struct Active<S> {
    sequence: u64,
    takes_stdin: bool,
    closes: bool,
    future: Applying<S>,
}

pub(super) struct Session {
    pub claim: ExecutionClaim,
    key: String,
    opening: [u8; 16],
    pid: Option<u32>,
    terminal: bool,
    combined: bool,
    custody_policy: Custody,
    window: usize,
    state: Mutex<State>,
    changed: Notify,
    cancel: CancellationToken,
    commands: mpsc::Sender<(u64, Command)>,
    process: Arc<dyn Process>,
    custody: Mutex<Option<TaskHandle<()>>>,
    reservation: Mutex<Option<Reservation>>,
}

impl Session {
    pub fn check_invocation(&self) -> Result<()> {
        ensure!(
            !self.custody_policy.is_leased(),
            ExecutionControllerFailure::StaleClaim
        );
        Ok(())
    }

    /// An expired lease cannot be revived, even if its custody task has yet
    /// to observe the deadline. Use a fresh monotonic observation on each CAS.
    pub fn renew(&self, supplied: &[u8; 32]) -> Result<()> {
        use subtle::ConstantTimeEq;
        let Custody::Leased {
            token,
            expires,
            lifetime_ms,
        } = &self.custody_policy
        else {
            anyhow::bail!(ExecutionControllerFailure::StaleClaim);
        };
        ensure!(
            bool::from(token.ct_eq(supplied)) && !self.cancel.is_cancelled(),
            ExecutionControllerFailure::StaleClaim
        );
        let state = self.state()?;
        if state.ended.is_some() {
            ensure!(
                cellule::asyncrt::mono_ms() < expires.load(Ordering::Acquire),
                ExecutionControllerFailure::StaleClaim
            );
            return Ok(());
        }
        expires
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |deadline| {
                let now = cellule::asyncrt::mono_ms();
                (now < deadline).then(|| now.saturating_add(*lifetime_ms))
            })
            .map_err(|_| ExecutionControllerFailure::StaleClaim)?;
        Ok(())
    }

    fn state(&self) -> Result<std::sync::MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable.into())
    }

    async fn join(&self) -> Result<()> {
        self.cancel.cancel();
        let custody = self
            .custody
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?
            .take();
        if let Some(custody) = custody {
            custody
                .await
                .map_err(|panic| anyhow::anyhow!("session custody failed: {panic}"))?;
        }
        Ok(())
    }

    /// Serve one call. Reads and waits observe; controls are queued to
    /// custody, which alone applies them.
    pub async fn call(&self, call: SessionCall, max_wait_ms: u64) -> Result<SessionResult> {
        if self.custody_policy.is_relay() {
            ensure!(
                matches!(
                    call,
                    SessionCall::Read {
                        stream: OutputStream::Stdout,
                        ..
                    } | SessionCall::Control {
                        control: Control::Write { .. } | Control::CloseStdin | Control::Close,
                        ..
                    }
                ) || (self.custody_policy.is_leased() && matches!(call, SessionCall::Renew)),
                ExecutionControllerFailure::ConflictingRequest
            );
        } else {
            ensure!(
                !matches!(
                    call,
                    SessionCall::Renew
                        | SessionCall::Control {
                            control: Control::Close,
                            ..
                        }
                ),
                ExecutionControllerFailure::ConflictingRequest
            );
        }
        match call {
            SessionCall::Read {
                stream,
                offset,
                max_bytes,
                wait_ms,
            } => {
                self.read(
                    stream,
                    offset,
                    usize::try_from(max_bytes)?,
                    u64::from(wait_ms).min(max_wait_ms),
                )
                .await
            }
            SessionCall::Control { sequence, control } => self.control(sequence, control).await,
            SessionCall::Wait { wait_ms } => self.wait(u64::from(wait_ms).min(max_wait_ms)).await,
            SessionCall::Renew => {
                ensure!(
                    self.state()?.ended.is_none(),
                    ExecutionControllerFailure::StaleClaim
                );
                Ok(SessionResult::Renewed)
            }
        }
    }

    async fn read(
        &self,
        stream: OutputStream,
        offset: u64,
        max_bytes: usize,
        wait_ms: u64,
    ) -> Result<SessionResult> {
        let until = cellule::asyncrt::mono_ms()
            .saturating_add(wait_ms)
            .min(self.custody_policy.deadline());
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut state = self.state()?;
                // Closing precedes stopping the process: once closed, no byte
                // leaves the session, retained or not.
                ensure!(
                    state.ended != Some(Ended::Closed) && !self.cancel.is_cancelled(),
                    ExecutionControllerFailure::StaleClaim
                );
                let window = state.window(stream);
                if offset < window.base {
                    return Ok(SessionResult::Released { base: window.base });
                }
                let consumed = usize::try_from(offset - window.base)?;
                ensure!(
                    consumed <= window.bytes.len(),
                    ExecutionControllerFailure::ConflictingRequest
                );
                if consumed > 0 {
                    // The reader asked past these bytes, so it has them.
                    window.bytes.drain(..consumed);
                    window.base = offset;
                    self.changed.notify_waiters();
                }
                if !window.bytes.is_empty() {
                    let length = window.bytes.len().min(max_bytes);
                    let data: Vec<u8> = window.bytes.range(..length).copied().collect();
                    return Ok(SessionResult::Output {
                        data: STANDARD.encode(data),
                        eof: false,
                    });
                }
                if window.eof {
                    if window.failed {
                        return Ok(SessionResult::Failed);
                    }
                    window.drained = true;
                    self.changed.notify_waiters();
                    return Ok(SessionResult::Output {
                        data: String::new(),
                        eof: true,
                    });
                }
            }
            if cellule::asyncrt::mono_ms() >= until {
                return Ok(SessionResult::Output {
                    data: String::new(),
                    eof: false,
                });
            }
            cellule::asyncrt::select! {
                _ = &mut changed => {},
                _ = cellule::asyncrt::sleep_until(until) => {},
            }
        }
    }

    /// Apply `sequence` at most once. A duplicate waits for, then repeats,
    /// the original answer; any other sequence conflicts.
    async fn control(&self, sequence: u64, control: Control) -> Result<SessionResult> {
        let digest: [u8; 32] = Sha256::digest(serde_json::to_vec(&control)?).into();
        {
            let mut state = self.state()?;
            ensure!(
                !self.cancel.is_cancelled(),
                ExecutionControllerFailure::StaleClaim
            );
            if let Some((answered, original, answer)) = state.answered {
                if answered == sequence {
                    ensure!(
                        original == digest,
                        ExecutionControllerFailure::ConflictingRequest
                    );
                    return Ok(SessionResult::Answer { answer });
                }
            }
            match state.pending {
                Some((pending, original)) if pending == sequence => ensure!(
                    original == digest,
                    ExecutionControllerFailure::ConflictingRequest
                ),
                _ => {
                    ensure!(
                        sequence == state.next && state.pending.is_none(),
                        ExecutionControllerFailure::ConflictingRequest
                    );
                    ensure!(
                        state.ended.is_none(),
                        ExecutionControllerFailure::StaleClaim
                    );
                    let command = match control {
                        Control::Write { data } => Command::Write(STANDARD.decode(data)?),
                        Control::CloseStdin => Command::CloseStdin,
                        Control::Close => Command::Close,
                        Control::Resize { cols, rows } => Command::Resize { cols, rows },
                        Control::Signal { signal } => Command::Signal(signal),
                    };
                    // Custody's queue holds one command, and only one
                    // sequence is pending, so a full queue means it ended.
                    self.commands
                        .try_send((sequence, command))
                        .map_err(|_| ExecutionControllerFailure::StaleClaim)?;
                    state.pending = Some((sequence, digest));
                    state.next = sequence
                        .checked_add(1)
                        .context("session sequence exhausted")?;
                }
            }
        }
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.state()?;
                if let Some((answered, _, answer)) = state.answered {
                    if answered == sequence {
                        return Ok(SessionResult::Answer { answer });
                    }
                }
                // Custody answers every command it started before it ends; a
                // command it never started had no effect.
                ensure!(
                    state.ended.is_none(),
                    ExecutionControllerFailure::StaleClaim
                );
            }
            changed.await;
        }
    }

    /// Observe the exit status, at most `wait_ms`. Output EOF alone is not an
    /// exit: a detached child can hold the streams open after it.
    async fn wait(&self, wait_ms: u64) -> Result<SessionResult> {
        let until = cellule::asyncrt::mono_ms()
            .saturating_add(wait_ms)
            .min(self.custody_policy.deadline());
        loop {
            {
                let state = self.state()?;
                ensure!(
                    state.ended != Some(Ended::Closed) && !self.cancel.is_cancelled(),
                    ExecutionControllerFailure::StaleClaim
                );
                if let Some(code) = state.exit {
                    return Ok(SessionResult::Exit { code: Some(code) });
                }
            }
            if let Some(code) = self.process.exit().await? {
                self.state()?.exit = Some(code);
                self.changed.notify_waiters();
                return Ok(SessionResult::Exit { code: Some(code) });
            }
            let now = cellule::asyncrt::mono_ms();
            if now >= until {
                return Ok(SessionResult::Exit { code: None });
            }
            let changed = self.changed.notified();
            cellule::asyncrt::select! {
                _ = changed => {},
                _ = cellule::asyncrt::sleep(Duration::from_millis(EXIT_POLL_MS.min(until - now))) => {},
            }
        }
    }

    fn answer(&self, sequence: u64, answer: Answer) {
        if let Ok(mut state) = self.state() {
            state.answer(sequence, answer);
        }
        self.changed.notify_waiters();
    }

    /// Wait for room in a stream's window. Backpressure stops reading the
    /// engine stream, which in turn blocks the process's writes.
    async fn room(&self, stream: OutputStream) -> Result<usize> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut state = self.state()?;
                let retained = state.window(stream).bytes.len();
                if retained < self.window {
                    return Ok(self.window - retained);
                }
            }
            changed.await;
        }
    }

    fn append(&self, stream: OutputStream, bytes: &[u8]) -> Result<()> {
        self.state()?.window(stream).bytes.extend(bytes);
        self.changed.notify_waiters();
        Ok(())
    }

    /// Demultiplex engine frames, or a raw terminal, into the windows.
    async fn pump<S: AsyncRead + Send>(self: Arc<Self>, mut read: ReadHalf<S>) -> Result<()> {
        let mut chunk = vec![0; CHUNK];
        if self.terminal || self.custody_policy.is_relay() {
            loop {
                let room = self.room(OutputStream::Stdout).await?.min(CHUNK);
                let length = read.read(&mut chunk[..room]).await?;
                if length == 0 {
                    return Ok(());
                }
                self.append(OutputStream::Stdout, &chunk[..length])?;
            }
        }
        loop {
            let mut header = [0u8; 8];
            if read.read(&mut header[..1]).await? == 0 {
                return Ok(());
            }
            read.read_exact(&mut header[1..]).await?;
            ensure!(
                matches!(header[0], 1 | 2) && header[1..4] == [0, 0, 0],
                "invalid Docker exec output frame"
            );
            let stream = if header[0] == 2 && !self.combined {
                OutputStream::Stderr
            } else {
                OutputStream::Stdout
            };
            let mut remaining = usize::try_from(u32::from_be_bytes([
                header[4], header[5], header[6], header[7],
            ]))?;
            while remaining > 0 {
                let length = remaining.min(self.room(stream).await?).min(CHUNK);
                read.read_exact(&mut chunk[..length]).await?;
                self.append(stream, &chunk[..length])?;
                remaining -= length;
            }
        }
    }

    /// Start applying one command, or answer it at once when it cannot run.
    fn begin<S>(
        &self,
        sequence: u64,
        command: Command,
        stdin: &mut Option<WriteHalf<S>>,
    ) -> Option<Active<S>>
    where
        S: AsyncRead + AsyncWrite + Send + 'static,
    {
        let settle = |answer| {
            self.answer(sequence, answer);
            None
        };
        let closes = matches!(command, Command::Close);
        let (takes_stdin, future): (bool, Applying<S>) = match command {
            Command::Write(data) => {
                let Some(mut half) = stdin.take() else {
                    return settle(Answer::Refused {
                        reason: Refusal::StdinClosed,
                    });
                };
                (
                    true,
                    Box::pin(async move {
                        let written = async {
                            half.write_all(&data).await?;
                            half.flush().await
                        };
                        match written.await {
                            Ok(()) => (Answer::Applied, Some(half)),
                            // Part of the bytes may have reached the process.
                            Err(_) => (Answer::Uncertain, None),
                        }
                    }),
                )
            }
            Command::CloseStdin => {
                let Some(mut half) = stdin.take() else {
                    return settle(Answer::Applied);
                };
                let exact_close = self.custody_policy.is_relay();
                (
                    true,
                    Box::pin(async move {
                        // Half-closing the hijacked connection is how the
                        // engine learns that stdin reached EOF.
                        let result = half.shutdown().await;
                        let answer = if exact_close && result.is_err() {
                            Answer::Uncertain
                        } else {
                            Answer::Applied
                        };
                        (answer, None)
                    }),
                )
            }
            Command::Close => (false, Box::pin(async { (Answer::Applied, None) })),
            Command::Resize { cols, rows } => {
                if !self.terminal {
                    return settle(Answer::Refused {
                        reason: Refusal::NoTerminal,
                    });
                }
                if self.state().is_ok_and(|state| state.exit.is_some()) {
                    return settle(Answer::Refused {
                        reason: Refusal::Exited,
                    });
                }
                let process = self.process.clone();
                (
                    false,
                    Box::pin(async move {
                        match process.resize(cols, rows).await {
                            Ok(()) => (Answer::Applied, None),
                            Err(_) => (Answer::Uncertain, None),
                        }
                    }),
                )
            }
            Command::Signal(signal) => {
                let Some(pid) = self.pid else {
                    return settle(Answer::Refused {
                        reason: Refusal::NoVerifiedPid,
                    });
                };
                let process = self.process.clone();
                (
                    false,
                    Box::pin(async move {
                        match process.signal(pid, signal).await {
                            Ok(()) => (Answer::Applied, None),
                            Err(_) => (Answer::Uncertain, None),
                        }
                    }),
                )
            }
        };
        Some(Active {
            sequence,
            takes_stdin,
            closes,
            future,
        })
    }

    async fn custody<S>(
        self: Arc<Self>,
        sessions: Arc<Sessions>,
        stream: S,
        mut commands: mpsc::Receiver<(u64, Command)>,
    ) where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let (read, write) = tokio::io::split(stream);
        let mut stdin = Some(write);
        let mut pump = Box::pin(self.clone().pump(read));
        let mut pumping = true;
        let mut active: Option<Active<S>> = None;
        let mut expired = false;
        let mut closed = None;
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let idle = !pumping && active.is_none();
            if idle && self.state().is_ok_and(|state| state.consumed()) {
                break;
            }
            cellule::asyncrt::select_biased! { "closing and expiry end custody before any further effect";
                _ = self.cancel.cancelled() => break,
                _ = cellule::asyncrt::sleep_until(self.custody_policy.deadline()) => {
                    if self.custody_policy.expire() {
                        expired = true;
                        break;
                    }
                },
                result = &mut pump, if pumping => {
                    pumping = false;
                    if let Ok(mut state) = self.state() {
                        let state = &mut *state;
                        for window in [&mut state.stdout, &mut state.stderr] {
                            window.eof = true;
                            window.failed = result.is_err();
                        }
                    }
                    self.changed.notify_waiters();
                },
                (answer, returned) = async {
                    match active.as_mut() {
                        Some(active) => (&mut active.future).await,
                        None => std::future::pending().await,
                    }
                }, if active.is_some() => {
                    if let Some(finished) = active.take() {
                        if finished.closes {
                            closed = Some(finished.sequence);
                            break;
                        }
                        if finished.takes_stdin {
                            stdin = returned;
                        }
                        self.answer(finished.sequence, answer);
                    }
                },
                command = commands.recv(), if active.is_none() => match command {
                    Some((sequence, command)) => {
                        active = self.begin(sequence, command, &mut stdin);
                    }
                    None => break,
                },
                // Reads and waits can complete consumption.
                _ = &mut changed, if idle => {},
            }
        }
        let interrupted = active.take();
        commands.close();
        // Dropping both halves closes the engine connection: the provider
        // ends the session's streams here, never later.
        drop(stdin);
        drop(pump);
        if let Some(interrupted) = interrupted {
            let answer = if interrupted.takes_stdin {
                // The stream closes here. Some of the bytes may have left.
                Answer::Uncertain
            } else {
                // An Engine control may have crossed its last claim check.
                // Join it before a new term can use this process namespace.
                interrupted.future.await.0
            };
            self.answer(interrupted.sequence, answer);
        }
        // Closing Engine stdin can leave nc waiting for an unresponsive peer.
        let relay_exited =
            !self.custody_policy.is_relay() || join_relay(self.process.as_ref()).await.is_ok();
        let consumed = !expired && self.state().is_ok_and(|state| state.consumed());
        if let Ok(mut state) = self.state() {
            state.relay_unjoined = !relay_exited;
            state.ended = Some(if consumed {
                Ended::Consumed
            } else {
                Ended::Closed
            });
            if let Some(sequence) = closed {
                state.answer(
                    sequence,
                    if relay_exited {
                        Answer::Applied
                    } else {
                        Answer::Uncertain
                    },
                );
            }
        }
        self.changed.notify_waiters();
        // Keep the charge if physical cleanup could not be confirmed. A
        // generation fence or shutdown owns namespace cleanup and forgets it.
        if relay_exited {
            if let Ok(mut reservation) = self.reservation.lock() {
                reservation.take();
            }
        }
        if relay_exited && !consumed && closed.is_none() && !self.cancel.is_cancelled() {
            sessions.remove(&self);
        }
    }
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
