// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Session custody over an in-memory engine stream. These qualify windows,
//! sequencing, deadlines and close-and-join, not real process fencing.
use super::*;
use cellar::sdk::consensus::{CellHistory, CellId, ClusterId, IncarnationId, NamespaceId};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::DuplexStream;

#[derive(Default)]
struct Engine {
    exit: Mutex<Option<i64>>,
    resized: AtomicUsize,
    signalled: Mutex<Vec<(u32, u32)>>,
}

struct Fake(Arc<Engine>);

impl Process for Fake {
    fn exit(&self) -> HandlerFuture<Option<i64>> {
        let exit = self
            .0
            .exit
            .lock()
            .map(|exit| *exit)
            .map_err(|_| anyhow::anyhow!("poisoned"));
        Box::pin(async move { exit })
    }

    fn resize(&self, _: u16, _: u16) -> HandlerFuture<()> {
        self.0.resized.fetch_add(1, Ordering::AcqRel);
        Box::pin(async { Ok(()) })
    }

    fn signal(&self, pid: u32, signal: u32) -> HandlerFuture<()> {
        if let Ok(mut signalled) = self.0.signalled.lock() {
            signalled.push((pid, signal));
        }
        Box::pin(async { Ok(()) })
    }
}

fn claim() -> Result<ExecutionClaim> {
    let history = CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        cell: CellId::new("Counter:session")?,
        incarnation: IncarnationId::new([3; 16])?,
    };
    let mut key = Sha256::new();
    key.update(b"cellar-provider-execution-resource-1");
    key.update(
        cellar::application::consensus::verification::cell_groups::cell_image_history_digest(
            &history,
        ),
    );
    key.update(6u16.to_be_bytes());
    key.update(b"DOCKER");
    let key: [u8; 32] = key.finalize().into();
    Ok(serde_json::from_value(json!({
        "format":1,"cluster":history.cluster.bytes(),"namespace":history.namespace.bytes(),"cell":history.cell.as_str(),"incarnation":history.incarnation.bytes(),
        "binding":"DOCKER","key":key,"sequence":1,"owner":"d".repeat(64),
        "checkpoint":{"revision":1,"activation_epoch":1,"record":{"provider":"docker-exec","configuration_digest":"c".repeat(64),"parameters_digest":"e".repeat(64),"generation":1,"request_id":"f".repeat(32),"resource_id":"a".repeat(64),"intent":"running","observation":"confirmed"}}
    }))?)
}

struct Fixture {
    domain: Arc<ExecutionDomain>,
    sessions: Arc<Sessions>,
    engine: Arc<Engine>,
}

#[derive(Clone, Copy)]
struct Open {
    opening: u8,
    pid: Option<u32>,
    terminal: bool,
    lifetime_ms: u64,
    lease: Option<[u8; 32]>,
}

impl Default for Open {
    fn default() -> Self {
        Self {
            opening: 1,
            pid: Some(42),
            terminal: false,
            lifetime_ms: 30_000,
            lease: None,
        }
    }
}

impl Fixture {
    fn new(max: usize, window: usize) -> Self {
        Self {
            domain: Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current())),
            sessions: Sessions::new(max, window),
            engine: Arc::default(),
        }
    }

    /// Open a session; the returned stream is the engine's side. Monotonic
    /// deadlines belong to the backend's domain, so this runs inside it.
    async fn open(&self, open: Open) -> Result<(Arc<Session>, DuplexStream)> {
        let (provider, engine) = tokio::io::duplex(1024);
        let sessions = self.sessions.clone();
        let domain = self.domain.clone();
        let process = Arc::new(Fake(self.engine.clone()));
        let session = self
            .domain
            .run(async move {
                let reservation = sessions.reserve("key")?;
                sessions
                    .start(
                        &domain,
                        reservation,
                        Opened {
                            claim: claim()?,
                            key: "key".into(),
                            opening: [open.opening; 16],
                            pid: open.pid,
                            terminal: open.terminal,
                            combined: open.terminal,
                            custody: open.lease.map_or_else(
                                || {
                                    Custody::Invocation(
                                        cellar::asyncrt::mono_ms() + open.lifetime_ms,
                                    )
                                },
                                |token| Custody::leased_with_lifetime(token, open.lifetime_ms),
                            ),
                            stdout: Vec::new(),
                            stderr: Vec::new(),
                        },
                        process,
                        provider,
                    )
                    .await
            })
            .await??;
        Ok((session, engine))
    }

    async fn run<T: Send + 'static>(
        &self,
        test: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let result = self.domain.run(test).await;
        let joined = self.domain.run(self.sessions.clone().joined()).await;
        self.domain.shutdown().await;
        let result = result??;
        joined??;
        Ok(result)
    }
}

impl Sessions {
    async fn joined(self: Arc<Self>) -> Result<()> {
        self.join(Scope::All).await
    }
}

fn frame(stream: u8, payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![stream, 0, 0, 0];
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

async fn read(
    session: &Session,
    stream: OutputStream,
    offset: u64,
    max_bytes: u32,
) -> Result<SessionResult> {
    session
        .call(
            SessionCall::Read {
                stream,
                offset,
                max_bytes,
                wait_ms: 2000,
            },
            5000,
        )
        .await
}

fn output(result: SessionResult) -> Result<(Vec<u8>, bool)> {
    match result {
        SessionResult::Output { data, eof } => Ok((STANDARD.decode(data)?, eof)),
        _ => anyhow::bail!("expected session output"),
    }
}

async fn control(session: &Session, sequence: u64, control: Control) -> Result<Answer> {
    match session
        .call(SessionCall::Control { sequence, control }, 5000)
        .await?
    {
        SessionResult::Answer { answer } => Ok(answer),
        _ => anyhow::bail!("expected a control answer"),
    }
}

fn write(bytes: &[u8]) -> Control {
    Control::Write {
        data: STANDARD.encode(bytes),
    }
}

fn failure(
    result: Result<impl std::fmt::Debug>,
    expected: ExecutionControllerFailure,
) -> Result<()> {
    let error = result.err().context("session call was admitted")?;
    ensure!(
        error.downcast_ref::<ExecutionControllerFailure>() == Some(&expected),
        "unexpected session failure: {error:#}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn positional_reads_repeat_retained_bytes_and_refuse_released_offsets() -> Result<()> {
    let fixture = Fixture::new(2, 64);
    let (session, mut engine) = fixture.open(Open::default()).await?;
    fixture
        .run(async move {
            engine.write_all(&frame(1, b"hello")).await?;
            engine.write_all(&frame(2, b"err")).await?;
            ensure!(
                output(read(&session, OutputStream::Stdout, 0, 64).await?)?
                    == (b"hello".to_vec(), false)
            );
            // A lost reply is retried at the same offset and gets the same bytes.
            ensure!(
                output(read(&session, OutputStream::Stdout, 0, 2).await?)?
                    == (b"he".to_vec(), false)
            );
            ensure!(
                output(read(&session, OutputStream::Stdout, 2, 64).await?)?
                    == (b"llo".to_vec(), false)
            );
            ensure!(
                read(&session, OutputStream::Stdout, 0, 64).await?
                    == SessionResult::Released { base: 2 },
                "released bytes were read again"
            );
            ensure!(
                output(read(&session, OutputStream::Stderr, 0, 64).await?)?
                    == (b"err".to_vec(), false)
            );
            failure(
                read(&session, OutputStream::Stderr, 9, 64).await,
                ExecutionControllerFailure::ConflictingRequest,
            )?;
            drop(engine);
            ensure!(
                output(read(&session, OutputStream::Stdout, 5, 64).await?)? == (Vec::new(), true)
            );
            ensure!(
                output(read(&session, OutputStream::Stderr, 3, 64).await?)? == (Vec::new(), true)
            );
            Ok(())
        })
        .await
}

#[tokio::test]
async fn relay_lease_keeps_raw_bytes_through_invocation_revocation() -> Result<()> {
    let fixture = Fixture::new(2, 4);
    let token = [17; 32];
    let (session, mut relay) = fixture
        .open(Open {
            lease: Some(token),
            ..Open::default()
        })
        .await?;
    let sessions = fixture.sessions.clone();
    let engine = fixture.engine.clone();
    fixture
        .run(async move {
            failure(
                session.renew(&[18; 32]),
                ExecutionControllerFailure::StaleClaim,
            )?;
            failure(
                session.check_invocation(),
                ExecutionControllerFailure::StaleClaim,
            )?;
            session.renew(&token)?;
            sessions.close(Scope::Invocations("key"))?;
            sessions.join(Scope::Invocations("key")).await?;
            relay.write_all(b"abcdefgh").await?;
            for (offset, expected) in [(0, b"abcd"), (0, b"abcd"), (4, b"efgh")] {
                let (bytes, eof) = output(read(&session, OutputStream::Stdout, offset, 4).await?)?;
                ensure!(bytes == expected && !eof);
            }
            ensure!(control(&session, 1, write(b"reply")).await? == Answer::Applied);
            ensure!(control(&session, 1, write(b"reply")).await? == Answer::Applied);
            let mut reply = [0; 5];
            relay.read_exact(&mut reply).await?;
            ensure!(&reply == b"reply");
            *engine.exit.lock().unwrap() = Some(0);
            ensure!(control(&session, 2, Control::Close).await? == Answer::Applied);
            ensure!(control(&session, 2, Control::Close).await? == Answer::Applied);
            ensure!(
                relay.read(&mut reply).await? == 0,
                "retried write reached the relay twice"
            );
            Ok(())
        })
        .await
}

#[tokio::test]
async fn relay_lease_reserves_time_for_the_physical_join() -> Result<()> {
    let fixture = Fixture::new(1, 8);
    fixture
        .run(async {
            let before = cellar::asyncrt::mono_ms();
            let custody = Custody::leased([19; 32]);
            let after = cellar::asyncrt::mono_ms();
            let Custody::Leased { lifetime_ms, .. } = &custody else {
                anyhow::bail!("relay has no lease")
            };
            ensure!(*lifetime_ms + RELAY_JOIN_MS == 90_000);
            ensure!((before + *lifetime_ms..=after + *lifetime_ms).contains(&custody.deadline()));
            Ok(())
        })
        .await
}

#[tokio::test]
async fn relay_renewal_cannot_revive_an_expired_lease() -> Result<()> {
    let fixture = Fixture::new(1, 8);
    *fixture.engine.exit.lock().unwrap() = Some(0);
    let token = [19; 32];
    let (session, mut relay) = fixture
        .open(Open {
            lease: Some(token),
            lifetime_ms: 250,
            ..Open::default()
        })
        .await?;
    let sessions = fixture.sessions.clone();
    fixture
        .run(async move {
            cellar::asyncrt::timeout(Duration::from_secs(2), async {
                let mut byte = [0];
                ensure!(relay.read(&mut byte).await? == 0);
                failure(
                    session.renew(&token),
                    ExecutionControllerFailure::StaleClaim,
                )?;
                loop {
                    match sessions.reserve("key") {
                        Ok(_) => return Ok::<_, anyhow::Error>(()),
                        Err(error)
                            if error.downcast_ref::<ExecutionControllerFailure>()
                                == Some(&ExecutionControllerFailure::Capacity) =>
                        {
                            cellar::asyncrt::sleep(Duration::from_millis(5)).await;
                        }
                        Err(error) => return Err(error),
                    }
                }
            })
            .await??;
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn windows_bound_unread_output_and_apply_backpressure() -> Result<()> {
    let fixture = Fixture::new(1, 4);
    let (session, mut engine) = fixture.open(Open::default()).await?;
    fixture
        .run(async move {
            let payload: Vec<u8> = (0..64).collect();
            let writer = cellar::asyncrt::spawn(async move {
                engine.write_all(&frame(1, &payload)).await?;
                Ok::<_, anyhow::Error>(engine)
            });
            let mut received = Vec::new();
            while received.len() < 64 {
                let (data, eof) =
                    output(read(&session, OutputStream::Stdout, received.len() as u64, 64).await?)?;
                ensure!(!eof && data.len() <= 4, "a window exceeded its bound");
                ensure!(
                    session.state()?.stdout.bytes.len() <= 4,
                    "custody retained more than the window"
                );
                received.extend(data);
            }
            ensure!(received == (0..64).collect::<Vec<u8>>());
            drop(writer.await.map_err(|panic| anyhow::anyhow!("{panic}"))??);
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sequenced_controls_apply_at_most_once_and_repeat_answers() -> Result<()> {
    let fixture = Fixture::new(1, 64);
    let (session, mut engine) = fixture.open(Open::default()).await?;
    fixture
        .run(async move {
            ensure!(control(&session, 1, write(b"abc")).await? == Answer::Applied);
            let mut received = [0; 3];
            engine.read_exact(&mut received).await?;
            ensure!(&received == b"abc");
            // The duplicate repeats the original answer without writing again.
            ensure!(control(&session, 1, write(b"abc")).await? == Answer::Applied);
            failure(
                control(&session, 1, write(b"other")).await,
                ExecutionControllerFailure::ConflictingRequest,
            )?;
            failure(
                control(&session, 3, write(b"gap")).await,
                ExecutionControllerFailure::ConflictingRequest,
            )?;
            ensure!(control(&session, 2, Control::CloseStdin).await? == Answer::Applied);
            let mut rest = Vec::new();
            engine.read_to_end(&mut rest).await?;
            ensure!(rest.is_empty(), "a duplicate write reached the process");
            ensure!(
                control(&session, 3, write(b"late")).await?
                    == Answer::Refused {
                        reason: Refusal::StdinClosed
                    }
            );
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signals_need_a_verified_pid_and_resize_needs_a_terminal() -> Result<()> {
    let fixture = Fixture::new(2, 64);
    let engine = fixture.engine.clone();
    let (unverified, _a) = fixture
        .open(Open {
            pid: None,
            ..Open::default()
        })
        .await?;
    let (terminal, _b) = fixture
        .open(Open {
            opening: 2,
            terminal: true,
            ..Open::default()
        })
        .await?;
    fixture
        .run(async move {
            ensure!(
                control(&unverified, 1, Control::Signal { signal: 15 }).await?
                    == Answer::Refused {
                        reason: Refusal::NoVerifiedPid
                    }
            );
            ensure!(
                control(&unverified, 2, Control::Resize { cols: 80, rows: 24 }).await?
                    == Answer::Refused {
                        reason: Refusal::NoTerminal
                    }
            );
            ensure!(
                control(&terminal, 1, Control::Signal { signal: 15 }).await? == Answer::Applied
            );
            ensure!(
                control(&terminal, 1, Control::Signal { signal: 15 }).await? == Answer::Applied
            );
            ensure!(
                control(&terminal, 2, Control::Resize { cols: 80, rows: 24 }).await?
                    == Answer::Applied
            );
            ensure!(
                *engine
                    .signalled
                    .lock()
                    .map_err(|_| anyhow::anyhow!("poisoned"))?
                    == [(42, 15)]
            );
            ensure!(engine.resized.load(Ordering::Acquire) == 1);
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn custody_ends_at_the_opening_deadline_and_releases_capacity() -> Result<()> {
    let fixture = Fixture::new(1, 64);
    let (session, mut engine) = fixture
        .open(Open {
            lifetime_ms: 300,
            ..Open::default()
        })
        .await?;
    let sessions = fixture.sessions.clone();
    fixture
        .run(async move {
            failure(
                sessions.reserve("key").map(drop),
                ExecutionControllerFailure::Capacity,
            )?;
            // The process keeps running; only the provider's streams end.
            let mut closed = Vec::new();
            cellar::asyncrt::timeout(Duration::from_secs(5), engine.read_to_end(&mut closed))
                .await??;
            ensure!(closed.is_empty());
            ensure!(
                sessions.get("key", &[1; 16])?.is_none(),
                "an expired session stayed reachable"
            );
            failure(
                read(&session, OutputStream::Stdout, 0, 64).await,
                ExecutionControllerFailure::StaleClaim,
            )?;
            failure(
                control(&session, 1, write(b"late")).await,
                ExecutionControllerFailure::StaleClaim,
            )?;
            drop(sessions.reserve("key")?);
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revocation_joins_custody_and_answers_interrupted_controls_as_uncertain() -> Result<()> {
    let fixture = Fixture::new(1, 64);
    let (session, engine) = fixture.open(Open::default()).await?;
    let sessions = fixture.sessions.clone();
    fixture
        .run(async move {
            // The engine never reads stdin, so this write blocks in custody.
            let mut blocked = {
                let session = session.clone();
                cellar::asyncrt::spawn(async move { control(&session, 1, write(&[7; 4096])).await })
            };
            ensure!(
                cellar::asyncrt::timeout(Duration::from_millis(100), &mut blocked)
                    .await
                    .is_err(),
                "a blocked write was answered"
            );
            sessions.close(Scope::Binding("key"))?;
            sessions.join(Scope::Binding("key")).await?;
            ensure!(
                blocked
                    .await
                    .map_err(|panic| anyhow::anyhow!("{panic}"))??
                    == Answer::Uncertain
            );
            ensure!(sessions.get("key", &[1; 16])?.is_none());
            failure(
                read(&session, OutputStream::Stdout, 0, 64).await,
                ExecutionControllerFailure::StaleClaim,
            )?;
            failure(
                control(&session, 2, Control::CloseStdin).await,
                ExecutionControllerFailure::StaleClaim,
            )?;
            drop(engine);
            drop(sessions.reserve("key")?);
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumed_sessions_release_capacity_and_still_answer_retries() -> Result<()> {
    let fixture = Fixture::new(1, 64);
    let (session, mut engine) = fixture.open(Open::default()).await?;
    *fixture
        .engine
        .exit
        .lock()
        .map_err(|_| anyhow::anyhow!("poisoned"))? = None;
    let exit = fixture.engine.clone();
    let sessions = fixture.sessions.clone();
    fixture
        .run(async move {
            ensure!(
                session
                    .call(SessionCall::Wait { wait_ms: 50 }, 5000)
                    .await?
                    == SessionResult::Exit { code: None }
            );
            engine.write_all(&frame(1, b"done")).await?;
            drop(engine);
            *exit.exit.lock().map_err(|_| anyhow::anyhow!("poisoned"))? = Some(7);
            ensure!(
                output(read(&session, OutputStream::Stdout, 0, 64).await?)?
                    == (b"done".to_vec(), false)
            );
            ensure!(
                output(read(&session, OutputStream::Stdout, 4, 64).await?)? == (Vec::new(), true)
            );
            ensure!(
                output(read(&session, OutputStream::Stderr, 0, 64).await?)? == (Vec::new(), true)
            );
            ensure!(
                session
                    .call(SessionCall::Wait { wait_ms: 50 }, 5000)
                    .await?
                    == SessionResult::Exit { code: Some(7) }
            );
            cellar::asyncrt::timeout(Duration::from_secs(5), async {
                while sessions.reserve("key").is_err() {
                    cellar::asyncrt::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            // Lost replies are still answered from the consumed session.
            let retained = sessions
                .get("key", &[1; 16])?
                .context("consumed session vanished")?;
            ensure!(
                output(read(&retained, OutputStream::Stdout, 4, 64).await?)? == (Vec::new(), true)
            );
            ensure!(
                retained
                    .call(SessionCall::Wait { wait_ms: 50 }, 5000)
                    .await?
                    == SessionResult::Exit { code: Some(7) }
            );
            Ok(())
        })
        .await
}

#[test]
fn session_calls_refuse_out_of_bound_sizes_and_waits() -> Result<()> {
    let encode = |call| super::super::super::protocol::SessionRequest::encode(call);
    let decode =
        |payload: &[u8]| super::super::super::protocol::SessionRequest::decode(payload, 4, 1000);
    ensure!(decode(&encode(SessionCall::Read {
        stream: OutputStream::Stdout,
        offset: 0,
        max_bytes: 4,
        wait_ms: 1000,
    })?)
    .is_ok());
    for call in [
        SessionCall::Read {
            stream: OutputStream::Stdout,
            offset: 0,
            max_bytes: 5,
            wait_ms: 0,
        },
        SessionCall::Read {
            stream: OutputStream::Stderr,
            offset: 0,
            max_bytes: 0,
            wait_ms: 0,
        },
        SessionCall::Wait { wait_ms: 1001 },
        SessionCall::Control {
            sequence: 0,
            control: Control::CloseStdin,
        },
        SessionCall::Control {
            sequence: 1,
            control: write(&[0; 5]),
        },
        SessionCall::Control {
            sequence: 1,
            control: Control::Signal { signal: 65 },
        },
        SessionCall::Control {
            sequence: 1,
            control: Control::Resize { cols: 0, rows: 24 },
        },
    ] {
        ensure!(
            decode(&encode(call.clone())?).is_err(),
            "{call:?} was admitted"
        );
    }
    Ok(())
}
