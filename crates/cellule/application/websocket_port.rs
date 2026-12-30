// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The invocation owns both halves of a provider port WebSocket. Only the
//! read pump is unreferenced. Every frame that writes to the relay uses an
//! owned effect of the original command.
use super::{consensus::CommandFailure, containers::ContainerPortStream, sockets::shared, Context};
use crate::ws_registry::{WsOut, WsPull};
use anyhow::{anyhow, ensure, Result};
use fastwebsockets::{Frame, OpCode, Payload, Role, WebSocket, WebSocketWrite};
use futures_util::future::{BoxFuture, FutureExt, Shared};
use std::sync::{Arc, Mutex, Weak};
use tokio::{
    io::{self, ReadHalf, WriteHalf},
    sync::{mpsc, oneshot, watch, Mutex as AsyncMutex, Semaphore},
};
use tokio_util::sync::CancellationToken;

const MAX_FRAME: usize = crate::ws_shared::MAX_BATCH_BYTES;
const PENDING: usize = 8;

type Stream = Box<dyn ContainerPortStream>;
type Writer = WebSocketWrite<WriteHalf<Stream>>;
type Close = (u16, String, bool);
type WriteDone = Shared<BoxFuture<'static, ()>>;

enum Incoming {
    Message(WsPull),
    Ping(Vec<u8>),
}

pub(super) struct PortSocket {
    writer: AsyncMutex<Option<Writer>>,
    reads: AsyncMutex<mpsc::Receiver<Incoming>>,
    writes: Mutex<Option<WriteDone>>,
    write_capacity: Arc<Semaphore>,
    closed: watch::Sender<Option<Close>>,
    stop: CancellationToken,
}

impl PortSocket {
    pub(super) fn open(context: &Context, stream: Stream) -> Result<Weak<Self>> {
        let authority = context
            .raft_storage
            .as_ref()
            .ok_or(CommandFailure::UnsupportedCapability)?;
        let mut socket = WebSocket::after_handshake(stream, Role::Client);
        socket.set_auto_close(false);
        socket.set_auto_pong(false);
        socket.set_max_message_size(MAX_FRAME + 1);
        let (reader, writer) = socket.split(io::split);
        let (send, receive) = mpsc::channel(PENDING);
        let transport = Arc::new(Self {
            writer: AsyncMutex::new(Some(writer)),
            reads: AsyncMutex::new(receive),
            writes: Mutex::new(None),
            write_capacity: Arc::new(Semaphore::new(MAX_FRAME + 14)),
            closed: watch::channel(None).0,
            stop: CancellationToken::new(),
        });
        let weak = Arc::downgrade(&transport);
        crate::storage::own_raft_resource(authority, Box::new(transport.clone()))?;
        crate::storage::schedule_raft_unreferenced(
            authority,
            Box::pin(async move {
                let close = crate::asyncrt::select_biased! { "the command can retire its port reader";
                    _ = transport.stop.cancelled() => return Ok(()),
                    close = Self::read(reader, send) => close,
                };
                if !close.2 {
                    transport.writer.lock().await.take();
                }
                transport.finish(close);
                Ok(())
            }),
        )?;
        Ok(weak)
    }

    // Replies to pings and close frames go through an application-side effect.
    // The read pump cannot send a frame while the application holds a writer.
    async fn read(
        mut reader: fastwebsockets::WebSocketRead<ReadHalf<Stream>>,
        send: mpsc::Sender<Incoming>,
    ) -> Close {
        let mut fragments: Option<(OpCode, Vec<u8>)> = None;
        let mut no_reply = |_: Frame<'_>| async {
            Err::<(), _>(std::io::Error::other("unscheduled WebSocket reply"))
        };
        loop {
            let Ok(frame) = reader.read_frame(&mut no_reply).await else {
                return lost();
            };
            if frame.payload.len() > MAX_FRAME {
                return (1009, String::new(), false);
            }
            let event = match frame.opcode {
                OpCode::Text | OpCode::Binary | OpCode::Continuation => {
                    let data = match (frame.opcode, frame.fin, fragments.as_mut()) {
                        (OpCode::Continuation, _, Some((_, bytes))) => {
                            if bytes.len() + frame.payload.len() > MAX_FRAME {
                                return (1009, String::new(), false);
                            }
                            bytes.extend_from_slice(&frame.payload);
                            if !frame.fin {
                                continue;
                            }
                            fragments.take().expect("continued WebSocket message")
                        }
                        (OpCode::Continuation, _, None) | (_, _, Some(_)) => {
                            return (1002, String::new(), false);
                        }
                        (opcode, false, None) => {
                            fragments = Some((opcode, frame.payload.to_vec()));
                            continue;
                        }
                        (opcode, true, None) => (opcode, frame.payload.to_vec()),
                    };
                    let message = if data.0 == OpCode::Text {
                        let Ok(text) = String::from_utf8(data.1) else {
                            return (1007, String::new(), false);
                        };
                        WsPull::Text(text)
                    } else {
                        WsPull::Binary(data.1)
                    };
                    Incoming::Message(message)
                }
                OpCode::Ping => Incoming::Ping(frame.payload.to_vec()),
                OpCode::Close => {
                    let (code, reason) = crate::ws_registry::close_details(&frame.payload);
                    return (code, reason, true);
                }
                _ => continue,
            };
            if send.try_send(event).is_err() {
                return lost();
            }
        }
    }

    fn finish(&self, close: Close) {
        self.closed.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(close);
            true
        });
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed.borrow().is_some()
    }

    pub(super) fn send(self: Arc<Self>, context: &Context, output: WsOut) -> Result<()> {
        let frame = match output {
            WsOut::Text(text) => Frame::text(Payload::Owned(text.into_bytes())),
            WsOut::Binary(bytes) => Frame::binary(Payload::Owned(bytes)),
            WsOut::Close(code, reason) => Frame::close(code, reason.as_bytes()),
        };
        ensure!(
            frame.payload.len() <= MAX_FRAME,
            "WebSocket frame exceeds the invocation transport bound"
        );
        ensure!(!self.is_closed(), "WebSocket is closed");
        self.queue_write(context, frame, false)
    }

    fn queue_write(
        self: Arc<Self>,
        context: &Context,
        frame: Frame<'static>,
        retire: bool,
    ) -> Result<()> {
        let charge = self
            .write_capacity
            .clone()
            .try_acquire_many_owned((frame.payload.len() + 14) as u32)
            .map_err(|_| CommandFailure::Overloaded)?;
        let (done, next) = oneshot::channel::<()>();
        let mut tail = self.writes.lock().unwrap();
        let previous = tail.clone();
        let transport = self.clone();
        let receipt = shared::dispatch(context, true, CancellationToken::new(), async move {
            let _done = done;
            let _charge = charge;
            if let Some(previous) = previous {
                previous.await;
            }
            let mut writer = transport.writer.lock().await;
            if let Some(socket) = writer.as_mut() {
                if socket.write_frame(frame).await.is_err() {
                    writer.take();
                    transport.finish(lost());
                    transport.stop.cancel();
                } else if retire {
                    writer.take();
                }
            }
            Ok(())
        })?;
        // The command owns the effect after the SDK returns from send.
        drop(receipt);
        *tail = Some(
            async move {
                let _ = next.await;
            }
            .boxed()
            .shared(),
        );
        Ok(())
    }

    pub(super) async fn next(self: Arc<Self>, context: &Context) -> Result<WsPull> {
        loop {
            let abandoned = CancellationToken::new();
            let _abandon = abandoned.clone().drop_guard();
            let transport = self.clone();
            let read = shared::dispatch(context, false, abandoned, async move {
                Ok(transport.reads.lock().await.recv().await)
            })?;
            match read.await?? {
                Some(Incoming::Message(message)) => return Ok(message),
                Some(Incoming::Ping(bytes)) => self.clone().queue_write(
                    context,
                    Frame::new(true, OpCode::Pong, None, Payload::Owned(bytes)),
                    false,
                )?,
                None => return self.closed(context).await,
            }
        }
    }

    pub(super) async fn closed(self: Arc<Self>, context: &Context) -> Result<WsPull> {
        let mut closed = self.closed.subscribe();
        let event = closed
            .wait_for(Option::is_some)
            .await?
            .clone()
            .ok_or_else(|| anyhow!("port WebSocket closed without a result"))?;
        let (code, reason, clean) = event;
        if clean {
            let frame = if code == 1005 {
                Frame::close_raw(Payload::Owned(Vec::new()))
            } else {
                Frame::close(code, reason.as_bytes())
            };
            self.queue_write(context, frame, true)?;
        }
        Ok(WsPull::Close(code, reason, clean))
    }
}

fn lost() -> Close {
    (1006, String::new(), false)
}
