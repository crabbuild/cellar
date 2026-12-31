// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Host-initiated kwtty streams and opt-in guest input and WASI services.
use anyhow::{ensure, Context as _, Result};
use bytes::{Buf, Bytes};
use cellule::asyncrt;
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicU32, Ordering},
        mpsc, Arc, Mutex, OnceLock,
    },
    time::Duration,
};
use tokio::sync::{mpsc as channel, oneshot};

pub(super) const WINDOW: u32 = 128 * 1024;

// The guest reports the whole receive buffer, including the virtio header.
// Use the same 64 KiB wire bound for live devices and checkpoint exchange.
pub(in crate::unkernel) const VSOCK_HEADER: usize = 44;
pub(in crate::unkernel) const MAX_VSOCK_PAYLOAD: usize = 65536 - VSOCK_HEADER;

// Larger negotiated packets must not grow the previous 4096 x 4 KiB queue.
const QUEUE_BYTES: usize = 16 << 20;
const PORT: u32 = 1022;

const INPUT_PORT: u32 = 564;
const WASI_PORT: u32 = 1021;

// virtio_vsock_hdr operations.
const REQUEST: u16 = 1;
const RESPONSE: u16 = 2;
const RESET: u16 = 3;
const SHUTDOWN: u16 = 4;
const SHUTDOWN_RCV: u32 = 1;
const SHUTDOWN_SEND: u32 = 2;
const DATA: u16 = 5;
const CREDIT_UPDATE: u16 = 6;
const CREDIT_REQUEST: u16 = 7;

type Ack = oneshot::Sender<()>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Blocker {
    Cpu,
    Task,
    Unknown,
}

impl Blocker {
    pub(super) fn settle(self) -> Duration {
        // The pinned SMP kernel gives its workqueues HZ/2 to drain before
        // parking kernel threads. After a failed cycle, let a blocked worker
        // run with its dependencies awake for that interval. A missing CPU
        // needs only another scheduling opportunity after the idle rendezvous.
        Duration::from_millis(match self {
            Self::Task => 500,
            Self::Cpu => 100,
            Self::Unknown => 10,
        })
    }
}

pub(super) enum Park {
    Busy(Blocker),
    Saved(super::Checkpoint),
}

pub(super) type Capture = oneshot::Sender<Result<Park>>;

enum Request {
    Stop,
    Checkpoint(Capture),
    Shared(Box<super::shm::Request>),
    Open(channel::UnboundedSender<Bytes>, Arc<AtomicU32>, Ack),
    Send(Bytes, Ack),
    Consumed,
    EndWrite(Ack),
    Close { graceful: bool },
}

// CPU 0 can block in guest wait32 or the host's poll_oneoff. Use its
// interrupt word for both waits so device requests and Linux IPIs reach
// either one. Only Host::service injects device interrupts.
#[derive(Clone)]
struct Interrupt {
    memory: wasmtime::SharedMemory,
    word: u64,
}

type Wake = Arc<OnceLock<Mutex<Option<Interrupt>>>>;

#[derive(Clone)]
struct Requests {
    queue: mpsc::Sender<(u32, Request)>,
    wake: Wake,
}

impl Requests {
    fn send(&self, item: (u32, Request)) -> Result<(), mpsc::SendError<(u32, Request)>> {
        self.queue.send(item)?;
        if let Some(target) = self.wake.get() {
            if let Some(irq) = target.lock().unwrap().as_ref() {
                // No guest memory is changed. A missed notification only
                // delays the next poll and cannot lose the queued request.
                let _ = irq.memory.atomic_notify(irq.word, 1);
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(super) struct Client {
    tx: Requests,
    next: Arc<AtomicU32>,
}

pub(in crate::unkernel) struct Stream {
    tx: Requests,
    port: u32,
    rx: channel::UnboundedReceiver<Bytes>,
    consumed: Arc<AtomicU32>,
    batch: Option<u32>,
    data: Bytes,
    pending: Option<(oneshot::Receiver<()>, usize)>,
    graceful: bool,
}

impl Client {
    pub(super) async fn shared_file(&self, file: super::shm::Access) -> Result<Vec<u8>> {
        let (reply, done) = oneshot::channel();
        self.tx
            .send((
                0,
                Request::Shared(Box::new(super::shm::Request { file, reply })),
            ))
            .map_err(|_| anyhow::anyhow!("kernel stopped"))?;
        done.await
            .context("kernel stopped during shared file operation")?
    }

    fn open(&self, port: u32) -> Result<(Stream, oneshot::Receiver<()>)> {
        let (tx, rx) = channel::unbounded_channel();
        let (ack, ready) = oneshot::channel();
        let consumed = Arc::new(AtomicU32::new(0));
        self.tx
            .send((port, Request::Open(tx, consumed.clone(), ack)))
            .map_err(|_| anyhow::anyhow!("kernel stopped"))?;
        let stream = Stream {
            tx: self.tx.clone(),
            port,
            rx,
            consumed,
            batch: None,
            data: Bytes::new(),
            pending: None,
            graceful: port == WASI_PORT,
        };
        Ok((stream, ready))
    }

    // One guest-initiated connection, reserved before launching kwwasi.
    // Normal outbound kwtty host ports start at 65536.
    pub(super) fn listen_wasi(&self) -> Result<impl std::future::Future<Output = Result<Stream>>> {
        let (stream, ready) = self.open(WASI_PORT)?;
        Ok(async move {
            ready.await.context("guest WASI listener closed")?;
            Ok(stream)
        })
    }

    /// Wake a kernel blocked in recv_timeout. A disconnected worker has
    /// already stopped and needs no notification.
    pub(super) fn stop(&self) {
        let _ = self.tx.send((0, Request::Stop));
    }

    pub(super) async fn checkpoint(&self, cpus: u32) -> Result<super::Checkpoint> {
        let mut retries = 0;
        loop {
            let (tx, rx) = oneshot::channel();
            self.tx
                .send((0, Request::Checkpoint(tx)))
                .map_err(|_| anyhow::anyhow!("kernel stopped"))?;
            match rx.await.context("kernel stopped during checkpoint")?? {
                Park::Saved(saved) => return Ok(saved),
                Park::Busy(blocker) if cpus > 1 && retries == 0 => {
                    // The guest abandoned the park before capture. Let the
                    // resumed tasks run, then request a new rendezvous.
                    retries += 1;
                    asyncrt::sleep(blocker.settle()).await;
                }
                Park::Busy(Blocker::Task) if retries == 1 => {
                    // An SMP workqueue can still be blocked after one drain
                    // interval under contention. Give it two intervals with
                    // all CPUs awake. Retry only IRQ 8 in the original future,
                    // never the command, memory capture or publication.
                    retries += 1;
                    asyncrt::sleep(Blocker::Task.settle() * 2).await;
                }
                Park::Busy(blocker) => anyhow::bail!(
                    "kernel refused checkpoint (-16) on {cpus} vCPUs (blocker {blocker:?})"
                ),
            }
        }
    }

    pub async fn connect(&self) -> Result<Stream> {
        // Only retry a refused vsock handshake before any OPEN payload.
        // kwtty normally starts shortly after vsock. Probe more frequently
        // during the first few handshakes, then back off for slow boots.
        let mut early = 8;
        loop {
            let port = self.next.fetch_add(1, Ordering::Relaxed);
            let (s, opened) = self.open(port)?;
            if opened.await.is_ok() {
                return Ok(s);
            }
            let delay = if early > 0 {
                early -= 1;
                2
            } else {
                20
            };
            asyncrt::sleep(Duration::from_millis(delay)).await;
        }
    }
}

impl Stream {
    // A raw CONNECT stream can have acknowledged bytes queued for the
    // guest. Closing it must preserve delivery, unlike aborting a tty.
    pub(super) fn into_tcp(mut self) -> Self {
        self.graceful = true;
        self
    }

    // Raw CONNECT carries TCP payload. The kwtty stdin EOF frame would
    // corrupt that payload. Half-close the vsock send direction instead.
    pub(in crate::unkernel) async fn end_write(&mut self) -> Result<()> {
        let (done, ack) = oneshot::channel();
        self.tx
            .send((self.port, Request::EndWrite(done)))
            .map_err(|_| anyhow::anyhow!("kernel stopped"))?;
        ack.await.context("guest port closed")
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        let _ = self.tx.send((
            self.port,
            Request::Close {
                graceful: self.graceful,
            },
        ));
    }
}

pub(super) struct Writer {
    tx: Requests,
    port: u32,
}

impl Writer {
    pub fn finish(&self) {
        let (ack, _) = oneshot::channel();
        let _ = self.tx.send((
            self.port,
            Request::Send(Bytes::from_static(&[7, 0, 0, 0]), ack),
        ));
    }

    pub async fn send(&self, data: Bytes) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let (ack, sent) = oneshot::channel();
        self.tx
            .send((self.port, Request::Send(data, ack)))
            .map_err(|_| anyhow::anyhow!("kernel stopped"))?;
        sent.await.context("closed guest socket")
    }
}

impl Stream {
    pub(super) fn writer(&self) -> Writer {
        Writer {
            tx: self.tx.clone(),
            port: self.port,
        }
    }

    // Pipe output may span thousands of packets. Notify the guest at
    // each half-window of progress. CREDIT_REQUEST and outgoing packets
    // still report the current count even in the middle of a batch.
    pub(super) fn batch_pipe_credits(&mut self) {
        self.batch = Some(0);
    }

    fn consumed(&mut self, n: usize) {
        // Only this reader advances the wrapping wire counter. The CPU
        // needs the value alone, never access to the reader's buffers.
        self.consumed.fetch_add(n as u32, Ordering::Relaxed);
        if let Some(pending) = &mut self.batch {
            *pending += n as u32;
            if *pending < WINDOW / 2 {
                return;
            }
            *pending = 0;
        }
        let _ = self.tx.send((self.port, Request::Consumed));
    }

    async fn fill(&mut self) -> Result<()> {
        if self.data.is_empty() {
            self.data = self.rx.recv().await.context("guest connection lost")?;
        }
        Ok(())
    }

    pub async fn next(&mut self) -> Option<Bytes> {
        let data = if self.data.is_empty() {
            self.rx.recv().await?
        } else {
            std::mem::take(&mut self.data)
        };
        self.consumed(data.len());
        Some(data)
    }

    pub async fn read(&mut self, n: usize) -> Result<Bytes> {
        if n == 0 {
            return Ok(Bytes::new());
        }
        self.fill().await?;
        // Headers and many payloads fit within one packet. Only allocate
        // a contiguous buffer for frames spanning multiple packets.
        if n == self.data.len() {
            return self.next().await.context("guest connection lost");
        }
        if n < self.data.len() {
            self.consumed(n);
            return Ok(self.data.split_to(n));
        }
        let mut out = Vec::with_capacity(n);
        self.append(n, &mut out).await?;
        Ok(out.into())
    }

    // Buffered commands already own the final output vector. Append
    // packet slices directly, even when a frame crosses packet boundaries.
    pub(super) async fn append(&mut self, mut n: usize, out: &mut Vec<u8>) -> Result<()> {
        out.reserve(n);
        while n != 0 {
            self.fill().await?;
            let take = n.min(self.data.len());
            out.extend_from_slice(&self.data[..take]);
            self.data.advance(take);
            self.consumed(take);
            n -= take;
        }
        Ok(())
    }
}

struct Socket {
    peer: u32,
    // The receive window bounds unread bytes. Return credits only when
    // the Stream drains bytes, never merely because they were queued.
    tx: Option<channel::UnboundedSender<Bytes>>,
    peer_receives: bool,
    opening: Option<Ack>,
    pending: VecDeque<(Bytes, Ack)>,
    received: u32,
    consumed: Arc<AtomicU32>,
    advertised: u32,
    sent: u32,
    available: u32,
}

struct Export {
    server: super::input::Server,
    peer: Option<u32>,
    received: u32,
    sent: u32,
    replies: Vec<u8>,
}

// Keep the wire header inline. Data packets share a bounded write until
// Linux copies them into RAM. Control packets never need a body allocation.
pub(super) struct Packet {
    pub(super) header: [u8; VSOCK_HEADER],
    pub(super) payload: Bytes,
}

impl Packet {
    pub(super) fn len(&self) -> usize {
        self.header.len() + self.payload.len()
    }
}

pub(super) struct Bus {
    pub(super) console: super::console::Console,
    pub(super) shm: Option<Box<super::shm::Device>>,
    wake: Wake,
    export: Option<Export>,
    capture: Option<Capture>,
    cid: u32,
    max: usize,
    rx: mpsc::Receiver<(u32, Request)>,
    sockets: HashMap<u32, Socket>,
    packets: VecDeque<Packet>,
    queued_bytes: usize,
}

impl Drop for Bus {
    fn drop(&mut self) {
        // A retained stream must never pin guest RAM past CPU retirement.
        if let Some(target) = self.wake.get() {
            target.lock().unwrap().take();
        }
    }
}

impl Bus {
    pub(super) fn bind_primary(&self, memory: &wasmtime::SharedMemory, word: usize) {
        self.wake.get_or_init(|| {
            Mutex::new(Some(Interrupt {
                memory: memory.clone(),
                word: word as u64,
            }))
        });
    }

    pub fn new() -> (Client, Self) {
        let (queue, rx) = mpsc::channel();
        let wake = Wake::default();
        (
            Client {
                tx: Requests {
                    queue,
                    wake: wake.clone(),
                },
                next: Arc::new(AtomicU32::new(65536)),
            },
            Self {
                console: Default::default(),
                shm: None,
                wake,
                export: None,
                capture: None,
                cid: 0,
                max: 0,
                rx,
                sockets: HashMap::new(),
                packets: VecDeque::new(),
                queued_bytes: 0,
            },
        )
    }

    pub fn mount(&mut self, input: super::Input) {
        self.export = Some(Export {
            server: super::input::Server::new(input),
            peer: None,
            received: 0,
            sent: 0,
            replies: Vec::new(),
        });
    }

    pub fn init(&mut self, cid: u32, max: usize) {
        self.cid = cid;
        self.max = max.saturating_sub(VSOCK_HEADER).min(MAX_VSOCK_PAYLOAD);
    }

    pub(super) fn take_checkpoint(&mut self) -> Option<(Capture, u32, usize)> {
        if !self.packets.is_empty() || self.shm.as_ref().is_some_and(|device| device.busy()) {
            return None;
        }
        self.capture
            .take()
            .filter(|tx| !tx.is_closed())
            .map(|tx| (tx, self.cid, self.max))
    }

    pub(super) fn restore(&mut self, state: &super::Checkpoint) {
        self.cid = state.cid;
        self.max = state.max;
    }

    pub fn active(&self) -> bool {
        self.max != 0
    }

    pub fn len(&self) -> usize {
        self.packets.front().map_or(0, Packet::len)
    }

    pub fn pop(&mut self) -> Option<Packet> {
        let packet = self.packets.pop_front()?;
        self.queued_bytes -= packet.payload.len();
        Some(packet)
    }

    fn packet(&mut self, port: u32, op: u16, data: Bytes) -> Result<()> {
        self.socket_packet(port, op, data, 0)
    }

    fn socket_packet(&mut self, port: u32, op: u16, data: Bytes, flags: u32) -> Result<()> {
        let socket = self.sockets.get(&port).context("missing guest socket")?;
        let peer = socket.peer;
        let forwarded = socket.consumed.load(Ordering::Relaxed);
        self.enqueue(port, peer, op, data, forwarded, flags)?;
        // A failed enqueue must not expand the advertised receive window.
        self.sockets.get_mut(&port).unwrap().advertised = forwarded;
        Ok(())
    }

    fn enqueue(
        &mut self,
        from: u32,
        to: u32,
        op: u16,
        data: Bytes,
        forwarded: u32,
        flags: u32,
    ) -> Result<()> {
        ensure!(
            self.packets.len() < 4096 && data.len() <= QUEUE_BYTES - self.queued_bytes,
            "vsock queue full"
        );
        let mut header = [0; VSOCK_HEADER];
        let fields = [
            2,
            0,
            self.cid,
            0,
            from,
            to,
            data.len() as u32,
            1 | (u32::from(op) << 16),
            flags,
            WINDOW,
            forwarded,
        ];
        let (words, _) = header.as_chunks_mut::<4>();
        for (dst, field) in words.iter_mut().zip(fields) {
            *dst = field.to_le_bytes();
        }
        self.queued_bytes += data.len();
        self.packets.push_back(Packet {
            header,
            payload: data,
        });
        Ok(())
    }

    fn flush(&mut self, port: u32) -> Result<()> {
        while let Some(socket) = self.sockets.get_mut(&port) {
            let Some((data, _)) = socket.pending.front_mut() else {
                break;
            };
            let n = data.len().min(socket.available as usize).min(self.max);
            if n == 0 {
                break;
            }
            let chunk = data.split_to(n);
            socket.sent = socket.sent.wrapping_add(n as u32);
            socket.available -= n as u32;
            let finished = if data.is_empty() {
                socket.pending.pop_front()
            } else {
                None
            };
            // A full queue must fail the write, even on its final fragment.
            self.packet(port, DATA, chunk)?;
            if let Some((_, ack)) = finished {
                let _ = ack.send(());
            }
        }
        Ok(())
    }

    fn input_packet(&mut self, export: &mut Export, h: &[u8; 44], data: &[u8]) -> Result<()> {
        let field = |p: usize| u32::from_le_bytes(h[p..p + 4].try_into().unwrap());
        let peer = field(16);
        let op = (field(28) >> 16) as u16;
        ensure!(
            self.max > 0 && field(28) as u16 == 1 && field(24) as usize == data.len(),
            "invalid input transport"
        );
        if op == REQUEST && export.peer.is_none() {
            export.peer = Some(peer);
            export.server.reset();
            export.received = 0;
            export.sent = 0;
            export.replies.clear();
            return self.enqueue(INPUT_PORT, peer, RESPONSE, Bytes::new(), 0, 0);
        }
        if export.peer != Some(peer) {
            if op != RESET {
                self.enqueue(INPUT_PORT, peer, RESET, Bytes::new(), 0, 0)?;
            }
            return Ok(());
        }
        match op {
            RESET | SHUTDOWN => {
                export.peer = None;
                if op != RESET {
                    self.enqueue(INPUT_PORT, peer, RESET, Bytes::new(), export.received, 0)?;
                }
                return Ok(());
            }
            DATA => {
                ensure!(data.len() <= 65536, "input packet exceeds maximum frame");
                export.server.feed(data, &mut export.replies)?;
                export.received = export.received.wrapping_add(data.len() as u32);
            }
            CREDIT_REQUEST | CREDIT_UPDATE => {}
            _ => anyhow::bail!("invalid input vsock operation"),
        }
        let available = field(36).saturating_sub(export.sent.wrapping_sub(field(40))) as usize;
        let n = export.replies.len().min(available);
        if n == 0 && op != CREDIT_UPDATE {
            self.enqueue(
                INPUT_PORT,
                peer,
                CREDIT_UPDATE,
                Bytes::new(),
                export.received,
                0,
            )?;
        }
        for part in export.replies[..n].chunks(self.max) {
            self.enqueue(
                INPUT_PORT,
                peer,
                DATA,
                Bytes::copy_from_slice(part),
                export.received,
                0,
            )?;
        }
        export.sent = export.sent.wrapping_add(n as u32);
        export.replies.drain(..n);
        Ok(())
    }

    pub fn send(&mut self, h: [u8; 44], data: Vec<u8>) -> Result<()> {
        let field = |p: usize| u32::from_le_bytes(h[p..p + 4].try_into().unwrap());
        let port = field(20);
        let op = (field(28) >> 16) as u16;
        if port == INPUT_PORT {
            if let Some(mut export) = self.export.take() {
                let result = self.input_packet(&mut export, &h, &data);
                self.export = Some(export);
                return result;
            }
            return Ok(());
        }
        if port == WASI_PORT {
            let peer = field(16);
            ensure!(
                self.max > 0
                    && field(28) as u16 == 1
                    && field(24) as usize == data.len()
                    && peer != 0
                    && field(0) == self.cid
                    && field(4) == 0
                    && field(8) == 2
                    && field(12) == 0,
                "invalid WASI vsock packet"
            );
            if op == REQUEST {
                let Some(socket) = self.sockets.get_mut(&port).filter(|s| s.peer == 0) else {
                    return self.enqueue(port, peer, RESET, Bytes::new(), 0, 0);
                };
                socket.peer = peer;
                socket.available = field(36);
                if let Some(ready) = socket.opening.take() {
                    let _ = ready.send(());
                }
                return self.packet(port, RESPONSE, Bytes::new());
            }
            if op == RESPONSE {
                return Ok(());
            }
        }
        let Some(socket) = self.sockets.get_mut(&port).filter(|s| s.peer == field(16)) else {
            return Ok(());
        };
        socket.available = field(36).saturating_sub(socket.sent.wrapping_sub(field(40)));
        match op {
            RESPONSE => {
                if let Some(ack) = socket.opening.take() {
                    let _ = ack.send(());
                }
            }
            RESET => {
                self.sockets.remove(&port);
            }
            SHUTDOWN => {
                // kwtty forwards TCP FIN as SHUTDOWN_SEND. Deliver all
                // buffered bytes and EOF, but keep the reverse path writable.
                if field(32) & SHUTDOWN_SEND != 0 {
                    socket.tx = None;
                }
                if field(32) & SHUTDOWN_RCV != 0 {
                    socket.peer_receives = false;
                    socket.pending.clear();
                }
                if socket.tx.is_none() && !socket.peer_receives {
                    self.packet(port, RESET, Bytes::new())?;
                    self.sockets.remove(&port);
                }
            }
            CREDIT_UPDATE => {}
            DATA => {
                let n = data.len() as u32;
                ensure!(
                    n <= WINDOW.saturating_sub(socket.received.wrapping_sub(socket.advertised)),
                    "vsock credit exceeded"
                );
                socket.received = socket.received.wrapping_add(n);
                if let Some(tx) = socket.tx.as_ref().filter(|_| n > 0) {
                    // The host has already copied the packet out of shared
                    // guest RAM. Give that allocation directly to the reader.
                    let _ = tx.send(Bytes::from(data));
                }
            }
            CREDIT_REQUEST => self.packet(port, CREDIT_UPDATE, Bytes::new())?,
            _ => anyhow::bail!("invalid vsock operation"),
        }
        self.flush(port)
    }

    fn request(&self, wait: Duration) -> Result<Option<(u32, Request)>> {
        if wait.is_zero() {
            return Ok(self.rx.try_recv().ok());
        }
        let Some(target) = self.wake.get() else {
            return Ok(self.rx.recv_timeout(wait).ok());
        };
        // Never hold the notification lock across a wait. A pending IPI
        // already made this word nonzero, so wait32 returns immediately.
        // A host request can race the transition into wait32. The bounded
        // timeout ensures forward progress even if its notify came early.
        let irq = target.lock().unwrap().clone().context("retired CPU")?;
        match self.rx.try_recv() {
            Ok(item) => return Ok(Some(item)),
            Err(mpsc::TryRecvError::Disconnected) => return Ok(None),
            Err(mpsc::TryRecvError::Empty) => {}
        }
        let bound = Duration::from_nanos(super::cpu::MAX_WAIT_NS as u64);
        irq.memory
            .atomic_wait32(irq.word, 0, Some(wait.min(bound)))?;
        Ok(self.rx.try_recv().ok())
    }

    pub fn pump(&mut self, wait: Duration) -> Result<bool> {
        if !self.active() {
            return Ok(false);
        }
        let mut wait = if self.packets.is_empty() {
            wait
        } else {
            Duration::ZERO
        };
        for _ in 0..128 {
            let req = self.request(wait)?;
            let Some((port, req)) = req else {
                break;
            };
            wait = Duration::ZERO;
            match req {
                Request::Stop => anyhow::bail!("stopped"),
                Request::Shared(request) => {
                    self.shm
                        .as_mut()
                        .context("shared files disabled")?
                        .start(*request)?;
                }
                Request::Checkpoint(reply) => {
                    // A caller may time out before this CPU polls, or while
                    // device traffic prevents us from issuing the park IRQ.
                    if reply.is_closed() {
                        continue;
                    }
                    ensure!(
                        self.capture.as_ref().is_none_or(Capture::is_closed),
                        "duplicate checkpoint"
                    );
                    self.capture = Some(reply);
                }
                Request::Open(tx, consumed, ack) => {
                    ensure!(self.sockets.len() < 128, "guest connection limit");
                    ensure!(!self.sockets.contains_key(&port), "duplicate vsock port");
                    self.sockets.insert(
                        port,
                        Socket {
                            peer: if port == WASI_PORT { 0 } else { PORT },
                            tx: Some(tx),
                            peer_receives: true,
                            opening: Some(ack),
                            pending: VecDeque::new(),
                            received: 0,
                            consumed,
                            advertised: 0,
                            sent: 0,
                            available: 0,
                        },
                    );
                    if port != WASI_PORT {
                        self.packet(port, REQUEST, Bytes::new())?;
                    }
                }
                Request::Send(bytes, ack) => {
                    if let Some(socket) = self.sockets.get_mut(&port).filter(|s| s.peer_receives) {
                        socket.pending.push_back((bytes, ack));
                        self.flush(port)?;
                    }
                }
                Request::Consumed => {
                    // An earlier notification, explicit credit request or
                    // reverse-direction packet may have caught up already.
                    if self.sockets.get(&port).is_some_and(|socket| {
                        socket.consumed.load(Ordering::Relaxed) != socket.advertised
                    }) {
                        self.packet(port, CREDIT_UPDATE, Bytes::new())?;
                    }
                }
                Request::EndWrite(ack) => {
                    if self.sockets.contains_key(&port) {
                        self.socket_packet(port, SHUTDOWN, Bytes::new(), SHUTDOWN_SEND)?;
                        let _ = ack.send(());
                    }
                }
                Request::Close { graceful } => {
                    if let Some(socket) = self.sockets.remove(&port) {
                        // Cancelling a reserved WASI listener before a
                        // guest connects has no peer to notify.
                        if socket.peer == 0 {
                            continue;
                        }
                        if graceful && socket.pending.is_empty() {
                            self.enqueue(
                                port,
                                socket.peer,
                                SHUTDOWN,
                                Bytes::new(),
                                socket.consumed.load(Ordering::Relaxed),
                                SHUTDOWN_SEND | SHUTDOWN_RCV,
                            )?;
                        } else {
                            self.enqueue(
                                port,
                                socket.peer,
                                RESET,
                                Bytes::new(),
                                socket.consumed.load(Ordering::Relaxed),
                                0,
                            )?;
                        }
                    }
                }
            }
        }
        Ok(!self.packets.is_empty())
    }
}

// After kwtty accepts CONNECT the stream carries raw guest TCP bytes. Hyper
// uses this transport directly, so no host DNS or host sockets are involved.
use std::{
    future::Future,
    io,
    pin::Pin,
    task::{ready, Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if self.data.is_empty() {
            let Some(data) = ready!(self.rx.poll_recv(cx)) else {
                return Poll::Ready(Ok(()));
            };
            self.data = data;
        }
        let n = out.remaining().min(self.data.len());
        out.put_slice(&self.data[..n]);
        self.data.advance(n);
        self.consumed(n);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        input: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.pending.is_none() {
            if input.is_empty() {
                return Poll::Ready(Ok(0));
            }
            // A small final packet can keep the whole backing allocation
            // alive while waiting for the guest to return receive credits.
            let input = &input[..input.len().min(WINDOW as usize / 4)];
            let (ack, sent) = oneshot::channel();
            self.tx
                .send((self.port, Request::Send(Bytes::copy_from_slice(input), ack)))
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
            self.pending = Some((sent, input.len()));
        }
        let (sent, n) = self.pending.as_mut().unwrap();
        ready!(Pin::new(sent).poll(cx)).map_err(|_| io::ErrorKind::BrokenPipe)?;
        let n = *n;
        self.pending = None;
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
#[path = "vsock_tests.rs"]
mod tests;
