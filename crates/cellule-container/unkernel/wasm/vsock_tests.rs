// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use futures_util::FutureExt;
use tokio::io::AsyncWriteExt;

fn packet(port: u32, op: u16, flags: u32) -> [u8; 44] {
    let mut h = [0; 44];
    h[16..20].copy_from_slice(&PORT.to_le_bytes());
    h[20..24].copy_from_slice(&port.to_le_bytes());
    h[30..32].copy_from_slice(&op.to_le_bytes());
    h[32..36].copy_from_slice(&flags.to_le_bytes());
    h[36..40].copy_from_slice(&WINDOW.to_le_bytes());
    h
}

async fn connection() -> Result<(Bus, Stream)> {
    connection_with_rx_max(4096 + 44).await
}

async fn connection_with_rx_max(rx_max: usize) -> Result<(Bus, Stream)> {
    let (client, mut bus) = Bus::new();
    bus.init(3, rx_max);
    let mut open = std::pin::pin!(client.connect());
    assert!(futures_util::poll!(&mut open).is_pending());
    bus.pump(Duration::ZERO)?;
    let req = bus.pop().unwrap();
    let port = u32::from_le_bytes(req.header[16..20].try_into()?);
    bus.send(packet(port, RESPONSE, 0), Vec::new())?;
    Ok((bus, open.now_or_never().unwrap()?.into_tcp()))
}

#[tokio::test]
async fn cancelled_park_never_issues_an_irq_or_blocks_the_next_request() -> Result<()> {
    let (client, mut bus) = Bus::new();
    bus.init(3, 32448);
    // Drop before the CPU sees the request.
    {
        let mut abandoned = std::pin::pin!(client.checkpoint(8));
        assert!(futures_util::poll!(&mut abandoned).is_pending());
    }
    bus.pump(Duration::ZERO)?;
    assert!(bus.take_checkpoint().is_none());

    // Drop while waiting for device traffic to drain, both with and
    // without another checkpoint already waiting in the request queue.
    for replace in [false, true] {
        bus.enqueue(1, PORT, RESET, Bytes::new(), 0, 0)?;
        {
            let mut waiting = std::pin::pin!(client.checkpoint(8));
            assert!(futures_util::poll!(&mut waiting).is_pending());
            bus.pump(Duration::ZERO)?;
            assert!(bus.take_checkpoint().is_none());
        }
        let mut next = std::pin::pin!(client.checkpoint(8));
        if replace {
            assert!(futures_util::poll!(&mut next).is_pending());
            bus.pump(Duration::ZERO)?;
        }
        bus.pop().unwrap();
        if replace {
            let (reply, _, _) = bus.take_checkpoint().unwrap();
            assert!(!reply.is_closed());
        }
        assert!(bus.take_checkpoint().is_none());
    }
    Ok(())
}

#[tokio::test]
async fn duplicate_live_checkpoints_are_still_rejected() -> Result<()> {
    let (client, mut bus) = Bus::new();
    bus.init(3, 32448);
    let mut first = std::pin::pin!(client.checkpoint(8));
    let mut second = std::pin::pin!(client.checkpoint(8));
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut second).is_pending());
    assert_eq!(
        bus.pump(Duration::ZERO).unwrap_err().to_string(),
        "duplicate checkpoint"
    );
    Ok(())
}

#[tokio::test]
async fn cancelling_a_wasi_listener_releases_its_port_without_a_guest_packet() -> Result<()> {
    let (client, mut bus) = Bus::new();
    bus.init(3, 8192);
    let listener = client.listen_wasi()?;
    bus.pump(Duration::ZERO)?;
    assert!(bus.sockets.contains_key(&WASI_PORT));
    drop(listener);
    bus.pump(Duration::ZERO)?;
    assert!(bus.sockets.is_empty());
    assert!(bus.pop().is_none());
    Ok(())
}

#[tokio::test]
async fn pipe_credits_follow_reads_across_windows_and_wire_counter_wrap() -> Result<()> {
    let (mut bus, mut stream) = connection().await?;
    stream.batch_pipe_credits();
    let port = stream.port;
    let base = u32::MAX - 37;
    let socket = bus.sockets.get_mut(&port).unwrap();
    socket.received = base;
    socket.advertised = base;
    socket.consumed.store(base, Ordering::Relaxed);
    let mut forwarded = base;
    let mut out = vec![0xab];
    for cycle in 0..4 {
        for value in 0..32 {
            bus.send(packet(port, DATA, 0), vec![cycle * 32 + value; 4096])?;
        }
        assert!(bus.send(packet(port, DATA, 0), vec![1]).is_err());
        for part in 0..2 {
            let half = WINDOW as usize / 2;
            stream.append(half - 1, &mut out).await?;
            assert!(!bus.pump(Duration::ZERO)?);
            if part == 0 {
                assert!(bus.send(packet(port, DATA, 0), vec![2]).is_err());
            }
            stream.append(1, &mut out).await?;
            assert!(bus.pump(Duration::ZERO)?);
            let credit = bus.pop().unwrap();
            forwarded = forwarded.wrapping_add(half as u32);
            assert_eq!(&credit.header[30..32], &CREDIT_UPDATE.to_le_bytes());
            assert_eq!(&credit.header[40..44], &forwarded.to_le_bytes());
            assert!(bus.pop().is_none());
        }
    }
    assert_eq!(out.len(), 1 + 4 * WINDOW as usize);
    assert_eq!(out[0], 0xab);
    for (i, part) in out[1..].as_chunks::<4096>().0.iter().enumerate() {
        assert!(part.iter().all(|&b| b == i as u8));
    }
    Ok(())
}

#[tokio::test]
async fn explicit_requests_and_reverse_traffic_advertise_partial_reads() -> Result<()> {
    let (mut bus, mut stream) = connection().await?;
    stream.batch_pipe_credits();
    let port = stream.port;
    bus.send(packet(port, DATA, 0), vec![4; 19])?;
    assert_eq!(stream.read(7).await?, &[4; 7][..]);
    assert!(!bus.pump(Duration::ZERO)?);
    bus.send(packet(port, CREDIT_REQUEST, 0), vec![])?;
    let update = bus.pop().unwrap();
    assert_eq!(&update.header[30..32], &CREDIT_UPDATE.to_le_bytes());
    assert_eq!(&update.header[40..44], &7u32.to_le_bytes());
    assert_eq!(stream.read(3).await?, &[4; 3][..]);
    let writer = stream.writer();
    let mut write = std::pin::pin!(writer.send(Bytes::from_static(b"x")));
    assert!(futures_util::poll!(&mut write).is_pending());
    bus.pump(Duration::ZERO)?;
    write.now_or_never().unwrap()?;
    let reply = bus.pop().unwrap();
    assert_eq!(&reply.header[40..44], &10u32.to_le_bytes());
    assert_eq!(&reply.payload[..], b"x");
    drop(stream);
    bus.pump(Duration::ZERO)?;
    assert_eq!(&bus.pop().unwrap().header[40..44], &10u32.to_le_bytes());
    assert!(bus.pop().is_none());
    Ok(())
}

#[tokio::test]
async fn partial_tcp_reads_and_queued_notifications_never_double_credit() -> Result<()> {
    use tokio::io::AsyncReadExt;

    let (mut bus, mut stream) = connection().await?;
    let port = stream.port;
    bus.send(packet(port, DATA, 0), b"headerpayload".to_vec())?;
    assert_eq!(AsyncReadExt::read(&mut stream, &mut []).await?, 0);
    assert!(!bus.pump(Duration::ZERO)?);
    assert_eq!(stream.read(6).await?, &b"header"[..]);
    let mut first = [0; 2];
    stream.read_exact(&mut first).await?;
    assert_eq!(&first, b"pa");
    bus.send(packet(port, CREDIT_REQUEST, 0), vec![])?;
    assert_eq!(&bus.pop().unwrap().header[40..44], &8u32.to_le_bytes());
    assert!(!bus.pump(Duration::ZERO)?);
    let mut last = [0; 5];
    stream.read_exact(&mut last).await?;
    assert_eq!(&last, b"yload");
    assert!(bus.pump(Duration::ZERO)?);
    assert_eq!(&bus.pop().unwrap().header[40..44], &13u32.to_le_bytes());
    assert!(bus.pop().is_none());
    Ok(())
}

#[tokio::test]
async fn wasi_port_requires_a_listener_and_one_guest_peer() -> Result<()> {
    let (client, mut bus) = Bus::new();
    bus.init(3, 8192);
    let frame = |peer: u32, op: u16, n: u32| {
        let mut h = packet(WASI_PORT, op, 0);
        h[..4].copy_from_slice(&3u32.to_le_bytes());
        h[8..12].copy_from_slice(&2u32.to_le_bytes());
        h[16..20].copy_from_slice(&peer.to_le_bytes());
        h[24..28].copy_from_slice(&n.to_le_bytes());
        h[28..30].copy_from_slice(&1u16.to_le_bytes());
        h
    };
    bus.send(frame(8243, REQUEST, 0), Vec::new())?;
    assert_eq!(bus.pop().unwrap().header[30], RESET as u8);
    let accept = client.listen_wasi()?;
    bus.pump(Duration::ZERO)?;
    assert!(bus.pop().is_none());
    bus.send(frame(8243, REQUEST, 0), Vec::new())?;
    let mut stream = accept.await?;
    let reply = bus.pop().unwrap();
    assert_eq!(reply.header[30], RESPONSE as u8);
    assert_eq!(&reply.header[20..24], &8243u32.to_le_bytes());
    bus.send(frame(8299, REQUEST, 0), Vec::new())?;
    assert_eq!(bus.pop().unwrap().header[30], RESET as u8);
    bus.send(frame(8299, DATA, 1), vec![9])?;
    bus.send(frame(8243, DATA, 1), vec![7])?;
    assert_eq!(stream.read(1).await?[0], 7);
    bus.pump(Duration::ZERO)?;
    let update = bus.pop().unwrap();
    assert_eq!(&update.header[20..24], &8243u32.to_le_bytes());
    assert_eq!(&update.header[40..44], &1u32.to_le_bytes());
    drop(stream);
    bus.pump(Duration::ZERO)?;
    assert_eq!(bus.pop().unwrap().header[30], SHUTDOWN as u8);
    assert!(bus.sockets.is_empty());
    Ok(())
}

#[tokio::test]
async fn peer_fin_delivers_buffered_data_and_keeps_reverse_path_writable() -> Result<()> {
    let (mut bus, mut stream) = connection().await?;
    let port = stream.port;
    bus.send(packet(port, DATA, 0), b"hello".to_vec())?;
    bus.send(packet(port, SHUTDOWN, SHUTDOWN_SEND), Vec::new())?;
    assert_eq!(
        stream.next().now_or_never().unwrap().unwrap(),
        &b"hello"[..]
    );
    assert_eq!(stream.next().now_or_never(), Some(None));
    bus.pump(Duration::ZERO)?;
    let credit = bus.pop().unwrap();
    assert_eq!(&credit.header[30..32], &CREDIT_UPDATE.to_le_bytes());
    {
        let mut write = std::pin::pin!(stream.write_all(b"payload"));
        assert!(futures_util::poll!(&mut write).is_pending());
        bus.pump(Duration::ZERO)?;
        write.now_or_never().unwrap()?;
    }
    drop(stream);
    bus.pump(Duration::ZERO)?;
    let data = bus.pop().unwrap();
    assert_eq!(&data.payload[..], b"payload");
    let end = bus.pop().unwrap();
    assert_eq!(&end.header[30..32], &SHUTDOWN.to_le_bytes());
    assert_eq!(
        &end.header[32..36],
        &(SHUTDOWN_RCV | SHUTDOWN_SEND).to_le_bytes()
    );
    assert!(bus.sockets.is_empty());
    Ok(())
}

#[tokio::test]
async fn peer_receive_shutdown_refuses_writes_but_still_delivers_reads() -> Result<()> {
    let (mut bus, mut stream) = connection().await?;
    let port = stream.port;
    bus.send(packet(port, SHUTDOWN, SHUTDOWN_RCV), Vec::new())?;
    {
        let mut write = std::pin::pin!(stream.write_all(b"late"));
        assert!(futures_util::poll!(&mut write).is_pending());
        bus.pump(Duration::ZERO)?;
        let error = write.now_or_never().unwrap().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    }
    bus.send(packet(port, DATA, 0), b"last".to_vec())?;
    bus.send(packet(port, SHUTDOWN, SHUTDOWN_SEND), Vec::new())?;
    assert_eq!(stream.next().now_or_never().unwrap().unwrap(), &b"last"[..]);
    assert_eq!(stream.next().now_or_never(), Some(None));
    assert_eq!(&bus.pop().unwrap().header[30..32], &RESET.to_le_bytes());
    assert!(bus.sockets.is_empty());
    Ok(())
}

#[tokio::test]
async fn framed_reads_share_packets_and_join_only_split_payloads() -> Result<()> {
    let (mut bus, mut stream) = connection().await?;
    assert!(stream.read(0).await?.is_empty());
    let payload = b"headab".to_vec();
    let start = payload.as_ptr() as usize;
    bus.send(packet(stream.port, DATA, 0), payload)?;
    bus.send(packet(stream.port, DATA, 0), b"cdtail".to_vec())?;
    bus.send(packet(stream.port, SHUTDOWN, SHUTDOWN_SEND), Vec::new())?;
    let header = stream.read(4).await?;
    assert_eq!(header, &b"head"[..]);
    assert_eq!(header.as_ptr() as usize, start);
    assert_eq!(header.as_ptr().wrapping_add(4), stream.data.as_ptr());
    assert_eq!(stream.read(4).await?, &b"abcd"[..]);
    assert_eq!(stream.read(4).await?, &b"tail"[..]);
    assert!(stream.read(1).await.is_err());
    Ok(())
}

#[tokio::test]
async fn smp_request_wakes_only_the_bound_guest_and_releases_ram() -> Result<()> {
    use wasmtime::{Config, Engine, MemoryType, SharedMemory, WaitResult};

    let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
    let ram = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    let (client, bus) = Bus::new();
    let (other, second_bus) = Bus::new();
    let second = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    // A client can be cloned before the CPUs have started.
    let early = client.clone();
    bus.bind_primary(&ram, 1024);
    second_bus.bind_primary(&second, 1024);
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let (ready, started) = oneshot::channel();
            let memory = ram.clone();
            let mut waiter = asyncrt::try_blocking(move || {
                let _ = ready.send(());
                memory.atomic_wait32(1024, 0, Some(Duration::from_secs(3)))
            })?;
            started.await?;
            // If the CPU is between its last poll and wait32 the first
            // notify can race the wait. Retry without assuming host timing.
            let status = loop {
                early.stop();
                if let Some(result) = (&mut waiter).now_or_never() {
                    break result??;
                }
                asyncrt::sleep(Duration::from_millis(1)).await;
            };
            assert!(matches!(status, WaitResult::Ok));
            assert_eq!(super::super::host::get::<4>(&ram, 1024)?, [0; 4]);
            assert!(matches!(bus.rx.try_recv(), Ok((0, Request::Stop))));
            assert!(second_bus.rx.try_recv().is_err());
            drop(bus);
            assert!(early.tx.wake.get().unwrap().lock().unwrap().is_none());
            assert!(other.tx.wake.get().unwrap().lock().unwrap().is_some());
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn queued_fragments_share_one_write_until_all_credits_arrive() -> Result<()> {
    let (mut bus, stream) = connection().await?;
    let port = stream.port;
    let mut grant = packet(port, CREDIT_UPDATE, 0);
    grant[36..40].copy_from_slice(&4103u32.to_le_bytes());
    bus.send(grant, Vec::new())?;

    let bytes = Bytes::from((0..4200).map(|n| n as u8).collect::<Vec<_>>());
    let writer = stream.writer();
    let mut write = std::pin::pin!(writer.send(bytes.clone()));
    assert!(futures_util::poll!(&mut write).is_pending());
    bus.pump(Duration::ZERO)?;
    assert!(futures_util::poll!(&mut write).is_pending());
    for (at, n) in [(0, 4096), (4096, 7)] {
        assert_eq!(bus.len(), 44 + n);
        let part = bus.pop().unwrap();
        let fields = [
            2,
            0,
            3,
            0,
            port,
            PORT,
            n as u32,
            1 | (u32::from(DATA) << 16),
            0,
            WINDOW,
            0,
        ];
        assert_eq!(
            part.header.as_slice(),
            fields.map(u32::to_le_bytes).as_flattened()
        );
        assert_eq!(part.payload.as_ptr(), bytes[at..].as_ptr());
        assert_eq!(part.payload, &bytes[at..at + n]);
    }
    assert_eq!(bus.len(), 0);
    grant[40..44].copy_from_slice(&4103u32.to_le_bytes());
    bus.send(grant, Vec::new())?;
    write.now_or_never().unwrap()?;
    let last = bus.pop().unwrap();
    assert_eq!(last.payload.as_ptr(), bytes[4103..].as_ptr());
    assert_eq!(last.payload, &bytes[4103..]);
    assert_eq!(bus.len(), 0);
    Ok(())
}

#[tokio::test]
async fn pipe_batch_uses_negotiated_packet_size_and_stops_at_credit() -> Result<()> {
    let (mut bus, stream) = connection_with_rx_max(32448).await?;
    let mut grant = packet(stream.port, CREDIT_UPDATE, 0);
    grant[36..40].copy_from_slice(&32768u32.to_le_bytes());
    bus.send(grant, Vec::new())?;

    // One full stdin batch with eight kwtty frame headers.
    let data = Bytes::from((0..32800).map(|n| n as u8).collect::<Vec<_>>());
    let writer = stream.writer();
    let mut write = std::pin::pin!(writer.send(data.clone()));
    assert!(futures_util::poll!(&mut write).is_pending());
    bus.pump(Duration::ZERO)?;
    assert!(futures_util::poll!(&mut write).is_pending());
    assert_eq!(bus.len(), 32448);
    assert_eq!(bus.pop().unwrap().payload, data[..32404]);
    assert_eq!(bus.pop().unwrap().payload, data[32404..32768]);
    assert_eq!(bus.len(), 0);
    grant[40..44].copy_from_slice(&32u32.to_le_bytes());
    bus.send(grant, Vec::new())?;
    write.now_or_never().unwrap()?;
    assert_eq!(bus.pop().unwrap().payload, data[32768..]);
    assert_eq!(bus.len(), 0);
    Ok(())
}

#[tokio::test]
async fn large_packets_preserve_the_queue_byte_budget() -> Result<()> {
    let (mut bus, stream) = connection_with_rx_max(usize::MAX).await?;
    assert_eq!(bus.max, 65536 - 44);
    let data = Bytes::from(vec![9; 32768]);
    for _ in 0..512 {
        bus.packet(stream.port, DATA, data.clone())?;
    }
    assert!(bus
        .packet(stream.port, DATA, Bytes::from_static(b"x"))
        .is_err());
    // Control traffic can still advance credit at the payload limit.
    bus.packet(stream.port, CREDIT_UPDATE, Bytes::new())?;
    assert_eq!(bus.pop().unwrap().payload, data);
    bus.packet(stream.port, DATA, data)?;
    Ok(())
}

#[tokio::test]
async fn full_queue_rejects_the_last_fragment_without_acknowledging_it() -> Result<()> {
    let (mut bus, stream) = connection().await?;
    for _ in 0..4096 {
        bus.packet(stream.port, CREDIT_UPDATE, Bytes::new())?;
    }
    let writer = stream.writer();
    let mut write = std::pin::pin!(writer.send(Bytes::from_static(b"x")));
    assert!(futures_util::poll!(&mut write).is_pending());
    let error = bus.pump(Duration::ZERO).unwrap_err();
    assert_eq!(error.to_string(), "vsock queue full");
    assert!(write.now_or_never().unwrap().is_err());
    assert_eq!(bus.packets.len(), 4096);
    Ok(())
}

#[tokio::test]
async fn tcp_writes_bound_storage_and_report_the_accepted_prefix() -> Result<()> {
    let (mut bus, mut stream) = connection().await?;
    let bytes: Vec<_> = (0..WINDOW).map(|n| n as u8).collect();
    let mut write = std::pin::pin!(stream.write(&bytes));
    assert!(futures_util::poll!(&mut write).is_pending());
    bus.pump(Duration::ZERO)?;
    let n = write.now_or_never().unwrap()?;
    assert_eq!(n, WINDOW as usize / 4);
    let mut at = 0;
    while let Some(packet) = bus.pop() {
        let next = at + packet.payload.len();
        assert_eq!(packet.payload, &bytes[at..next]);
        at = next;
    }
    assert_eq!(at, n);
    Ok(())
}
