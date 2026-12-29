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
    let (client, mut bus) = Bus::new();
    bus.init(3, 8192);
    let mut open = std::pin::pin!(client.connect());
    assert!(futures_util::poll!(&mut open).is_pending());
    bus.pump(Duration::ZERO)?;
    let req = bus.pop().unwrap();
    let port = u32::from_le_bytes(req[16..20].try_into()?);
    bus.send(packet(port, RESPONSE, 0), Vec::new())?;
    Ok((bus, open.now_or_never().unwrap()?.into_tcp()))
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
    assert_eq!(bus.pop().unwrap()[30], RESET as u8);
    let accept = client.listen_wasi()?;
    bus.pump(Duration::ZERO)?;
    assert!(bus.pop().is_none());
    bus.send(frame(8243, REQUEST, 0), Vec::new())?;
    let mut stream = accept.await?;
    let reply = bus.pop().unwrap();
    assert_eq!(reply[30], RESPONSE as u8);
    assert_eq!(&reply[20..24], &8243u32.to_le_bytes());
    bus.send(frame(8299, REQUEST, 0), Vec::new())?;
    assert_eq!(bus.pop().unwrap()[30], RESET as u8);
    bus.send(frame(8299, DATA, 1), vec![9])?;
    bus.send(frame(8243, DATA, 1), vec![7])?;
    assert_eq!(stream.read(1).await?[0], 7);
    bus.pump(Duration::ZERO)?;
    let update = bus.pop().unwrap();
    assert_eq!(&update[20..24], &8243u32.to_le_bytes());
    assert_eq!(&update[40..44], &1u32.to_le_bytes());
    drop(stream);
    bus.pump(Duration::ZERO)?;
    assert_eq!(bus.pop().unwrap()[30], SHUTDOWN as u8);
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
    assert_eq!(&credit[30..32], &CREDIT_UPDATE.to_le_bytes());
    {
        let mut write = std::pin::pin!(stream.write_all(b"payload"));
        assert!(futures_util::poll!(&mut write).is_pending());
        bus.pump(Duration::ZERO)?;
        write.now_or_never().unwrap()?;
    }
    drop(stream);
    bus.pump(Duration::ZERO)?;
    let data = bus.pop().unwrap();
    assert_eq!(&data[44..], b"payload");
    let end = bus.pop().unwrap();
    assert_eq!(&end[30..32], &SHUTDOWN.to_le_bytes());
    assert_eq!(&end[32..36], &(SHUTDOWN_RCV | SHUTDOWN_SEND).to_le_bytes());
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
    assert_eq!(&bus.pop().unwrap()[30..32], &RESET.to_le_bytes());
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
