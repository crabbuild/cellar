// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use wasmtime::{Config, Engine, MemoryType};

// Drive the actual IRQ and ABI callback. Make the free-page map unreadable
// on a failed park so a premature read cannot pass this test.
fn answer(host: &mut Host, ram: &SharedMemory, status: i32, invalid_map: bool) -> Result<()> {
    answer_with_blocker(host, ram, status, invalid_map, 0)
}

fn answer_with_blocker(
    host: &mut Host,
    ram: &SharedMemory,
    status: i32,
    invalid_map: bool,
    blocker: i64,
) -> Result<()> {
    assert_eq!(u32::from_le_bytes(get(ram, host.irq)?), 1 << 8);
    put(ram, host.irq, &[0; 4])?;
    let map = if invalid_map {
        ram.data_size() as i64
    } else {
        0
    };
    let args = [
        Val::I32(status),
        Val::I64(blocker),
        Val::I64(map),
        Val::I64(1),
    ];
    let result = host.call("wasm_snapshot_point", ram.into(), &args)?;
    assert_eq!(result, if status == 0 && invalid_map { -16 } else { 0 });
    Ok(())
}

#[test]
fn classify_only_bounded_linux_park_diagnostics() -> Result<()> {
    let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
    let ram = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    for (bytes, expected) in [
        (b"cpu12\0".as_slice(), Blocker::Cpu),
        (b"kworker/1:0[17]:D\0", Blocker::Task),
        (b"a[b[17]:R\0", Blocker::Task),
        (b"cpu\0", Blocker::Unknown),
        (b"cpu1x\0", Blocker::Unknown),
        (b"job[]:D\0", Blocker::Unknown),
        (b"job[x]:S\0", Blocker::Unknown),
        (b"-\0", Blocker::Unknown),
        (&[b'x'; 32], Blocker::Unknown),
    ] {
        put(&ram, 32, bytes)?;
        assert_eq!(park_blocker(&ram, 32), expected);
    }
    for at in [-1, 0, ram.data_size() as i64 - 1, i64::MAX] {
        assert_eq!(park_blocker(&ram, at), Blocker::Unknown);
    }
    assert_eq!(Blocker::Task.settle(), Duration::from_millis(500));
    assert_eq!(Blocker::Cpu.settle(), Duration::from_millis(100));
    assert_eq!(Blocker::Unknown.settle(), Duration::from_millis(10));
    Ok(())
}

async fn exercise() -> Result<()> {
    let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
    let ram = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    let (client, mut bus) = Bus::new();
    bus.init(42, 4096);
    let mut host = Host::new(bus, CancellationToken::new(), Arc::from([]));
    host.irq = 1024;
    put(&ram, 64, b"private[17]:D\0")?;
    put(&ram, 128, b"cpu3\0")?;
    for (cpus, blocker, replies, expected) in [
        (8, 128, &[-16, 0][..], None),
        (8, 128, &[-16, -16][..], Some("blocker Cpu")),
        (8, 64, &[-16, 0][..], None),
        (8, 64, &[-16, -16, 0][..], None),
        (8, 64, &[-16, -16, -16, 0][..], None),
        (16, 64, &[-16, -16, -16, -16][..], Some("blocker Task")),
        (
            8,
            64,
            &[-16, -22][..],
            Some("kernel refused checkpoint (-22)"),
        ),
        (8, 64, &[-16, 0][..], Some("invalid Linux memory range")),
        (1, 64, &[-16][..], Some("blocker Task")),
        (16, 64, &[-22][..], Some("kernel refused checkpoint (-22)")),
        (8, 0, &[-16, 0][..], None),
        (
            16,
            0,
            &[-16, -16][..],
            Some("kernel refused checkpoint (-16)"),
        ),
        (1, 0, &[-16][..], Some("kernel refused checkpoint (-16)")),
        (8, 0, &[-22][..], Some("kernel refused checkpoint (-22)")),
        (8, 0, &[0][..], Some("invalid Linux memory range")),
    ] {
        // Keep the watchdog local to each park sequence, including the
        // case where the guest refuses all four attempts.
        let mut request = std::pin::pin!(asyncrt::timeout(
            Duration::from_secs(5),
            client.checkpoint(cpus)
        ));
        let start = asyncrt::instant();
        for &status in replies {
            loop {
                assert!(futures_util::poll!(&mut request).is_pending());
                host.service(&ram, Duration::ZERO)?;
                if host.capture.is_some() {
                    break;
                }
                asyncrt::sleep(Duration::from_millis(1)).await;
            }
            answer_with_blocker(
                &mut host,
                &ram,
                status,
                status != 0 || expected.is_some(),
                blocker,
            )?;
        }
        if replies.len() > 1 {
            let intervals = (1u32 << (replies.len() - 1)) - 1;
            assert!(start.elapsed() >= park_blocker(&ram, blocker).settle() * intervals);
        }
        let outcome = futures_util::poll!(&mut request);
        let std::task::Poll::Ready(result) = outcome else {
            anyhow::bail!("extra checkpoint attempt for {replies:?}");
        };
        let result = result?;
        match expected {
            None => assert_eq!(result?.cid, 42),
            Some(message) => {
                let error = result.err().context("unexpected checkpoint")?;
                assert!(error.to_string().contains(message), "{error}");
                assert!(!error.to_string().contains("private"));
            }
        }
        assert_eq!(host.bus.len(), 0);
    }

    // Drop the request after notification. A valid map would produce
    // a successful save if the host ignored cancellation at the barrier.
    {
        let mut abandoned = std::pin::pin!(client.checkpoint(8));
        assert!(futures_util::poll!(&mut abandoned).is_pending());
        host.service(&ram, Duration::ZERO)?;
        assert_eq!(u32::from_le_bytes(get(&ram, host.irq)?), 1 << 8);
    }
    put(&ram, host.irq, &[0; 4])?;
    let args = [Val::I32(0), Val::I64(0), Val::I64(0), Val::I64(1)];
    assert_eq!(host.call("wasm_snapshot_point", (&ram).into(), &args)?, -16);
    assert!(host.capture.is_none());
    let mut next = std::pin::pin!(client.checkpoint(8));
    assert!(futures_util::poll!(&mut next).is_pending());
    host.service(&ram, Duration::ZERO)?;
    answer(&mut host, &ram, 0, false)?;
    assert_eq!(next.await?.cid, 42);

    // Cancelling while the guest resumes must not leave a detached retry.
    {
        let mut request = std::pin::pin!(client.checkpoint(4));
        assert!(futures_util::poll!(&mut request).is_pending());
        host.service(&ram, Duration::ZERO)?;
        answer(&mut host, &ram, -16, true)?;
        assert!(futures_util::poll!(&mut request).is_pending());
    }
    asyncrt::sleep(Duration::from_millis(20)).await;
    host.service(&ram, Duration::ZERO)?;
    assert!(host.capture.is_none());
    assert_eq!(get::<4>(&ram, host.irq)?, [0; 4]);
    Ok(())
}

#[tokio::test]
async fn smp_park_retries_are_bounded_by_blocker() -> Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(exercise()).await;
    domain.shutdown().await;
    result?
}
