// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use wasmtime::{Config, Engine, MemoryType};

// Drive the actual IRQ and ABI callback. Make the free-page map unreadable
// on a failed park so a premature read cannot pass this test.
fn answer(host: &mut Host, ram: &SharedMemory, status: i32, invalid_map: bool) -> Result<()> {
    assert_eq!(u32::from_le_bytes(get(ram, host.irq)?), 1 << 8);
    put(ram, host.irq, &[0; 4])?;
    let map = if invalid_map {
        ram.data_size() as i64
    } else {
        0
    };
    let args = [Val::I32(status), Val::I64(0), Val::I64(map), Val::I64(1)];
    let result = host.call("wasm_snapshot_point", ram.into(), &args)?;
    assert_eq!(result, if status == 0 && invalid_map { -16 } else { 0 });
    Ok(())
}

async fn exercise() -> Result<()> {
    let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
    let ram = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    let (client, mut bus) = Bus::new();
    bus.init(42, 4096);
    let mut host = Host::new(bus, CancellationToken::new(), Arc::from([]));
    host.irq = 1024;
    for (cpus, replies, expected) in [
        (8, &[-16, 0][..], None),
        (16, &[-16, -16][..], Some("kernel refused checkpoint (-16)")),
        (1, &[-16][..], Some("kernel refused checkpoint (-16)")),
        (8, &[-22][..], Some("kernel refused checkpoint (-22)")),
        (8, &[0][..], Some("invalid Linux memory range")),
    ] {
        let mut request = std::pin::pin!(client.checkpoint(cpus));
        for &status in replies {
            loop {
                assert!(futures_util::poll!(&mut request).is_pending());
                host.service(&ram, Duration::ZERO)?;
                if host.capture.is_some() {
                    break;
                }
                asyncrt::sleep(Duration::from_millis(1)).await;
            }
            answer(&mut host, &ram, status, status != 0 || expected.is_some())?;
        }
        let outcome = futures_util::poll!(&mut request);
        let std::task::Poll::Ready(result) = outcome else {
            anyhow::bail!("extra checkpoint attempt for {replies:?}");
        };
        match expected {
            None => assert_eq!(result?.cid, 42),
            Some(message) => {
                let error = result.err().context("unexpected checkpoint")?;
                assert!(error.to_string().contains(message), "{error}");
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
async fn only_smp_park_busy_can_request_one_more_checkpoint() -> Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async { asyncrt::timeout(Duration::from_secs(5), exercise()).await })
        .await;
    domain.shutdown().await;
    result??
}
