// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

#[path = "../../../tests/support/wasi_command.rs"]
mod fixture;

async fn send(stream: &mut DuplexStream, op: u32, data: &[u8]) -> Result<()> {
    stream.write_u32_le(op).await?;
    stream.write_u32_le(data.len() as u32).await?;
    stream.write_all(data).await?;
    Ok(())
}

async fn read(stream: &mut DuplexStream, op: u32) -> Result<Vec<u8>> {
    assert_eq!(stream.read_u32_le().await?, op);
    let n = stream.read_u32_le().await? as usize;
    ensure!(n <= 1024);
    let mut buf = vec![0; n];
    stream.read_exact(&mut buf).await?;
    Ok(buf)
}

async fn offer(s: &mut DuplexStream, module: &[u8], change: bool) -> Result<()> {
    offer_with_root(s, module, change, false).await
}

async fn offer_with_root(
    s: &mut DuplexStream,
    module: &[u8],
    change: bool,
    root: bool,
) -> Result<()> {
    let mut start = vec![0; 80];
    start[0] = 3;
    start[4] = 1;
    start[16..24].copy_from_slice(&(module.len() as u64).to_le_bytes());
    start.extend_from_slice(b"\x04\0\0\0echo");
    if root {
        start[12] = 1;
        start.extend_from_slice(b"\x03\0\0\0\x01\0\0\0/");
    }
    send(s, 1, &start).await?;
    let request = read(s, 4).await?;
    assert_eq!((request.len(), request[0]), (20, 1));
    for part in module.chunks(17) {
        send(s, 5, part).await?;
    }
    if change {
        start[25] ^= 1;
    }
    send(s, 6, &start[16..64]).await
}

#[tokio::test]
async fn scratch_opens_only_the_validated_name_and_checks_quota_before_dispatch() -> Result<()> {
    let wasm = fixture::scratch();
    assert!(WasiProgram::compile(&wasm).is_err());
    assert!(WasiProgram::compile_with_inputs(&wasm).is_err());
    let mut program = WasiProgram::compile_with_scratch(&wasm)?;
    assert!(program.check_grant().is_err());
    program.scratch_bytes = Some(4);
    let (host, mut guest) = tokio::io::duplex(128);
    let peer = async {
        offer_with_root(&mut guest, &wasm, false, true).await?;
        assert_eq!(read(&mut guest, 28).await?, b"\x03\0\0\0/tmp/kw-work");
        send(&mut guest, 2, &[0; 4]).await?;
        assert_eq!(
            read(&mut guest, 25).await?,
            b"\x03\0\0\0\xc2\0\x02\0/tmp/kw-work/x"
        );
        send(&mut guest, 2, &[0, 0, 0, 0, 4, 0, 0, 0]).await?;
        for offset in [1u64 << 30, 0] {
            let req = read(&mut guest, 20).await?;
            assert_eq!(&req[..8], &[4, 0, 0, 0, 0, 0, 0, 0]);
            assert_eq!(req[8..], offset.to_le_bytes());
            let mut response = vec![0; 4];
            response.extend(offset.to_le_bytes());
            send(&mut guest, 2, &response).await?;
        }
        assert_eq!(read(&mut guest, 18).await?, [4, 0, 0, 0, 1, 0, 255, 10]);
        send(&mut guest, 2, &[0, 0, 0, 0, 4, 0, 0, 0]).await?;
        // Invalid positional writes must issue no Linux calls.
        for offset in [0u64, 4] {
            let req = read(&mut guest, 20).await?;
            assert_eq!(&req[..8], &[4, 0, 0, 0, 0, 0, 0, 0]);
            assert_eq!(req[8..], offset.to_le_bytes());
            let mut response = vec![0; 4];
            response.extend(offset.to_le_bytes());
            send(&mut guest, 2, &response).await?;
            if offset == 0 {
                assert_eq!(read(&mut guest, 18).await?, [4, 0, 0, 0, 1, 0, 255, 10]);
                send(&mut guest, 2, &[0, 0, 0, 0, 4, 0, 0, 0]).await?;
            }
        }
        assert_eq!(
            read(&mut guest, 20).await?,
            [4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
        );
        send(&mut guest, 2, &[0; 12]).await?;
        assert_eq!(read(&mut guest, 16).await?, [4, 0, 0, 0, 4, 0, 0, 0]);
        send(&mut guest, 2, &[0, 0, 0, 0, 1, 0, 255, 10]).await?;
        assert_eq!(read(&mut guest, 18).await?, [1, 0, 0, 0, 1, 0, 255, 10]);
        send(&mut guest, 2, &[0, 0, 0, 0, 4, 0, 0, 0]).await?;
        assert_eq!(read(&mut guest, 3).await?, [0; 4]);
        Ok::<_, anyhow::Error>(())
    };
    let (status, ()) = futures_util::future::try_join(program.serve(host), peer).await?;
    assert_eq!(status, 0);
    Ok(())
}

#[tokio::test]
async fn wasi_input_requests_use_only_approved_linux_descriptors() -> Result<()> {
    let bytes = fixture::input();
    assert!(WasiProgram::compile(&bytes).is_err());
    let mut program = WasiProgram::compile_with_inputs(&bytes)?;
    program.inputs = Some(super::super::Input::new([
        ("a/b".into(), bytes::Bytes::from_static(&[1, 0, 255, 10])),
        ("a/cd".into(), bytes::Bytes::new()),
    ])?);
    let (host, mut guest) = tokio::io::duplex(128);
    let peer = async {
        offer_with_root(&mut guest, &program.bytes, false, true).await?;
        // The denied path, write rights and invalid output pointer send no requests.
        assert_eq!(
            read(&mut guest, 25).await?,
            b"\x03\0\0\0\0\0\x02\0/mnt/input/a/b"
        );
        send(&mut guest, 2, &[0, 0, 0, 0, 9, 0, 0, 0]).await?;
        assert_eq!(
            read(&mut guest, 20).await?,
            [9, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0]
        );
        send(&mut guest, 2, &[0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0]).await?;
        // Positional read at byte two, then restore byte one for fd_read.
        for offset in [2u64, 1] {
            let seek = read(&mut guest, 20).await?;
            assert_eq!(&seek[..8], &[9, 0, 0, 0, 0, 0, 0, 0]);
            assert_eq!(&seek[8..], offset.to_le_bytes());
            let mut response = vec![0; 4];
            response.extend(offset.to_le_bytes());
            send(&mut guest, 2, &response).await?;
            if offset == 2 {
                assert_eq!(read(&mut guest, 16).await?, [9, 0, 0, 0, 2, 0, 0, 0]);
                send(&mut guest, 2, &[0, 0, 0, 0, 255, 10]).await?;
            }
        }
        assert_eq!(read(&mut guest, 16).await?, [9, 0, 0, 0, 64, 0, 0, 0]);
        send(&mut guest, 2, &[0, 0, 0, 0, 0, 255, 10]).await?;
        assert_eq!(read(&mut guest, 18).await?, [1, 0, 0, 0, 0, 255, 10]);
        send(&mut guest, 2, &[0, 0, 0, 0, 3, 0, 0, 0]).await?;
        assert_eq!(read(&mut guest, 21).await?, 9u32.to_le_bytes());
        send(&mut guest, 2, &[0; 4]).await?;
        // The nested directory remains private. Only the resolved leaf
        // crosses vsock, after the virtual preopen has been closed.
        assert_eq!(
            read(&mut guest, 25).await?,
            b"\x03\0\0\0\0\0\x02\0/mnt/input/a/b"
        );
        send(&mut guest, 2, &[0, 0, 0, 0, 10, 0, 0, 0]).await?;
        assert_eq!(read(&mut guest, 21).await?, 10u32.to_le_bytes());
        send(&mut guest, 2, &[0; 4]).await?;
        assert_eq!(read(&mut guest, 3).await?, [0; 4]);
        Ok::<_, anyhow::Error>(())
    };
    let (status, ()) = futures_util::future::try_join(program.serve(host), peer).await?;
    assert_eq!(status, 0);
    let (host, mut guest) = tokio::io::duplex(128);
    let (result, offered) =
        futures_util::future::join(program.serve(host), offer(&mut guest, &bytes, false)).await;
    offered?;
    assert!(result.unwrap_err().to_string().contains("input preopen"));
    Ok(())
}

#[tokio::test]
async fn program_exchanges_binary_io_and_exit_with_linux_peer() -> Result<()> {
    let program = WasiProgram::compile(&fixture::echo())?;
    for _ in 0..2 {
        let (host, mut guest) = tokio::io::duplex(17);
        let peer = async {
            offer(&mut guest, &program.bytes, false).await?;
            assert_eq!(read(&mut guest, 16).await?, [0, 0, 0, 0, 64, 0, 0, 0]);
            send(&mut guest, 2, &[0, 0, 0, 0, 0, 255, 10]).await?;
            for fd in [1, 2] {
                assert_eq!(read(&mut guest, 18).await?, [fd, 0, 0, 0, 0, 255, 10]);
                send(&mut guest, 2, &[0, 0, 0, 0, 3, 0, 0, 0]).await?;
            }
            assert_eq!(read(&mut guest, 3).await?, [7, 0, 0, 0]);
            Ok::<_, anyhow::Error>(())
        };
        let (status, ()) = futures_util::future::try_join(program.serve(host), peer).await?;
        assert_eq!(status, 7);
    }
    Ok(())
}

#[tokio::test]
async fn service_rejects_wrong_program_identity_size_and_protocol() -> Result<()> {
    let program = WasiProgram::compile(&fixture::echo())?;
    for replace in [true, false] {
        let (host, mut guest) = tokio::io::duplex(4096);
        let mut bytes = program.bytes.to_vec();
        if replace {
            *bytes.last_mut().unwrap() ^= 1;
        }
        let (result, sent) =
            futures_util::future::join(program.serve(host), offer(&mut guest, &bytes, !replace))
                .await;
        sent?;
        assert!(result.is_err());
    }
    for header in [
        [1, 0, 0, 0, 0xff, 0xff, 0xff, 0xff],
        [7, 0, 0, 0, 0, 0, 0, 0],
    ] {
        let (host, mut guest) = tokio::io::duplex(16);
        guest.write_all(&header).await?;
        assert!(program.serve(host).await.is_err());
    }
    Ok(())
}

#[test]
fn module_approval_rejects_foreign_imports_and_oversize() {
    let mut module = fixture::echo();
    let off = module.windows(7).position(|s| s == b"fd_read").unwrap();
    module[off..off + 7].copy_from_slice(b"fd_seek");
    assert!(WasiProgram::compile(&module).is_err());
    assert!(WasiProgram::compile(&vec![0; 513 << 10]).is_err());
}

#[tokio::test]
async fn service_rejects_an_impossible_write_count() -> Result<()> {
    let program = WasiProgram::compile(&fixture::echo())?;
    let (host, mut guest) = tokio::io::duplex(128);
    let peer = async {
        offer(&mut guest, &program.bytes, false).await?;
        read(&mut guest, 16).await?;
        send(&mut guest, 2, &[0, 0, 0, 0, 5]).await?;
        assert_eq!(read(&mut guest, 18).await?, [1, 0, 0, 0, 5]);
        send(&mut guest, 2, &[0, 0, 0, 0, 2, 0, 0, 0]).await
    };
    let (result, sent) = futures_util::future::join(program.serve(host), peer).await;
    sent?;
    let error = result.unwrap_err();
    assert!(format!("{error:#}").contains("excessive WASI write count"));
    Ok(())
}

#[tokio::test]
async fn infinite_command_exhausts_its_own_fuel() -> Result<()> {
    let program = WasiProgram::compile(&fixture::command(true))?;
    let (host, mut guest) = tokio::io::duplex(128);
    let (result, sent) = futures_util::future::join(
        program.serve(host),
        offer(&mut guest, &program.bytes, false),
    )
    .await;
    sent?;
    let error = result.unwrap_err();
    assert!(format!("{error:#}").contains("fuel"));
    Ok(())
}

#[tokio::test]
async fn threaded_program_reuses_code_and_isolates_shared_memory() -> Result<()> {
    let bytes = fixture::threads(false, false);
    assert!(WasiProgram::compile(&bytes).is_err());
    assert!(WasiProgram::compile_threaded(&fixture::echo()).is_err());
    assert!(WasiProgram::compile_threaded(&fixture::threads(true, false)).is_err());
    let program = WasiProgram::compile_threaded(&bytes)?;
    for _ in 0..2 {
        let (host, mut guest) = tokio::io::duplex(128);
        let peer = async {
            offer(&mut guest, &bytes, false).await?;
            assert_eq!(read(&mut guest, 3).await?, 18u32.to_le_bytes());
            Ok::<_, anyhow::Error>(())
        };
        let (code, ()) = futures_util::future::try_join(program.serve(host), peer).await?;
        assert_eq!(code, 18);
    }
    let program = WasiProgram::compile_threaded(&fixture::threads(false, true))?;
    let (host, mut guest) = tokio::io::duplex(128);
    let (result, sent) = futures_util::future::join(
        program.serve(host),
        offer(&mut guest, &program.bytes, false),
    )
    .await;
    sent?;
    assert!(format!("{:#}", result.unwrap_err()).contains("unreachable"));
    Ok(())
}
