// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use tokio::io::duplex;

#[tokio::test]
async fn duplex_without_input_until_first_output() -> Result<()> {
    let test = async {
        let (mut writer, mut reader) = duplex(1024);
        let (mut stdout, stdout_reader) = duplex(31);
        let (tx, rx) = mpsc::channel(1);
        let (events, mut consume) = mpsc::channel(1);
        let mut io = CommandIo::default();
        io.output = Some(events);
        io.upload(2 << 20, rx)?;
        let pipes = Pipes::take(&mut io, Profile::new(16, 256)?, 1024)?;
        let mut guest = CommandIo::default();
        let channels = pipes.spec().attach(&mut guest)?;
        let parent = pipes.transfer(&mut writer, stdout_reader, b"test".to_vec(), 8);
        let child = async move {
            ensure!(reader.read_u32_le().await? == 16);
            ensure!(reader.read_u32_le().await? == 256);
            ensure!(reader.read_u32_le().await? == 4);
            let mut frame = [0u8; 4];
            reader.read_exact(&mut frame).await?;
            ensure!(&frame == b"test");
            let run = async move {
                let output = guest.output.take().unwrap();
                let (_, mut data) = guest.take_upload()?.unwrap();
                output.send(OutputChunk::Stdout(b"GO".to_vec())).await?;
                let mut total = 0;
                while let Some(bytes) = data.recv().await {
                    ensure!(bytes.iter().all(|b| *b == 255));
                    total += bytes.len();
                }
                ensure!(total == 2 << 20);
                output.send(OutputChunk::Stderr(b"OK".to_vec())).await?;
                Ok::<_, anyhow::Error>(())
            };
            channels.drive(reader, &mut stdout, run).await?;
            stdout.write_all(b"reply").await?;
            Ok::<_, anyhow::Error>(())
        };
        let app = async move {
            assert_eq!(
                consume.recv().await.unwrap(),
                OutputChunk::Stdout(b"GO".to_vec())
            );
            for _ in 0..32 {
                tx.send(vec![255; 65536]).await?;
            }
            drop(tx);
            assert_eq!(
                consume.recv().await.unwrap(),
                OutputChunk::Stderr(b"OK".to_vec())
            );
            Ok::<_, anyhow::Error>(())
        };
        let (reply, _, _) = futures_util::future::try_join3(parent, child, app).await?;
        assert_eq!(reply, b"reply");
        Ok::<_, anyhow::Error>(())
    };
    let domain = cellule::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(cellule::asyncrt::timeout(
            std::time::Duration::from_secs(20),
            test,
        ))
        .await;
    domain.shutdown().await;
    result??
}

#[tokio::test]
async fn reject_partial_and_out_of_range() -> Result<()> {
    for response in [
        &b""[..],
        b"\x03",
        b"\x01\xff\xff\xff\xff",
        b"\x01\x01\0\0\0",
        b"\0larger",
    ] {
        let mut io = CommandIo::default();
        let (events, _rx) = mpsc::channel(1);
        io.output = Some(events);
        let pipes = Pipes::take(&mut io, Profile::BASE, 1)?;
        let error = pipes
            .transfer(tokio::io::sink(), response, b"xxxx".to_vec(), 4)
            .await
            .unwrap_err();
        // A malformed reply after dispatch never proves the guest did not run.
        ensure!(!error.is::<Validation>());
        if response.is_empty() {
            ensure!(error.to_string().contains("worker disconnected"));
            ensure!(
                error.downcast_ref::<std::io::Error>().unwrap().kind()
                    == std::io::ErrorKind::UnexpectedEof
            );
        }
    }
    for size in [0, 2, 4] {
        let (tx, rx) = mpsc::channel(1);
        tx.send(vec![0; size]).await?;
        drop(tx);
        let mut io = CommandIo::default();
        io.upload(3, rx)?;
        let pipes = Pipes::take(&mut io, Profile::BASE, 1)?;
        let error = pipes
            .transfer(tokio::io::sink(), &b"\0reply"[..], vec![0; 4], 8)
            .await
            .unwrap_err();
        ensure!(!error.is::<Validation>());
    }
    Ok(())
}
