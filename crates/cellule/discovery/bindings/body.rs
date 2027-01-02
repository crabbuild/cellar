// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A zero length ends a body. EOF before that marker is a failed transfer.
//! The response consumer drives both directions, including a handler that
//! begins returning chunks before the request has finished uploading.
use super::*;
use crate::engine_api::HttpChunkStream;
use futures_util::{future::BoxFuture, stream, StreamExt};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(super) const CHUNK: usize = 64 * 1024;

pub(super) type Upload = BoxFuture<'static, Result<()>>;

pub(super) fn once(bytes: Vec<u8>) -> HttpChunkStream {
    Box::pin(stream::once(async move { Ok(bytes) }))
}

pub(super) async fn write(
    writer: &mut (impl AsyncWrite + Unpin),
    mut source: HttpChunkStream,
) -> Result<()> {
    while let Some(chunk) = source.next().await {
        for bytes in chunk.map_err(anyhow::Error::msg)?.chunks(CHUNK) {
            writer.write_u32(bytes.len() as u32).await?;
            writer.write_all(bytes).await?;
            writer.flush().await?;
        }
    }
    writer.write_u32(0).await?;
    writer.flush().await?;
    Ok(())
}

pub(super) fn upload(
    mut writer: impl AsyncWrite + Send + Unpin + 'static,
    source: Option<HttpChunkStream>,
) -> Upload {
    Box::pin(async move {
        if let Some(source) = source {
            write(&mut writer, source).await?;
        }
        std::future::pending().await
    })
}

pub(super) fn read(
    reader: impl AsyncRead + Send + Unpin + 'static,
    upload: Upload,
    permits: impl Send + 'static,
) -> HttpChunkStream {
    Box::pin(stream::try_unfold(
        (reader, upload, permits),
        |(mut reader, mut upload, permits)| async move {
            let result = asyncrt::select! {
                value=chunk(&mut reader) => value,
                failure=&mut upload => failure.map(|_| vec![]),
            };
            let bytes = result.map_err(|_| "Fleet body transfer failed".to_owned())?;
            Ok::<_, String>((!bytes.is_empty()).then_some((bytes, (reader, upload, permits))))
        },
    ))
}

async fn chunk(reader: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
    let len = reader.read_u32().await? as usize;
    ensure!(len <= CHUNK, "oversized Fleet body chunk");
    let mut data = vec![0; len];
    reader.read_exact(&mut data).await?;
    Ok(data)
}

/// Poll the upload alongside the handler. A single reserved chunk bounds
/// prefetch. Once the terminator arrives keep observing caller cancellation
/// through the last response write. No detached pump survives the call.
pub(super) fn incoming(
    mut reader: impl AsyncRead + Unpin + Send + 'static,
    streamed: bool,
) -> (Option<HttpChunkStream>, Upload) {
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    let source = streamed.then(|| {
        Box::pin(stream::unfold(receiver, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })) as HttpChunkStream
    });
    let monitor = Box::pin(async move {
        if streamed {
            loop {
                let slot = sender.reserve().await.ok();
                let value = chunk(&mut reader).await?;
                if value.is_empty() {
                    break;
                }
                if let Some(slot) = slot {
                    slot.send(Ok(value));
                }
            }
        }
        drop(sender);
        let _ = reader.read_u8().await;
        anyhow::bail!("Fleet service caller disconnected")
    });
    (source, monitor)
}
