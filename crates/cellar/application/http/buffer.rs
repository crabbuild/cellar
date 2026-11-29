// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared HTTP result-byte bounds, independent of dispatch and SQL owners.
use crate::application::consensus;
use crate::engine_api::HttpResponse;
use anyhow::Result;
use futures_util::StreamExt;

#[cfg(test)]
#[path = "buffer_tests.rs"]
mod tests;

pub(crate) async fn buffer(
    mut response: HttpResponse,
    limit: Option<usize>,
) -> Result<HttpResponse> {
    let Some(limit) = limit else {
        return Ok(response);
    };
    anyhow::ensure!(
        response.websocket.is_none(),
        consensus::CommandFailure::UnsupportedCapability
    );
    let headers = response
        .headers
        .iter()
        .try_fold(0usize, |bytes, (name, value)| {
            bytes
                .checked_add(name.len())
                .and_then(|n| n.checked_add(value.len()))
        })
        .ok_or(consensus::CommandFailure::Overloaded)?;
    let maximum = limit
        .checked_sub(headers)
        .and_then(|n| n.checked_sub(64))
        .ok_or(consensus::CommandFailure::Overloaded)?;
    anyhow::ensure!(
        response.body.len() <= maximum,
        consensus::CommandFailure::Overloaded
    );
    if let Some(mut stream) = response.stream.take() {
        let mut chunks = 0;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(anyhow::Error::msg)?;
            anyhow::ensure!(
                chunk.len() <= maximum - response.body.len(),
                consensus::CommandFailure::Overloaded
            );
            response.body.extend_from_slice(&chunk);
            chunks += 1;
            if chunks == 32 {
                // The byte bound does not limit ready empty chunks. Return
                // control to the enclosing deadline/cancellation owner even
                // when the producer never yields, without spawning more work.
                let mut yielded = false;
                std::future::poll_fn(|cx| {
                    if yielded {
                        std::task::Poll::Ready(())
                    } else {
                        yielded = true;
                        cx.waker().wake_by_ref();
                        std::task::Poll::Pending
                    }
                })
                .await;
                chunks = 0;
            }
        }
    }
    Ok(response)
}
