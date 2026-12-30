// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise fleet bootstrap through the S3 client with transport retries disabled.
use anyhow::{ensure, Result};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode as Code},
    response::IntoResponse,
    Router,
};
use cellule::{
    bucket::{Bucket, StorageBackend},
    peer_auth::PeerAuth,
};
use object_store::{
    aws::{AmazonS3Builder, S3ConditionalPut},
    RetryConfig,
};
use std::{
    future::IntoFuture,
    sync::{Arc, Mutex},
};

#[tokio::test]
async fn peer_create_requires_a_readable_winner_after_an_ambiguous_write() -> Result<()> {
    #[derive(Debug, Clone, Copy)]
    enum Readback {
        Created,
        Competing,
        Malformed,
        Missing,
        Unavailable,
    }
    use Readback::*;
    for (reply, stored, expected) in [
        (Code::SERVICE_UNAVAILABLE, Created, true),
        (Code::SERVICE_UNAVAILABLE, Competing, true),
        (Code::PRECONDITION_FAILED, Competing, true),
        (Code::SERVICE_UNAVAILABLE, Missing, false),
        (Code::SERVICE_UNAVAILABLE, Unavailable, false),
        (Code::SERVICE_UNAVAILABLE, Malformed, false),
        (Code::FORBIDDEN, Missing, false),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let s3 = Arc::new(
            AmazonS3Builder::new()
                .with_bucket_name("test")
                .with_region("us-east-1")
                .with_endpoint(format!("http://{}", listener.local_addr()?))
                .with_allow_http(true)
                .with_skip_signature(true)
                .with_conditional_put(S3ConditionalPut::ETagMatch)
                .with_retry(RetryConfig {
                    max_retries: 0,
                    ..Default::default()
                })
                .build()?,
        );
        let bucket = Bucket::from_clients(
            s3.clone(),
            s3.clone(),
            s3,
            StorageBackend::S3,
            "test".into(),
            String::new(),
        )?;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        let service = Router::new().route(
            "/test/fleet/peer-auth.json",
            axum::routing::any(move |method: Method, headers: HeaderMap, body: Bytes| {
                let seen = seen.clone();
                async move {
                    let mut calls = seen.lock().unwrap();
                    calls.push((method.clone(), body));
                    if method == Method::PUT {
                        assert_eq!(headers["if-none-match"], "*");
                        return reply.into_response();
                    }
                    if calls.len() == 1 {
                        return Code::NOT_FOUND.into_response();
                    }
                    let value = match stored {
                        Created => calls[1].1.clone(),
                        Competing => Bytes::from(
                            serde_json::json!({"version":1,"key":hex::encode([9;32])}).to_string(),
                        ),
                        Malformed => Bytes::from_static(b"{}"),
                        Unavailable => return Code::SERVICE_UNAVAILABLE.into_response(),
                        Missing => return Code::NOT_FOUND.into_response(),
                    };
                    (
                        [
                            ("etag", "\"test\""),
                            ("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT"),
                        ],
                        value,
                    )
                        .into_response()
                }
            }),
        );
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = axum::serve(listener, service).with_graceful_shutdown(async {
            let _ = stopped.await;
        });
        let (served, result) = tokio::join!(server.into_future(), async {
            let result = PeerAuth::load_or_create(&bucket).await;
            let _ = stop.send(());
            result
        });
        served?;
        let calls = requests.lock().unwrap();
        let methods = calls.iter().map(|(m, _)| m.as_str()).collect::<Vec<_>>();
        let expected_calls = if reply == Code::FORBIDDEN {
            &["GET", "PUT"][..]
        } else {
            &["GET", "PUT", "GET"][..]
        };
        ensure!(methods == expected_calls, "unexpected requests {methods:?}");
        ensure!(
            result.is_ok() == expected,
            "bootstrap result for {reply} {stored:?}"
        );
        if let Ok(key) = result {
            if matches!(stored, Competing) {
                ensure!(key == [9; 32]);
                continue;
            }
            let record: serde_json::Value = serde_json::from_slice(&calls[1].1)?;
            ensure!(record["key"] == hex::encode(key));
        }
    }
    Ok(())
}
