// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The same Cache conformance assertions with an explicit stream-size profile.
use anyhow::Result;
use cellule::sdk::{
    cache::{Error as CacheError, MatchOptions},
    http::Response,
    Context, Request,
};
use futures_util::Stream;
use std::{
    collections::VecDeque,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    task::{Context as TaskContext, Poll},
};

struct Producer {
    chunks: VecDeque<std::result::Result<Vec<u8>, String>>,
    pulls: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}

impl Stream for Producer {
    type Item = std::result::Result<Vec<u8>, String>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.pulls.fetch_add(1, Ordering::SeqCst);
        Poll::Ready(self.chunks.pop_front())
    }
}

impl Drop for Producer {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

fn producer(
    chunks: VecDeque<std::result::Result<Vec<u8>, String>>,
) -> (Producer, Arc<AtomicUsize>, Arc<AtomicBool>) {
    let pulls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    (
        Producer {
            chunks,
            pulls: pulls.clone(),
            dropped: dropped.clone(),
        },
        pulls,
        dropped,
    )
}

fn request(url: &str, method: &str, headers: Vec<(String, String)>) -> Request {
    Request {
        url: url.into(),
        method: method.into(),
        headers,
        body: Vec::new().into(),
        entrypoint: None,
    }
}

pub async fn check(context: &Context, chunk_bytes: usize) -> Result<()> {
    let storage = context.caches();
    assert!(storage.open("").is_ok());
    assert!(storage.open(&"🐟".repeat(511)).is_ok());
    assert_eq!(
        storage
            .open(&"🐟".repeat(512))
            .unwrap_err()
            .downcast_ref::<CacheError>(),
        Some(&CacheError::NameTooLong)
    );
    assert!(storage.open_utf16(&[0xd800]).is_ok());
    for cache in [storage.default(), storage.open("named")?] {
        for key in ["relative", "file:///asset", "ftp://cache/key"] {
            assert_eq!(
                cache
                    .match_request(context, key, MatchOptions::default())
                    .await
                    .err()
                    .unwrap()
                    .downcast_ref::<CacheError>(),
                Some(&CacheError::InvalidUrl)
            );
            assert!(cache
                .delete(context, key, MatchOptions::default())
                .await
                .is_err());
        }
        for (key, status, headers, error) in [
            (
                request("https://cache/key", "POST", Vec::new()),
                200,
                Vec::new(),
                CacheError::NonGet,
            ),
            (
                request("https://cache/key", "GET", Vec::new()),
                206,
                Vec::new(),
                CacheError::PartialResponse,
            ),
            (
                request("https://cache/key", "GET", Vec::new()),
                200,
                vec![("Vary".into(), "accept, *".into())],
                CacheError::VaryStar,
            ),
        ] {
            let (stream, pulls, dropped) = producer(VecDeque::from([Ok(b"unpulled".to_vec())]));
            let mut response = Response::streaming(status, Box::pin(stream), headers);
            assert_eq!(
                cache
                    .put(context, &key, &mut response)
                    .await
                    .unwrap_err()
                    .downcast_ref::<CacheError>(),
                Some(&error)
            );
            assert!(!response.body_used());
            assert_eq!(pulls.load(Ordering::SeqCst), 0);
            drop(response);
            assert!(dropped.load(Ordering::SeqCst));
        }
        let mut null = Response::empty(204, Vec::new());
        cache.put(context, "https://cache/key", &mut null).await?;
        assert!(!null.body_used());
        let mut bytes = Response::new(200, vec![239, 187, 191, 255], Vec::new());
        cache.put(context, "https://cache/key", &mut bytes).await?;
        assert!(bytes.body_used());
        assert_eq!(bytes.text(context).await?, "�");
        assert_eq!(
            cache
                .put(context, "https://cache/key", &mut bytes)
                .await
                .unwrap_err()
                .downcast_ref::<CacheError>(),
            Some(&CacheError::UsedBody)
        );
        assert_eq!(bytes.into_http(context)?.body, vec![239, 187, 191, 255]);
        let (stream, pulls, dropped) = producer(VecDeque::from([
            Ok(vec![4; chunk_bytes]),
            Ok(vec![5; chunk_bytes]),
        ]));
        let mut response = Response::streaming(200, Box::pin(stream), Vec::new());
        cache
            .put(context, "https://cache/key", &mut response)
            .await?;
        assert!(response.body_used());
        assert_eq!(pulls.load(Ordering::SeqCst), 3);
        assert!(dropped.load(Ordering::SeqCst));
        let materialized = response.into_http(context)?;
        assert_eq!(
            materialized.body,
            [vec![4; chunk_bytes], vec![5; chunk_bytes]].concat()
        );
        assert!(materialized.stream.is_none());
        let (stream, _, dropped) = producer(VecDeque::from([
            Ok(vec![1]),
            Err("producer failure".into()),
        ]));
        let mut failed = Response::streaming(200, Box::pin(stream), Vec::new());
        assert_eq!(
            cache
                .put(context, "https://cache/key", &mut failed)
                .await
                .unwrap_err()
                .to_string(),
            "producer failure"
        );
        assert!(failed.body_used());
        assert!(dropped.load(Ordering::SeqCst));
        let post = request("https://cache/key", "POST", Vec::new());
        assert!(cache
            .match_request(
                context,
                &post,
                MatchOptions {
                    ignore_method: true
                }
            )
            .await?
            .is_none());
        assert!(
            !cache
                .delete(context, "https://cache/key", MatchOptions::default())
                .await?
        );
        let mut json = Response::new(
            200,
            [b"\xef\xbb\xbf".as_slice(), br#"{"lone":"\ud800"}"#].concat(),
            Vec::new(),
        );
        let value = json.json(context).await?;
        assert_eq!(
            value
                .property(&"lone".encode_utf16().collect::<Vec<_>>())?
                .unwrap()
                .root,
            cellule::native::clone::Value::String(vec![0xd800])
        );
    }
    Ok(())
}
