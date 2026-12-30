// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use futures_util::Stream;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll, Wake, Waker},
};

#[derive(Default)]
struct Signals {
    polls: AtomicUsize,
    wakes: AtomicUsize,
    dropped: AtomicBool,
}

impl Wake for Signals {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::AcqRel);
    }
}

struct EmptyBurst {
    signals: Arc<Signals>,
    remaining: usize,
}

impl Stream for EmptyBurst {
    type Item = std::result::Result<Vec<u8>, String>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.signals.polls.fetch_add(1, Ordering::AcqRel);
        if self.remaining == 0 {
            Poll::Ready(None)
        } else {
            self.remaining -= 1;
            Poll::Ready(Some(Ok(Vec::new())))
        }
    }
}

impl Drop for EmptyBurst {
    fn drop(&mut self) {
        self.signals.dropped.store(true, Ordering::Release);
    }
}

fn response(stream: crate::engine_api::HttpChunkStream) -> HttpResponse {
    HttpResponse {
        status: 201,
        body: Vec::new(),
        headers: vec![("x-body".into(), "owned".into())],
        stream: Some(stream),
        websocket: None,
        write_position: None,
        observed_position: None,
    }
}

#[test]
fn ready_empty_body_yields_to_cancellation_and_deadline_owner() {
    let signals = Arc::new(Signals::default());
    let mut body = Box::pin(buffer(
        response(Box::pin(EmptyBurst {
            signals: signals.clone(),
            remaining: 100_000,
        })),
        Some(1024),
    ));
    let wake = Waker::from(signals.clone());
    assert!(
        body.as_mut()
            .poll(&mut Context::from_waker(&wake))
            .is_pending(),
        "a ready-only producer monopolized its owner's poll"
    );
    assert!(signals.polls.load(Ordering::Acquire) < 100_000);
    assert!(
        signals.wakes.load(Ordering::Acquire) > 0,
        "the reader yielded without arranging further progress"
    );
    // Dropping the yielded I/O future is how the enclosing original-deadline,
    // revocation and cancellation owners retire this stream. No new timer or
    // executor is needed, and no release signal is required from the producer.
    drop(body);
    assert!(signals.dropped.load(Ordering::Acquire));
}

#[test]
fn finite_body_keeps_original_bytes_and_headers() {
    let signals = Arc::new(Signals::default());
    let wake = Waker::from(signals);
    let stream = futures_util::stream::iter([Ok(b"beta".to_vec()), Ok(b"gamma".to_vec())]);
    let mut input = response(Box::pin(stream));
    input.body = b"alpha".to_vec();
    let mut body = Box::pin(buffer(input, Some(1024)));
    let Poll::Ready(Ok(result)) = body.as_mut().poll(&mut Context::from_waker(&wake)) else {
        panic!("finite buffered response did not complete");
    };
    assert_eq!(result.status, 201);
    assert_eq!(result.headers, [("x-body".into(), "owned".into())]);
    assert_eq!(result.body, b"alphabetagamma");
    assert!(result.stream.is_none());
}

#[test]
fn oversized_body_preserves_typed_refusal() {
    let wake = Waker::from(Arc::new(Signals::default()));
    let stream = futures_util::stream::iter([Ok(vec![1; 2048])]);
    let mut body = Box::pin(buffer(response(Box::pin(stream)), Some(1024)));
    let Poll::Ready(Err(error)) = body.as_mut().poll(&mut Context::from_waker(&wake)) else {
        panic!("oversized body did not refuse");
    };
    assert_eq!(
        error.downcast_ref::<consensus::CommandFailure>(),
        Some(&consensus::CommandFailure::Overloaded)
    );
}

/// An endless producer of equal chunks, as from a stream that never closes.
struct Endless {
    signals: Arc<Signals>,
    chunk: usize,
}

impl Stream for Endless {
    type Item = std::result::Result<Vec<u8>, String>;

    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.signals.polls.fetch_add(1, Ordering::AcqRel);
        Poll::Ready(Some(Ok(vec![7; self.chunk])))
    }
}

impl Drop for Endless {
    fn drop(&mut self) {
        self.signals.dropped.store(true, Ordering::Release);
    }
}

#[test]
fn request_bodies_fill_their_bound_exactly_and_stop_at_the_first_excess() {
    let wake = Waker::from(Arc::new(Signals::default()));
    let fits = futures_util::stream::iter([Ok(vec![1; 600]), Ok(vec![2; 424])]);
    let mut collected = Box::pin(collect(Box::pin(fits), Vec::new(), 1024));
    let Poll::Ready(Ok(bytes)) = collected.as_mut().poll(&mut Context::from_waker(&wake)) else {
        panic!("a body at its bound did not complete");
    };
    assert_eq!(bytes.len(), 1024);
    assert_eq!((bytes[599], bytes[600]), (1, 2));

    let signals = Arc::new(Signals::default());
    let endless = Endless {
        signals: signals.clone(),
        chunk: 512,
    };
    let mut collected = Box::pin(collect(Box::pin(endless), Vec::new(), 1024));
    let Poll::Ready(Err(error)) = collected.as_mut().poll(&mut Context::from_waker(&wake)) else {
        panic!("an endless body did not refuse at its bound");
    };
    assert_eq!(
        error.downcast_ref::<consensus::CommandFailure>(),
        Some(&consensus::CommandFailure::Overloaded)
    );
    // Two chunks fill the bound; the third exceeds it and nothing more is read.
    assert_eq!(signals.polls.load(Ordering::Acquire), 3);
    assert!(signals.dropped.load(Ordering::Acquire));
}
