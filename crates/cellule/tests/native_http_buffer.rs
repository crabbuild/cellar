// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Own the collector's real tests without compiling the whole library harness.
//! The source is the production collector, using the normal library's actual
//! HTTP values and failure types; no storage/dispatch contract is substituted.
use cellule::engine_api;

mod application {
    pub use cellule::sdk::consensus;
}

#[path = "../application/http/buffer.rs"]
mod collector;

#[test]
fn finite_ready_body_resumes_after_yields_without_losing_bytes() {
    use std::{
        future::Future,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        task::{Context, Poll, Wake, Waker},
    };

    struct WakeCount(AtomicUsize);

    impl Wake for WakeCount {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
    let waker = Waker::from(wakes.clone());
    let stream = futures_util::stream::iter(
        (0u16..1024).map(|value| Ok::<_, String>(value.to_be_bytes().to_vec())),
    );
    let input = engine_api::HttpResponse {
        status: 200,
        headers: Vec::new(),
        body: b"prefix".to_vec(),
        stream: Some(Box::pin(stream)),
        websocket: None,
        write_position: None,
        observed_position: None,
    };
    let mut body = Box::pin(collector::buffer(input, Some(8192)));
    let mut result = None;
    for _ in 0..4096 {
        let before = wakes.0.load(Ordering::SeqCst);
        match body.as_mut().poll(&mut Context::from_waker(&waker)) {
            Poll::Ready(response) => {
                result = Some(response.expect("finite ready body refused"));
                break;
            }
            Poll::Pending => assert!(
                wakes.0.load(Ordering::SeqCst) > before,
                "ready-only body stalled without waking its owner"
            ),
        }
    }
    let response = result.expect("finite ready body never reached EOF after yielding");
    let mut expected = b"prefix".to_vec();
    for value in 0u16..1024 {
        expected.extend_from_slice(&value.to_be_bytes());
    }
    assert_eq!(response.body, expected);
    assert!(response.stream.is_none());
    assert!(
        wakes.0.load(Ordering::SeqCst) > 0,
        "ready burst never yielded"
    );
}
