// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule::asyncrt::ExecutionDomain;

async fn call(mailbox: &OutboundMailbox, call: Call) -> Result<Event> {
    let bytes = mailbox.exchange(&serde_json::to_vec(&call)?).await?;
    Ok(serde_json::from_slice(&bytes)?)
}

async fn next(mailbox: &OutboundMailbox) -> Result<Delivery> {
    match call(mailbox, Call::Next { wait_ms: 1000 }).await? {
        Event::Request(delivery) => Ok(delivery),
        _ => anyhow::bail!("expected an offered request"),
    }
}

fn request() -> Request {
    Request {
        method: "POST".into(),
        url: "http://api.example.test/work".into(),
        headers: Vec::new(),
        body: RequestBody::Bytes(bytes::Bytes::from_static(b"payload")),
        entrypoint: None,
    }
}

#[tokio::test]
async fn mailbox_repeats_the_offer_and_settles_the_response_once() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let mailbox = Arc::new(OutboundMailbox::new(
                ExecutionControllerLimits::default(),
                1,
                4096,
            )?);
            let proxy = mailbox.clone();
            let destination = "192.0.2.41:80".parse::<SocketAddr>()?;
            let pending = cellule::asyncrt::try_spawn(async move {
                proxy
                    .request(destination, request(), Duration::from_secs(2))
                    .await
            })?;
            let first = next(&mailbox).await?;
            let retried = next(&mailbox).await?;
            assert_eq!(first.id, retried.id);
            assert_eq!(first.destination, destination);
            assert_eq!(STANDARD.decode(retried.body)?, b"payload");
            let refused = mailbox
                .request(destination, request(), Duration::from_secs(2))
                .await
                .err()
                .context("full mailbox accepted another request")?;
            assert_eq!(
                refused.downcast_ref(),
                Some(&ExecutionControllerFailure::Busy)
            );
            assert!(call(
                &mailbox,
                Call::Complete {
                    id: first.id + 1,
                    response: None
                }
            )
            .await
            .is_err());
            for body in ["first", "second"] {
                assert!(matches!(
                    call(
                        &mailbox,
                        Call::Complete {
                            id: first.id,
                            response: Some(Response {
                                status: 204,
                                headers: vec![],
                                body: STANDARD.encode(body),
                            })
                        }
                    )
                    .await?,
                    Event::Completed
                ));
            }
            assert_eq!(pending.await??.body, b"first");
            assert!(matches!(
                call(&mailbox, Call::Next { wait_ms: 0 }).await?,
                Event::Idle
            ));
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn mailbox_revocation_releases_the_proxy_and_refuses_another_poll() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let mailbox = Arc::new(OutboundMailbox::new(
                ExecutionControllerLimits::default(),
                1,
                4096,
            )?);
            let proxy = mailbox.clone();
            let pending = cellule::asyncrt::try_spawn(async move {
                proxy
                    .request("192.0.2.41:80".parse()?, request(), Duration::from_secs(2))
                    .await
            })?;
            let delivery = next(&mailbox).await?;
            mailbox.close()?;
            assert!(pending.await?.is_err());
            let refused = call(&mailbox, Call::Next { wait_ms: 1000 })
                .await
                .err()
                .context("revoked poll succeeded")?;
            assert_eq!(
                refused.downcast_ref(),
                Some(&ExecutionControllerFailure::StaleClaim)
            );
            assert!(call(
                &mailbox,
                Call::Complete {
                    id: delivery.id,
                    response: None
                }
            )
            .await
            .is_err());
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    domain.shutdown().await;
    result
}
