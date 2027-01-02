// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::fleet_catalog::service_grants::READ_MS;
use futures_util::{stream::FuturesUnordered, StreamExt};
use std::collections::BTreeSet;
use tokio::io::AsyncReadExt;
use tokio::{net::TcpListener, sync::watch};
use tokio_rustls::TlsAcceptor;

struct Server<'a> {
    catalog: &'a FleetCatalog,
    scope: Digest,
    pin: Digest,
    allowed: BTreeSet<(Digest, Digest)>,
    tls: TlsAcceptor,
    verifier: Arc<dyn rustls::server::danger::ClientCertVerifier>,
}

impl FleetCatalog {
    /// Run a read-only service relay in this catalog's execution domain.
    /// Provision a dedicated identity. Each entry authorizes one reader TLS
    /// fingerprint for one capability digest. Stop and replace the listener to
    /// change either set of credentials. Stop also cancels outstanding reads.
    /// Use a separate catalog in Granted mode, without an upstream relay.
    pub async fn serve_service_reads(
        &self,
        socket: TcpListener,
        tls: &FleetServiceCredentials,
        allowed: BTreeSet<(Digest, Digest)>,
        max_connections: NonZeroU16,
        mut stop: watch::Receiver<bool>,
    ) -> Result<()> {
        if self.inner.heartbeat_io.relay.is_some()
            || allowed.is_empty()
            || allowed.len() > 65536
            || allowed.iter().any(|(pin, capability)| {
                *pin == [0; 32] || *pin == tls.fingerprint() || *capability == [0; 32]
            })
        {
            return Err(Error::Invalid("service relay authorization"));
        }
        let server = Server {
            catalog: self,
            scope: self.catalog_id()?,
            pin: tls.fingerprint(),
            allowed,
            tls: TlsAcceptor::from(tls.worker_tls(PROTOCOL).1),
            verifier: rustls::server::WebPkiClientVerifier::builder_with_provider(
                tls.reader_roots()
                    .map_err(|_| Error::Invalid("reader roots"))?,
                Arc::new(rustls::crypto::ring::default_provider()),
            )
            .build()
            .map_err(|_| Error::Invalid("reader verifier"))?,
        };
        self.service_domain().run(async {
            let mut sessions = FuturesUnordered::new();
            while !*stop.borrow() && stop.has_changed().is_ok() {
                asyncrt::select! {
                    _ = stop.changed() => (),
                    incoming = socket.accept(), if sessions.len() < usize::from(max_connections.get()) => {
                        let (tcp,_) = incoming.map_err(|_| Error::Closed)?;
                        sessions.push(asyncrt::timeout(Duration::from_millis(SESSION_MS), server.session(tcp)));
                    },
                    Some(_) = sessions.next(), if !sessions.is_empty() => (),
                }
            }
            Ok(())
        }).await.map_err(|_|Error::Closed)?
    }
}

impl Server<'_> {
    async fn session(&self, tcp: TcpStream) -> Result<()> {
        let start = sample().wall;
        tcp.set_nodelay(true).map_err(|_| Error::Closed)?;
        let mut stream = asyncrt::timeout(TIMEOUT, self.tls.accept(tcp))
            .await
            .map_err(|_| Error::Unconfirmed)?
            .map_err(|_| Error::Conflict)?;
        let caller = peer(stream.get_ref().1)?;
        let (leaf, chain) = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|c| c.split_first())
            .ok_or(Error::Conflict)?;
        self.verifier
            .verify_client_cert(leaf, chain, horizon(start)?)
            .map_err(|_| Error::Conflict)?;
        if self
            .allowed
            .range((caller, [0; 32])..=(caller, [255; 32]))
            .next()
            .is_none()
        {
            return Err(Error::Conflict);
        }
        let reader = self.catalog.owned_client(self.catalog.service_domain());
        for sequence in 0..QUERIES {
            let request: Request = receive(&mut stream, MAX_REQUEST).await?;
            session_live(start)?;
            if request.sequence != sequence || request.catalog != self.scope {
                return Err(Error::Conflict);
            }
            let op = self.lookup(&reader, caller, request.query);
            // Each channel owns exactly one request. A peer that closes
            // or pipelines another frame cancels the current lookup.
            let mut extra = [0; 1];
            let result = asyncrt::select! {
                _=stream.read(&mut extra)=>return Err(Error::Closed),
                result=request.query.purpose().during(reader.run(TIMEOUT, op))=>result,
            };
            let answer = match result {
                Ok(answer) => answer,
                Err(Error::Conflict) => Answer::Denied,
                Err(Error::Overloaded) => Answer::Busy,
                Err(_) => Answer::Failed,
            };
            session_live(start)?;
            send(
                &mut stream,
                &Reply {
                    catalog: self.scope,
                    sequence,
                    answer,
                },
                MAX_REPLY,
            )
            .await?;
        }
        Ok(())
    }

    async fn lookup(&self, catalog: &FleetCatalog, caller: Digest, query: Query) -> Result<Answer> {
        let policy = catalog.service_read_status();
        if policy.mode != FleetServiceReadMode::Granted {
            return Err(Error::Conflict);
        }
        let Some((cut, start)) = catalog.service_grant(policy.generation).await? else {
            return Ok(Answer::Direct);
        };
        if !catalog
            .allows_service_leaves(cut.head.discovery_denials, caller, Some(self.pin))
            .await?
        {
            return Err(Error::Conflict);
        }
        let authorize = |capability| {
            self.allowed
                .contains(&(caller, capability))
                .then_some(())
                .ok_or(Error::Conflict)
        };
        let answer = match query {
            Query::Page { capability, after } => {
                authorize(capability)?;
                match catalog.relay_page(&cut, capability, after).await? {
                    Some(page) => Answer::Page(page),
                    None => Answer::Missing,
                }
            }
            Query::Resolve(bytes) | Query::Confirm(bytes) => {
                let node = NodeId::new(bytes).map_err(|_| Error::Conflict)?;
                match catalog.heartbeat_endpoint(&cut, node).await? {
                    None => Answer::Missing,
                    Some(endpoint) => {
                        authorize(endpoint.capability_digest)?;
                        let Some(batch) = endpoint.batch else {
                            return Ok(Answer::Direct);
                        };
                        let status = catalog
                            .granted_batch_status(&cut, start, endpoint, batch)
                            .await?;
                        Answer::Endpoint(Box::new(wire::Observation::new(status, sample())?))
                    }
                }
            }
        };
        let now = sample();
        if catalog.service_read_status().generation != policy.generation
            || ![
                now.mono.checked_sub(start.mono),
                now.wall.checked_sub(start.wall),
            ]
            .into_iter()
            .all(|v| v.is_some_and(|ms| ms < READ_MS))
        {
            return Err(Error::Unconfirmed);
        }
        Ok(answer)
    }
}
