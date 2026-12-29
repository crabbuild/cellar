// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Inspect only a bounded first flight. Bytes remain in smoltcp's receive
//! window until the policy decision and the normal metered write.
use rustls::server::Acceptor;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Decision {
    Pending,
    Deny,
    Allow,
}

pub(super) fn tls(name: &str, mut input: &[u8]) -> Decision {
    let mut acceptor = Acceptor::default();
    while !input.is_empty() {
        if !matches!(acceptor.read_tls(&mut input), Ok(n) if n != 0) {
            return Decision::Deny;
        }
        match acceptor.accept() {
            Err(_) => return Decision::Deny,
            Ok(None) => continue,
            Ok(Some(hello)) => {
                return if hello
                    .client_hello()
                    .server_name()
                    .is_some_and(|s| s.eq_ignore_ascii_case(name))
                {
                    Decision::Allow
                } else {
                    Decision::Deny
                };
            }
        }
    }
    Decision::Pending
}

pub(super) fn http(name: &str, port: u16, input: &[u8]) -> Decision {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut request = httparse::Request::new(&mut headers);
    match request.parse(input) {
        Ok(httparse::Status::Partial) => return Decision::Pending,
        Ok(httparse::Status::Complete(n)) if n == input.len() => {}
        _ => return Decision::Deny,
    }
    // A single bodyless origin-form request. Never authorize a second
    // request, a protocol switch or a tunnel on this connection.
    if !matches!(request.method, Some("GET" | "HEAD"))
        || !request
            .path
            .is_some_and(|p| p.starts_with('/') && !p.starts_with("//"))
        || !input.ends_with(b"\r\n\r\n")
        || input.windows(2).any(|w| w[1] == b'\n' && w[0] != b'\r')
    {
        return Decision::Deny;
    }
    let expected = format!("{name}:{port}");
    let mut found = false;
    for header in request.headers.iter() {
        if header.name.eq_ignore_ascii_case("Host") {
            if found
                || !(header.value.eq_ignore_ascii_case(expected.as_bytes())
                    || port == 80 && header.value.eq_ignore_ascii_case(name.as_bytes()))
            {
                return Decision::Deny;
            }
            found = true;
        } else if [
            "Transfer-Encoding",
            "Content-Length",
            "Upgrade",
            "Proxy-Connection",
            "Expect",
        ]
        .iter()
        .any(|h| header.name.eq_ignore_ascii_case(h))
            || header.name.eq_ignore_ascii_case("Connection")
                && !header.value.eq_ignore_ascii_case(b"close")
        {
            return Decision::Deny;
        }
    }
    if found {
        Decision::Allow
    } else {
        Decision::Deny
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_request_only() {
        let header = b"GET /jobs HTTP/1.1\r\nHost: Jobs.Example:8080\r\nConnection: close\r\n\r\n";
        for n in 0..header.len() {
            assert_eq!(http("jobs.example", 8080, &header[..n]), Decision::Pending);
        }
        assert_eq!(http("jobs.example", 8080, header), Decision::Allow);
        assert_eq!(http("jobs.example", 80, header), Decision::Deny);
        assert_eq!(http("wrong.example", 8080, header), Decision::Deny);
        assert_eq!(
            http("jobs.example", 8080, &header.repeat(2)),
            Decision::Deny
        );
        for line in [
            "host: jobs.example",
            "Content-Length: 0",
            "Transfer-Encoding: chunked",
            "Upgrade: websocket",
        ] {
            let request = format!("GET / HTTP/1.1\r\nHost: jobs.example\r\n{line}\r\n\r\n");
            assert_eq!(http("jobs.example", 80, request.as_bytes()), Decision::Deny);
        }
    }

    #[test]
    fn fragmented_client_hello_needs_the_exact_name() -> anyhow::Result<()> {
        use rustls::{ClientConfig, ClientConnection, RootCertStore};
        let config =
            ClientConfig::builder_with_provider(rustls::crypto::ring::default_provider().into())
                .with_safe_default_protocol_versions()?
                .with_root_certificates(RootCertStore::empty())
                .with_no_client_auth();
        let mut client = ClientConnection::new(config.into(), "jobs.example".try_into()?)?;
        let mut hello = Vec::new();
        client.write_tls(&mut hello)?;
        assert!(!hello.is_empty());
        for n in 0..hello.len() {
            assert_eq!(tls("jobs.example", &hello[..n]), Decision::Pending);
        }
        assert_eq!(tls("jobs.example", &hello), Decision::Allow);
        assert_eq!(tls("other.example", &hello), Decision::Deny);
        assert_eq!(
            tls("jobs.example", b"GET / HTTP/1.1\r\n\r\n"),
            Decision::Deny
        );
        Ok(())
    }
}
