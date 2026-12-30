// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Encode the guest envelope once. The native queues carry the routing fields
//! from that same envelope so neither engine needs to parse the event again.
use cellule::sdk::{rpc::Limits, CellIdentity};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Serialize)]
struct Identity<'a> {
    class: &'a str,
    epoch: String,
    name: Option<&'a str>,
    scope: &'a str,
}

impl<'a> From<&'a CellIdentity> for Identity<'a> {
    fn from(id: &'a CellIdentity) -> Self {
        Self {
            class: &id.class,
            // A JavaScript Number cannot represent every native epoch.
            epoch: id.epoch.to_string(),
            name: id.name.as_deref(),
            scope: &id.scope,
        }
    }
}

pub(crate) struct Frame {
    pub(super) json: String,
    pub(super) object: Option<u64>,
    #[cfg(feature = "embed")]
    pub(super) rpc: bool,
}

impl Frame {
    pub(crate) fn encode(
        kind: &str,
        event: Value,
        object: Option<u64>,
        class: Option<&str>,
        identity: Option<&CellIdentity>,
        rpc_limits: BTreeMap<String, Limits>,
    ) -> serde_json::Result<Self> {
        #[derive(Serialize)]
        struct Envelope<'a> {
            class: Option<&'a str>,
            event: Value,
            identity: Option<Identity<'a>>,
            kind: &'a str,
            object: Option<u64>,
            rpc_limits: BTreeMap<String, Limits>,
        }
        let json = serde_json::to_string(&Envelope {
            class,
            event,
            identity: identity.map(Identity::from),
            kind,
            object,
            rpc_limits,
        })?;
        Ok(Self {
            json,
            object,
            #[cfg(feature = "embed")]
            rpc: kind == "rpc",
        })
    }

    pub(crate) fn encoded(&self) -> &str {
        &self.json
    }

    #[cfg(test)]
    pub(crate) fn fixture(json: String) -> Self {
        let envelope: Value = serde_json::from_str(&json).expect("valid test invocation");
        Self {
            object: envelope["object"].as_u64(),
            #[cfg(feature = "embed")]
            rpc: envelope["kind"] == "rpc",
            json,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn event_fields_cannot_change_native_routing_or_round_epochs() {
        let identity = CellIdentity {
            class: "Counter".into(),
            scope: "COUNTERS".into(),
            name: Some("café".into()),
            epoch: u64::MAX,
        };
        let event = json!({"object":42,"kind":"fetch","path":"雪","body":[0,1]});
        let limits = BTreeMap::from([("test".to_owned(), Limits::default())]);
        let frame = Frame::encode(
            "rpc",
            event.clone(),
            Some(7),
            Some("Counter"),
            Some(&identity),
            limits.clone(),
        )
        .unwrap();
        assert_eq!(frame.object, Some(7));
        #[cfg(feature = "embed")]
        assert!(frame.rpc);
        assert_eq!(
            serde_json::from_str::<Value>(frame.encoded()).unwrap(),
            json!({
                "class":"Counter","object":7,"event":event,"kind":"rpc",
                "identity":{"class":"Counter","name":"café","scope":"COUNTERS","epoch":u64::MAX.to_string()},
                "rpc_limits":limits,
            })
        );
    }

    #[test]
    fn stateless_envelope_preserves_wire_bytes_and_null_fields() {
        let event = json!({"kind":"rpc","object":1,"url":"https://example.test/π"});
        let frame =
            Frame::encode("fetch", event.clone(), None, None, None, BTreeMap::new()).unwrap();
        assert_eq!(frame.object, None);
        #[cfg(feature = "embed")]
        assert!(!frame.rpc);
        assert_eq!(frame.encoded(), json!({
            "class":null,"object":null,"event":event,"kind":"fetch","identity":null,"rpc_limits":{}
        }).to_string());
    }
}
