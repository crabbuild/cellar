// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Validate provider results after dispatch without claiming effect rollback.
use crate::Operation;
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::Value;

fn binary(value: &Value, limit: usize) -> Result<usize> {
    let encoded = value
        .as_str()
        .context("provider binary result must be base64")?;
    ensure!(
        encoded.len() <= limit.div_ceil(3).saturating_mul(4),
        "provider binary result exceeds limit"
    );
    let bytes = STANDARD.decode(encoded)?;
    ensure!(bytes.len() <= limit, "provider binary result exceeds limit");
    Ok(bytes.len())
}

pub(crate) fn validate(operation: Operation, value: &Value, limit: usize) -> Result<()> {
    use Operation::*;
    match operation {
        ExecInfo => {
            ensure!(value.get("pid").is_some(), "missing process namespace PID");
            let info: cellule::sdk::containers::ExecInfo = serde_json::from_value(value.clone())?;
            ensure!(
                info.pid
                    .is_none_or(|pid| (2..=i32::MAX as u32).contains(&pid)),
                "invalid process namespace PID"
            );
        }
        ResizeExec => ensure!(value.is_null(), "terminal resize result must be null"),
        Snapshot => {
            let fields = value
                .as_object()
                .context("snapshot result must be an object")?;
            ensure!(
                fields.len() == 3
                    && ["id", "size", "name"]
                        .iter()
                        .all(|key| fields.contains_key(*key)),
                "snapshot result fields"
            );
            ensure!(
                value["id"].as_str().is_some_and(|id| {
                    (1..=256).contains(&id.len())
                        && id.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
                }),
                "invalid snapshot ID"
            );
            ensure!(
                value["size"].is_null() || value["size"].as_u64().is_some(),
                "invalid snapshot size"
            );
            ensure!(
                value["name"].is_null() || value["name"].as_str().is_some_and(|n| n.len() <= 64),
                "invalid snapshot name"
            );
        }
        InterceptOutboundHttp | InterceptOutboundHttps => {
            ensure!(value.is_null(), "HTTP intercept result must be null")
        }
        Reconcile => {
            ensure!(
                value.get("generation").is_some(),
                "missing reconciliation generation"
            );
            serde_json::from_value::<crate::Reconciliation>(value.clone())?.validate()?;
        }
        ReadStdout | ReadStderr | ReadSocket | ReadFile => {
            binary(value, limit)?;
        }
        WriteFile => ensure!(value.is_null(), "file write result must be null"),
        StatFile => crate::files::validate_metadata(value, limit)?,
        ExecOutput => {
            let stdout = binary(&value["stdout"], limit)?;
            binary(&value["stderr"], limit - stdout)?;
            ensure!(
                value["exit_code"].as_i64().is_some(),
                "invalid provider exit code"
            );
        }
        Fetch => {
            binary(&value["body"], limit)?;
        }
        FetchStream => {
            binary(&value["body"], limit)?;
            ensure!(
                value["status"]
                    .as_u64()
                    .is_some_and(|status| (200..=599).contains(&status)),
                "invalid response status"
            );
            let headers: Vec<(String, String)> = serde_json::from_value(value["headers"].clone())?;
            crate::values::headers(&headers)?;
            let stream = value
                .get("stream")
                .context("missing response stream handle")?;
            ensure!(
                stream.is_null() || stream.as_str().is_some_and(|id| !id.is_empty()),
                "invalid response stream handle"
            );
        }
        ReadResponse => {
            let size = binary(&value["body"], limit)?;
            let done = value["done"]
                .as_bool()
                .context("invalid response completion")?;
            ensure!(!done || size == 0, "completed response has body bytes");
        }
        CancelResponse => ensure!(value.is_null(), "response cancellation must return null"),
        ConnectWebSocket if value["upgraded"] == true => {
            ensure!(
                value["id"].as_str().is_some_and(|id| !id.is_empty()),
                "invalid WebSocket handle"
            );
            ensure!(value["protocol"].is_string(), "invalid WebSocket protocol");
            let headers: Vec<(String, String)> = serde_json::from_value(value["headers"].clone())?;
            crate::values::headers(&headers)?;
        }
        ConnectWebSocket if value["upgraded"] == false => {
            binary(&value["response"]["body"], limit)?;
        }
        ConnectWebSocket => anyhow::bail!("invalid WebSocket upgrade result"),
        ReceiveWebSocket if value["type"] == "binary" => {
            binary(&value["data"], limit)?;
        }
        ReceiveWebSocket if value["type"] == "text" => {
            ensure!(
                value["text"]
                    .as_str()
                    .is_some_and(|text| text.len() <= limit),
                "provider text result exceeds limit"
            );
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Validation;
    use serde_json::json;

    #[test]
    fn process_metadata_never_accepts_a_forged_pid_or_extra_authority() {
        for value in [
            json!({"pid":null,"is_pty":false}),
            json!({"pid":42,"is_pty":true}),
        ] {
            assert!(validate(Operation::ExecInfo, &value, 256).is_ok());
        }
        for value in [
            json!({"is_pty":false}),
            json!({"pid":0,"is_pty":true}),
            json!({"pid":1,"is_pty":true}),
            json!({"pid":2147483648u64,"is_pty":true}),
            json!({"pid":null,"is_pty":1}),
            json!({"pid":42,"is_pty":true,"exec_id":"foreign"}),
        ] {
            let error = validate(Operation::ExecInfo, &value, 256).unwrap_err();
            assert!(!error.is::<Validation>());
        }
    }

    #[test]
    fn snapshot_results_carry_only_an_opaque_bounded_identity() {
        for valid in [
            json!({"id":"9016def7-636c-4854-bdcf-d765c2cfea96","size":976381,"name":"probe"}),
            json!({"id":"s","size":null,"name":null}),
        ] {
            validate(Operation::Snapshot, &valid, 0).unwrap();
        }
        for invalid in [
            json!({"id":"","size":1,"name":null}),
            json!({"id":"a b","size":1,"name":null}),
            json!({"id":"x".repeat(257),"size":1,"name":null}),
            json!({"id":"s","size":-1,"name":null}),
            json!({"id":"s","size":1}),
            json!({"id":"s","size":1,"name":null,"token":"secret"}),
            json!("s"),
        ] {
            let error = validate(Operation::Snapshot, &invalid, 0).unwrap_err();
            assert!(!error.is::<Validation>());
        }
    }

    #[test]
    fn reconciliation_rejects_forged_or_unbounded_generation_results() {
        for valid in [
            json!({"state":"unbound","generation":null}),
            json!({"state":"stopped","generation":null}),
            json!({"state":"running","generation":"18446744073709551615"}),
        ] {
            validate(Operation::Reconcile, &valid, 256).unwrap();
        }
        for invalid in [
            json!({"state":"running"}),
            json!({"state":"running","generation":0}),
            json!({"state":"running","generation":"0"}),
            json!({"state":"running","generation":"01"}),
            json!({"state":"running","generation":"18446744073709551616"}),
            json!({"state":"unbound","generation":"1"}),
            json!({"state":"unknown","generation":"1"}),
            json!({"state":"running","generation":"1","token":"secret"}),
        ] {
            let error = validate(Operation::Reconcile, &invalid, 256).unwrap_err();
            assert!(!error.is::<Validation>());
        }
    }

    #[test]
    fn upgraded_sockets_require_headers_without_pre_effect_failure_provenance() {
        let valid = json!({"upgraded":true,"id":"socket-1","protocol":"","headers":[["upgrade","websocket"]]});
        assert!(validate(Operation::ConnectWebSocket, &valid, 256).is_ok());
        for invalid in [
            json!({"upgraded":true,"id":"socket-1","protocol":""}),
            json!({"upgraded":true,"id":"","protocol":"","headers":[]}),
            json!({"upgraded":"true","id":"socket-1","protocol":"","headers":[]}),
        ] {
            let error = validate(Operation::ConnectWebSocket, &invalid, 256).unwrap_err();
            assert!(!error.is::<Validation>());
        }
    }

    #[test]
    fn provider_results_share_combined_binary_budget_without_refusal_provenance() {
        let value =
            json!({"exit_code":7,"stdout":STANDARD.encode([0,255]),"stderr":STANDARD.encode([42])});
        assert!(validate(Operation::ExecOutput, &value, 3).is_ok());
        let error = validate(Operation::ExecOutput, &value, 2).unwrap_err();
        assert!(!error.is::<Validation>());
        assert!(validate(Operation::ReadSocket, &json!("!!!!"), 3).is_err());
        assert!(validate(
            Operation::ReceiveWebSocket,
            &json!({"type":"text","text":"é"}),
            1
        )
        .is_err());
    }

    #[test]
    fn provider_response_stream_frames_require_bounded_bytes_and_explicit_eof() {
        assert!(validate(Operation::ReadResponse, &json!({"done":false,"body":""}), 0).is_ok());
        for frame in [
            json!({"body":""}),
            json!({"done":true,"body":"AA=="}),
            json!({"done":false,"body":"!!!!"}),
            json!({"done":false,"body":"AAAA"}),
        ] {
            assert!(validate(Operation::ReadResponse, &frame, 2).is_err());
        }
        let mut head = json!({"status":200,"headers":[],"body":"","stream":"1"});
        assert!(validate(Operation::FetchStream, &head, 2).is_ok());
        let mut missing = head.clone();
        missing.as_object_mut().unwrap().remove("stream");
        assert!(validate(Operation::FetchStream, &missing, 2).is_err());
        head["stream"] = json!(false);
        assert!(validate(Operation::FetchStream, &head, 2).is_err());
        head["stream"] = Value::Null;
        head["status"] = json!(101);
        assert!(validate(Operation::FetchStream, &head, 2).is_err());
    }
}
