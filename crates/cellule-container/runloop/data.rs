// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{identifier, Config};
use crate::{linux_helper, Limits, Operation};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::Context;
use serde_json::{json, Value};

const READ: &str = r#"
import base64, json, os, stat, sys
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_NONBLOCK)
with os.fdopen(fd, "rb") as source:
    limit = int(sys.argv[2])
    if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
        raise ValueError("expected regular file")
    data = source.read(limit + 1)
    if len(data) > limit:
        raise ValueError("file exceeds byte limit")
    print(json.dumps({"data": base64.b64encode(data).decode("ascii")}))
"#;

impl Config {
    pub(super) async fn data(
        &self,
        context: &Context,
        id: &str,
        operation: Operation,
        input: Value,
        limits: &Limits,
    ) -> Result<Value> {
        identifier(id)?;
        let maximum = linux_helper::budget(operation, &input, limits);
        let command = if operation == Operation::ReadFile {
            format!(
                "{} -I -c {} {} {}",
                linux_helper::shell_quote(&self.python),
                linux_helper::shell_quote(READ),
                linux_helper::shell_quote(input["path"].as_str().context("missing file path")?),
                maximum
            )
        } else {
            // Require both the prefix and the helper's terminal frame. A
            // truncated text reply may have lost command output at either end.
            let helper = linux_helper::shell_command(
                &self.python,
                self.settings.timeout_ms,
                operation,
                &input,
            )?;
            format!("printf '%s\\n' cellule-helper-v1\n{helper}")
        };
        let url = self.api.join(&format!("v1/devboxes/{id}/execute_sync"))?;
        let reply = self
            .request(
                context,
                "POST",
                url,
                Some(json!({"command":command})),
                linux_helper::wire_budget(maximum),
            )
            .await?;
        ensure!(
            reply.status == 200,
            "Runloop command failed: HTTP {}; submitted effects may have occurred",
            reply.status
        );
        let output: Value = serde_json::from_slice(&reply.body)?;
        ensure!(
            output["devbox_id"] == id && output["exit_status"] == 0 && output["stderr"] == "",
            "Runloop helper did not complete successfully"
        );
        let stdout = output["stdout"]
            .as_str()
            .context("Runloop stdout missing")?;
        if operation == Operation::ReadFile {
            let payload: Value = serde_json::from_str(stdout)?;
            Ok(payload["data"].clone())
        } else {
            let frames = stdout
                .strip_prefix("cellule-helper-v1\n")
                .context("Runloop helper prefix missing")?;
            linux_helper::decode(
                frames.as_bytes(),
                operation,
                maximum,
                input["options"]["combined"] == true,
            )
        }
    }
}
