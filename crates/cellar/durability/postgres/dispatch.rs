// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The SQL RPC decodes application queries only. Migration operations are
//! selected exclusively on the authenticated database operator path.

use super::Client;
use crate::{
    application::{decode_rpc, encode_rpc, sql},
    engine_api::{HttpResponse, RequestBody, RpcData, RpcOutcome},
};
use anyhow::{bail, ensure, Context, Result};
use cellar_pglite::{Command, Outcome, Query, Value, MAX_FRAME, MAX_SQL_BYTES};
use serde_json::{json, Value as Json};

impl Client {
    pub(crate) async fn rpc(
        &self,
        method: &str,
        args: RpcData,
        deadline: Option<u64>,
    ) -> Result<RpcOutcome> {
        ensure!(
            method == sql::postgres::METHOD,
            "SQL engine mismatch, expected a PostgreSQL query"
        );
        let input = decode_rpc(&args)?.to_json()?;
        let [Json::String(body)] = input
            .as_array()
            .context("expected PostgreSQL arguments")?
            .as_slice()
        else {
            bail!("invalid PostgreSQL request")
        };
        ensure!(
            body.len() <= MAX_FRAME - 4096,
            "oversized PostgreSQL request"
        );
        let query: Query = serde_json::from_str(body)?;
        let answer = self.submit(Command::Query(query), deadline).await?;
        let data = match answer.result {
            Outcome::Applied { results, .. } => {
                encode_rpc(&cellar_native::clone::StructuredValue::from_json(
                    Json::String(serde_json::to_string(&results)?),
                )?)?
            }
            Outcome::Refused { code, message, .. } => {
                RpcData::Structured(cellar_native::rpc::encode_error(&message, &code, None)?.into())
            }
            _ => bail!("invalid PostgreSQL query outcome"),
        };
        Ok(RpcOutcome {
            data,
            write_position: answer.write,
            observed_position: answer.observed,
        })
    }

    pub(crate) async fn operator(&self, method: &str, body: RequestBody) -> Result<HttpResponse> {
        let started = crate::asyncrt::mono_ms();
        let command = match operator_command(method, body) {
            Ok(Operator::Maintain(action)) => {
                // A lost maintenance reply can follow a completed snapshot.
                let result = self
                    .operate(&action)
                    .await
                    .map_err(|error| crate::refusal::body(error.to_string(), false));
                return Ok(sql::operator::response(result));
            }
            Ok(Operator::Sql(command)) => command,
            Err(error) => {
                let refusal = crate::refusal::body(error.to_string(), true);
                return Ok(sql::operator::response(Err(refusal)));
            }
        };
        let answer = self.submit(command, None).await?;
        let result = match answer.result {
            Outcome::Applied { results, .. } => {
                let sets:Vec<_>=results.into_iter().map(|set| {
                    let rows:Vec<Vec<_>>=set.rows.into_iter().map(|row|row.into_iter().map(operator_value).collect()).collect();
                    let columns:Vec<_>=set.columns.into_iter().map(|c|c.name).collect();
                    json!({"columns":columns,"rows":rows,"command":set.command,"affected":set.affected})
                }).collect();
                Ok(
                    json!({"results":sets,"count":sets.len(),"duration":crate::asyncrt::mono_ms().saturating_sub(started)}),
                )
            }
            Outcome::History(names) => Ok(json!({"names":names})),
            // The helper proved rollback or refused before executing the SQL.
            Outcome::Refused { message, .. } => Err(crate::refusal::body(message, true)),
            _ => bail!("invalid PostgreSQL operator outcome"),
        };
        let mut response = sql::operator::response(result);
        response.write_position = answer.write;
        response.observed_position = answer.observed;
        Ok(response)
    }
}

enum Operator {
    Sql(Command),
    Maintain(String),
}

fn operator_command(method: &str, body: RequestBody) -> Result<Operator> {
    ensure!(method == "POST", "PostgreSQL operator requires POST");
    let RequestBody::Bytes(body) = body else {
        bail!("PostgreSQL operator requires a buffered request")
    };
    ensure!(
        body.len() <= MAX_FRAME - 4096,
        "oversized PostgreSQL operation"
    );
    let body: Json = serde_json::from_slice(&body)?;
    ensure!(body["engine"] == "pglite", "SQL engine mismatch");
    ensure!(
        body.as_object().is_some_and(|obj| obj.len() == 2),
        "expected one PostgreSQL action"
    );
    if let Some(action) = body.get("maintenance") {
        return Ok(Operator::Maintain(
            action
                .as_str()
                .context("expected maintenance action")?
                .to_owned(),
        ));
    }
    if body.get("migrations").is_some() {
        return Ok(Operator::Sql(Command::Migrations));
    }
    let (input, migration) = match body.get("migrate") {
        Some(m) => (
            m,
            Some(
                m["name"]
                    .as_str()
                    .context("missing PostgreSQL migration name")?
                    .to_owned(),
            ),
        ),
        None => (&body["exec"], None),
    };
    let sql = input["sql"]
        .as_str()
        .context("missing PostgreSQL statement")?;
    ensure!(sql.len() <= MAX_SQL_BYTES, "PostgreSQL script too large");
    Ok(Operator::Sql(Command::Script {
        migration,
        sql: sql.to_owned(),
    }))
}

fn operator_value(value: Value) -> Json {
    match value {
        Value::Null(_) => Json::Null,
        Value::Text(v)
        | Value::Numeric(v)
        | Value::Uuid(v)
        | Value::Json(v)
        | Value::Jsonb(v)
        | Value::Date(v)
        | Value::Time(v)
        | Value::TimeTz(v)
        | Value::Timestamp(v)
        | Value::TimestampTz(v)
        | Value::Interval(v)
        | Value::Inet(v)
        | Value::Cidr(v) => v.into(),
        Value::Boolean(v) => v.into(),
        Value::Int16(v) => v.into(),
        Value::Int32(v) => v.into(),
        Value::Int64(v) => v.to_string().into(),
        Value::Float32(v) => v.to_string().into(),
        Value::Float64(v) => v.to_string().into(),
        Value::Bytes(v) => format!("\\x{}", hex::encode(v)).into(),
    }
}
