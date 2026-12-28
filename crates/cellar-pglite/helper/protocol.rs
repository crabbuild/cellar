// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Use the extended PostgreSQL protocol for *all* statements. Parse accepts
//! only a single statement and Bind never interpolates application values.

use super::native::Backend;
use anyhow::{bail, ensure, Context, Result};
use bytes::{BufMut, BytesMut};
use cellar_pglite::{
    Column, DataType, ResultSet, Statement, Value, MAX_PARAMS, MAX_ROWS, MAX_SQL_BYTES,
};
use fallible_iterator::FallibleIterator;
use postgres_protocol::{
    message::{backend::Message, frontend},
    IsNull,
};

#[derive(Debug)]
pub(super) struct Failure {
    pub code: String,
    pub message: String,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.code, self.message)
    }
}

impl std::error::Error for Failure {}

fn oid(ty: DataType) -> u32 {
    match ty {
        DataType::Boolean => 16,
        DataType::Bytes => 17,
        DataType::Int64 => 20,
        DataType::Int16 => 21,
        DataType::Int32 => 23,
        DataType::Text => 25,
        DataType::Float32 => 700,
        DataType::Float64 => 701,
    }
}

fn data_type(oid: u32) -> Result<DataType> {
    Ok(match oid {
        16 => DataType::Boolean,
        17 => DataType::Bytes,
        20 => DataType::Int64,
        21 => DataType::Int16,
        23 => DataType::Int32,
        25 | 1042 | 1043 => DataType::Text,
        700 => DataType::Float32,
        701 => DataType::Float64,
        _ => bail!("unsupported PostgreSQL result type {oid}"),
    })
}

fn binary(ty: DataType, bytes: &[u8]) -> Result<Value> {
    Ok(match ty {
        DataType::Boolean => match bytes {
            [0] => Value::Boolean(false),
            [1] => Value::Boolean(true),
            _ => bail!("invalid PostgreSQL boolean"),
        },
        DataType::Int16 => Value::Int16(i16::from_be_bytes(bytes.try_into()?)),
        DataType::Int32 => Value::Int32(i32::from_be_bytes(bytes.try_into()?)),
        DataType::Int64 => Value::Int64(i64::from_be_bytes(bytes.try_into()?)),
        DataType::Float32 => Value::Float32(f32::from_be_bytes(bytes.try_into()?)),
        DataType::Float64 => Value::Float64(f64::from_be_bytes(bytes.try_into()?)),
        DataType::Text => Value::Text(std::str::from_utf8(bytes)?.to_owned()),
        DataType::Bytes => Value::Bytes(bytes.to_vec()),
    })
}

fn encode(stmt: &Statement) -> Result<BytesMut> {
    ensure!(
        stmt.sql.len() <= MAX_SQL_BYTES && stmt.params.len() <= MAX_PARAMS,
        "PostgreSQL statement exceeds limits"
    );
    let mut wire = BytesMut::new();
    frontend::parse(
        "",
        &stmt.sql,
        stmt.params.iter().map(|v| oid(v.data_type())),
        &mut wire,
    )?;
    frontend::bind(
        "",
        "",
        [1],
        &stmt.params,
        |param, buf| {
            match param {
                Value::Null(_) => return Ok(IsNull::Yes),
                Value::Boolean(x) => buf.put_u8(u8::from(*x)),
                Value::Int16(x) => buf.put_i16(*x),
                Value::Int32(x) => buf.put_i32(*x),
                Value::Int64(x) => buf.put_i64(*x),
                Value::Float32(x) => buf.put_f32(*x),
                Value::Float64(x) => buf.put_f64(*x),
                Value::Text(x) => buf.extend_from_slice(x.as_bytes()),
                Value::Bytes(x) => buf.extend_from_slice(x),
            }
            Ok(IsNull::No)
        },
        [1],
        &mut wire,
    )
    .map_err(|_| anyhow::anyhow!("invalid PostgreSQL bind"))?;
    frontend::describe(b'P', "", &mut wire)?;
    frontend::execute("", 0, &mut wire)?;
    frontend::sync(&mut wire);
    Ok(wire)
}

fn decode(mut buffer: BytesMut, first: bool) -> Result<ResultSet> {
    let mut result = ResultSet {
        columns: Vec::new(),
        rows: Vec::new(),
        command: String::new(),
        affected: 0,
    };
    let mut ready = false;
    while let Some(msg) = Message::parse(&mut buffer)? {
        match msg {
            Message::RowDescription(fields) => {
                let mut fields = fields.fields();
                while let Some(f) = fields.next()? {
                    ensure!(f.format() == 1, "unexpected PostgreSQL result encoding");
                    result.columns.push(Column {
                        name: f.name().into(),
                        data_type: data_type(f.type_oid())?,
                    });
                }
            }
            Message::DataRow(row) => {
                if first && !result.rows.is_empty() {
                    continue;
                }
                ensure!(
                    result.rows.len() < MAX_ROWS,
                    "PostgreSQL row limit exceeded"
                );
                let mut fields = row.ranges();
                let mut values = Vec::with_capacity(result.columns.len());
                for col in &result.columns {
                    let value = match fields.next()?.context("short PostgreSQL row")? {
                        None => Value::Null(col.data_type),
                        Some(range) => binary(col.data_type, &row.buffer()[range])?,
                    };
                    values.push(value);
                }
                ensure!(fields.next()?.is_none(), "extra PostgreSQL column");
                result.rows.push(values);
            }
            Message::CommandComplete(tag) => {
                ensure!(result.command.is_empty(), "multiple completion tags");
                result.command = tag.tag()?.into();
                if matches!(
                    result.command.split_whitespace().next(),
                    Some("INSERT" | "DELETE" | "UPDATE" | "MERGE")
                ) {
                    result.affected = result
                        .command
                        .split_whitespace()
                        .next_back()
                        .context("missing affected count")?
                        .parse()?;
                }
            }
            Message::ErrorResponse(e) => {
                let mut error = Failure {
                    code: "XX000".into(),
                    message: "PostgreSQL error".into(),
                };
                let mut fields = e.fields();
                while let Some(f) = fields.next()? {
                    match f.type_() {
                        b'C' => error.code = String::from_utf8_lossy(f.value_bytes()).into_owned(),
                        b'M' => {
                            error.message = String::from_utf8_lossy(f.value_bytes()).into_owned()
                        }
                        _ => {}
                    }
                }
                return Err(error.into());
            }
            Message::ReadyForQuery(_) => ready = true,
            Message::NoData
            | Message::BindComplete
            | Message::ParseComplete
            | Message::ParameterStatus(_)
            | Message::NoticeResponse(_) => {}
            _ => bail!("unexpected PostgreSQL response"),
        }
    }
    ensure!(
        buffer.is_empty() && ready && !result.command.is_empty(),
        "incomplete PostgreSQL response"
    );
    Ok(result)
}

impl Backend {
    pub fn run(&mut self, statement: &Statement) -> Result<ResultSet> {
        decode(self.exchange(encode(statement)?)?, statement.first)
    }

    pub fn control(&mut self, sql: &str) -> Result<ResultSet> {
        self.run(&Statement::new(sql))
    }

    pub fn text(&mut self, sql: &str) -> Result<String> {
        let result = self.control(sql)?;
        match result.rows.as_slice() {
            [row] => match row.as_slice() {
                [Value::Text(text)] => Ok(text.clone()),
                _ => bail!("control query returned an invalid value"),
            },
            _ => bail!("control query returned an invalid row count"),
        }
    }
}
