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
        DataType::Numeric => 1700,
        DataType::Uuid => 2950,
        DataType::Json => 114,
        DataType::Jsonb => 3802,
        DataType::Date => 1082,
        DataType::Time => 1083,
        DataType::TimeTz => 1266,
        DataType::Timestamp => 1114,
        DataType::TimestampTz => 1184,
        DataType::Interval => 1186,
        DataType::Inet => 869,
        DataType::Cidr => 650,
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
        1700 => DataType::Numeric,
        2950 => DataType::Uuid,
        114 => DataType::Json,
        3802 => DataType::Jsonb,
        1082 => DataType::Date,
        1083 => DataType::Time,
        1266 => DataType::TimeTz,
        1114 => DataType::Timestamp,
        1184 => DataType::TimestampTz,
        1186 => DataType::Interval,
        869 => DataType::Inet,
        650 => DataType::Cidr,

        _ => bail!("unsupported PostgreSQL result type {oid}"),
    })
}

fn format_code(ty: DataType) -> i16 {
    match ty {
        DataType::Boolean
        | DataType::Bytes
        | DataType::Text
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64 => 1,
        _ => 0,
    }
}

fn field(ty: DataType, bytes: &[u8]) -> Result<Value> {
    let text = || std::str::from_utf8(bytes).map(str::to_owned);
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
        DataType::Text => Value::Text(text()?),
        DataType::Numeric => Value::Numeric(text()?),
        DataType::Uuid => Value::Uuid(text()?),
        DataType::Json => Value::Json(text()?),
        DataType::Jsonb => Value::Jsonb(text()?),
        DataType::Date => Value::Date(text()?),
        DataType::Time => Value::Time(text()?),
        DataType::TimeTz => Value::TimeTz(text()?),
        DataType::Timestamp => Value::Timestamp(text()?),
        DataType::TimestampTz => Value::TimestampTz(text()?),
        DataType::Interval => Value::Interval(text()?),
        DataType::Inet => Value::Inet(text()?),
        DataType::Cidr => Value::Cidr(text()?),

        DataType::Bytes => Value::Bytes(bytes.to_vec()),
    })
}

fn parse(stmt: &Statement) -> Result<BytesMut> {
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
    Ok(wire)
}

fn bind(
    stmt: &Statement,
    mut wire: BytesMut,
    formats: impl IntoIterator<Item = i16>,
) -> Result<BytesMut> {
    frontend::bind(
        "",
        "",
        stmt.params.iter().map(|v| format_code(v.data_type())),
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
                Value::Text(x)
                | Value::Numeric(x)
                | Value::Uuid(x)
                | Value::Json(x)
                | Value::Jsonb(x)
                | Value::Date(x)
                | Value::Time(x)
                | Value::TimeTz(x)
                | Value::Timestamp(x)
                | Value::TimestampTz(x)
                | Value::Interval(x)
                | Value::Inet(x)
                | Value::Cidr(x) => buf.extend_from_slice(x.as_bytes()),
                Value::Bytes(x) => buf.extend_from_slice(x),
            }
            Ok(IsNull::No)
        },
        formats,
        &mut wire,
    )
    .map_err(|_| anyhow::anyhow!("invalid PostgreSQL bind"))?;
    frontend::describe(b'P', "", &mut wire)?;
    frontend::execute("", 0, &mut wire)?;
    frontend::sync(&mut wire);
    Ok(wire)
}

fn decode(mut buffer: BytesMut, first: bool, describing: bool) -> Result<ResultSet> {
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
                    let data_type = data_type(f.type_oid())?;
                    ensure!(
                        f.format()
                            == if describing {
                                0
                            } else {
                                format_code(data_type)
                            },
                        "unexpected PostgreSQL result encoding"
                    );
                    result.columns.push(Column {
                        name: f.name().into(),
                        data_type,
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
                        Some(range) => field(col.data_type, &row.buffer()[range])?,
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
            Message::ParameterDescription(_) if describing => {}
            Message::NoData
            | Message::BindComplete
            | Message::ParseComplete
            | Message::ParameterStatus(_)
            | Message::NoticeResponse(_) => {}
            _ => bail!("unexpected PostgreSQL response"),
        }
    }
    ensure!(
        buffer.is_empty() && ready && describing == result.command.is_empty(),
        "incomplete PostgreSQL response"
    );
    Ok(result)
}

impl Backend {
    pub fn run(&mut self, statement: &Statement) -> Result<ResultSet> {
        // Describe the unnamed statement inside the existing transaction.
        // Bind uses one code per result column so the engine handles text
        // codecs without losing the bits of binary floats or byte arrays.
        let mut wire = parse(statement)?;
        frontend::describe(b'S', "", &mut wire)?;
        frontend::sync(&mut wire);
        let description = decode(self.exchange(wire)?, false, true)?;
        let formats = description.columns.iter().map(|c| format_code(c.data_type));
        let result = decode(
            self.exchange(bind(statement, BytesMut::new(), formats)?)?,
            statement.first,
            false,
        )?;
        ensure!(
            result.columns == description.columns,
            "PostgreSQL result shape changed"
        );
        Ok(result)
    }

    pub fn control(&mut self, sql: &str) -> Result<ResultSet> {
        // Private control queries have fixed binary result types.
        let stmt = Statement::new(sql);
        decode(
            self.exchange(bind(&stmt, parse(&stmt)?, [1])?)?,
            false,
            false,
        )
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
