// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataType {
    Boolean,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Text,
    Bytes,
    Numeric,
    Uuid,
    Json,
    Jsonb,
    Date,
    Time,
    TimeTz,
    Timestamp,
    TimestampTz,
    Interval,
    Inet,
    Cidr,
}

/// Positional SQL values. Large integers and floating-point bits cross the
/// structured RPC boundary as strings, including negative zero and NaNs.
/// Decimal, temporal, network, UUID and JSON values use PostgreSQL's
/// typed text input and output. This preserves exact decimal scale,
/// offsets and special values without parsing them through a JSON number.
/// Timestamps with time zones are normalized to UTC by PostgreSQL.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Value {
    Null(DataType),
    Boolean(bool),
    Int16(i16),
    Int32(i32),
    Int64(#[serde(with = "integer")] i64),
    Float32(#[serde(with = "single")] f32),
    Float64(#[serde(with = "double")] f64),
    Text(String),
    Bytes(#[serde(with = "binary")] Vec<u8>),
    Numeric(String),
    Uuid(String),
    Json(String),
    Jsonb(String),
    Date(String),
    Time(String),
    TimeTz(String),
    Timestamp(String),
    TimestampTz(String),
    Interval(String),
    Inet(String),
    Cidr(String),
}

impl Value {
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Null(ty) => *ty,
            Self::Boolean(_) => DataType::Boolean,
            Self::Int16(_) => DataType::Int16,
            Self::Int32(_) => DataType::Int32,
            Self::Int64(_) => DataType::Int64,
            Self::Float32(_) => DataType::Float32,
            Self::Float64(_) => DataType::Float64,
            Self::Text(_) => DataType::Text,
            Self::Bytes(_) => DataType::Bytes,
            Self::Numeric(_) => DataType::Numeric,
            Self::Uuid(_) => DataType::Uuid,
            Self::Json(_) => DataType::Json,
            Self::Jsonb(_) => DataType::Jsonb,
            Self::Date(_) => DataType::Date,
            Self::Time(_) => DataType::Time,
            Self::TimeTz(_) => DataType::TimeTz,
            Self::Timestamp(_) => DataType::Timestamp,
            Self::TimestampTz(_) => DataType::TimestampTz,
            Self::Interval(_) => DataType::Interval,
            Self::Inet(_) => DataType::Inet,
            Self::Cidr(_) => DataType::Cidr,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub data_type: DataType,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResultSet {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
    pub command: String,
    pub affected: u64,
}

mod integer {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &i64, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(value)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

macro_rules! float_bits {
    ($module:ident, $ty:ty) => {
        mod $module {
            use serde::{Deserialize, Deserializer, Serializer};
            pub fn serialize<S: Serializer>(value: &$ty, s: S) -> Result<S::Ok, S::Error> {
                s.collect_str(&value.to_bits())
            }
            pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<$ty, D::Error> {
                String::deserialize(d)?
                    .parse()
                    .map(<$ty>::from_bits)
                    .map_err(serde::de::Error::custom)
            }
        }
    };
}

float_bits!(single, f32);
float_bits!(double, f64);

mod binary {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&STANDARD.encode(value))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        STANDARD
            .decode(String::deserialize(d)?)
            .map_err(serde::de::Error::custom)
    }
}
