// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::io::{Read, Write};

pub const MAX_FRAME: usize = 8 * 1024 * 1024;

/// Check the complete payload before emitting a header. A truncated frame is
/// a transport error, never a database refusal.
pub fn send(writer: &mut impl Write, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    send_encoded(writer, &bytes)
}

pub(crate) fn send_encoded(writer: &mut impl Write, bytes: &[u8]) -> Result<()> {
    ensure!(bytes.len() <= MAX_FRAME, "PGlite frame too large");
    writer.write_all(&(bytes.len() as u32).to_be_bytes())?;
    writer.write_all(bytes)?;
    writer.flush()?;
    Ok(())
}

pub fn receive<T: DeserializeOwned>(reader: &mut impl Read) -> Result<T> {
    let mut size = [0; 4];
    reader.read_exact(&mut size)?;
    let len = u32::from_be_bytes(size) as usize;
    ensure!((1..=MAX_FRAME).contains(&len), "invalid PGlite frame size");
    let mut body = vec![0; len];
    reader.read_exact(&mut body)?;
    Ok(serde_json::from_slice(&body)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Value;

    #[test]
    fn exact_values_and_truncation() {
        let mut bytes = Vec::new();
        let values = [
            Value::Int64(i64::MAX),
            Value::Float64(f64::from_bits(0xfff8000000000001)),
            Value::Bytes(vec![0, 255]),
        ];
        send(&mut bytes, &values).unwrap();
        let v: Vec<Value> = receive(&mut bytes.as_slice()).unwrap();
        assert_eq!(v[0], values[0]);
        assert_eq!(v[2], values[2]);
        assert!(matches!(v[1],Value::Float64(x) if x.to_bits()==0xfff8000000000001));
        bytes.pop();
        assert!(receive::<Vec<Value>>(&mut bytes.as_slice()).is_err());
        assert!(receive::<Value>(&mut u32::MAX.to_be_bytes().as_slice()).is_err());
    }
}
