// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A direct writer for JSON that is encoded on every committed write.
//!
//! It gives the exact bytes that `serde_json::to_vec` gives for the same
//! value, so a reader and a digest cannot tell them apart. An identity or a
//! digest is a JSON array of 16 or 32 numbers, which a generic serializer
//! writes one call at a time. That was most of the cost of a manifest page.

use serde::Serialize;

/// Each byte as an array element, `,0` to `,255`, and its length.
const ELEMENTS: [([u8; 4], u8); 256] = {
    let mut table = [([b','; 4], 0); 256];
    let mut value = 0;
    while value < table.len() {
        let (hundreds, tens, ones) = (
            b'0' + (value / 100) as u8,
            b'0' + (value / 10 % 10) as u8,
            b'0' + (value % 10) as u8,
        );
        table[value] = if value >= 100 {
            ([b',', hundreds, tens, ones], 4)
        } else if value >= 10 {
            ([b',', tens, ones, 0], 3)
        } else {
            ([b',', ones, 0, 0], 2)
        };
        value += 1;
    }
    table
};

/// The number of array elements formatted before they reach the output.
const CHUNK: usize = 32;

/// Appends JSON to bytes the caller may already have written.
pub(super) struct JsonWriter(Vec<u8>);

impl JsonWriter {
    pub(super) fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub(super) fn into_bytes(self) -> Vec<u8> {
        self.0
    }

    /// Punctuation and names, already in their JSON form.
    pub(super) fn raw(&mut self, text: &str) -> &mut Self {
        self.0.extend_from_slice(text.as_bytes());
        self
    }

    /// A byte array as JSON numbers.
    pub(super) fn bytes(&mut self, values: &[u8]) -> &mut Self {
        self.0.push(b'[');
        for (chunk, values) in values.chunks(CHUNK).enumerate() {
            let mut text = [0; CHUNK * 4];
            let mut length = 0;
            for value in values {
                let (element, size) = &ELEMENTS[usize::from(*value)];
                text[length..length + 4].copy_from_slice(element);
                length += usize::from(*size);
            }
            // The first element of the array has no comma before it.
            self.0
                .extend_from_slice(&text[usize::from(chunk == 0)..length]);
        }
        self.0.push(b']');
        self
    }

    /// Any other value, exactly as `serde_json` writes it.
    pub(super) fn value<T: Serialize + ?Sized>(
        &mut self,
        value: &T,
    ) -> serde_json::Result<&mut Self> {
        serde_json::to_writer(&mut self.0, value)?;
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_byte_and_length_matches_serde_json() {
        let all: Vec<u8> = (0..=255).chain((0..=255).rev()).collect();
        for length in (0..=2 * CHUNK + 1).chain([all.len()]) {
            for start in [0, 7, 95, 200] {
                let values = &all[start.min(all.len() - length)..][..length];
                let mut json = JsonWriter::new(b"before".to_vec());
                json.bytes(values);
                let expected = serde_json::to_string(values).unwrap();
                assert_eq!(json.into_bytes(), format!("before{expected}").into_bytes());
            }
        }
    }
}
