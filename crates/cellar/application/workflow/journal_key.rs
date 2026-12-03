// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Map exact UTF-16 step names to the journal's UTF-8 key space.

use super::{cell, error, Result, StepFailure};
use crate::application::Storage;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

/// Step names reject control characters. The escape cannot collide with a
/// plain name, and base64 stays within the ordinary UTF-8 key size bound.
const ESCAPE: char = '\u{001f}';
const REPLACEMENT: char = '\u{fffd}';

pub(super) struct JournalName {
    exact: String,
    ambiguous: Option<String>,
}

impl JournalName {
    pub(super) fn new(units: &[u16]) -> Self {
        let display = String::from_utf16_lossy(units);
        if !display.contains(REPLACEMENT) {
            Self {
                exact: display,
                ambiguous: None,
            }
        } else {
            // Escape literal replacement characters as well as lone
            // surrogates. An old unescaped key can never prove which it was.
            let bytes: Vec<_> = units.iter().flat_map(|unit| unit.to_be_bytes()).collect();
            Self {
                exact: format!("{ESCAPE}{}", URL_SAFE_NO_PAD.encode(bytes)),
                ambiguous: Some(display),
            }
        }
    }

    pub(super) fn key(&self, generation: &str, occurrence: u64) -> String {
        format!(
            "{}step.{occurrence}.{}",
            cell::prefix(generation),
            self.exact
        )
    }

    pub(super) fn checked_key(
        &self,
        storage: &Storage,
        generation: &str,
        occurrence: u64,
    ) -> Result<String> {
        if let Some(ambiguous) = &self.ambiguous {
            let old = format!("{}step.{occurrence}.{ambiguous}", cell::prefix(generation));
            if cell::read(storage, &old)?.is_some() {
                return Err(ambiguous_name());
            }
        }
        Ok(self.key(generation, occurrence))
    }

    pub(super) fn matches(&self, stored: &str) -> Result<bool> {
        if self.ambiguous.as_deref() == Some(stored) {
            return Err(ambiguous_name());
        }
        Ok(self.exact == stored)
    }
}

fn ambiguous_name() -> anyhow::Error {
    StepFailure::non_retryable("Workflow journal cannot identify the original step name").into()
}

pub(super) fn decode_name(stored: &str) -> Result<Vec<u16>> {
    let Some(encoded) = stored.strip_prefix(ESCAPE) else {
        return Ok(stored.encode_utf16().collect());
    };
    let bytes = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| error("invalid Workflow journal step name"))?;
    let pairs = bytes.chunks_exact(2);
    if !pairs.remainder().is_empty() {
        return Err(error("invalid Workflow journal step name"));
    }
    let units: Vec<_> = pairs
        .map(|pair| u16::from_be_bytes([pair[0], pair[1]]))
        .collect();
    if JournalName::new(&units).exact != stored {
        return Err(error("invalid Workflow journal step name"));
    }
    Ok(units)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_journal_names_round_trip_without_aliasing() -> Result<()> {
        let mut keys = std::collections::BTreeSet::new();
        for units in [
            vec![0xd800],
            vec![0xd801],
            vec![0xfffd],
            vec![0xd800, 0xfffd],
            "valid.😊".encode_utf16().collect(),
        ] {
            let name = JournalName::new(&units);
            assert!(keys.insert(name.key("generation", 1)));
            assert_eq!(decode_name(&name.exact)?, units);
            assert!(name.matches(&name.exact)?);
            if let Some(legacy) = &name.ambiguous {
                assert!(name.matches(legacy).unwrap_err().is::<StepFailure>());
            } else {
                assert_eq!(name.exact, "valid.😊");
            }
        }
        for invalid in ["\u{001f}", "\u{001f}AA", "\u{001f}AGE", "\u{001f}!"] {
            assert!(decode_name(invalid).is_err());
        }
        Ok(())
    }
}
