// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use crate::Validation;
use anyhow::{ensure, Result};
use serde_json::{json, Value};

/// Linux virtual terminal geometry in characters and optional pixels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowSize {
    cols: u16,
    rows: u16,
    pixels: (u16, u16),
}

impl WindowSize {
    pub fn new(cols: u16, rows: u16) -> Result<Self> {
        ensure!(cols != 0 && rows != 0, Validation);
        Ok(Self {
            cols,
            rows,
            pixels: (0, 0),
        })
    }

    /// Include pixel dimensions for applications that query TIOCGWINSZ.
    pub fn pixels(mut self, width: u16, height: u16) -> Result<Self> {
        ensure!(width != 0 && height != 0, Validation);
        self.pixels = (width, height);
        Ok(self)
    }

    pub(super) fn value(self) -> Value {
        json!({"cols":self.cols,"rows":self.rows,"xpixel":self.pixels.0,"ypixel":self.pixels.1})
    }
}

/// A new guest PTY. The default TERM is xterm-256color. The caller provides
/// its own terminal emulator and must treat output as untrusted bytes.
#[derive(Clone, Debug)]
pub struct Terminal {
    size: WindowSize,
    term: String,
}

impl Terminal {
    pub fn new(size: WindowSize) -> Self {
        Self {
            size,
            term: "xterm-256color".into(),
        }
    }

    /// Set the terminal name passed to kwtty. No shell is involved.
    pub fn term(mut self, name: &str) -> Result<Self> {
        ensure!(
            (1..=64).contains(&name.len())
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'+')),
            Validation
        );
        self.term = name.to_owned();
        Ok(self)
    }

    pub(super) fn value(self) -> Value {
        let mut pty = self.size.value();
        pty["term"] = self.term.into();
        pty
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_options_bound_geometry_and_term() -> Result<()> {
        assert!(WindowSize::new(0, 12).is_err());
        assert!(WindowSize::new(80, 0).is_err());
        let size = WindowSize::new(98, 25)?;
        assert!(size.pixels(0, 100).is_err());
        assert_eq!(Terminal::new(size).value()["term"], "xterm-256color");
        for bad in ["", "/bin/sh", "a=b", "x\0y", "a b", &"a".repeat(65)] {
            assert!(Terminal::new(size).term(bad).is_err());
        }
        let pty = Terminal::new(size.pixels(980, 500)?).term("vt100")?.value();
        assert_eq!(
            pty,
            json!({"cols":98,"rows":25,"xpixel":980,"ypixel":500,"term":"vt100"})
        );
        Ok(())
    }
}
