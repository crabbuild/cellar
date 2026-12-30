// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Emit the kernel and its instrumented bodies into a single allocation.
//! The section size is unknown until the last write barrier is emitted.
use anyhow::{ensure, Result};
use wasm_encoder::{Encode, Section, SectionId};

pub(super) trait Bodies {
    fn raw(&mut self, body: &[u8]);
}

#[cfg(test)]
impl Bodies for wasm_encoder::CodeSection {
    fn raw(&mut self, body: &[u8]) {
        self.raw(body);
    }
}

pub(super) struct Module {
    bytes: Vec<u8>,
    length_at: usize,
    written: u32,
}

impl Module {
    pub(super) fn new() -> Self {
        Self {
            bytes: wasm_encoder::Module::new().finish(),
            length_at: 0,
            written: 0,
        }
    }

    pub(super) fn section(&mut self, section: &impl Section) {
        section.append_to(&mut self.bytes);
    }

    pub(super) fn start_code(&mut self, count: u32, size: u32) {
        // Reserve the input code size, excluding the bundle's disks and
        // custom sections. Instrumented kernels may grow beyond this hint.
        self.bytes.reserve(size as usize + 11);
        self.bytes.push(SectionId::Code as u8);
        self.length_at = self.bytes.len();
        self.bytes.extend_from_slice(&[0; 5]);
        count.encode(&mut self.bytes);
    }

    pub(super) fn written(&self) -> u32 {
        self.written
    }

    pub(super) fn end_code(&mut self) -> Result<()> {
        // Wasm permits a u32 LEB128 padded to exactly five bytes. Backpatch
        // that slot in place without shifting the encoded function bodies.
        let start = self.length_at;
        let mut size = u32::try_from(self.bytes.len() - start - 5)?;
        for b in &mut self.bytes[start..start + 4] {
            *b = size as u8 | 0x80;
            size >>= 7;
        }
        self.bytes[start + 4] = size as u8;
        self.length_at = 0;
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Vec<u8>> {
        ensure!(self.length_at == 0, "unfinished kernel code section");
        Ok(self.bytes)
    }
}

impl Bodies for Module {
    fn raw(&mut self, body: &[u8]) {
        body.encode(&mut self.bytes);
        self.written += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasm_encoder::{FunctionSection, TypeSection};

    #[test]
    fn rewrites_across_size_boundaries_with_following_sections() -> Result<()> {
        for count in [0, 1, 127, 128, 8192] {
            let mut module = Module::new();
            let mut types = TypeSection::new();
            types.ty().function([], []);
            module.section(&types);
            let mut funcs = FunctionSection::new();
            for _ in 0..count {
                funcs.function(0);
            }
            module.section(&funcs);
            module.start_code(count, 1);
            for _ in 0..count {
                module.raw(&[0, 0x0b]);
            }
            assert_eq!(module.written(), count);
            module.end_code()?;
            module.section(&wasm_encoder::DataSection::new());
            let bytes = module.finish()?;
            let mut functions = 0;
            let mut data = false;
            for item in wasmparser::Parser::new(0).parse_all(&bytes) {
                match item? {
                    wasmparser::Payload::CodeSectionEntry(body) => {
                        assert_eq!(body.as_bytes(), &[0, 0x0b]);
                        functions += 1;
                    }
                    wasmparser::Payload::DataSection(_) => data = true,
                    _ => {}
                }
            }
            assert_eq!(functions, count);
            assert!(data);
        }
        Ok(())
    }

    #[test]
    fn unfinished_section_is_rejected() {
        let mut module = Module::new();
        module.start_code(1, 0);
        assert!(module.finish().is_err());
    }
}
