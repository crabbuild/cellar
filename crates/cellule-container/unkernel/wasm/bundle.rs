// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Decode the KWP1 section in the pinned upstream unkernel bundle. This
//! decoder only runs after Image has verified the entire input by digest.
//! Use the Wasm reencoder for index relocation, then apply the byte deltas.
use anyhow::{ensure, Context as _, Result};
use sha2::{Digest, Sha256};
use std::convert::Infallible;
use wasm_encoder::{
    reencode::{self, Reencode},
    CodeSection, Encode, Instruction, MemArg,
};
use wasmparser::{BinaryReader, CodeSectionReader, Operator};

const SMP_HASH: &str = "39989e29104ca630eeeecc370f903150cbed52e8d14d886deb19db63293f3c49";

fn signed(r: &mut BinaryReader<'_>) -> Result<i64> {
    let n = r.read_var_u32()?;
    Ok(i64::from(n >> 1) ^ -i64::from(n & 1))
}

fn indices(r: &mut BinaryReader<'_>) -> Result<Vec<u32>> {
    let mut index = -1i64;
    (0..r.read_var_u32()?)
        .map(|_| {
            index += 1 + signed(r)?;
            Ok(u32::try_from(index)?)
        })
        .collect()
}

struct Relocations {
    functions: Vec<u32>,
    globals: Vec<u32>,
    types: Vec<u32>,
    ranges: Vec<(u64, u64, i64)>,
}

impl Relocations {
    fn read(r: &mut BinaryReader<'_>) -> Result<Self> {
        let functions = indices(r)?;
        let globals = indices(r)?;
        let types = indices(r)?;
        let mut end = 0;
        let mut ranges = Vec::new();
        for _ in 0..r.read_var_u32()? {
            let start = end + u64::from(r.read_var_u32()?);
            end = start + u64::from(r.read_var_u32()?);
            ranges.push((start, end, signed(r)?));
        }
        Ok(Self {
            functions,
            globals,
            types,
            ranges,
        })
    }

    fn address(&self, value: u64) -> u64 {
        let i = self.ranges.partition_point(|&(_, end, _)| end <= value);
        match self.ranges.get(i) {
            Some(&(start, _, delta)) if start <= value => value.wrapping_add_signed(delta),
            _ => value,
        }
    }
}

type Encoded<T> = std::result::Result<T, reencode::Error<Infallible>>;

impl Reencode for Relocations {
    type Error = Infallible;

    fn function_index(&mut self, i: u32) -> Encoded<u32> {
        Ok(self.functions.get(i as usize).copied().unwrap_or(i))
    }

    fn type_index(&mut self, i: u32) -> Encoded<u32> {
        Ok(self.types.get(i as usize).copied().unwrap_or(i))
    }

    fn global_index(&mut self, i: u32) -> Encoded<u32> {
        Ok(self.globals.get(i as usize).copied().unwrap_or(i))
    }

    fn mem_arg(&mut self, mut arg: wasmparser::MemArg) -> Encoded<MemArg> {
        arg.offset = self.address(arg.offset);
        reencode::utils::mem_arg(self, arg)
    }

    fn instruction<'a>(&mut self, op: Operator<'a>) -> Encoded<Instruction<'a>> {
        match op {
            Operator::I32Const { value } => {
                Ok(Instruction::I32Const(self.address(value as u64) as i32))
            }
            Operator::I64Const { value } => {
                Ok(Instruction::I64Const(self.address(value as u64) as i64))
            }
            other => reencode::utils::instruction(self, other),
        }
    }
}

pub(super) fn derive(bundle: &[u8]) -> Result<Vec<u8>> {
    let mut r = BinaryReader::new(bundle, 0);
    let mut base = r.read_bytes(8)?.to_vec();
    let mut assets = Vec::new();
    let mut patch = None;
    let mut code = None;
    while !r.eof() {
        let start = r.original_position();
        let kind = r.read_u8()?;
        let len = r.read_var_u32()? as usize;
        let payload = r.read_bytes(len)?;
        let raw = &bundle[start as usize..r.original_position() as usize];
        if kind == 0 {
            let mut section = BinaryReader::new(payload, 0);
            let name = section.read_string()?;
            if name == "unkernel.kernel.smp.kwpatch" {
                patch = Some(section);
                continue;
            }
            if name.starts_with("unkernel.") {
                assets.push(raw);
                continue;
            }
        }
        if kind == 10 {
            code = Some((base.len() + 1, payload, base.len() + raw.len()));
        }
        base.extend_from_slice(raw);
    }
    let mut r = patch.context("missing SMP kernel patch")?;
    ensure!(
        r.read_bytes(4)? == b"KWP1" && r.read_var_u32()? == 1,
        "unsupported SMP patch"
    );
    ensure!(
        r.read_var_u32()? as usize == base.len(),
        "invalid SMP base length"
    );
    let length = r.read_var_u32()? as usize;
    ensure!(
        r.read_bytes(32)? == &Sha256::digest(&base)[..],
        "invalid SMP kernel base"
    );
    let target = r.read_bytes(32)?;
    let mut relocations = Relocations::read(&mut r)?;
    let (start, payload, end) = code.context("missing kernel code")?;
    let mut code = CodeSection::new();
    relocations.parse_code_section(
        &mut code,
        CodeSectionReader::new(BinaryReader::new(payload, 0))?,
    )?;
    let mut source = base[..start].to_vec();
    code.encode(&mut source);
    source.extend_from_slice(&base[end..]);
    drop((code, base));
    let output = apply(&source, r, length)?;
    ensure!(
        target == &Sha256::digest(&output)[..],
        "SMP kernel digest mismatch"
    );
    // Check the complete bundle in upstream order without copying its
    // initramfs and disk into the temporary module used for rewriting.
    let mut digest = Sha256::new().chain_update(&output);
    for section in assets {
        digest.update(section);
    }
    ensure!(
        hex::encode(digest.finalize()) == SMP_HASH,
        "unexpected SMP bundle"
    );
    Ok(output)
}

fn apply(source: &[u8], mut r: BinaryReader<'_>, length: usize) -> Result<Vec<u8>> {
    let mut controls = Vec::new();
    let mut extras = 0;
    let mut deltas = 0;
    for _ in 0..r.read_var_u32()? {
        let add = r.read_var_u32()? as usize;
        let copy = r.read_var_u32()? as usize;
        controls.push((add, copy, signed(&mut r)?));
        extras += copy;
        deltas += add;
    }
    ensure!(deltas + extras == length, "invalid SMP patch size");
    let end = r
        .bytes_remaining()
        .checked_sub(extras)
        .context("missing SMP literals")?;
    let mut changes = BinaryReader::new(r.read_bytes(end)?, 0);
    let mut delta = vec![0u8; deltas];
    let mut pos = 0;
    while !changes.eof() {
        pos += changes.read_var_u32()? as usize;
        let n = changes.read_var_u32()? as usize;
        delta
            .get_mut(pos..pos + n)
            .context("invalid SMP difference range")?
            .copy_from_slice(changes.read_bytes(n)?);
        pos += n;
    }
    let mut out = Vec::with_capacity(length);
    let mut at = 0usize;
    let mut diff = delta.into_iter();
    for (add, copy, seek) in controls {
        let range = source
            .get(at..at + add)
            .context("invalid SMP source range")?;
        out.extend(
            range
                .iter()
                .zip(diff.by_ref())
                .map(|(v, d)| v.wrapping_add(d)),
        );
        out.extend_from_slice(r.read_bytes(copy)?);
        at = (at + add)
            .checked_add_signed(seek as isize)
            .context("invalid SMP offset")?;
    }
    Ok(out)
}
