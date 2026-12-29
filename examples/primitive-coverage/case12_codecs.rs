// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    clone::{decode, decode_with_limits, encode, Limits, StructuredValue},
    compression::{transform, CompressionStream},
    crypto::{self, DigestAlgorithm, DigestStream, HashAlgorithm},
    encoding::{self, DecodeError, DecoderOptions, TextDecoder},
    json as sdk_json,
    web::{AbortController, Url},
};
use serde_json::{json, Value};

pub(super) fn exercise(text: &str) -> Result<Value> {
    ensure!(
        !text.is_empty() && text.len() <= 1024,
        "invalid codec input size"
    );
    let bytes = text.as_bytes();
    let utf16: Vec<_> = text.encode_utf16().collect();
    let restored_text = text_encoding(&utf16, bytes)?;
    let compressed = gzip(bytes)?;

    let original = json!({"text": text, "values": [true, null, 42]});
    let source = serde_json::to_string(&original)?;
    let value = sdk_json::parse_utf8(&source)?;
    let value = sdk_json::stringify(&value)?.context("defined JSON value")?;
    let value: Value = serde_json::from_str(&value)?;
    let binary = encode(&StructuredValue::from_json(value.clone())?)?;
    ensure!(decode(&binary[..binary.len() - 1]).is_err());
    ensure!(decode_with_limits(
        &binary,
        Limits {
            bytes: 1,
            ..Limits::default()
        }
    )
    .is_err());
    let decoded = decode(&binary)?.to_json()?;

    let algorithm = DigestAlgorithm::Hash(HashAlgorithm::Sha256);
    let mut digest = DigestStream::new(algorithm);
    for byte in bytes.chunks(1) {
        digest.update(byte);
    }
    let digest = digest.finish();
    ensure!(crypto::timing_safe_equal(
        &digest,
        &crypto::digest(algorithm, bytes)
    ));
    let signature = crypto::hmac_sign(HashAlgorithm::Sha256, b"case12-key", bytes);
    let verified = crypto::hmac_verify(HashAlgorithm::Sha256, b"case12-key", &signature, bytes);
    ensure!(!crypto::hmac_verify(
        HashAlgorithm::Sha256,
        b"wrong",
        &signature,
        bytes
    ));

    let url = Url::new("../codec?k=a+b&k=c", Some("https://example.invalid/x/y"))?;
    let url_key = url.search_params().get("k");
    let controller = AbortController::new();
    let signal = controller.signal();
    ensure!(!signal.aborted());
    controller
        .abort(None)
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    Ok(json!({
        "encoding": restored_text,
        "gzip": String::from_utf8(compressed)?,
        "json": value,
        "clone": decoded,
        "sha256": hex::encode(digest),
        "hmac": verified,
        "url": url.href(),
        "url_key": url_key,
        "aborted": signal.throw_if_aborted().is_err(),
    }))
}

fn text_encoding(utf16: &[u16], bytes: &[u8]) -> Result<String> {
    ensure!(encoding::canonical_label(" UTF8 ").as_deref() == Some("utf-8"));
    ensure!(encoding::encode_utf16(utf16) == bytes);
    let mut destination = vec![0; bytes.len()];
    let result = encoding::encode_into_utf16(utf16, &mut destination);
    ensure!(result.read == utf16.len() && result.written == bytes.len() && destination == bytes);
    let mut decoder = TextDecoder::new(
        "utf-8",
        DecoderOptions {
            fatal: true,
            ignore_bom: false,
        },
    )?;
    ensure!(decoder.decode(&[0xff], false) == Err(DecodeError::InvalidData));
    let mut text = String::new();
    for byte in bytes.chunks(1) {
        text.push_str(&decoder.decode(byte, true)?);
    }
    text.push_str(&decoder.decode(&[], false)?);
    Ok(text)
}

fn gzip(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = CompressionStream::new("gzip", false).context("gzip encoder")?;
    let mut compressed = Vec::new();
    for chunk in bytes.chunks(3) {
        compressed.extend(encoder.push(chunk)?);
    }
    compressed.extend(encoder.finish()?);
    let decoded = transform("gunzip", &compressed)?;
    ensure!(transform("gunzip", b"broken").is_err());
    let mut decoder = CompressionStream::new("gzip", true).context("gzip decoder")?;
    let from_one_shot = transform("gzip", bytes)?;
    let mut streamed = decoder.push(&from_one_shot)?;
    streamed.extend(decoder.finish()?);
    ensure!(streamed == bytes);
    Ok(decoded)
}
