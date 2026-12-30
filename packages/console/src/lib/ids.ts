// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

/**
 * A fresh, nonzero 128-bit ID in lowercase hex. The server recognizes a repeated
 * change by its operation ID: create one per change, and resend it unchanged.
 *
 * `crypto.randomUUID` exists only on HTTPS and localhost; this works everywhere.
 */
export function newId() {
  const bytes = new Uint8Array(16)
  do crypto.getRandomValues(bytes)
  while (bytes.every((byte) => byte === 0))
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join(
    ""
  )
}
