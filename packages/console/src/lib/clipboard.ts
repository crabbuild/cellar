// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

/**
 * Copies text. Browsers offer `navigator.clipboard` only on HTTPS and localhost, so
 * other addresses use the older command, which needs selected text on the page. Pass
 * the element that asked: a dialog takes focus away from anything outside it.
 */
export async function copyText(value: string, near: HTMLElement) {
  if (navigator.clipboard) return navigator.clipboard.writeText(value)
  const field = document.createElement("textarea")
  field.value = value
  field.readOnly = true
  field.className = "sr-only"
  near.after(field)
  field.select()
  const copied = document.execCommand("copy")
  field.remove()
  near.focus()
  if (!copied) throw new Error("The browser refused to copy.")
}
