// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { expect, test as base } from "@playwright/test"

export { expect }

/** Fails a test if the page logs an error. React only warns about some bugs, such as
 * two parts of a page with the same key. */
export const test = base.extend<{ breaks: boolean; quiet: void }>({
  /** For a test that breaks a page on purpose. */
  breaks: [false, { option: true }],
  quiet: [
    async ({ page, breaks }, proceed) => {
      const errors: string[] = []
      page.on("pageerror", (error) => errors.push(error.message))
      page.on("console", (message) => {
        // The browser logs every answer that is not a success.
        const answer = message.text().startsWith("Failed to load resource")
        if (message.type() === "error" && !answer) errors.push(message.text())
      })
      await proceed()
      if (!breaks) expect(errors).toEqual([])
    },
    { auto: true },
  ],
})
