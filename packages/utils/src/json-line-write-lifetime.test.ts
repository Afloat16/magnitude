import { describe, expect, test } from "bun:test"
import { spawnSync } from "node:child_process"
import { fileURLToPath } from "node:url"

describe("control write error lifetime", () => {
  for (const mode of ["error", "interrupted", "success"]) {
    test(`settles ${mode} writes without an unhandled stream error`, () => {
      // An unhandled EventEmitter error terminates the process, so exercise the
      // actual Duplex callback/error ordering outside the test runner.
      const result = spawnSync(process.execPath, [
        fileURLToPath(new URL("./fixtures/json-line-write-lifetime.ts", import.meta.url)),
        mode,
      ], { encoding: "utf8", timeout: 8_000 })
      expect(result.error).toBeUndefined()
      expect(result.status, result.stderr).toBe(0)
      expect(result.stdout).toContain("survived and released listeners")
    }, 10_000)
  }
})
