import { mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { PassThrough } from "node:stream"
import { NodeContext } from "@effect/platform-node"
import { Effect, Option, Runtime } from "effect"
import { afterEach, describe, expect, it } from "vitest"
import { makeChildOutput, openChildLog } from "./child-output"

const directories: string[] = []
const logPath = () => {
  const directory = mkdtempSync(join(tmpdir(), "child-output-utf8-"))
  directories.push(directory)
  return join(directory, "child.log")
}
afterEach(() => directories.splice(0).forEach(directory => rmSync(directory, { recursive: true, force: true })))

describe("owned child output decoding", () => {
  it("keeps interleaved stdout/stderr and lifecycle notes from splitting UTF-8 characters", async () => {
    const file = logPath()
    await Effect.runPromise(Effect.scoped(Effect.gen(function* () {
      const output = yield* makeChildOutput("DiagnosticTail", yield* openChildLog(Option.some(file)))
      const runtime = yield* Effect.runtime<never>()
      const stdout = new PassThrough()
      const stderr = new PassThrough()
      stdout.on("data", (bytes: Buffer) => Runtime.runSync(runtime)(output.append(bytes, "stdout")))
      stderr.on("data", (bytes: Buffer) => Runtime.runSync(runtime)(output.append(bytes, "stderr")))
      yield* Effect.addFinalizer(() => Effect.sync(() => { stdout.destroy(); stderr.destroy() }))
      const first = Buffer.from("世")
      const second = Buffer.from("界")
      stdout.write(first.subarray(0, 1))
      stderr.write(second.subarray(0, 1))
      yield* output.record("child is ready")
      stdout.end(first.subarray(1))
      stderr.end(second.subarray(1))
      expect(yield* output.diagnosticTail).toBe("世界")
    })).pipe(Effect.provide(NodeContext.layer)))
    const logged = readFileSync(file, "utf8")
    expect(logged).toContain("child is ready\n")
    expect(logged.endsWith("世界")).toBe(true)
    expect(logged).not.toContain("\ufffd")
  })

  it("flushes each pipe's incomplete last character when its scope closes", async () => {
    const file = logPath()
    await Effect.runPromise(Effect.scoped(Effect.gen(function* () {
      const output = yield* makeChildOutput("DiagnosticTail", yield* openChildLog(Option.some(file)))
      yield* output.append(Uint8Array.of(0xe4), "stdout")
      yield* output.append(Uint8Array.of(0xe7), "stderr")
      yield* output.record("child exited")
    })).pipe(Effect.provide(NodeContext.layer)))
    expect(readFileSync(file, "utf8")).toMatch(/child exited\n\ufffd\ufffd$/)
  })
})
