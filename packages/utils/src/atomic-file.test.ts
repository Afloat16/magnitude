import { describe, expect, test } from "vitest"
import * as FileSystem from "@effect/platform/FileSystem"
import { NodeContext } from "@effect/platform-node"
import { Deferred, Effect, Fiber, Layer } from "effect"
import { SystemError } from "@effect/platform/Error"
import { existsSync, mkdtempSync, readFileSync, readdirSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { basename, join } from "node:path"
import { writeFileAtomic } from "./atomic-file"

// A file system that cannot rename over an existing file, as Windows cannot, recording each rename.
const windowsLike = (renames: Array<[string, string]>) =>
  Layer.effect(
    FileSystem.FileSystem,
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem
      return {
        ...fs,
        rename: (from: string, to: string) => Effect.gen(function* () {
          renames.push([from, to])
          if (yield* fs.exists(to)) return yield* fs.rename(from, `${to}/refused`)
          return yield* fs.rename(from, to)
        }),
      }
    }),
  ).pipe(Layer.provideMerge(NodeContext.layer))

describe("writeFileAtomic", () => {
  test("removes a partial temporary file when writing fails before rename", async () => {
    const directory = mkdtempSync(join(tmpdir(), "atomic-file-failed-"))
    const file = join(directory, "local-models.json")
    writeFileSync(file, "old")
    const partialWrite = Layer.effect(FileSystem.FileSystem, Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem
      return {
        ...fs,
        writeFileString: (path: string) => fs.writeFileString(path, "partial").pipe(
          Effect.zipRight(Effect.fail(new SystemError({ module: "FileSystem", method: "writeFileString", reason: "Unknown" }))),
        ),
      }
    })).pipe(Layer.provideMerge(NodeContext.layer))
    const result = await Effect.runPromise(writeFileAtomic(file, "new").pipe(Effect.either, Effect.provide(partialWrite)))
    expect(result._tag).toBe("Left")
    expect(readFileSync(file, "utf8")).toBe("old")
    expect(readdirSync(directory)).toEqual(["local-models.json"])
  })

  test("keeps the destination present if interrupted during Windows replacement", async () => {
    const file = join(mkdtempSync(join(tmpdir(), "atomic-file-interrupt-")), "local-models.json")
    writeFileSync(file, "old")
    await Effect.runPromise(Effect.gen(function* () {
      const moved = yield* Deferred.make<void>()
      const resume = yield* Deferred.make<void>()
      const fs = yield* FileSystem.FileSystem
      const interruptedWindows = {
        ...fs,
        rename: (from: string, to: string) => Effect.gen(function* () {
          if (yield* fs.exists(to)) return yield* new SystemError({ module: "FileSystem", method: "rename", reason: "AlreadyExists" })
          yield* fs.rename(from, to)
          if (from === file) {
            yield* Deferred.succeed(moved, undefined)
            yield* Deferred.await(resume)
          }
        }),
      }
      const writer = yield* writeFileAtomic(file, "new").pipe(Effect.provideService(FileSystem.FileSystem, interruptedWindows), Effect.fork)
      yield* Deferred.await(moved)
      yield* Fiber.interruptFork(writer)
      yield* Deferred.succeed(resume, undefined)
      yield* Fiber.await(writer)
    }).pipe(Effect.provide(NodeContext.layer), Effect.timeout("1 second")))
    expect(existsSync(file)).toBe(true)
    expect(["old", "new"]).toContain(readFileSync(file, "utf8"))
  })

  test("keeps the original aside under a name no temporary-file sweep removes", async () => {
    const file = join(mkdtempSync(join(tmpdir(), "atomic-file-")), "local-models.json")
    writeFileSync(file, "old")
    const renames: Array<[string, string]> = []
    await Effect.runPromise(writeFileAtomic(file, "new").pipe(
      Effect.provide(windowsLike(renames)),
    ))
    expect(readFileSync(file, "utf8")).toBe("new")
    const aside = renames.find(([from]) => from === file)?.[1]
    expect(aside).toBeDefined()
    // The stores' sweeps remove `.<name>.<pid>.<unique>.tmp` once abandoned.
    expect(basename(aside!)).not.toMatch(/^\..*\.tmp$/)
  })
})
