import { Deferred, Effect, Fiber, Option, Stream } from "effect"
import { describe, expect, it } from "vitest"
import type { SessionId } from "@magnitudedev/acn-protocol"
import { finished, memoryChatStore, newChat, newId, sent, serviceFixture, started } from "./chat.test-support"
import { ChatService } from "./service"

const watchedTitle = (service: ChatService, chatId: SessionId) => service.watch(chatId).pipe(
  Stream.runHead,
  Effect.map(update => {
    const first = Option.getOrThrow(update)
    if (first._tag !== "snapshot") throw new Error("Expected the chat snapshot")
    return first.chat.title
  }),
)

const fixture = () => Effect.gen(function* () {
  const memory = yield* memoryChatStore
  const chatId = newChat()
  const response = newId()
  yield* memory.seed(chatId, [sent(newId(), "Original", 0), started(response, 0), finished(response, 1)])
  const written = yield* Deferred.make<void>()
  const release = yield* Deferred.make<void>()
  const secondWritten = yield* Deferred.make<void>()
  const store = {
    ...memory.store,
    rename: ((id, change) => memory.store.rename(id, change).pipe(
      Effect.tap(() => change.title === "First"
        ? Deferred.succeed(written, undefined).pipe(Effect.zipRight(Deferred.await(release)))
        : Effect.asVoid(Deferred.succeed(secondWritten, undefined))),
      // A committed transaction finishes uninterruptibly, like the real SQLite store.
      Effect.uninterruptible,
    )) satisfies typeof memory.store.rename,
  }
  return { ...(yield* serviceFixture(() => Stream.empty, { ...memory, store })), chatId, written, release, secondWritten }
})

describe("chat rename consistency", () => {
  it("publishes a committed rename even when its caller disconnects", async () => {
    const f = await Effect.runPromise(fixture())
    await f.run(Effect.gen(function* () {
      const service = yield* ChatService
      expect(yield* watchedTitle(service, f.chatId)).toBe("Original")
      const changesBefore = f.changes.length
      const rename = yield* Effect.fork(service.rename({ chatId: f.chatId, from: "Original", title: "First" }))
      yield* Deferred.await(f.written)
      yield* Fiber.interruptFork(rename)
      yield* Deferred.succeed(f.release, undefined)
      yield* Fiber.await(rename)
      expect(yield* watchedTitle(service, f.chatId)).toBe("First")
      expect(f.changes.length).toBeGreaterThan(changesBefore)
    }).pipe(Effect.timeout("3 seconds")))
  })

  it("does not apply an older rename after a later committed title", async () => {
    const f = await Effect.runPromise(fixture())
    await f.run(Effect.gen(function* () {
      const service = yield* ChatService
      yield* watchedTitle(service, f.chatId)
      const first = yield* Effect.fork(service.rename({ chatId: f.chatId, from: "Original", title: "First" }))
      yield* Deferred.await(f.written)
      const second = yield* Effect.fork(service.rename({ chatId: f.chatId, from: "First", title: "Second" }))
      // Let an uncoordinated second writer finish; a serialized writer correctly waits.
      yield* Deferred.await(f.secondWritten).pipe(Effect.timeoutOption("20 millis"))
      yield* Deferred.succeed(f.release, undefined)
      yield* Fiber.join(first)
      yield* Fiber.join(second)
      expect(Option.getOrThrow(f.memory.record(f.chatId)).title).toBe("Second")
      expect(yield* watchedTitle(service, f.chatId)).toBe("Second")
    }).pipe(Effect.timeout("3 seconds")))
  })

  it("cancels a queued rename without waiting for or changing the active rename", async () => {
    const f = await Effect.runPromise(fixture())
    await f.run(Effect.gen(function* () {
      const service = yield* ChatService
      yield* watchedTitle(service, f.chatId)
      const first = yield* Effect.fork(service.rename({ chatId: f.chatId, from: "Original", title: "First" }))
      yield* Deferred.await(f.written)
      const queued = yield* Effect.fork(service.rename({ chatId: f.chatId, from: "First", title: "Second" }))
      yield* Effect.yieldNow()
      yield* Fiber.interrupt(queued).pipe(Effect.timeout("500 millis"))
      expect(yield* Deferred.isDone(f.secondWritten)).toBe(false)
      yield* Deferred.succeed(f.release, undefined)
      yield* Fiber.join(first)
      expect(yield* watchedTitle(service, f.chatId)).toBe("First")
      expect(Option.getOrThrow(f.memory.record(f.chatId)).title).toBe("First")
    }).pipe(Effect.ensuring(Deferred.succeed(f.release, undefined)), Effect.timeout("3 seconds")))
  })
})
