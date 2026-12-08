import { PassThrough } from "node:stream"
import { Effect, Either, Option, Schema, Stream } from "effect"
import { describe, expect, it } from "vitest"
import { receiveJsonLines } from "./json-line-channel"

const Message = Schema.Struct({ value: Schema.String })

const collect = (socket: PassThrough) => Effect.runPromise(
  receiveJsonLines(socket, Message).pipe(Stream.runCollect, Effect.either, Effect.timeoutOption("500 millis")),
)

const subscribed = (socket: PassThrough) => new Promise<void>(resolve => {
  const listener = (event: string) => {
    if (event !== "data") return
    socket.off("newListener", listener)
    resolve()
  }
  socket.on("newListener", listener)
})

describe("JSON control channel closure", () => {
  it("fails a reader when a peer disappears without sending readable EOF", async () => {
    const socket = new PassThrough()
    const ready = subscribed(socket)
    const result = collect(socket)
    await ready
    socket.destroy()
    const completed = await result
    expect(Option.isSome(completed)).toBe(true)
    if (Option.isNone(completed)) return
    expect(Either.isLeft(completed.value)).toBe(true)
    if (Either.isLeft(completed.value)) expect(completed.value.left.message).toBe("Control channel closed before EOF")
    expect(socket.listenerCount("data")).toBe(0)
    expect(socket.listenerCount("close")).toBe(0)
    expect(socket.listenerCount("error")).toBe(0)
  })

  it("fails when the channel was already destroyed before subscription", async () => {
    const socket = new PassThrough()
    socket.destroy()
    await new Promise<void>(resolve => setImmediate(resolve))
    const completed = await collect(socket)
    expect(Option.isSome(completed)).toBe(true)
    if (Option.isSome(completed)) expect(Either.isLeft(completed.value)).toBe(true)
  })

  it("still accepts complete frames followed by graceful EOF", async () => {
    const socket = new PassThrough()
    const ready = subscribed(socket)
    const result = collect(socket)
    await ready
    socket.end('{"value":"complete"}\n')
    const completed = await result
    expect(Option.isSome(completed)).toBe(true)
    if (Option.isNone(completed)) return
    expect(Either.isRight(completed.value)).toBe(true)
    if (Either.isRight(completed.value)) expect(Array.from(completed.value.right)).toEqual([{ value: "complete" }])
  })
})
