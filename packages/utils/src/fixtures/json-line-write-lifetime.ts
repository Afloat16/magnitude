import assert from "node:assert/strict"
import { Duplex } from "node:stream"
import { Effect, Exit, Fiber, Schema } from "effect"
import { sendJsonLine } from "../json-line-channel"

const mode = process.argv[2]
let finishWrite!: (error?: Error | null) => void
let started!: () => void
const ready = new Promise<void>(resolve => { started = resolve })
const socket = new Duplex({
  read() {},
  write(_chunk, _encoding, callback) {
    finishWrite = callback
    started()
  },
})
const fiber = Effect.runFork(sendJsonLine(socket, Schema.Struct({ event: Schema.String }), { event: "shutdown" }))
await ready

if (mode === "interrupted") await Effect.runPromise(Fiber.interrupt(fiber))
finishWrite(mode === "success" ? undefined : new Error("late write failure"))
const result = await Effect.runPromise(Fiber.await(fiber))
await new Promise<void>(resolve => setImmediate(resolve))

assert.equal(Exit.isSuccess(result), mode === "success")
assert.equal(socket.listenerCount("error"), 0)
assert.equal(socket.listenerCount("close"), 0)
socket.destroy()
console.log("survived and released listeners")
