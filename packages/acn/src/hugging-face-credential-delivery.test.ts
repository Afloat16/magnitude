import { Deferred, Effect, Layer, Option, Redacted, Stream, SubscriptionRef } from "effect"
import { describe, expect, it } from "vitest"
import { IcnHuggingFaceCredential } from "@magnitudedev/icn"
import { AcnChanges } from "./changes"
import { HuggingFaceAccount } from "./hugging-face-account"
import { HuggingFaceCredentialDeliveryLive } from "./hugging-face-credential-delivery"

type Session = { readonly username: Option.Option<string>; readonly token: Option.Option<string> }
const credentialOf = ({ username, token }: Session) => Option.zipWith(username, token,
  (username, token) => ({ username, accessToken: Redacted.make(token) }))

/** An account whose token and signed-in username follow `session`, and a change registry recording every poke. */
const fixtures = (session: SubscriptionRef.SubscriptionRef<Session>, pokes: string[]) => Layer.mergeAll(
  Layer.succeed(HuggingFaceAccount, {
    account: SubscriptionRef.get(session).pipe(Effect.map(({ username }) => Option.match(username, {
      onNone: () => ({ _tag: "SignedOut" as const }),
      onSome: (name) => ({ _tag: "SignedIn" as const, username: name }),
    }))),
    credential: SubscriptionRef.get(session).pipe(Effect.map(credentialOf)),
    credentialChanges: session.changes.pipe(
      Stream.map(credentialOf),
      Stream.changesWith(Option.getEquivalence((a, b) => a.username === b.username
        && Redacted.value(a.accessToken) === Redacted.value(b.accessToken))),
    ),
  } as never),
  Layer.succeed(AcnChanges, { publish: ({ operation }: { readonly operation: string }) => Effect.sync(() => { pokes.push(operation) }) } as never),
)

describe("Hugging Face credential delivery to ICN", () => {
  it("invalidates reads for the account actually delivered when another switch is queued", async () => {
    const invalidatedAs: string[] = []
    await Effect.runPromise(Effect.scoped(Effect.gen(function* () {
      const session = yield* SubscriptionRef.make<Session>({ username: Option.some("alice"), token: Option.some("token-a") })
      const secondStarted = yield* Deferred.make<void>()
      const releaseSecond = yield* Deferred.make<void>()
      const thirdDelivered = yield* Deferred.make<void>()
      let applied = ""
      const icn = Layer.succeed(IcnHuggingFaceCredential, {
        configure: (value) => Effect.gen(function* () {
          const token = Option.match(value, { onNone: () => "", onSome: Redacted.value })
          if (token === "token-b") {
            yield* Deferred.succeed(secondStarted, undefined)
            yield* Deferred.await(releaseSecond)
          }
          applied = token
          if (token === "token-c") yield* Deferred.succeed(thirdDelivered, undefined)
        }),
      })
      const changes = Layer.succeed(AcnChanges, {
        publish: () => Effect.sync(() => { invalidatedAs.push(applied) }),
        stream: Stream.empty,
      })
      yield* Layer.build(HuggingFaceCredentialDeliveryLive.pipe(Layer.provide(
        Layer.mergeAll(fixtures(session, []), icn, changes),
      )))
      yield* SubscriptionRef.set(session, { username: Option.some("bob"), token: Option.some("token-b") })
      yield* Deferred.await(secondStarted)
      yield* SubscriptionRef.set(session, { username: Option.some("carol"), token: Option.some("token-c") })
      yield* Deferred.succeed(releaseSecond, undefined)
      yield* Deferred.await(thirdDelivered)
      yield* Effect.yieldNow()
    })))
    expect(invalidatedAs).toEqual([
      "token-b", "token-b", "token-b",
      "token-c", "token-c", "token-c",
    ])
  })

  it("hands ICN the current token at start and every change after, without restarting it", async () => {
    const delivered: Option.Option<string>[] = []
    const result = await Effect.runPromise(Effect.scoped(Effect.gen(function* () {
      const session = yield* SubscriptionRef.make<Session>({ username: Option.some("tom"), token: Option.some("hf_oauth_one") })
      const icn = Layer.succeed(IcnHuggingFaceCredential, {
        configure: (value) => Effect.sync(() => { delivered.push(Option.map(value, Redacted.value)) }),
      })
      yield* Layer.build(HuggingFaceCredentialDeliveryLive.pipe(Layer.provide(Layer.merge(fixtures(session, []), icn))))
      const atStart = [...delivered]
      yield* Effect.sleep("10 millis")
      yield* SubscriptionRef.set(session, { username: Option.some("tom"), token: Option.some("hf_oauth_two") })
      yield* Effect.sleep("10 millis")
      yield* SubscriptionRef.set(session, { username: Option.none(), token: Option.none() })
      yield* Effect.sleep("20 millis")
      return atStart
    })))
    expect(result).toEqual([Option.some("hf_oauth_one")])
    expect(delivered).toEqual([Option.some("hf_oauth_one"), Option.some("hf_oauth_two"), Option.none()])
  })

  it("has clients refetch what they read from the Hub once ICN serves another account or none, not on renewal", async () => {
    const pokes: string[] = []
    const order: string[] = []
    await Effect.runPromise(Effect.scoped(Effect.gen(function* () {
      const session = yield* SubscriptionRef.make<Session>({ username: Option.some("tom"), token: Option.some("hf_oauth_one") })
      const icn = Layer.succeed(IcnHuggingFaceCredential, {
        configure: (value) => Effect.sync(() => { order.push(Option.isSome(value) ? "configure token" : "configure none") }),
      })
      yield* Layer.build(HuggingFaceCredentialDeliveryLive.pipe(Layer.provide(Layer.merge(fixtures(session, pokes), icn))))
      yield* SubscriptionRef.set(session, { username: Option.some("tom"), token: Option.some("hf_oauth_renewed") })
      yield* Effect.sleep("10 millis")
      expect(pokes).toEqual([])
      yield* SubscriptionRef.set(session, { username: Option.none(), token: Option.none() })
      yield* Effect.sleep("10 millis")
    })))
    expect(pokes).toEqual(["SearchHuggingFaceModels", "StreamModelCandidateInspection", "ListDrafterCandidates"])
    expect(order.at(-1)).toBe("configure none")
  })

  it("keeps ACN running when ICN refuses the credential", async () => {
    let attempts = 0
    await Effect.runPromise(Effect.scoped(Effect.gen(function* () {
      const session = yield* SubscriptionRef.make<Session>({ username: Option.some("tom"), token: Option.some("hf_oauth_one") })
      const icn = Layer.succeed(IcnHuggingFaceCredential, {
        configure: () => Effect.suspend(() => { attempts += 1; return Effect.fail({ _tag: "GeneratedClientTransportError" } as never) }),
      })
      yield* Layer.build(HuggingFaceCredentialDeliveryLive.pipe(Layer.provide(Layer.merge(fixtures(session, []), icn))))
    })))
    expect(attempts).toBe(5)
  })
})
