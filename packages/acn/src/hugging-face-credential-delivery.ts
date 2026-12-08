import { Effect, Layer, Option, Ref, Schedule, Stream } from "effect"
import { Models } from "@magnitudedev/acn-protocol"
import { IcnHuggingFaceCredential } from "@magnitudedev/icn"
import { AcnChanges } from "./changes"
import { equivalentEngineCredentials, HuggingFaceAccount, type HuggingFaceEngineCredential } from "./hugging-face-account"

/** What clients cache from the Hub through ICN, which reads differently for another account or none. */
const hubReadOperations = [
  Models.searchHuggingFaceModels._tag,
  Models.streamModelCandidateInspection._tag,
  Models.listDrafterCandidates._tag,
] as const

/**
 * Hands ICN the signed-in Hugging Face token, or none, once ICN is up and again whenever it changes,
 * so ICN applies it without restarting. A delivery ICN refuses is retried briefly and logged; ICN
 * then stays anonymous until the next change. Once ICN has a different account's token, or none,
 * clients refetch what they read from the Hub, so a gated model reads as the new account sees it; a
 * renewed token for the same account changes nothing they show.
 */
export const HuggingFaceCredentialDeliveryLive: Layer.Layer<
  never,
  never,
  HuggingFaceAccount | IcnHuggingFaceCredential | AcnChanges
> = Layer.scopedDiscard(Effect.gen(function* () {
  const account = yield* HuggingFaceAccount
  const icn = yield* IcnHuggingFaceCredential
  const changes = yield* AcnChanges
  const initial = yield* account.credential
  const shownAs = yield* Ref.make(Option.map(initial, ({ username }) => username))
  const refetchHubReads = (credential: Option.Option<HuggingFaceEngineCredential>) => {
    const current = Option.map(credential, ({ username }) => username)
    return Ref.getAndSet(shownAs, current).pipe(
      Effect.flatMap((previous) => Option.getEquivalence<string>((a, b) => a === b)(previous, current)
        ? Effect.void
        : Effect.forEach(hubReadOperations, (operation) => changes.publish({ operation }), { discard: true })),
    )
  }
  const deliver = (credential: Option.Option<HuggingFaceEngineCredential>) => icn.configure(Option.map(credential, ({ accessToken }) => accessToken)).pipe(
    Effect.retry(Schedule.exponential("100 millis").pipe(Schedule.intersect(Schedule.recurs(4)))),
    Effect.catchAll((error) => Effect.logWarning("The inference service did not accept the Hugging Face sign-in; it stays anonymous").pipe(
      Effect.annotateLogs({ cause: error._tag }),
    )),
  )
  // The watch starts with the current token, so a change between the first delivery and the watch
  // is never lost; a token ICN already has is not sent again.
  yield* deliver(initial)
  const delivered = yield* Ref.make(initial)
  yield* account.credentialChanges.pipe(
    Stream.runForEach((credential) => Ref.get(delivered).pipe(
      Effect.flatMap((last) => equivalentEngineCredentials(last, credential) ? Effect.void : Ref.set(delivered, credential).pipe(
        Effect.zipRight(deliver(credential)), Effect.zipRight(refetchHubReads(credential)),
      )),
    )),
    Effect.forkScoped,
  )
}))
