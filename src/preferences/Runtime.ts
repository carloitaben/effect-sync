import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as Stream from "effect/Stream"
import type { PreferencesProjectionService } from "../sync/PreferencesReplica.ts"
import type { AccountKey, AccountRuntime } from "../sync/ReplicaRuntime.ts"
import {
  type UserPreferenceSetting,
  userPreferenceDefaults,
} from "./Preferences.ts"

export const makeAtoms = <
  Identifier,
  Opened extends {
    readonly context: Context.Context<Identifier>
  },
  OpenError,
>(options: {
  readonly runtimeFor: (account: AccountKey) => Atom.AtomRuntime<AccountRuntime>
  readonly openedFor: (
    account: AccountKey,
    resource: string,
  ) => Atom.Atom<AsyncResult.AsyncResult<Opened, OpenError>>
  readonly decodeAccount: (rawKey: string) => AccountKey
  readonly encodeAccount: (account: AccountKey) => string
  readonly serviceKey: Context.Key<Identifier, PreferencesProjectionService>
}) => {
  const preferences = Atom.family((rawKey: string) => {
    const account = options.decodeAccount(rawKey)
    return options.runtimeFor(account).atom((get) =>
      Stream.unwrap(
        get.result(options.openedFor(account, "preferences")).pipe(
          Effect.map((opened) => {
            const service = Context.get(opened.context, options.serviceKey)
            const current = Stream.fromEffect(
              Effect.all({
                showMatureContent: service.get("showMatureContent"),
                blurSensitiveImages: service.get("blurSensitiveImages"),
                showUnlistedCharacters: service.get("showUnlistedCharacters"),
              }),
            ).pipe(
              Stream.map((values) => ({
                ...userPreferenceDefaults,
                ...values,
              })),
            )
            return Stream.concat(current, service.changes)
          }),
        ),
      ),
    )
  })
  const setPreference = Atom.family((rawKey: string) => {
    const account = options.decodeAccount(rawKey)
    return options.runtimeFor(account).fn(
      (
        assignment: {
          readonly setting: UserPreferenceSetting
          readonly value: boolean
        },
        get,
      ) =>
        Effect.gen(function* () {
          const opened = yield* get.result(
            options.openedFor(account, "preferences"),
          )
          const service = Context.get(opened.context, options.serviceKey)
          yield* service.set(assignment.setting, assignment.value)
        }),
      { concurrent: true },
    )
  })
  return {
    preferences: (account: AccountKey) =>
      preferences(options.encodeAccount(account)),
    setPreference: (account: AccountKey) =>
      setPreference(options.encodeAccount(account)),
  }
}
