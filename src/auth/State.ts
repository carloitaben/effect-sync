import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as Fiber from "effect/Fiber"
import { Atom } from "effect/reactivity"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import * as Client from "./Client.ts"

const AccountHintSchema = Schema.Struct({
  serverUrl: Schema.String,
  user: Client.User,
})
export type AccountHint = typeof AccountHintSchema.Type

export type State =
  | {
      readonly _tag: "Checking"
      readonly serverUrl: string
      readonly hint: AccountHint | undefined
    }
  | {
      readonly _tag: "SignedIn"
      readonly account: AccountHint
      readonly access: ReadonlyArray<Client.Access>
      readonly sessionId: string
    }
  | {
      readonly _tag: "Offline"
      readonly account: AccountHint
      readonly access: ReadonlyArray<Client.Access>
      readonly error: string
    }
  | {
      readonly _tag: "Unavailable"
      readonly serverUrl: string
      readonly error: string
    }
  | {
      readonly _tag: "SignedOut"
      readonly serverUrl: string
      readonly error: string | undefined
    }
  | {
      readonly _tag: "Expired"
      readonly account: AccountHint
      readonly access: ReadonlyArray<Client.Access>
      readonly error: string | undefined
    }

const describe = (error: unknown) =>
  error instanceof Error ? error.message : String(error)

const storageKey = (serverUrl: string) => `effect-sync:account:${serverUrl}`
const accessStorageKey = (account: AccountHint) =>
  `effect-sync:access:${account.serverUrl}:${account.user.id}`

const readHint = (serverUrl: string): AccountHint | undefined => {
  const stored = localStorage.getItem(storageKey(serverUrl))
  if (stored === null) return undefined
  try {
    return Schema.decodeUnknownSync(AccountHintSchema)(JSON.parse(stored))
  } catch {
    localStorage.removeItem(storageKey(serverUrl))
    return undefined
  }
}

const writeHint = (account: AccountHint) =>
  localStorage.setItem(storageKey(account.serverUrl), JSON.stringify(account))

const clearHint = (serverUrl: string) =>
  localStorage.removeItem(storageKey(serverUrl))

const readAccessHint = (account: AccountHint): ReadonlyArray<Client.Access> => {
  const stored = localStorage.getItem(accessStorageKey(account))
  if (stored === null) return []
  try {
    return Schema.decodeUnknownSync(Schema.Array(Client.Access))(
      JSON.parse(stored),
    )
  } catch {
    localStorage.removeItem(accessStorageKey(account))
    return []
  }
}

const writeAccessHint = (
  account: AccountHint,
  access: ReadonlyArray<Client.Access>,
) => localStorage.setItem(accessStorageKey(account), JSON.stringify(access))

const Signal = Schema.Struct({
  _tag: Schema.Literals(["session-changed", "signed-out"]),
  serverUrl: Schema.String,
})
export type Signal = typeof Signal.Type

class WrongAccount extends Data.TaggedError("WrongAccount")<{
  readonly message: string
}> {}

const signal = (message: Signal) => {
  if (typeof BroadcastChannel === "undefined") return
  const channel = new BroadcastChannel("effect-sync-auth")
  channel.postMessage(message)
  channel.close()
}

const state = Atom.make<State>({
  _tag: "Unavailable",
  serverUrl: "",
  error: "Not initialized",
})
const runtime = Atom.runtime(Client.layer)

/**
 * Two independent orders at the auth lifecycle boundary.
 *
 * `intentEpoch` orders explicit authority changes - sign-in, sign-out, remote
 * logout and role mutations - by the moment they were initiated.
 * `observationRevision` orders passive session checks.
 *
 * A passive check may only write while no explicit intent is in flight and
 * both captured orders still match. An explicit change may only write while no
 * later explicit intent has superseded it; its completion then claims a fresh
 * epoch so a passive check that overlapped it cannot later restore a
 * pre-change access view or a pre-logout session.
 */
let intentEpoch = 0
let observationRevision = 0
let inFlightIntent: number | undefined

const beginIntent = () => {
  const intent = ++intentEpoch
  inFlightIntent = intent
  return intent
}

const finishIntent = (intent: number) => {
  if (intent !== intentEpoch) return false
  intentEpoch++
  inFlightIntent = undefined
  return true
}

const releaseIntent = (intent: number) => {
  if (inFlightIntent === intent) inFlightIntent = undefined
}

type Observation = {
  readonly intent: number
  readonly revision: number
}

const beginObservation = (): Observation => ({
  intent: intentEpoch,
  revision: ++observationRevision,
})

const observationCurrent = (observation: Observation) =>
  inFlightIntent === undefined &&
  observation.intent === intentEpoch &&
  observation.revision === observationRevision

/** Runs an explicit change with an intent that is released on every exit. */
const withIntent = <A, E, R>(use: (intent: number) => Effect.Effect<A, E, R>) =>
  Effect.acquireUseRelease(Effect.sync(beginIntent), use, (intent) =>
    Effect.sync(() => releaseIntent(intent)),
  )

export const authState = state

const loadSession = (serverUrl: string) =>
  Effect.gen(function* () {
    const client = yield* Client.Client
    const user = yield* client.session(serverUrl)
    if (user === null) return null
    const me = yield* client.me(serverUrl)
    return {
      account: { serverUrl, user: user.user },
      access: me.access,
      sessionId: user.sessionId,
    }
  })

const checkSession = runtime.fn(
  (serverUrl: string, get) =>
    Effect.gen(function* () {
      const observation = beginObservation()
      const hint = readHint(serverUrl)
      const current = get(state)
      const currentAccount =
        current._tag === "SignedIn" ||
        current._tag === "Offline" ||
        current._tag === "Expired"
          ? current.account
          : undefined
      if (
        observationCurrent(observation) &&
        currentAccount?.serverUrl !== serverUrl
      ) {
        get.set(state, { _tag: "Checking", serverUrl, hint })
      }
      yield* loadSession(serverUrl).pipe(
        Effect.matchEffect({
          onFailure: (error) => {
            if (!observationCurrent(observation)) return Effect.void
            const message = describe(error)
            if (hint === undefined) {
              get.set(state, { _tag: "Unavailable", serverUrl, error: message })
            } else if (
              error instanceof Client.HttpFailure &&
              error.status === 401
            ) {
              get.set(state, {
                _tag: "Expired",
                account: hint,
                access: readAccessHint(hint),
                error: message,
              })
            } else if (
              current._tag === "Expired" &&
              current.account.serverUrl === serverUrl
            ) {
              get.set(state, {
                ...current,
                error: message,
              })
            } else {
              get.set(state, {
                _tag: "Offline",
                account: hint,
                access: readAccessHint(hint),
                error: message,
              })
            }
            return Effect.void
          },
          onSuccess: (result) => {
            if (!observationCurrent(observation)) return Effect.void
            if (result === null) {
              if (hint === undefined) {
                get.set(state, {
                  _tag: "SignedOut",
                  serverUrl,
                  error: undefined,
                })
              } else {
                get.set(state, {
                  _tag: "Expired",
                  account: hint,
                  access: readAccessHint(hint),
                  error: undefined,
                })
              }
              return Effect.void
            }
            if (hint !== undefined && hint.user.id !== result.account.user.id) {
              get.set(state, {
                _tag: "Expired",
                account: hint,
                access: readAccessHint(hint),
                error: "The current session belongs to another account.",
              })
              return Effect.void
            }
            writeHint(result.account)
            writeAccessHint(result.account, result.access)
            get.set(state, { _tag: "SignedIn", ...result })
            return Effect.void
          },
        }),
      )
    }),
  { concurrent: true },
)

const signIn = runtime.fn(
  (
    input: {
      readonly serverUrl: string
      readonly email: string
      readonly password: string
    },
    get,
  ) =>
    withIntent((intent) =>
      Effect.gen(function* () {
        const prior = get(state)
        const client = yield* Client.Client
        const session = yield* client.signIn(
          input.serverUrl,
          input.email,
          input.password,
        )
        const current = get(state)
        const requiredAccount =
          current._tag === "Expired" || current._tag === "Offline"
            ? current.account
            : undefined
        if (
          requiredAccount !== undefined &&
          requiredAccount.user.id !== session.user.id
        ) {
          yield* client.signOut(input.serverUrl).pipe(Effect.ignore)
          // The revoke is this attempt's authority. Restore the view the
          // account is still bound to so a passive check during the revoke
          // cannot leave the wrong account signed in.
          if (finishIntent(intent)) get.set(state, prior)
          return yield* new WrongAccount({
            message: `Sign in as ${requiredAccount.user.email} to sync this journal.`,
          })
        }
        const me = yield* client.me(input.serverUrl)
        const account = { serverUrl: input.serverUrl, user: session.user }
        if (!finishIntent(intent)) return account
        writeHint(account)
        writeAccessHint(account, me.access)
        get.set(state, {
          _tag: "SignedIn",
          account,
          access: me.access,
          sessionId: session.sessionId,
        })
        signal({ _tag: "session-changed", serverUrl: input.serverUrl })
        return account
      }),
    ),
)

const signOut = runtime.fn((serverUrl: string, get) =>
  withIntent((intent) =>
    Effect.gen(function* () {
      const client = yield* Client.Client
      yield* client.signOut(serverUrl)
      if (!finishIntent(intent)) return
      clearHint(serverUrl)
      get.set(state, { _tag: "SignedOut", serverUrl, error: undefined })
      signal({ _tag: "signed-out", serverUrl })
    }),
  ),
)

const remoteLogout = runtime.fn((serverUrl: string, get) =>
  withIntent((intent) =>
    Effect.sync(() => {
      if (!finishIntent(intent)) return
      clearHint(serverUrl)
      get.set(state, { _tag: "SignedOut", serverUrl, error: undefined })
    }),
  ),
)

const markUnavailable = runtime.fn((serverUrl: string, get) =>
  Effect.sync(() => {
    const current = get(state)
    if (current._tag !== "SignedIn" && current._tag !== "Offline") return
    if (current.account.serverUrl !== serverUrl) return
    get.set(state, {
      _tag: "Offline",
      account: current.account,
      access: current.access,
      error: "The server could not validate this session.",
    })
  }),
)

const users = runtime.fn((serverUrl: string) =>
  Effect.flatMap(Client.Client, (client) => client.users(serverUrl)),
)

const changeRole = runtime.fn(
  (
    input: {
      readonly serverUrl: string
      readonly characterId: string
      readonly userId: string
      readonly role: Client.GrantRole
    },
    get,
  ) =>
    withIntent((intent) =>
      Effect.gen(function* () {
        const client = yield* Client.Client
        yield* client.setRole(
          input.serverUrl,
          input.characterId,
          input.userId,
          input.role,
        )
        const me = yield* client.me(input.serverUrl)
        if (!finishIntent(intent)) return
        const current = get(state)
        if (current._tag === "SignedIn") {
          writeAccessHint(current.account, me.access)
          get.set(state, { ...current, access: me.access })
        }
      }),
    ),
)

const removeAccess = runtime.fn(
  (
    input: {
      readonly serverUrl: string
      readonly characterId: string
      readonly userId: string
    },
    get,
  ) =>
    withIntent((intent) =>
      Effect.gen(function* () {
        const client = yield* Client.Client
        yield* client.removeAccess(
          input.serverUrl,
          input.characterId,
          input.userId,
        )
        const me = yield* client.me(input.serverUrl)
        if (!finishIntent(intent)) return
        const current = get(state)
        if (current._tag === "SignedIn") {
          writeAccessHint(current.account, me.access)
          get.set(state, { ...current, access: me.access })
        }
      }),
    ),
)

export const atoms = {
  checkSession,
  signIn,
  signOut,
  remoteLogout,
  markUnavailable,
  users,
  changeRole,
  removeAccess,
}

export const subscribe = (handler: (message: Signal) => void) => {
  if (typeof BroadcastChannel === "undefined") return () => {}
  const channel = new BroadcastChannel("effect-sync-auth")
  const fiber = Effect.runFork(
    Stream.fromEventListener<MessageEvent<unknown>>(channel, "message", {
      capture: false,
      passive: false,
      bufferSize: 16,
    }).pipe(
      Stream.filterMap((event) =>
        Schema.decodeUnknownResult(Signal)(event.data),
      ),
      Stream.runForEach((message) => Effect.sync(() => handler(message))),
    ),
  )
  return () => {
    channel.close()
    void Effect.runPromise(Fiber.interrupt(fiber))
  }
}
