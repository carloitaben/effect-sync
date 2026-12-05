import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import { Atom, AtomRegistry } from "effect/reactivity"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as AuthState from "../src/auth/State.ts"

const serverUrl = "http://auth-state.test"

type Role = "owner" | "editor" | "viewer"
type Access = { readonly characterId: string; readonly role: Role }
type SessionUser = {
  readonly id: string
  readonly name: string
  readonly email: string
}
type Session = {
  readonly session: { readonly id: string; readonly userId: string }
  readonly user: SessionUser
}
type Me = {
  readonly user: SessionUser
  readonly access: ReadonlyArray<Access>
}

const user = (id: string): SessionUser => ({
  id,
  name: id,
  email: `${id}@example.test`,
})
const fox = (role: Role): Access => ({ characterId: "fox", role })
const sessionFor = (id: string): Session => ({
  session: { id: `session-${id}`, userId: id },
  user: user(id),
})

const deferred = <A>() => {
  let resolve!: (value: A) => void
  const promise = new Promise<A>((resolvePromise) => {
    resolve = resolvePromise
  })
  return { promise, resolve }
}

/** A reply the transport waits on, plus a signal that its handler was reached. */
const held = <A>() => {
  const entered = deferred<void>()
  const reply = deferred<A>()
  return { entered, reply }
}
type Held<A> = ReturnType<typeof held<A>>

const signal = (gate: { readonly promise: Promise<void> }) =>
  Effect.promise(() => gate.promise)

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  })

const requestUrl = (input: RequestInfo | URL) =>
  new URL(input instanceof Request ? input.url : String(input))

type Transport = {
  readonly session: () => Session | null
  readonly me: () => Promise<Me>
  readonly permissions?: () => unknown
  readonly signIn?: () => void
  readonly signOut?: () => Promise<void>
}

/**
 * The auth runtime builds its HTTP client once for the module, so every test
 * must install the same stable `fetch` function and swap only the handler it
 * delegates to. Handing each test its own function would leave later tests
 * talking to a previous test's closed-over replies.
 */
let handler: ((url: URL) => Promise<Response>) | undefined
const fakeFetch = async (
  input: RequestInfo | URL,
  _init?: RequestInit,
): Promise<Response> => {
  if (handler === undefined) throw new Error("no auth transport installed")
  return handler(requestUrl(input))
}

/**
 * Transport shaped like the real Better Auth client and `/me` endpoint. Each
 * `me` reply is handed to the caller in request order so a test can hold a
 * response while a newer authority change runs to completion.
 */
const makeTransport = (options: Transport) => {
  const paths: Array<string> = []
  const fetch = async (url: URL): Promise<Response> => {
    paths.push(url.pathname)
    if (url.pathname.endsWith("/api/auth/get-session")) {
      return json(options.session())
    }
    if (url.pathname.endsWith("/api/auth/sign-in/email")) {
      options.signIn?.()
      return json({ token: "token", user: options.session()?.user })
    }
    if (url.pathname.endsWith("/api/auth/sign-out")) {
      await options.signOut?.()
      return json({ success: true })
    }
    if (url.pathname === "/dev/permissions") {
      return json(await options.permissions?.())
    }
    if (url.pathname === "/me") {
      return json(await options.me())
    }
    return json({}, 404)
  }
  return { fetch, paths }
}

/** Browser globals the auth state module reads; restored after each test. */
const withFakeBrowser = <A, E>(
  transport: ReturnType<typeof makeTransport>,
  use: Effect.Effect<A, E>,
) =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const descriptor = Object.getOwnPropertyDescriptor(
        globalThis,
        "localStorage",
      )
      const previousHandler = handler
      const previousFetch = globalThis.fetch
      const values = new Map<string, string>()
      const storage: Storage = {
        get length() {
          return values.size
        },
        clear: () => values.clear(),
        getItem: (key) => values.get(key) ?? null,
        key: (index) => [...values.keys()][index] ?? null,
        removeItem: (key) => {
          values.delete(key)
        },
        setItem: (key, value) => {
          values.set(key, value)
        },
      }
      Object.defineProperty(globalThis, "localStorage", {
        configurable: true,
        value: storage,
      })
      globalThis.fetch = fakeFetch
      handler = transport.fetch
      return { descriptor, previousFetch, previousHandler }
    }),
    () => use,
    (previous) =>
      Effect.sync(() => {
        handler = previous.previousHandler
        globalThis.fetch = previous.previousFetch
        Object.defineProperty(globalThis, "localStorage", {
          configurable: true,
          value: undefined,
        })
        if (previous.descriptor !== undefined) {
          Object.defineProperty(globalThis, "localStorage", previous.descriptor)
        }
      }),
  )

const withRegistry = <A, E>(
  use: (registry: AtomRegistry.AtomRegistry) => Effect.Effect<A, E>,
) =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const registry = AtomRegistry.make()
      // Keep the auth state and the functions that write it observed so the
      // registry runs their effects and `get` reflects their writes.
      registry.mount(AuthState.authState)
      registry.mount(AuthState.atoms.checkSession)
      registry.mount(AuthState.atoms.signIn)
      registry.mount(AuthState.atoms.signOut)
      registry.mount(AuthState.atoms.remoteLogout)
      registry.mount(AuthState.atoms.changeRole)
      registry.mount(AuthState.atoms.removeAccess)
      return registry
    }),
    use,
    (registry) => Effect.sync(() => registry.dispose()),
  )

/** Wait for the mounted atom function to leave `waiting`; its writes are done. */
const settled = <A, E>(
  registry: AtomRegistry.AtomRegistry,
  atom: Atom.Atom<AsyncResult.AsyncResult<A, E>>,
) => AtomRegistry.getResult(registry, atom, { suspendOnWaiting: true })

const seedAuth = (
  registry: AtomRegistry.AtomRegistry,
  state: AuthState.State = {
    _tag: "Unavailable",
    serverUrl,
    error: "Not initialized",
  },
) => {
  registry.set(AuthState.authState, state)
}

const signedIn = (access: ReadonlyArray<Access>): AuthState.State => ({
  _tag: "SignedIn",
  account: { serverUrl, user: user("alice") },
  access,
  sessionId: "session-alice",
})

const meReplies = (replies: ReadonlyArray<Held<Me>>) => {
  let index = 0
  return () => {
    const call = replies[index]
    index += 1
    if (call === undefined) {
      return Promise.reject(new Error("unexpected /me request"))
    }
    call.entered.resolve()
    return call.reply.promise
  }
}

/** Resolve when the observed auth state satisfies the predicate. */
const waitState = (
  registry: AtomRegistry.AtomRegistry,
  predicate: (state: AuthState.State) => boolean,
) =>
  Effect.callback<void>((resume) => {
    const current = registry.get(AuthState.authState)
    if (predicate(current)) {
      resume(Effect.void)
      return
    }
    const cancel = registry.subscribe(AuthState.authState, (state) => {
      if (predicate(state)) {
        resume(Effect.void)
        cancel()
      }
    })
    return Effect.sync(cancel)
  })

describe("auth state authority ordering", () => {
  it.live(
    "keeps a newer checkSession authority when an older observation resolves last",
    () => {
      const older = held<Me>()
      const newer = held<Me>()
      const transport = makeTransport({
        session: () => sessionFor("alice"),
        me: meReplies([older, newer]),
      })
      return withFakeBrowser(
        transport,
        withRegistry((registry) =>
          Effect.gen(function* () {
            seedAuth(registry)
            registry.set(AuthState.atoms.checkSession, serverUrl)
            yield* signal(older.entered)

            registry.set(AuthState.atoms.checkSession, serverUrl)
            yield* signal(newer.entered)

            newer.reply.resolve({
              user: user("alice"),
              access: [fox("editor")],
            })
            yield* waitState(
              registry,
              (state) =>
                state._tag === "SignedIn" &&
                state.access.some((entry) => entry.role === "editor"),
            )

            // The older same-fn run was cancelled when the newer one started.
            older.reply.resolve({ user: user("alice"), access: [] })
            yield* settled(registry, AuthState.atoms.checkSession)

            expect(registry.get(AuthState.authState)).toMatchObject({
              _tag: "SignedIn",
              access: [fox("editor")],
            })
          }),
        ),
      )
    },
  )

  it.live(
    "ignores an older checkSession observation that resolves after a newer grant",
    () => {
      const check = held<Me>()
      const grant = held<Me>()
      const transport = makeTransport({
        session: () => sessionFor("alice"),
        me: meReplies([check, grant]),
        permissions: () => fox("editor"),
      })
      return withFakeBrowser(
        transport,
        withRegistry((registry) =>
          Effect.gen(function* () {
            seedAuth(registry, signedIn([fox("viewer")]))

            registry.set(AuthState.atoms.checkSession, serverUrl)
            yield* signal(check.entered)

            registry.set(AuthState.atoms.changeRole, {
              serverUrl,
              characterId: "fox",
              userId: "alice",
              role: "editor",
            })
            yield* signal(grant.entered)
            grant.reply.resolve({
              user: user("alice"),
              access: [fox("editor")],
            })
            yield* settled(registry, AuthState.atoms.changeRole)

            // Arrives last with pre-grant access; it must not become Current
            // and reset the replica back to viewer.
            check.reply.resolve({
              user: user("alice"),
              access: [fox("viewer")],
            })
            yield* settled(registry, AuthState.atoms.checkSession)

            expect(registry.get(AuthState.authState)).toMatchObject({
              _tag: "SignedIn",
              access: [fox("editor")],
            })
          }),
        ),
      )
    },
  )

  it.live("cannot resurrect a session after sign-out resolves first", () => {
    const check = held<Me>()
    const transport = makeTransport({
      session: () => sessionFor("alice"),
      me: meReplies([check]),
    })
    return withFakeBrowser(
      transport,
      withRegistry((registry) =>
        Effect.gen(function* () {
          seedAuth(registry)
          registry.set(AuthState.atoms.checkSession, serverUrl)
          yield* signal(check.entered)

          registry.set(AuthState.atoms.signOut, serverUrl)
          yield* settled(registry, AuthState.atoms.signOut)

          // The /me response was computed while the session still existed;
          // delivering it after sign-out must not restore SignedIn.
          check.reply.resolve({ user: user("alice"), access: [fox("editor")] })
          yield* settled(registry, AuthState.atoms.checkSession)

          expect(registry.get(AuthState.authState)._tag).toBe("SignedOut")
        }),
      ),
    )
  })

  it.live("cannot overwrite the account chosen by a newer sign-in", () => {
    const check = held<Me>()
    let identity = "alice"
    let meCalls = 0
    const transport = makeTransport({
      session: () => sessionFor(identity),
      me: () => {
        meCalls += 1
        if (meCalls === 1) {
          check.entered.resolve()
          return check.reply.promise
        }
        return Promise.resolve({
          user: user(identity),
          access: [fox("editor")],
        })
      },
      signIn: () => {
        identity = "bob"
      },
    })
    return withFakeBrowser(
      transport,
      withRegistry((registry) =>
        Effect.gen(function* () {
          seedAuth(registry)
          registry.set(AuthState.atoms.checkSession, serverUrl)
          yield* signal(check.entered)

          registry.set(AuthState.atoms.signIn, {
            serverUrl,
            email: "bob@example.test",
            password: "password",
          })
          yield* settled(registry, AuthState.atoms.signIn)
          expect(registry.get(AuthState.authState)).toMatchObject({
            _tag: "SignedIn",
            account: { user: { id: "bob" } },
          })

          check.reply.resolve({ user: user("alice"), access: [] })
          yield* settled(registry, AuthState.atoms.checkSession)

          expect(registry.get(AuthState.authState)).toMatchObject({
            _tag: "SignedIn",
            account: { user: { id: "bob" } },
            access: [fox("editor")],
          })
        }),
      ),
    )
  })

  it.live("keeps the bound account when a wrong sign-in is revoked", () => {
    let identity = "alice"
    const transport = makeTransport({
      session: () => sessionFor(identity),
      me: () => Promise.reject(new Error("wrong-account sign-in loaded /me")),
      signIn: () => {
        identity = "bob"
      },
    })
    const expired: AuthState.State = {
      _tag: "Expired",
      account: { serverUrl, user: user("alice") },
      access: [fox("viewer")],
      error: undefined,
    }
    return withFakeBrowser(
      transport,
      withRegistry((registry) =>
        Effect.gen(function* () {
          seedAuth(registry, expired)

          registry.set(AuthState.atoms.signIn, {
            serverUrl,
            email: "bob@example.test",
            password: "password",
          })
          const exit = yield* Effect.exit(
            settled(registry, AuthState.atoms.signIn),
          )

          expect(Exit.isFailure(exit)).toBe(true)
          expect(transport.paths).toContain("/api/auth/sign-out")
          expect(registry.get(AuthState.authState)).toMatchObject({
            _tag: "Expired",
            account: { user: { id: "alice" } },
            access: [fox("viewer")],
          })
        }),
      ),
    )
  })

  it.live("a newer passive check cannot suppress an in-flight sign-in", () => {
    const signInMe = held<Me>()
    let meCalls = 0
    const transport = makeTransport({
      session: () => sessionFor("alice"),
      me: () => {
        meCalls += 1
        if (meCalls === 1) {
          signInMe.entered.resolve()
          return signInMe.reply.promise
        }
        return Promise.resolve({ user: user("alice"), access: [] })
      },
    })
    return withFakeBrowser(
      transport,
      withRegistry((registry) =>
        Effect.gen(function* () {
          seedAuth(registry)

          registry.set(AuthState.atoms.signIn, {
            serverUrl,
            email: "alice@example.test",
            password: "password",
          })
          yield* signal(signInMe.entered)

          // A newer passive check observes no access while the explicit
          // sign-in is still resolving. It must not become Current.
          registry.set(AuthState.atoms.checkSession, serverUrl)
          yield* settled(registry, AuthState.atoms.checkSession)
          expect(registry.get(AuthState.authState)._tag).toBe("Unavailable")

          signInMe.reply.resolve({
            user: user("alice"),
            access: [fox("editor")],
          })
          yield* settled(registry, AuthState.atoms.signIn)

          expect(registry.get(AuthState.authState)).toMatchObject({
            _tag: "SignedIn",
            access: [fox("editor")],
          })
        }),
      ),
    )
  })

  it.live("a stale sign-in cannot resurrect a session after sign-out", () => {
    const signIn = held<Me>()
    const transport = makeTransport({
      session: () => sessionFor("alice"),
      me: meReplies([signIn]),
    })
    return withFakeBrowser(
      transport,
      withRegistry((registry) =>
        Effect.gen(function* () {
          seedAuth(registry)

          registry.set(AuthState.atoms.signIn, {
            serverUrl,
            email: "alice@example.test",
            password: "password",
          })
          yield* signal(signIn.entered)

          registry.set(AuthState.atoms.signOut, serverUrl)
          yield* settled(registry, AuthState.atoms.signOut)
          expect(registry.get(AuthState.authState)._tag).toBe("SignedOut")

          // The earlier sign-in now completes; a later sign-out wins.
          signIn.reply.resolve({ user: user("alice"), access: [fox("editor")] })
          yield* settled(registry, AuthState.atoms.signIn)

          expect(registry.get(AuthState.authState)._tag).toBe("SignedOut")
        }),
      ),
    )
  })

  it.live(
    "a stale sign-in cannot resurrect a session after remote logout",
    () => {
      const signIn = held<Me>()
      const transport = makeTransport({
        session: () => sessionFor("alice"),
        me: meReplies([signIn]),
      })
      return withFakeBrowser(
        transport,
        withRegistry((registry) =>
          Effect.gen(function* () {
            seedAuth(registry)

            registry.set(AuthState.atoms.signIn, {
              serverUrl,
              email: "alice@example.test",
              password: "password",
            })
            yield* signal(signIn.entered)

            registry.set(AuthState.atoms.remoteLogout, serverUrl)
            yield* settled(registry, AuthState.atoms.remoteLogout)
            expect(registry.get(AuthState.authState)._tag).toBe("SignedOut")

            signIn.reply.resolve({
              user: user("alice"),
              access: [fox("editor")],
            })
            yield* settled(registry, AuthState.atoms.signIn)

            expect(registry.get(AuthState.authState)._tag).toBe("SignedOut")
          }),
        ),
      )
    },
  )

  it.live("a stale sign-out cannot override a later sign-in", () => {
    const signOutEntered = deferred<void>()
    const signOutGate = deferred<void>()
    const transport = makeTransport({
      session: () => sessionFor("alice"),
      me: () =>
        Promise.resolve({ user: user("alice"), access: [fox("editor")] }),
      signOut: async () => {
        signOutEntered.resolve()
        await signOutGate.promise
      },
    })
    return withFakeBrowser(
      transport,
      withRegistry((registry) =>
        Effect.gen(function* () {
          seedAuth(registry, signedIn([fox("viewer")]))

          registry.set(AuthState.atoms.signOut, serverUrl)
          yield* signal(signOutEntered)

          registry.set(AuthState.atoms.signIn, {
            serverUrl,
            email: "alice@example.test",
            password: "password",
          })
          yield* settled(registry, AuthState.atoms.signIn)
          expect(registry.get(AuthState.authState)).toMatchObject({
            _tag: "SignedIn",
            access: [fox("editor")],
          })

          // The earlier sign-out completes last and must not sign the user out.
          signOutGate.resolve()
          yield* settled(registry, AuthState.atoms.signOut)

          expect(registry.get(AuthState.authState)).toMatchObject({
            _tag: "SignedIn",
            access: [fox("editor")],
          })
        }),
      ),
    )
  })

  it.live(
    "a role grant is not suppressed by a concurrent passive check",
    () => {
      const permissionsEntered = deferred<void>()
      const permissionsGate = deferred<void>()
      const check = held<Me>()
      const grant = held<Me>()
      const transport = makeTransport({
        session: () => sessionFor("alice"),
        me: meReplies([check, grant]),
        permissions: async () => {
          permissionsEntered.resolve()
          await permissionsGate.promise
          return fox("editor")
        },
      })
      return withFakeBrowser(
        transport,
        withRegistry((registry) =>
          Effect.gen(function* () {
            seedAuth(registry, signedIn([fox("viewer")]))

            registry.set(AuthState.atoms.changeRole, {
              serverUrl,
              characterId: "fox",
              userId: "alice",
              role: "editor",
            })
            yield* signal(permissionsEntered)

            // Newer passive check returns pre-grant (no) access while the grant
            // request is still pending.
            registry.set(AuthState.atoms.checkSession, serverUrl)
            yield* signal(check.entered)
            check.reply.resolve({ user: user("alice"), access: [] })
            yield* settled(registry, AuthState.atoms.checkSession)
            expect(registry.get(AuthState.authState)).toMatchObject({
              _tag: "SignedIn",
              access: [fox("viewer")],
            })

            // The grant's own /me is post-change and must become Current.
            permissionsGate.resolve()
            yield* signal(grant.entered)
            grant.reply.resolve({
              user: user("alice"),
              access: [fox("editor")],
            })
            yield* settled(registry, AuthState.atoms.changeRole)

            expect(registry.get(AuthState.authState)).toMatchObject({
              _tag: "SignedIn",
              access: [fox("editor")],
            })
          }),
        ),
      )
    },
  )

  it.live(
    "a role removal is not suppressed by a concurrent passive check",
    () => {
      const permissionsEntered = deferred<void>()
      const permissionsGate = deferred<void>()
      const check = held<Me>()
      const removal = held<Me>()
      const transport = makeTransport({
        session: () => sessionFor("alice"),
        me: meReplies([check, removal]),
        permissions: async () => {
          permissionsEntered.resolve()
          await permissionsGate.promise
          return { characterId: "fox", userId: "alice" }
        },
      })
      return withFakeBrowser(
        transport,
        withRegistry((registry) =>
          Effect.gen(function* () {
            seedAuth(registry, signedIn([fox("editor")]))

            registry.set(AuthState.atoms.removeAccess, {
              serverUrl,
              characterId: "fox",
              userId: "alice",
            })
            yield* signal(permissionsEntered)

            // Newer passive check still reports the pre-removal editor access.
            registry.set(AuthState.atoms.checkSession, serverUrl)
            yield* signal(check.entered)
            check.reply.resolve({
              user: user("alice"),
              access: [fox("editor")],
            })
            yield* settled(registry, AuthState.atoms.checkSession)

            permissionsGate.resolve()
            yield* signal(removal.entered)
            removal.reply.resolve({ user: user("alice"), access: [] })
            yield* settled(registry, AuthState.atoms.removeAccess)

            expect(registry.get(AuthState.authState)).toMatchObject({
              _tag: "SignedIn",
              access: [],
            })
          }),
        ),
      )
    },
  )
})
