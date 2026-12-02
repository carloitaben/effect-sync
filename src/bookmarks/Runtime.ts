import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as Stream from "effect/Stream"
import type { AccountKey, AccountRuntime } from "../sync/ReplicaRuntime.ts"
import type { Bookmark } from "./Bookmarks.ts"
import type { BookmarksService } from "./BookmarksReplica.ts"

const byCharacterId = (bookmarks: ReadonlyArray<Bookmark>) =>
  new Map(bookmarks.map((bookmark) => [bookmark.characterId, bookmark]))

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
  readonly decodeKey: (rawKey: string) => {
    readonly account: AccountKey
    readonly resource: string
  }
  readonly encodeKey: (account: AccountKey, resource: string) => string
  readonly serviceKey: Context.Key<Identifier, BookmarksService>
}) => {
  const rows = Atom.family((rawKey: string) => {
    const { account, resource } = options.decodeKey(rawKey)
    return options.runtimeFor(account).atom((get) =>
      Stream.unwrap(
        get.result(options.openedFor(account, resource)).pipe(
          Effect.map((opened) => {
            const service = Context.get(opened.context, options.serviceKey)
            const current = Stream.fromEffect(service.all).pipe(
              Stream.map(byCharacterId),
            )
            const changes = service.changes.pipe(Stream.map(byCharacterId))
            return Stream.concat(current, changes)
          }),
        ),
      ),
    )
  })

  const set = Atom.family((rawKey: string) => {
    const { account, resource } = options.decodeKey(rawKey)
    return options.runtimeFor(account).fn(
      (bookmark: Bookmark, get) =>
        Effect.gen(function* () {
          const opened = yield* get.result(options.openedFor(account, resource))
          const service = Context.get(opened.context, options.serviceKey)
          yield* service.set(bookmark)
        }),
      { concurrent: true },
    )
  })

  const remove = Atom.family((rawKey: string) => {
    const { account, resource } = options.decodeKey(rawKey)
    return options.runtimeFor(account).fn(
      (characterId: string, get) =>
        Effect.gen(function* () {
          const opened = yield* get.result(options.openedFor(account, resource))
          const service = Context.get(opened.context, options.serviceKey)
          yield* service.remove(characterId)
        }),
      { concurrent: true },
    )
  })

  const key = (account: AccountKey, resource = "bookmarks") =>
    options.encodeKey(account, resource)

  return {
    rows: (account: AccountKey, resource?: string) =>
      rows(key(account, resource)),
    set: (account: AccountKey, resource?: string) =>
      set(key(account, resource)),
    remove: (account: AccountKey, resource?: string) =>
      remove(key(account, resource)),
  }
}
