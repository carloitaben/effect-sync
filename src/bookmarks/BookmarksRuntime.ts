import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Scope from "effect/Scope"
import type { AccountProjection } from "../replication/browser/AccountProjection.ts"
import {
  type ProjectionRuntimeFailure,
  type ProjectionRuntimeShape,
  makeProjectionRuntime,
} from "../replication/projection/ProjectionRuntime.ts"
import type { ReplicaPlatform } from "../replication/ReplicaPlatform.ts"
import { makeBookmarkProjection } from "./BookmarkMaterializer.ts"
import {
  BookmarkProjectionVersion,
  type BookmarkProjectionRow,
} from "./BookmarkProjection.ts"
import { BookmarksDescriptor } from "./BookmarksDescriptor.ts"

/**
 * The persistent bookmark vertical for one account runtime. The underlying
 * `AccountProjection` owner is created once per account (AppRuntime) and is
 * shared by every resource layer; this runtime only memoizes the per-journal
 * materializer and the reconcile lifecycle on top of it.
 *
 * Reads always reconcile first. The durable journal is authoritative, so a
 * query never serves persisted rows before the missing journal entries (or an
 * unknown/repair state) have been resolved.
 */
export type BookmarkProjectionRuntimeShape =
  ProjectionRuntimeShape<BookmarkProjectionRow>

export class BookmarkProjectionRuntime extends Context.Service<
  BookmarkProjectionRuntime,
  BookmarkProjectionRuntimeShape
>()("Bookmarks/ProjectionRuntime") {}

export const make = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof BookmarkProjectionVersion>
  readonly platform: ReplicaPlatform
}): Effect.Effect<
  BookmarkProjectionRuntimeShape,
  ProjectionRuntimeFailure,
  Scope.Scope
> =>
  makeProjectionRuntime({
    label: "bookmark",
    owner: options.owner,
    platform: options.platform,
    journalDatabase: BookmarksDescriptor.resource.journalDatabase(
      options.account,
    ),
    makeMaterializer: (journal) =>
      makeBookmarkProjection({
        account: options.account,
        owner: options.owner,
        journal,
      }),
  })
