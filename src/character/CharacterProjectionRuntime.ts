import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import type * as Scope from "effect/Scope"
import type { AccountProjection } from "../replication/AccountProjection.ts"
import type { AccountProjectionVersion } from "../replication/AccountProjectionSchema.ts"
import {
  type ProjectionRuntimeFailure,
  type ProjectionRuntimeShape,
  makeProjectionRuntime,
} from "../replication/ProjectionRuntime.ts"
import type { ReplicaPlatform } from "../replication/ReplicaPlatform.ts"
import { CharacterDescriptor } from "./CharacterDescriptor.ts"
import { makeCharacterProjection } from "./CharacterMaterializer.ts"
import type { CharacterProjectionRow } from "./CharacterProjection.ts"

/**
 * The persistent character/outfit vertical for one character journal. It shares
 * the account's single projection owner with bookmarks and every other
 * character; the physical namespace is bound to this character ID.
 */
export type CharacterProjectionRuntimeShape =
  ProjectionRuntimeShape<CharacterProjectionRow>

export class CharacterProjectionRuntime extends Context.Service<
  CharacterProjectionRuntime,
  CharacterProjectionRuntimeShape
>()("Characters/ProjectionRuntime") {}

export const make = (options: {
  readonly characterId: string
  readonly owner: AccountProjection<typeof AccountProjectionVersion>
  readonly platform: ReplicaPlatform
}): Effect.Effect<
  CharacterProjectionRuntimeShape,
  ProjectionRuntimeFailure,
  Scope.Scope
> =>
  makeProjectionRuntime({
    label: "character",
    owner: options.owner,
    platform: options.platform,
    journalDatabase: CharacterDescriptor.resource.journalDatabase(
      options.characterId,
    ),
    makeMaterializer: (journal) =>
      makeCharacterProjection({
        characterId: options.characterId,
        owner: options.owner,
        journal,
      }),
  })
