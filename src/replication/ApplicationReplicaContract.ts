import * as Effect from "effect/Effect"
import type { Event, EventGroup } from "effect/eventlog"
import { BookmarksDefinition } from "../bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../bookmarks/BookmarksDescriptor.ts"
import { CharacterDefinition } from "../character/Character.ts"
import { CharacterDescriptor } from "../character/CharacterDescriptor.ts"
import { PreferencesDefinition } from "../preferences/Preferences.ts"
import { PreferencesDescriptor } from "../preferences/PreferencesDescriptor.ts"
import * as Definition from "./Definition.ts"

/** Browser-safe contract inventory. Server SQL and implementation layers stay separate. */
export const ApplicationReplicaContracts = {
  character: {
    definition: CharacterDefinition,
    descriptor: CharacterDescriptor,
  },
  preferences: {
    definition: PreferencesDefinition,
    descriptor: PreferencesDescriptor,
  },
  bookmarks: {
    definition: BookmarksDefinition,
    descriptor: BookmarksDescriptor,
  },
} as const

type Contract =
  (typeof ApplicationReplicaContracts)[keyof typeof ApplicationReplicaContracts]
type ApplicationMutation = Contract["definition"]["mutations"][number]

const mutations = Object.values(ApplicationReplicaContracts).flatMap(
  ({ definition }): ReadonlyArray<ApplicationMutation> => definition.mutations,
)
const tags = new Set<string>()
for (const { name } of mutations) {
  if (tags.has(name))
    throw new Error(`Duplicate application event tag: ${name}`)
  tags.add(name)
}

export const ApplicationDefinition = Object.freeze({
  mutations: Object.freeze(mutations),
})

/** Legacy native descriptor groups must agree with the handlers derived at startup. */
export const checkResourceEventContracts = (
  contracts: Readonly<
    Record<
      string,
      {
        readonly definition: {
          readonly mutations: ReadonlyArray<{
            readonly eventGroup: EventGroup.AnyWithProps
          }>
        }
        readonly descriptor: { readonly events: EventGroup.AnyWithProps }
      }
    >
  >,
) =>
  Effect.sync(() => {
    for (const [resource, { definition, descriptor }] of Object.entries(
      contracts,
    )) {
      const defined = new Map<string, Event.Any>()
      for (const group of Definition.eventLogSchema(definition).groups) {
        for (const [tag, event] of Object.entries(group.events)) {
          if (defined.has(tag))
            throw new Error(
              `Invalid replica contract ${resource}: duplicate mutation event ${tag}`,
            )
          defined.set(tag, event)
        }
      }
      for (const [tag, event] of Object.entries(descriptor.events.events)) {
        const mutation = defined.get(tag)
        if (mutation === undefined)
          throw new Error(
            `Invalid replica contract ${resource}: descriptor event ${tag} has no mutation`,
          )
        if (
          mutation.payload !== event.payload ||
          mutation.primaryKey !== event.primaryKey ||
          mutation.success !== event.success ||
          mutation.error !== event.error
        )
          throw new Error(
            `Invalid replica contract ${resource}: event ${tag} does not match the mutation schema or primary key`,
          )
        defined.delete(tag)
      }
      for (const tag of defined.keys())
        throw new Error(
          `Invalid replica contract ${resource}: mutation event ${tag} is absent from the descriptor`,
        )
    }
  })
