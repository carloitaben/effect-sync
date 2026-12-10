import { BookmarksDefinition } from "../bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../bookmarks/BookmarksDescriptor.ts"
import { CharacterDefinition } from "../character/Character.ts"
import { CharacterDescriptor } from "../character/CharacterDescriptor.ts"
import { PreferencesDefinition } from "../preferences/Preferences.ts"
import { PreferencesDescriptor } from "../preferences/PreferencesDescriptor.ts"

/** Browser-safe application inventory. Server SQL and implementation layers stay separate. */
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
