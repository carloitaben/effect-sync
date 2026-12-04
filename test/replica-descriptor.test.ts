import type { EventGroup } from "effect/eventlog"
import * as Schema from "effect/Schema"
import { describe, expect, it } from "vitest"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import { CharacterDescriptor } from "../src/character/CharacterDescriptor.ts"
import { ApplicationLog } from "../src/EventLog.ts"
import { PreferencesDescriptor } from "../src/preferences/PreferencesDescriptor.ts"
import { ApplicationReplicaContracts } from "../src/replication/ApplicationReplicaContract.ts"
import type { ReplicaDescriptor } from "../src/replication/ReplicaDescriptor.ts"

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false
type Assert<T extends true> = T

type CharacterValidationIsServiceFree = Assert<
  Equal<
    ReturnType<typeof CharacterDescriptor.validateEntry>,
    import("effect/Effect").Effect<boolean>
  >
>
type CharacterDecoderHasNoServerServices = Assert<
  Equal<EventGroup.ServicesServer<typeof CharacterDescriptor.events>, never>
>
type CharacterKeyIsNonEmpty = Assert<
  Schema.Schema.Type<
    typeof CharacterDescriptor.resource.keySchema
  > extends Schema.Schema.Type<typeof Schema.NonEmptyString>
    ? true
    : false
>
type DescriptorKeepsEventGroup = Assert<
  ReplicaDescriptor<typeof CharacterDescriptor.events> extends {
    readonly events: typeof CharacterDescriptor.events
  }
    ? true
    : false
>

void (0 as unknown as CharacterValidationIsServiceFree)
void (0 as unknown as CharacterDecoderHasNoServerServices)
void (0 as unknown as CharacterKeyIsNonEmpty)
void (0 as unknown as DescriptorKeepsEventGroup)

describe("replica descriptor resources", () => {
  it("includes every contract event in the shared application wire schema", () => {
    const expected = Object.values(ApplicationReplicaContracts)
      .flatMap(({ descriptor }) => Object.keys(descriptor.events.events))
      .sort()

    expect(
      ApplicationLog.groups.flatMap(({ events }) => Object.keys(events)).sort(),
    ).toEqual(expected)
  })

  it.each([
    ["character", CharacterDescriptor],
    ["preferences", PreferencesDescriptor],
    ["bookmarks", BookmarksDescriptor],
  ] as const)(
    "round-trips nonempty %s keys and rejects empty keys",
    (_, descriptor) => {
      const storeId = descriptor.resource.make("alice")

      expect(descriptor.resource.parse(storeId)).toBe("alice")
      expect(
        descriptor.resource.parse(storeId.replace(/[^:]+$/, "")),
      ).toBeUndefined()
      expect(() => descriptor.resource.make("")).toThrow()
    },
  )
})
