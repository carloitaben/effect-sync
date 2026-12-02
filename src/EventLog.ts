import { Event, EventGroup, EventLog } from "effect/eventlog"
import { ApplicationReplicaContracts } from "./replication/ApplicationReplicaContract.ts"

const mergeContractEventGroups = <Events extends Event.Any>(
  groups: ReadonlyArray<{ readonly events: { readonly events: object } }>,
): EventGroup.EventGroup<Events> => {
  const events: Record<string, Events> = {}
  for (const group of groups) {
    for (const [tag, event] of Object.entries(group.events.events)) {
      if (
        typeof event !== "object" ||
        event === null ||
        !("tag" in event) ||
        typeof event.tag !== "string"
      )
        continue
      if (Object.hasOwn(events, tag))
        throw new Error(`Duplicate application event tag: ${tag}`)
      // Object.entries forgets the contract event union.
      events[tag] = event as Events
    }
  }
  // EventGroup has no merge operation; preserve its native methods and attach
  // the heterogeneous union of the contract groups at this private boundary.
  return Object.assign(() => {}, EventGroup.empty, {
    events,
  }) as EventGroup.EventGroup<Events>
}

/**
 * Pure wire manifest derived from the same contracts used by server registration.
 * The descriptors/groups are browser-safe; SQL implementation layers are not.
 */
type ApplicationContractGroups =
  (typeof ApplicationReplicaContracts)[keyof typeof ApplicationReplicaContracts]["events"]
type ApplicationContractEvents = EventGroup.Events<ApplicationContractGroups>

export const ApplicationEvents =
  mergeContractEventGroups<ApplicationContractEvents>(
    Object.values(ApplicationReplicaContracts),
  )
export const ApplicationLog = EventLog.schema(ApplicationEvents)
