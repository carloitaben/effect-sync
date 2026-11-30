import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as BrowserPlatform from "../src/sync/BrowserPlatform.ts"
import { journalDatabase, remoteIdKey } from "../src/sync/CharacterReplica.ts"

const readOrWrite = (
  layer: Layer.Layer<EventJournal.EventJournal, unknown>,
  write: boolean,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const context = yield* Layer.build(layer)
      const journal = Context.get(context, EventJournal.EventJournal)
      if (write) {
        yield* journal.write({
          event: "ReadOnlyJournalRegression.v1",
          primaryKey: "sentinel",
          payload: new Uint8Array([1]),
          effect: () => Effect.void,
        })
      }
      return (yield* journal.entries).length
    }),
  )

export const prepareDirectoryRead = async (
  userId: string,
  characterId: string,
) => {
  const config = { userId, characterId }
  const database = journalDatabase(config)
  const platform = BrowserPlatform.make("http://localhost")
  const marker = `eventlog-discard:${database}`
  localStorage.removeItem(marker)
  localStorage.removeItem(remoteIdKey(database))
  const seedEntries = await Effect.runPromise(
    readOrWrite(platform.directoryJournal(database), true),
  )
  await Effect.runPromise(BrowserPlatform.scheduleDiscard(config))
  const retainedEntries = await Effect.runPromise(
    readOrWrite(platform.directoryJournal(database), false),
  )
  return {
    database,
    markerAfterDirectoryRead: localStorage.getItem(marker),
    seedEntries,
    retainedEntries,
  }
}

export const consumeScheduledDiscard = async (database: string) => {
  const platform = BrowserPlatform.make("http://localhost")
  const entriesAfterReplicaStartup = await Effect.runPromise(
    readOrWrite(platform.journal(database), false),
  )
  return {
    entriesAfterReplicaStartup,
    markerAfterReplicaStartup: localStorage.getItem(
      `eventlog-discard:${database}`,
    ),
  }
}
