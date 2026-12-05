import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import {
  replicaAddressForDatabase,
  resolveReplicaAddress,
} from "../src/replication/ReplicaPlatform.ts"
import * as BrowserPlatform from "../src/sync/BrowserPlatform.ts"
import { journalDatabase } from "../src/sync/CharacterReplica.ts"

class JournalProbeError extends Schema.TaggedError<
  JournalProbeError,
  { readonly brand: unique symbol }
>()("JournalProbeError", { cause: Schema.Defect() }) {}

const readOrWrite = (
  layer: Layer.Layer<EventJournal.EventJournal, unknown>,
  write: boolean,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      // The pinned EventLog layer exposes unknown; the final mapping below preserves it as a cause.
      // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native layer E is unknown; mapped to JournalProbeError below
      const context = yield* Layer.build(layer)
      const journal = Context.get(context, EventJournal.EventJournal)
      if (write) {
        // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native journal E is unknown; mapped below
        yield* journal.write({
          event: "ReadOnlyJournalRegression.v1",
          primaryKey: "sentinel",
          payload: new Uint8Array([1]),
          effect: () => Effect.void,
        })
      }
      // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native journal E is unknown; mapped below
      const entries = yield* journal.entries
      return entries.length
    }).pipe(Effect.mapError((cause) => new JournalProbeError({ cause }))),
  )

const indexedDatabaseNames = async () =>
  (await indexedDB.databases()).flatMap((database) =>
    database.name === undefined ? [] : [database.name],
  )

export const prepareDirectoryRead = async (
  userId: string,
  characterId: string,
) => {
  const config = { userId, characterId }
  const logicalDatabase = journalDatabase(config)
  const scope = { serverUrl: "http://localhost", userId }
  const address = resolveReplicaAddress(logicalDatabase, scope)
  const database = address.database
  const platform = BrowserPlatform.make("http://localhost")
  // Record the physical generation the directory journal will open so the test
  // can prove setup and startup readback target the same IndexedDB database.
  const lease = await Effect.runPromise(platform.acquireReplicaLease(database))
  const marker = address.discardKey
  localStorage.removeItem(marker)
  localStorage.removeItem(address.remoteIdKey)
  const seedEntries = await Effect.runPromise(
    // The mapped probe error retains the native browser journal cause.
    // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native journal E is wrapped by readOrWrite
    readOrWrite(platform.directoryJournal(database), true),
  )
  const databasesAfterSeed = await indexedDatabaseNames()
  await Effect.runPromise(BrowserPlatform.scheduleDiscard(address))
  const retainedEntries = await Effect.runPromise(
    // The mapped probe error retains the native browser journal cause.
    // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native journal E is wrapped by readOrWrite
    readOrWrite(platform.directoryJournal(database), false),
  )
  return {
    logicalDatabase: database,
    physicalDatabase: lease.database,
    databasesAfterSeed,
    markerAfterDirectoryRead: localStorage.getItem(marker),
    seedEntries,
    retainedEntries,
  }
}

export const consumeScheduledDiscard = async (logicalDatabase: string) => {
  const platform = BrowserPlatform.make("http://localhost")
  const lease = await Effect.runPromise(
    platform.acquireReplicaLease(logicalDatabase),
  )
  const databasesBeforeStartup = await indexedDatabaseNames()
  const entriesBeforeStartup = await Effect.runPromise(
    // The mapped probe error retains the native browser journal cause.
    // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native journal E is wrapped by readOrWrite
    readOrWrite(platform.directoryJournal(logicalDatabase), false),
  )
  // Let the preceding scoped read finish IndexedDB connection teardown before
  // startup deletes the database; the delete is only meaningful when no other
  // reader connection is mid-close.
  await new Promise((resolve) => setTimeout(resolve, 25))
  const startupDatabase = lease.database
  const entriesAfterReplicaStartup = await Effect.runPromise(
    // Startup must use the leased physical database, exactly like production.
    // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native journal E is wrapped by readOrWrite
    readOrWrite(platform.journal(lease), false),
  )
  const entriesAfterStartupPhysical = await Effect.runPromise(
    // Read the physical generation through the side-effect-free directory path.
    // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native journal E is wrapped by readOrWrite
    readOrWrite(platform.directoryJournal(logicalDatabase), false),
  )
  return {
    leaseDatabase: lease.database,
    startupDatabase,
    databasesBeforeStartup,
    entriesBeforeStartup,
    entriesAfterReplicaStartup,
    entriesAfterStartupPhysical,
    markerAfterReplicaStartup: localStorage.getItem(
      replicaAddressForDatabase(logicalDatabase).discardKey,
    ),
  }
}
