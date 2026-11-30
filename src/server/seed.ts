import { NodeRuntime } from "@effect/platform-node"
import * as Effect from "effect/Effect"
import { EventLogServerUnencrypted } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Y from "yjs"
import * as Auth from "../auth/Auth.ts"
import { demoAccounts } from "../auth/demoAccounts.ts"
import { CharacterRow, storeIdFor } from "../character/Character.ts"
import { DEV_CHARACTERS, DEV_ROLES, DEV_USERS } from "../dev/fixtures.ts"
import { ApplicationLog } from "../EventLog.ts"
import * as Database from "./db/Database.ts"
import { characterAccess, characters } from "./db/schema.ts"
import { SqliteFile } from "./db/SqliteFile.ts"
import { EventLogStorage } from "./Server.ts"
import { ServerHandlers } from "./ServerHandlers.ts"

const seed = Effect.gen(function* () {
  const db = yield* Database.Database
  const auth = yield* Auth.Auth
  const write = yield* EventLogServerUnencrypted.makeWrite(ApplicationLog)

  yield* Effect.forEach(demoAccounts, (account) =>
    auth.createDemoAccount(account),
  )
  for (const character of DEV_CHARACTERS) {
    yield* db.insert(characters).values({ id: character.id })
    yield* db.insert(characterAccess).values(
      DEV_USERS.map((userId) => ({
        characterId: character.id,
        userId,
        role: DEV_ROLES[userId],
      })),
    )

    // Initial replicated state goes through the event log, like any other write.
    const storeId = storeIdFor(character.id)
    yield* write({
      storeId,
      ...CharacterRow.set({
        id: character.id,
        name: character.name,
        species: character.species,
        status: "draft",
        isArchived: false,
      }),
    })
    const doc = new Y.Doc()
    doc.getText("bio").insert(0, character.bio)
    yield* write({
      storeId,
      event: "CharacterDocumentUpdated.v1",
      payload: {
        characterId: character.id,
        update: Y.encodeStateAsUpdate(doc),
      },
    })
  }
  yield* Effect.log(
    `seeded ${DEV_USERS.length} demo users, ${DEV_CHARACTERS.length} characters`,
  )
})

const seedLayer = (filename: string, authConfig: Auth.AuthConfig) => {
  const shared = Auth.layer(authConfig).pipe(
    Layer.provideMerge(Database.layerFile(filename)),
  )
  return ServerHandlers.pipe(
    Layer.provideMerge(EventLogServerUnencrypted.layerServer),
    Layer.provide(EventLogStorage),
    Layer.provideMerge(shared),
  )
}

export const runSeed = (filename: string, authConfig: Auth.AuthConfig) =>
  seed.pipe(Effect.provide(seedLayer(filename, authConfig)))

if (import.meta.main) {
  Effect.flatMap(Auth.configFromEnvironment, (authConfig) =>
    runSeed(Effect.runSync(SqliteFile), authConfig),
  ).pipe(NodeRuntime.runMain)
}
