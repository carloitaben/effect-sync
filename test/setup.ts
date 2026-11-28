import { expect } from "@effect/vitest"
import * as Effect from "effect/Effect"
import {
  characterOf,
  check,
  eventually,
  makeDevice,
  openReplica,
  prepareDatabase,
  startServer,
  tempDbFile,
  type TestServer,
} from "./harness.ts"

/** Fresh seeded server + a way to open replicas of "fox" on fresh devices. */
export const setup = Effect.gen(function* () {
  const filename = tempDbFile()
  yield* prepareDatabase(filename)
  const server: { current: TestServer } = {
    current: yield* startServer(filename),
  }
  const newDevice = () => makeDevice(server)
  const open = (
    userId: string,
    device?: Effect.Success<ReturnType<typeof makeDevice>>,
  ) =>
    Effect.gen(function* () {
      const d = device ?? (yield* newDevice())
      const replica = yield* openReplica(
        { userId, characterId: "fox" },
        d.platform,
      )
      yield* eventually(
        Effect.flatMap(characterOf(replica), (c) =>
          check(() => expect(c).toBeDefined()),
        ),
      )
      return replica
    })
  return { server, open, newDevice }
})

export const bio = (r: {
  doc: { getText(name: string): { toString(): string } }
}) => r.doc.getText("bio").toString()
