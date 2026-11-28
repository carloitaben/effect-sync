import * as Effect from "effect/Effect"
import {
  prepareDatabase,
  startServer,
  tempDbFile,
  type TestServer,
} from "./harness.ts"

export const setup = Effect.gen(function* () {
  const filename = tempDbFile()
  yield* prepareDatabase(filename)
  const server: { current: TestServer } = {
    current: yield* startServer(filename),
  }
  return { server }
})
