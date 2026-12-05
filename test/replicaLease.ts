import * as Effect from "effect/Effect"
import type { ReplicaLease } from "../src/replication/ReplicaPlatform.ts"

/** Unfenced lease for in-memory platform doubles only. */
export const testReplicaLease = (
  database: string,
  reset: Effect.Effect<string> = Effect.succeed("1"),
  generation = "0",
  versioned = false,
): ReplicaLease => ({
  logicalDatabase: database,
  database: versioned ? `${database}:${generation}` : database,
  generation,
  guard: (effect) => effect,
  assertCurrent: Effect.void,
  reset,
})
