import { describe, expect, it } from "vitest"
import { resolveReplicaAddress } from "../src/replication/ReplicaPlatform.ts"

describe("replica local addresses", () => {
  it("isolates equal resource databases by server and account", () => {
    const logicalDatabase = "character-journal:fox"
    const alicePrimary = resolveReplicaAddress(logicalDatabase, {
      serverUrl: "https://primary.test",
      userId: "alice",
    })
    const aliceSecondary = resolveReplicaAddress(logicalDatabase, {
      serverUrl: "https://secondary.test",
      userId: "alice",
    })
    const bobPrimary = resolveReplicaAddress(logicalDatabase, {
      serverUrl: "https://primary.test",
      userId: "bob",
    })

    expect(
      new Set([
        alicePrimary.database,
        aliceSecondary.database,
        bobPrimary.database,
      ]).size,
    ).toBe(3)
    expect(
      new Set([
        alicePrimary.remoteIdKey,
        aliceSecondary.remoteIdKey,
        bobPrimary.remoteIdKey,
      ]).size,
    ).toBe(3)
    expect(
      new Set([
        alicePrimary.offlineKey,
        aliceSecondary.offlineKey,
        bobPrimary.offlineKey,
      ]).size,
    ).toBe(3)
  })
})
