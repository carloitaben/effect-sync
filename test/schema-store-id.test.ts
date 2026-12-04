import { describe, expect, it } from "vitest"
import {
  Character,
  CharacterDocumentUpdated,
  characterIdFromStoreId,
  storeIdFor,
} from "../src/character/Character.ts"
import {
  preferenceStoreIdFor,
  userIdFromPreferenceStoreId,
} from "../src/preferences/Preferences.ts"

describe("store ID schemas", () => {
  it("uses the Character id schema for document updates without changing its key", () => {
    expect(CharacterDocumentUpdated.fields.characterId).toBe(
      Character.fields.id,
    )
  })

  it.each([
    ["character:fox", "fox"],
    ["character:fox:with:colons", "fox:with:colons"],
  ])("parses character store ID %s", (storeId, id) => {
    expect(characterIdFromStoreId(storeId)).toBe(id)
    expect(storeIdFor(id!)).toBe(storeId)
  })

  it.each([
    ["preferences:alice", "alice"],
    ["preferences:alice:with:colons", "alice:with:colons"],
  ])("parses preference store ID %s", (storeId, id) => {
    expect(userIdFromPreferenceStoreId(storeId)).toBe(id)
    expect(preferenceStoreIdFor(id!)).toBe(storeId)
  })

  it.each([
    ["character:", undefined],
    ["wrong:fox", undefined],
  ])("rejects invalid character store ID %s", (storeId, id) => {
    expect(characterIdFromStoreId(storeId)).toBe(id)
  })

  it.each([
    ["preferences:", undefined],
    ["wrong:alice", undefined],
  ])("rejects invalid preference store ID %s", (storeId, id) => {
    expect(userIdFromPreferenceStoreId(storeId)).toBe(id)
  })
})
