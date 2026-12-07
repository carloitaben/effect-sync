import type { Browser, Page } from "@playwright/test"
import { type SyncServer, expect, goOffline, openAs, test } from "./fixtures.ts"

/** Physical journal database for a character, as the app named it. */
const journalName = async (page: Page, characterId: string) => {
  const names = await page.evaluate(() => indexedDB.databases())
  return (
    names
      .map((database) => database.name)
      .find((candidate) =>
        candidate?.includes(`:character-journal:${characterId}`),
      ) ?? null
  )
}

type JournalRow = {
  readonly event: string
  readonly primaryKey: string
  readonly idHex: string
  readonly payloadBytes: number | undefined
}

/** Exact journal shape without decoding unrelated native internals. */
const journalRows = (page: Page, name: string): Promise<Array<JournalRow>> =>
  page.evaluate(async (name) => {
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    try {
      const rows = await new Promise<Array<Record<string, unknown>>>(
        (resolve, reject) => {
          const read = db
            .transaction("entries", "readonly")
            .objectStore("entries")
            .getAll()
          read.onsuccess = () => resolve(read.result as never)
          read.onerror = () => reject(read.error)
        },
      )
      return rows.map((row) => {
        const id = row.id
        const idBytes =
          id instanceof ArrayBuffer
            ? new Uint8Array(id)
            : ArrayBuffer.isView(id)
              ? new Uint8Array(id.buffer, id.byteOffset, id.byteLength)
              : undefined
        return {
          event: String(row.event),
          primaryKey: String(row.primaryKey),
          idHex:
            idBytes === undefined
              ? String(id)
              : Array.from(idBytes, (byte) =>
                  byte.toString(16).padStart(2, "0"),
                ).join(""),
          payloadBytes: (row.payload as Uint8Array | undefined)?.byteLength,
        }
      })
    } finally {
      db.close()
    }
  }, name)

/** Decode the native payloads to prove patch-only (no set) shape. */
const journalPayloadKinds = (page: Page, name: string) =>
  page.evaluate(
    async ({ name }) => {
      const load = (path: string) => import(/* @vite-ignore */ path)
      const [
        { EventJournal },
        Effect,
        Layer,
        Context,
        Schema,
        SchemaBinary,
        character,
      ] = await Promise.all([
        load("/node_modules/.vite/deps/effect_eventlog.js"),
        load("/node_modules/.vite/deps/effect_Effect.js"),
        load("/node_modules/.vite/deps/effect_Layer.js"),
        load("/node_modules/.vite/deps/effect_Context.js"),
        load("/node_modules/.vite/deps/effect_Schema.js"),
        load("/node_modules/.vite/deps/effect_encoding_SchemaBinary.js"),
        load("/src/character/Character.ts"),
      ])
      const decode = Schema.decodeUnknownSync(
        SchemaBinary.toCodec(character.CharacterRow.payload),
      )
      return Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const context = yield* Layer.build(
              EventJournal.layerIndexedDb({ database: name }),
            )
            const journal = Context.get(context, EventJournal.EventJournal)
            const entries = yield* journal.entries
            return entries
              .filter(
                (entry: { event: string }) =>
                  entry.event === character.CharacterRow.tag,
              )
              .map((entry: { primaryKey: string; payload: Uint8Array }) => {
                const payload = decode(entry.payload)
                return {
                  primaryKey: entry.primaryKey,
                  _tag: payload._tag,
                }
              })
          }),
        ),
      )
    },
    { name },
  )

/** Write one real native EventRow op through the same journal layer the app uses. */
const journalOp = (
  page: Page,
  database: string,
  characterId: string,
  op: { readonly _tag: "remove" } | { readonly _tag: "patch"; name: string },
) =>
  page.evaluate(
    async ({ database, characterId, op }) => {
      const load = (path: string) => import(/* @vite-ignore */ path)
      const [
        { EventJournal },
        Effect,
        Layer,
        Context,
        Schema,
        SchemaBinary,
        character,
      ] = await Promise.all([
        load("/node_modules/.vite/deps/effect_eventlog.js"),
        load("/node_modules/.vite/deps/effect_Effect.js"),
        load("/node_modules/.vite/deps/effect_Layer.js"),
        load("/node_modules/.vite/deps/effect_Context.js"),
        load("/node_modules/.vite/deps/effect_Schema.js"),
        load("/node_modules/.vite/deps/effect_encoding_SchemaBinary.js"),
        load("/src/character/Character.ts"),
      ])
      const payload =
        op._tag === "remove"
          ? character.CharacterRow.remove(characterId).payload
          : character.CharacterRow.patch(characterId, { name: op.name }).payload
      const bytes = Schema.encodeSync(
        SchemaBinary.toCodec(character.CharacterRow.payload),
      )(payload)
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const context = yield* Layer.build(
              EventJournal.layerIndexedDb({ database }),
            )
            const journal = Context.get(context, EventJournal.EventJournal)
            yield* journal.write({
              event: character.CharacterRow.tag,
              primaryKey: characterId,
              payload: bytes,
              effect: () => Effect.void,
            })
          }),
        ),
      )
      return { written: op._tag }
    },
    { database, characterId, op },
  )

/** Copy the per-database offline intent from the active character. */
const goOfflineFor = (page: Page, from: string, to: string) =>
  page.evaluate(
    ({ from, to }) => {
      const key = Object.keys(sessionStorage).find(
        (candidate) =>
          candidate.startsWith("eventlog-offline:") &&
          candidate.includes(`character-journal:${from}`),
      )
      if (key === undefined) throw new Error(`no offline key for ${from}`)
      sessionStorage.setItem(
        key.replace(`character-journal:${from}`, `character-journal:${to}`),
        sessionStorage.getItem(key) ?? "1",
      )
    },
    { from, to },
  )

const directoryNames = (page: Page) =>
  page.locator(".directory-panel__character").allTextContents()

const corruptProjectionSchema = (page: Page) =>
  page.evaluate(async () => {
    const names = await indexedDB.databases()
    const name = names
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":account-projection"))
    if (name === undefined) throw new Error("account projection missing")
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    try {
      const rows = await new Promise<Array<Record<string, unknown>>>(
        (resolve, reject) => {
          const read = db
            .transaction("projection-meta", "readonly")
            .objectStore("projection-meta")
            .getAll()
          read.onsuccess = () => resolve(read.result as never)
          read.onerror = () => reject(read.error)
        },
      )
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction("projection-meta", "readwrite")
        const store = tx.objectStore("projection-meta")
        for (const row of rows) store.put({ ...row, schemaVersion: 999 })
        tx.oncomplete = () => resolve()
        tx.onerror = () => reject(tx.error)
      })
    } finally {
      db.close()
    }
  })

const openWolfOffline = async (browser: Browser, server: SyncServer) => {
  const page = await openAs(browser, server, "bob")
  await expect(
    page.getByRole("button", { name: "Wolf", exact: true }),
  ).toBeVisible()
  await goOffline(page)
  await goOfflineFor(page, "fox", "wolf")
  await page.goto(`/?character=wolf&server=${encodeURIComponent(server.url)}`, {
    waitUntil: "domcontentloaded",
  })
  await expect(page.getByTestId("name")).toHaveValue("Wolf")
  return page
}

test("patch-only journal survives an offline reload in the editor and directory", async ({
  browser,
  server,
}) => {
  const page = await openWolfOffline(browser, server)
  const journal = (await journalName(page, "wolf"))!
  expect(await journalRows(page, journal)).toEqual([])

  await page.getByTestId("name").fill("Offline wolf patch")
  await page.getByTestId("name").blur()
  await expect(page.getByTestId("name")).toHaveValue("Offline wolf patch")
  await expect
    .poll(async () => (await journalRows(page, journal)).length)
    .toBe(1)

  const editedRows = await journalRows(page, journal)
  expect(editedRows.map((row) => row.event)).toEqual(["CharacterRow.v1"])
  expect(await journalPayloadKinds(page, journal)).toEqual([
    { primaryKey: "wolf", _tag: "patch" },
  ])

  await page.reload()
  await expect(page.getByTestId("name")).toHaveValue("Offline wolf patch")
  await expect(page.getByTestId("character-recovery")).toHaveCount(0)
  await expect.poll(() => directoryNames(page)).toContain("Offline wolf patch")
  // The trusted seed row remains in the server snapshot cache; no set was added.
  expect((await journalRows(page, journal)).map((row) => row.event)).toEqual([
    "CharacterRow.v1",
  ])
})

test("journal removal then patch never resurrects from the trusted cache offline", async ({
  browser,
  server,
}) => {
  const page = await openWolfOffline(browser, server)
  const journal = (await journalName(page, "wolf"))!
  await journalOp(page, journal, "wolf", { _tag: "remove" })
  await journalOp(page, journal, "wolf", { _tag: "patch", name: "Resurrected" })

  await page.reload()
  await expect(page.getByTestId("no-character")).toBeVisible()
  await expect(page.getByTestId("character-recovery")).toHaveCount(0)
  const names = await directoryNames(page)
  expect(names).not.toContain("Resurrected")
  expect(names).not.toContain("Wolf")
})

test("a trusted seed survives the read-failure rebuild of a patch-only journal", async ({
  browser,
  server,
}) => {
  const page = await openWolfOffline(browser, server)
  const journal = (await journalName(page, "wolf"))!
  await page.getByTestId("name").fill("Seed after rebuild")
  await page.getByTestId("name").blur()
  await expect(page.getByTestId("name")).toHaveValue("Seed after rebuild")
  await expect
    .poll(async () => (await journalRows(page, journal)).length)
    .toBe(1)
  const before = await journalRows(page, journal)
  expect(before.map((row) => row.event)).toEqual(["CharacterRow.v1"])

  await corruptProjectionSchema(page)
  await page.reload()
  const recovery = page.getByTestId("character-recovery")
  await expect(recovery).toBeVisible()
  await recovery
    .getByRole("button", { name: "Rebuild character projection" })
    .click()

  await expect(page.getByTestId("character-recovery")).toHaveCount(0)
  await expect(page.getByTestId("name")).toHaveValue("Seed after rebuild")
  await expect.poll(() => directoryNames(page)).toContain("Seed after rebuild")
  // No reload, network, or journal mutation: same ids and payloads, one patch.
  const after = await journalRows(page, journal)
  expect(after).toEqual(before)
  expect(await journalPayloadKinds(page, journal)).toEqual([
    { primaryKey: "wolf", _tag: "patch" },
  ])
})
