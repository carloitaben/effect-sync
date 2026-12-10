import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventGroup, EventLogMessage } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import {
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
  bookmarkStoreIdFor,
  type Bookmark,
} from "../src/bookmarks/Bookmarks.ts"
import * as BookmarksReplica from "../src/bookmarks/BookmarksReplica.ts"
import {
  CharacterRow,
  ReadCharacter,
  storeIdFor,
  WriteCharacter,
} from "../src/character/Character.ts"
import * as CharacterReplica from "../src/character/CharacterReplica.ts"
import {
  preferenceStoreIdFor,
  ReadPreferences,
  UserPreferenceAssignment,
  WritePreference,
} from "../src/preferences/Preferences.ts"
import * as PreferencesReplica from "../src/preferences/PreferencesReplica.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as Definition from "../src/replication/Definition.ts"
import * as ReplicaDescriptor from "../src/replication/ReplicaDescriptor.ts"
import type { ReplicaPlatform } from "../src/replication/ReplicaPlatform.ts"
import {
  makeDevice,
  check,
  eventually,
  prepareDatabase,
  startServer,
  tempDbFile,
} from "./harness.ts"

class TestDependency extends Context.Service<
  TestDependency,
  { readonly value: string; readonly fail: boolean }
>()("ReplicaDefinitionServices/TestDependency") {}
class TestDomainService extends Context.Service<TestDomainService, string>()(
  "ReplicaDefinitionServices/TestDomainService",
) {}
class TestDefinitionError extends Data.TaggedError("TestDefinitionError")<{}> {}
const descriptor = ReplicaDescriptor.make({
  events: EventGroup.empty,
  store: {
    keySchema: Schema.NonEmptyString,
    make: (key) => EventLogMessage.StoreId.make(`test:${key}`),
    parse: (storeId) =>
      storeId.startsWith("test:") ? storeId.slice(5) : undefined,
    journalDatabase: (key) => `test-journal:${key}`,
  },
})
const definition = Definition.make({ version: 1, models: [], mutations: [] })
const dependentLayer = Layer.effect(
  TestDomainService,
  Effect.gen(function* () {
    const dependency = yield* TestDependency
    if (dependency.fail) return yield* new TestDefinitionError()
    return `${dependency.value}:alice`
  }),
)
const failingLayer = Layer.effect(
  TestDomainService,
  Effect.fail(new TestDefinitionError()),
)
const open = <E, R>(
  platform: ReplicaPlatform,
  nativeLayer: Layer.Layer<TestDomainService, E, R>,
) =>
  Layer.build(
    BrowserReplica.layer(
      BrowserReplica.accountResource(
        Layer.succeed(BrowserReplica.Owner, { userId: "alice", platform }),
        {
          name: "test",
          resource: descriptor.resource,
          compaction: Layer.empty,
        },
      ),
      {
        name: "test",
        definition,
        changes: Effect.succeed(Stream.make(undefined)),
        handlers: Layer.empty,
        locals: nativeLayer,
      },
    ),
  )
const openDependent = (platform: ReplicaPlatform) =>
  open(platform, dependentLayer)
const openFailing = (platform: ReplicaPlatform) => open(platform, failingLayer)
type DependentOpen = ReturnType<typeof openDependent>
type DependentOpenRequirements = EnvironmentOf<DependentOpen>
type Assert<T extends true> = T
export type OpenPreservesExternalDependency = Assert<
  Equal<DependentOpenRequirements, Scope.Scope | TestDependency>
>
export type OpenPreservesExternalError = Assert<
  TestDefinitionError extends ErrorOf<DependentOpen> ? true : false
>
type FailingOpenError = ErrorOf<ReturnType<typeof openFailing>>
export type OpenPreservesDefinitionLayerError = Assert<
  TestDefinitionError extends FailingOpenError ? true : false
>
const checkMissingRequirement = (platform: ReplicaPlatform) => {
  // @ts-expect-error Opening requires the external service declared by the definition layer.
  void Effect.runPromise(Effect.scoped(openDependent(platform)))
}
void checkMissingRequirement

const bookmarkFixture: Bookmark = {
  characterId: "fox",
  createdAt: new Date(0),
}

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false
type EnvironmentOf<E> =
  E extends Effect.Effect<infer _A, infer _Error, infer R> ? R : never
export type OpenPreservesScopeRequirement = Assert<
  Equal<EnvironmentOf<ReturnType<typeof openFailing>>, Scope.Scope>
>
type ErrorOf<E> =
  E extends Effect.Effect<infer _A, infer Error, infer _R> ? Error : never
export type OpenPreservesTypedErrors = Assert<
  unknown extends FailingOpenError ? false : true
>
describe("replica definition services", () => {
  it.live("preserves and accepts external definition-layer requirements", () =>
    Effect.gen(function* () {
      const filename = tempDbFile()
      yield* prepareDatabase(filename)
      const server = { current: yield* startServer(filename) }
      const { platform } = yield* makeDevice(server)
      const initialization = yield* Effect.scoped(openFailing(platform)).pipe(
        Effect.catchTag("TestDefinitionError", () => Effect.succeed("caught")),
      )
      expect(initialization).toBe("caught")
      const provided = yield* Effect.scoped(openDependent(platform)).pipe(
        Effect.provideService(TestDependency, {
          value: "provided",
          fail: false,
        }),
      )
      expect(Context.get(provided, TestDomainService)).toBe("provided:alice")
      const initializationFailure = yield* Effect.scoped(
        openDependent(platform),
      ).pipe(
        Effect.provideService(TestDependency, { value: "", fail: true }),
        Effect.catchTag("TestDefinitionError", () => Effect.succeed("caught")),
      )
      expect(initializationFailure).toBe("caught")
    }),
  )

  it.live("builds isolated native service layers for separate instances", () =>
    Effect.gen(function* () {
      const filename = tempDbFile()
      yield* prepareDatabase(filename)
      const server = { current: yield* startServer(filename) }
      const { platform } = yield* makeDevice(server)
      const scope = yield* Scope.make()
      const openPreferences = (userId: string) =>
        Layer.buildWithScope(
          PreferencesReplica.layerMemory(
            Layer.succeed(BrowserReplica.Owner, { userId, platform }),
          ),
          scope,
        ).pipe(
          Effect.flatMap((context) =>
            Context.get(context, BrowserReplica.Service).space(
              preferenceStoreIdFor(userId),
            ),
          ),
        )
      const alicePreferences = yield* openPreferences("alice")
      const bobPreferences = yield* openPreferences("bob")
      const bookmarks = yield* Layer.buildWithScope(
        BookmarksReplica.layerMemory(
          Layer.succeed(BrowserReplica.Owner, { userId: "alice", platform }),
        ),
        scope,
      )
      const aliceBookmarks = yield* Context.get(
        bookmarks,
        BrowserReplica.Service,
      ).space(bookmarkStoreIdFor("alice"))
      const owner = Layer.succeed(BrowserReplica.Owner, {
        userId: "alice",
        platform,
      })
      const openCharacter = (id: string) =>
        Layer.buildWithScope(
          CharacterReplica.layerMemory(CharacterReplica.owner(owner, id), id),
          scope,
        )
      const foxContext = yield* openCharacter("fox")
      const wolfContext = yield* openCharacter("wolf")
      const fox = Context.get(foxContext, CharacterReplica.Local)
      const wolf = Context.get(wolfContext, CharacterReplica.Local)
      const foxSpace = yield* Context.get(
        foxContext,
        BrowserReplica.Service,
      ).space(storeIdFor("fox"))
      const wolfSpace = yield* Context.get(
        wolfContext,
        BrowserReplica.Service,
      ).space(storeIdFor("wolf"))
      const initialCharacter = {
        id: "fox",
        name: "Fox",
        species: "fox",
        status: "draft" as const,
        isArchived: false,
      }
      const bootstrapped = yield* fox.bootstrapIfUninitialized(initialCharacter)
      const duplicateBootstrap = yield* fox.bootstrapIfUninitialized({
        ...initialCharacter,
        name: "Incorrect replacement",
      })
      expect(bootstrapped).toBe(true)
      expect(duplicateBootstrap).toBe(false)
      const foxAfterBootstrap = yield* foxSpace.query(ReadCharacter, undefined)
      expect(Option.getOrThrow(foxAfterBootstrap).name).toBe("Fox")
      yield* foxSpace.mutate(WriteCharacter, CharacterRow.remove("fox").payload)
      const postRemovalBootstrap =
        yield* fox.bootstrapIfUninitialized(initialCharacter)
      const foxAfterRemoval = yield* foxSpace.query(ReadCharacter, undefined)
      expect(postRemovalBootstrap).toBe(false)
      expect(Option.isNone(foxAfterRemoval)).toBe(true)

      yield* alicePreferences.mutate(
        WritePreference,
        UserPreferenceAssignment.set({
          setting: "showMatureContent",
          value: true,
        }).payload,
      )
      const aliceValues = yield* alicePreferences.query(
        ReadPreferences,
        undefined,
      )
      const bobValues = yield* bobPreferences.query(ReadPreferences, undefined)
      expect(aliceValues.showMatureContent).toBe(true)
      expect(bobValues.showMatureContent).toBe(false)
      yield* aliceBookmarks.mutate(
        WriteBookmark,
        BookmarkRow.set(bookmarkFixture).payload,
      )
      const savedBookmarks = yield* aliceBookmarks.query(
        ReadBookmarks,
        undefined,
      )
      const foxCharacter = yield* foxSpace.query(ReadCharacter, undefined)
      const wolfCharacter = yield* wolfSpace.query(ReadCharacter, undefined)
      expect(savedBookmarks).toEqual(
        new Map([[bookmarkFixture.characterId, bookmarkFixture]]),
      )
      expect(foxCharacter._tag).toBe("None")
      expect(wolfCharacter._tag).toBe("None")

      fox.doc.getText("body").insert(0, "offline edit")
      yield* eventually(
        Effect.flatMap(fox.docStats, (stats) =>
          check(() => expect(stats.persisted).toBe(1)),
        ),
      )
      expect(wolf.doc.getText("body").toJSON()).toBe("")

      yield* Scope.close(scope, Exit.void)
      yield* server.current.close
    }),
  )
})
