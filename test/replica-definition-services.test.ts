import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventLog } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Scope from "effect/Scope"
import type { Bookmark } from "../src/bookmarks/Bookmarks.ts"
import * as BookmarksReplica from "../src/bookmarks/BookmarksReplica.ts"
import { CharacterRow } from "../src/character/Character.ts"
import * as Replica from "../src/replication/Replica.ts"
import type { ReplicaDefinitionRuntime } from "../src/replication/ReplicaDefinition.ts"
import { make as makeDefinition } from "../src/replication/ReplicaDefinition.ts"
import * as CharacterReplica from "../src/sync/CharacterReplica.ts"
import * as PreferencesReplica from "../src/sync/PreferencesReplica.ts"
import type { PreferencesProjectionService } from "../src/sync/PreferencesReplica.ts"
import {
  makeDevice,
  check,
  eventually,
  prepareDatabase,
  startServer,
  tempDbFile,
} from "./harness.ts"

const checkDefinitionTypes = (runtime: ReplicaDefinitionRuntime) => {
  const service = PreferencesReplica.definition.layer("alice", runtime)
  const built = Layer.build(service).pipe(Effect.scoped)
  // @ts-expect-error A native definition layer requires EventLog and Registry.
  void Effect.runPromise(built)
}

void checkDefinitionTypes

class TestDependency extends Context.Service<
  TestDependency,
  { readonly value: string; readonly fail: boolean }
>()("ReplicaDefinitionServices/TestDependency") {}
class TestDomainService extends Context.Service<TestDomainService, string>()(
  "ReplicaDefinitionServices/TestDomainService",
) {}
class TestDefinitionError extends Data.TaggedError("TestDefinitionError")<{}> {}
const dependentDefinition = makeDefinition<
  string,
  typeof PreferencesReplica.definition.descriptor.events,
  PreferencesReplica.PreferencesProjection | TestDomainService,
  TestDefinitionError,
  TestDependency | EventLog.EventLog | EventLog.Registry
>({
  ...PreferencesReplica.definition,
  layer: (args, runtime) =>
    Layer.merge(
      PreferencesReplica.definition.layer(args, runtime),
      Layer.effect(
        TestDomainService,
        Effect.gen(function* () {
          const dependency = yield* TestDependency
          if (dependency.fail) return yield* new TestDefinitionError()
          return `${dependency.value}:${args}`
        }),
      ),
    ),
})

const failingDefinition = makeDefinition<
  string,
  typeof PreferencesReplica.definition.descriptor.events,
  PreferencesReplica.PreferencesProjection | TestDomainService,
  TestDefinitionError,
  EventLog.EventLog | EventLog.Registry
>({
  ...PreferencesReplica.definition,
  layer: (args, runtime) =>
    Layer.merge(
      PreferencesReplica.definition.layer(args, runtime),
      Layer.effect(TestDomainService, Effect.fail(new TestDefinitionError())),
    ),
})

type DependentOpen = ReturnType<
  typeof Replica.open<
    string,
    typeof PreferencesReplica.definition.descriptor.events,
    PreferencesReplica.PreferencesProjection | TestDomainService,
    TestDefinitionError,
    TestDependency | EventLog.EventLog | EventLog.Registry
  >
>
type DependentOpenRequirements = EnvironmentOf<DependentOpen>
type Assert<T extends true> = T
export type OpenPreservesExternalDependency = Assert<
  Equal<DependentOpenRequirements, Scope.Scope | TestDependency>
>
export type OpenPreservesExternalError = Assert<
  TestDefinitionError extends ErrorOf<DependentOpen> ? true : false
>
type FailingOpenError = ErrorOf<
  ReturnType<
    typeof Replica.open<
      string,
      typeof PreferencesReplica.definition.descriptor.events,
      PreferencesReplica.PreferencesProjection | TestDomainService,
      TestDefinitionError,
      EventLog.EventLog | EventLog.Registry
    >
  >
>
export type OpenPreservesDefinitionLayerError = Assert<
  TestDefinitionError extends FailingOpenError ? true : false
>
const unprovided = Effect.scoped(
  Replica.open(dependentDefinition, "alice", null as never),
)
const checkMissingRequirement = () => {
  // @ts-expect-error Opening requires the external service declared by the definition layer.
  void Effect.runPromise(unprovided)
}
void checkMissingRequirement

const bookmarkFixture: Bookmark = {
  characterId: "fox",
  createdAt: new Date(0),
}

type PreferenceLayerRequirements =
  ReturnType<
    typeof PreferencesReplica.definition.layer
  > extends import("effect/Layer").Layer<infer _Out, infer _Error, infer In>
    ? In
    : never
type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false
type EnvironmentOf<E> =
  E extends Effect.Effect<infer _A, infer _Error, infer R> ? R : never
type PreferencesOpenEnvironment = EnvironmentOf<
  ReturnType<
    typeof Replica.open<
      string,
      typeof PreferencesReplica.definition.descriptor.events,
      PreferencesReplica.PreferencesProjection,
      never,
      EventLog.EventLog | EventLog.Registry
    >
  >
>
export type OpenPreservesScopeRequirement = Assert<
  Equal<PreferencesOpenEnvironment, Scope.Scope>
>
type ErrorOf<E> =
  E extends Effect.Effect<infer _A, infer Error, infer _R> ? Error : never
type PreferencesOpenError = ErrorOf<
  ReturnType<
    typeof Replica.open<
      string,
      typeof PreferencesReplica.definition.descriptor.events,
      PreferencesReplica.PreferencesProjection,
      never,
      EventLog.EventLog | EventLog.Registry
    >
  >
>
export type OpenPreservesTypedErrors = Assert<
  unknown extends PreferencesOpenError ? false : true
>
type PreferenceWriteError = ErrorOf<
  ReturnType<PreferencesProjectionService["set"]>
>
type PreferenceSetting = Parameters<PreferencesProjectionService["set"]>[0]
type InvalidPreferenceSetting = Extract<"unknownSetting", PreferenceSetting>
export type RejectsUnknownPreferenceSetting = Assert<
  InvalidPreferenceSetting extends never ? true : false
>
export type KeepsTypedWriteError = Assert<
  PreferenceWriteError extends { readonly _tag: "PreferencesReplicaError" }
    ? true
    : false
>
export type KeepsEventLogRequirement = Assert<
  EventLog.EventLog extends PreferenceLayerRequirements ? true : false
>
export type KeepsRegistryRequirement = Assert<
  EventLog.Registry extends PreferenceLayerRequirements ? true : false
>

describe("replica definition services", () => {
  it.live("preserves and accepts external definition-layer requirements", () =>
    Effect.gen(function* () {
      const filename = tempDbFile()
      yield* prepareDatabase(filename)
      const server = { current: yield* startServer(filename) }
      const { platform } = yield* makeDevice(server)
      const initialization = yield* Effect.scoped(
        Replica.open(failingDefinition, "alice", platform),
      ).pipe(
        Effect.catchTag("TestDefinitionError", () => Effect.succeed("caught")),
      )
      expect(initialization).toBe("caught")
      const provided = yield* Effect.scoped(
        Replica.open(dependentDefinition, "alice", platform),
      ).pipe(
        Effect.provideService(TestDependency, {
          value: "provided",
          fail: false,
        }),
      )
      expect(Context.get(provided.context, TestDomainService)).toBe(
        "provided:alice",
      )
      const initializationFailure = yield* Effect.scoped(
        Replica.open(dependentDefinition, "alice", platform),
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
      const alice = yield* Replica.open(
        PreferencesReplica.definition,
        "alice",
        platform,
      ).pipe(Scope.provide(scope))
      const bob = yield* Replica.open(
        PreferencesReplica.definition,
        "bob",
        platform,
      ).pipe(Scope.provide(scope))
      const bookmarks = yield* Replica.open(
        BookmarksReplica.definition,
        "alice",
        platform,
      ).pipe(Scope.provide(scope))
      const alicePreferences = Context.get(
        alice.context,
        PreferencesReplica.PreferencesProjection,
      )
      const bobPreferences = Context.get(
        bob.context,
        PreferencesReplica.PreferencesProjection,
      )
      const aliceBookmarks = Context.get(
        bookmarks.context,
        BookmarksReplica.Bookmarks,
      )
      const character = yield* Replica.open(
        CharacterReplica.definition,
        { userId: "alice", characterId: "fox" },
        platform,
      ).pipe(Scope.provide(scope))
      const otherCharacter = yield* Replica.open(
        CharacterReplica.definition,
        { userId: "alice", characterId: "wolf" },
        platform,
      ).pipe(Scope.provide(scope))
      const fox = Context.get(
        character.context,
        CharacterReplica.CharacterReplicaService,
      )
      const wolf = Context.get(
        otherCharacter.context,
        CharacterReplica.CharacterReplicaService,
      )
      const foxBootstrap = Context.get(
        character.context,
        CharacterReplica.CharacterReplicaBootstrap,
      )
      const initialCharacter = {
        id: "fox",
        name: "Fox",
        species: "fox",
        status: "draft" as const,
        isArchived: false,
      }
      const bootstrapped =
        yield* foxBootstrap.bootstrapIfUninitialized(initialCharacter)
      const duplicateBootstrap = yield* foxBootstrap.bootstrapIfUninitialized({
        ...initialCharacter,
        name: "Incorrect replacement",
      })
      expect(bootstrapped).toBe(true)
      expect(duplicateBootstrap).toBe(false)
      const foxAfterBootstrap = yield* fox.character
      expect(Option.getOrThrow(foxAfterBootstrap).name).toBe("Fox")
      yield* character.client(CharacterRow.remove("fox"))
      const postRemovalBootstrap =
        yield* foxBootstrap.bootstrapIfUninitialized(initialCharacter)
      const foxAfterRemoval = yield* fox.character
      expect(postRemovalBootstrap).toBe(false)
      expect(Option.isNone(foxAfterRemoval)).toBe(true)

      yield* alicePreferences.set("showMatureContent", true)
      const aliceValue = yield* alicePreferences.get("showMatureContent")
      const bobValue = yield* bobPreferences.get("showMatureContent")
      expect(aliceValue).toBe(true)
      expect(bobValue).toBe(false)
      yield* aliceBookmarks.set(bookmarkFixture)
      const savedBookmark = yield* aliceBookmarks.get(
        bookmarkFixture.characterId,
      )
      const foxCharacter = yield* fox.character
      const wolfCharacter = yield* wolf.character
      expect(savedBookmark).toEqual(bookmarkFixture)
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
