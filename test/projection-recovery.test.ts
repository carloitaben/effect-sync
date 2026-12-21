import { RegistryProvider } from "@effect/atom-react"
import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as React from "react"
import { renderToStaticMarkup } from "react-dom/server"
import {
  classifyProjectionRecovery,
  type ProjectionRecovery,
} from "../src/app/ProjectionRecovery.ts"
import type { CharacterRuntime } from "../src/character/CharacterRuntime.ts"
import { DebugPanel } from "../src/editor/SyncPanel.tsx"
import {
  ProjectionBindingError,
  ProjectionDatabaseMismatch,
  ProjectionError,
  ProjectionRepairRequired,
  SessionError,
  type ProjectionRepairReason,
} from "../src/replication/projection/ProjectionReadError.ts"

const fail = (error: unknown) => Cause.fail(error)
const defect = (error: unknown) => Cause.die(error)
const interrupt = Cause.interrupt(1)

const typedErrorCases: ReadonlyArray<
  readonly [string, unknown, ProjectionRecovery]
> = [
  [
    "blocked session",
    new SessionError({
      session: { _tag: "ReloadRequired", reason: { _tag: "Blocked" } },
    }),
    { _tag: "Reload", reason: "blocked" },
  ],
  [
    "version-change session",
    new SessionError({
      session: {
        _tag: "ReloadRequired",
        reason: { _tag: "VersionChange", newVersion: 2 },
      },
    }),
    { _tag: "Reload", reason: "newer" },
  ],
  [
    "version-too-new session",
    new SessionError({
      session: { _tag: "ReloadRequired", reason: { _tag: "VersionTooNew" } },
    }),
    { _tag: "Reload", reason: "newer" },
  ],
  [
    "released session",
    new SessionError({ session: { _tag: "Released" } }),
    { _tag: "Reload", reason: "released" },
  ],
  [
    "failed session",
    new SessionError({
      session: { _tag: "Failed", cause: new Error("open failed") },
    }),
    { _tag: "Reload", reason: "failed" },
  ],
  [
    "projection storage error",
    new ProjectionError({ operation: "read", cause: new Error("bad row") }),
    { _tag: "Storage" },
  ],
  [
    "projection binding error",
    new ProjectionBindingError({
      storeId: "bookmarks:alice",
      resourceKey: "alice",
    }),
    { _tag: "Storage" },
  ],
  [
    "projection database mismatch",
    new ProjectionDatabaseMismatch({
      table: "projection-meta",
      reason: "missing-table",
    }),
    { _tag: "Storage" },
  ],
  [
    "unknown typed failure",
    new Error("not a projection error"),
    { _tag: "Unexpected", kind: "unknown" },
  ],
  [
    "plain lookalike",
    { _tag: "ProjectionError", operation: "read", message: "lookalike" },
    { _tag: "Unexpected", kind: "unknown" },
  ],
]

const repairReasons: ReadonlyArray<
  readonly [ProjectionRepairReason, ProjectionRecovery]
> = [
  ["schema-newer", { _tag: "Reload", reason: "newer" }],
  ["schema-version", { _tag: "Rebuild" }],
  ["progress-unknown", { _tag: "Rebuild" }],
  ["materialization", { _tag: "Rebuild" }],
]

const nonTypedCases: ReadonlyArray<
  readonly [string, Cause.Cause<unknown>, ProjectionRecovery]
> = [
  [
    "defect",
    defect(new Error("body defect")),
    { _tag: "Unexpected", kind: "defect" },
  ],
  [
    "defect carrying a typed read error",
    defect(
      new ProjectionError({ operation: "read", cause: new Error("wrapped") }),
    ),
    { _tag: "Unexpected", kind: "defect" },
  ],
  ["interruption", interrupt, { _tag: "Unexpected", kind: "interruption" }],
  [
    "typed failure mixed with a defect",
    Cause.combine(
      fail(
        new ProjectionError({ operation: "read", cause: new Error("read") }),
      ),
      defect(new Error("mixed defect")),
    ),
    { _tag: "Unexpected", kind: "mixed" },
  ],
  [
    "typed failure mixed with an interruption",
    Cause.combine(
      fail(
        new SessionError({
          session: { _tag: "ReloadRequired", reason: { _tag: "Blocked" } },
        }),
      ),
      interrupt,
    ),
    { _tag: "Unexpected", kind: "mixed" },
  ],
  [
    "defect mixed with an interruption",
    Cause.combine(defect(new Error("mixed defect")), interrupt),
    { _tag: "Unexpected", kind: "mixed" },
  ],
  [
    "two typed failures",
    Cause.combine(
      fail(
        new ProjectionError({ operation: "read", cause: new Error("first") }),
      ),
      fail(new ProjectionRepairRequired({ reason: "materialization" })),
    ),
    { _tag: "Unexpected", kind: "mixed" },
  ],
  ["empty cause", Cause.empty, { _tag: "Unexpected", kind: "unknown" }],
]

describe("projection recovery classification", () => {
  it.each(typedErrorCases)("classifies %s", (_, error, expected) => {
    expect(classifyProjectionRecovery(fail(error))).toEqual(expected)
  })

  it.each(repairReasons)(
    "classifies ProjectionRepairRequired reason %s",
    (reason, expected) => {
      expect(
        classifyProjectionRecovery(
          fail(new ProjectionRepairRequired({ reason })),
        ),
      ).toEqual(expected)
    },
  )

  it.each(nonTypedCases)("does not hide %s", (_, cause, expected) => {
    expect(classifyProjectionRecovery(cause)).toEqual(expected)
  })
})

describe("projection recovery rebuild precedence", () => {
  const rebuild = fail(
    new ProjectionRepairRequired({ reason: "materialization" }),
  )
  const storage = fail(
    new ProjectionError({ operation: "read", cause: new Error("read") }),
  )

  const precedenceCases: ReadonlyArray<
    readonly [
      string,
      Cause.Cause<unknown>,
      Cause.Cause<unknown>,
      ProjectionRecovery,
    ]
  > = [
    [
      "failed rebuild discovering blocked session",
      storage,
      fail(
        new SessionError({
          session: { _tag: "ReloadRequired", reason: { _tag: "Blocked" } },
        }),
      ),
      { _tag: "Reload", reason: "blocked" },
    ],
    [
      "failed rebuild discovering schema-newer",
      rebuild,
      fail(new ProjectionRepairRequired({ reason: "schema-newer" })),
      { _tag: "Reload", reason: "newer" },
    ],
    [
      "failed rebuild discovering released session",
      storage,
      fail(new SessionError({ session: { _tag: "Released" } })),
      { _tag: "Reload", reason: "released" },
    ],
    [
      "failed rebuild discovering newer version overrides another reload reason",
      fail(
        new SessionError({
          session: { _tag: "ReloadRequired", reason: { _tag: "Blocked" } },
        }),
      ),
      fail(new ProjectionRepairRequired({ reason: "schema-newer" })),
      { _tag: "Reload", reason: "newer" },
    ],
    [
      "failed rebuild storage error keeps original rebuild classification",
      rebuild,
      storage,
      { _tag: "Rebuild" },
    ],
    [
      "failed rebuild repair error keeps original storage classification",
      storage,
      rebuild,
      { _tag: "Storage" },
    ],
    [
      "failed rebuild defect keeps original storage classification",
      storage,
      defect(new Error("rebuild defect")),
      { _tag: "Storage" },
    ],
    [
      "failed rebuild interruption keeps original rebuild classification",
      rebuild,
      interrupt,
      { _tag: "Rebuild" },
    ],
  ]

  it.each(precedenceCases)(
    "preserves precedence for %s",
    (_, original, rebuildCause, expected) => {
      expect(classifyProjectionRecovery(original, rebuildCause)).toEqual(
        expected,
      )
    },
  )
})

const debugPanelReplica = (options: {
  readonly character: AsyncResult.AsyncResult<unknown, unknown>
  readonly rebuild: AsyncResult.AsyncResult<void, unknown>
}): CharacterRuntime =>
  ({
    config: { userId: "alice", characterId: "fox" },
    storeId: "character:fox",
    debug: Atom.make(
      AsyncResult.success({
        identityPublicKey: "identity",
        remoteId: undefined,
        journalEntries: 0,
        recentEvents: [],
        logs: [],
      }),
    ),
    docStats: Atom.make(
      AsyncResult.success({
        captured: 0,
        persisted: 0,
        pendingDurable: 0,
        applied: 0,
      }),
    ),
    character: Atom.make(options.character),
    rebuildProjection: Atom.make(options.rebuild),
  }) as unknown as CharacterRuntime

const renderDebugPanel = (replica: CharacterRuntime) =>
  renderToStaticMarkup(
    React.createElement(
      RegistryProvider,
      {},
      React.createElement(DebugPanel, {
        replica,
        serverUrl: "http://localhost:1",
      }),
    ),
  )

const rebuildButtonTag = (html: string): string => {
  const match = html.match(
    /<button[^>]*data-testid="rebuild-character-projection"[^>]*>/,
  )
  expect(match).not.toBeNull()
  return match?.[0] ?? ""
}

describe("debug rebuild button recovery behavior", () => {
  const buttonCases: ReadonlyArray<
    readonly [
      string,
      Cause.Cause<unknown>,
      Cause.Cause<unknown> | undefined,
      boolean,
    ]
  > = [
    [
      "disables rebuild for a read defect",
      defect(new Error("read defect")),
      undefined,
      true,
    ],
    ["disables rebuild for a read interruption", interrupt, undefined, true],
    [
      "disables rebuild for a mixed read cause",
      Cause.combine(
        fail(
          new ProjectionError({ operation: "read", cause: new Error("read") }),
        ),
        defect(new Error("mixed defect")),
      ),
      undefined,
      true,
    ],
    [
      "disables rebuild when a rebuild failure is unexpected",
      fail(new ProjectionRepairRequired({ reason: "materialization" })),
      defect(new Error("rebuild defect")),
      true,
    ],
    [
      "disables rebuild for a reload-only read cause",
      fail(
        new SessionError({
          session: { _tag: "ReloadRequired", reason: { _tag: "Blocked" } },
        }),
      ),
      undefined,
      true,
    ],
    [
      "disables rebuild for a schema-newer read cause",
      fail(new ProjectionRepairRequired({ reason: "schema-newer" })),
      undefined,
      true,
    ],
    [
      "keeps rebuild available for a typed storage read fault",
      fail(
        new ProjectionError({ operation: "read", cause: new Error("read") }),
      ),
      undefined,
      false,
    ],
    [
      "keeps rebuild available for an explicit repair read cause",
      fail(new ProjectionRepairRequired({ reason: "materialization" })),
      undefined,
      false,
    ],
    [
      "keeps rebuild available when a rebuild failure is a typed storage fault",
      fail(new ProjectionRepairRequired({ reason: "materialization" })),
      fail(
        new ProjectionError({ operation: "rebuild", cause: new Error("x") }),
      ),
      false,
    ],
  ]

  it.each(buttonCases)("%s", (_, readCause, rebuildCause, disabled) => {
    const html = renderDebugPanel(
      debugPanelReplica({
        character: AsyncResult.failure(readCause),
        rebuild:
          rebuildCause === undefined
            ? AsyncResult.success(undefined)
            : AsyncResult.failure(rebuildCause),
      }),
    )
    const button = rebuildButtonTag(html)
    expect(button).toContain("rebuild-character-projection")
    expect(button.includes("disabled")).toBe(disabled)
  })
})
