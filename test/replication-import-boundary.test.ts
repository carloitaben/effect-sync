import { execFileSync } from "node:child_process"
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs"
import { createRequire } from "node:module"
import { tmpdir } from "node:os"
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path"
import { fileURLToPath } from "node:url"
import { afterAll, describe, expect, it } from "vitest"

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const sourceRoot = join(repoRoot, "src")
const replicationRoot = join(repoRoot, "src/replication")
const appRoot = join(sourceRoot, "app")
/**
 * Domain verticals own their definitions, handlers, projections and runtimes.
 * Only the app composition may import them; they must never reach back into it.
 */
const domainSources = [
  "bookmarks",
  "character",
  "directory",
  "preferences",
].flatMap((domain) => [
  join(sourceRoot, domain, "**/*.ts"),
  join(sourceRoot, domain, "**/*.tsx"),
])
const tsc = join(
  dirname(createRequire(import.meta.url).resolve("typescript/package.json")),
  "bin/tsc",
)

const tempDirs: Array<string> = []

afterAll(() => {
  for (const directory of tempDirs)
    rmSync(directory, { recursive: true, force: true })
})

const isInside = (root: string, file: string) =>
  file === root || file.startsWith(`${root}${sep}`)

/**
 * Program files TypeScript resolves from `include`, using a throwaway config that
 * extends the repo compiler options. Dependency closures are resolved by the
 * compiler, so type-only re-exports, `export type *`, literal dynamic imports and
 * path aliases are covered exactly like runtime imports. Node modules and
 * compiler libs are not project code.
 */
const programFiles = (
  include: string | ReadonlyArray<string>,
): ReadonlyArray<string> => {
  const directory = mkdtempSync(join(tmpdir(), "replication-boundary-"))
  tempDirs.push(directory)
  const config = join(directory, "tsconfig.json")
  // `types: []` keeps the lib set independent of the temp config's location;
  // only module resolution from the repo tsconfig matters here.
  writeFileSync(
    config,
    JSON.stringify({
      extends: join(repoRoot, "tsconfig.json"),
      compilerOptions: { types: [] },
      include: typeof include === "string" ? [include] : include,
    }),
  )
  return [
    ...new Set(
      execFileSync(process.execPath, [tsc, "--listFilesOnly", "-p", config], {
        encoding: "utf8",
      })
        .split("\n")
        .filter(
          (line) =>
            isAbsolute(line) && !line.includes(`${sep}node_modules${sep}`),
        ),
    ),
  ]
}

describe("replication import boundary", () => {
  it("resolves every project dependency inside src/replication", () => {
    const files = programFiles(join(replicationRoot, "**/*.ts"))
    expect(files).not.toHaveLength(0)
    expect(
      files
        .filter((file) => !isInside(replicationRoot, file))
        .map((file) => relative(repoRoot, file))
        .sort(),
    ).toEqual([])
  })

  it("catches escapes through every module form", () => {
    const fixture = mkdtempSync(join(tmpdir(), "replication-boundary-fixture-"))
    tempDirs.push(fixture)
    const outside = join(fixture, "outside")
    const replication = join(fixture, "replication")
    const write = (path: string, source: string) => {
      mkdirSync(dirname(path), { recursive: true })
      writeFileSync(path, source)
    }

    for (const name of [
      "Absolute",
      "Dynamic",
      "Reexport",
      "SideEffect",
      "Static",
      "TypeImport",
      "TypeNamed",
      "TypeNamespace",
      "TypeStar",
    ])
      write(join(outside, `${name}.ts`), `export const ${name} = 1\n`)
    write(join(replication, "Inside.ts"), "export const Inside = 1\n")
    write(
      join(replication, "Sample.ts"),
      [
        'import { Inside } from "./Inside.ts"',
        'import { Static } from "../outside/Static.ts"',
        'import type { TypeImport } from "../outside/TypeImport.ts"',
        'import { demoAccounts } from "#/auth/demoAccounts.ts"',
        'import "../outside/SideEffect.ts"',
        'export * from "./Inside.ts"',
        'export { Reexport } from "../outside/Reexport.ts"',
        'export type { TypeNamed } from "../outside/TypeNamed.ts"',
        'export type * from "../outside/TypeStar.ts"',
        'export type * as TypeNamespace from "../outside/TypeNamespace.ts"',
        'export type * as Aliased from "@/auth/demoAccounts.ts"',
        'export const loadDynamic = () => import("../outside/Dynamic.ts")',
        `export const loadAbsolute = () => import("${join(outside, "Absolute.ts")}")`,
        "export { Inside, Static, demoAccounts }",
        "export type Uses = TypeImport",
      ].join("\n"),
    )

    const files = programFiles(join(replication, "**/*.ts"))
    const label = (file: string) =>
      isInside(fixture, file)
        ? relative(fixture, file)
        : relative(repoRoot, file)
    expect(
      files
        .filter((file) => !isInside(replication, file))
        .map(label)
        .sort(),
    ).toEqual([
      "outside/Absolute.ts",
      "outside/Dynamic.ts",
      "outside/Reexport.ts",
      "outside/SideEffect.ts",
      "outside/Static.ts",
      "outside/TypeImport.ts",
      "outside/TypeNamed.ts",
      "outside/TypeNamespace.ts",
      "outside/TypeStar.ts",
      "src/auth/demoAccounts.ts",
    ])
  })
})

describe("domain import boundary", () => {
  it("resolves no app backreferences from the domain verticals", () => {
    const files = programFiles(domainSources)
    expect(files).not.toHaveLength(0)
    expect(
      files
        .filter((file) => isInside(appRoot, file))
        .map((file) => relative(repoRoot, file))
        .sort(),
    ).toEqual([])
  })
})
