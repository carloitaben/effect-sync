import { type ChildProcess, execFileSync, spawn } from "node:child_process"
import { appendFileSync, closeSync, mkdtempSync, openSync } from "node:fs"
import { createServer } from "node:net"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { performance } from "node:perf_hooks"
import {
  type Browser,
  type BrowserContext,
  type Page,
  test as base,
  expect,
} from "@playwright/test"
import { attachStartupDiagnostics, rethrowStartupFailure } from "./diagnostics"

const reservePort = () =>
  new Promise<number>((resolve, reject) => {
    const probe = createServer()
    probe.once("error", reject)
    probe.listen(0, "127.0.0.1", () => {
      const address = probe.address()
      if (!address || typeof address === "string") {
        probe.close()
        reject(new Error("could not reserve a sync server port"))
        return
      }
      probe.close((error) => (error ? reject(error) : resolve(address.port)))
    })
  })

const errorName = (error: unknown) =>
  error instanceof Error ? error.name : typeof error

const errorCode = (error: unknown): string | undefined => {
  if (typeof error !== "object" || error === null || !("code" in error))
    return undefined
  return typeof error.code === "string" ? error.code : undefined
}

class StartupDiagnostics {
  private readonly startedAt = performance.now()
  private events: Array<Record<string, unknown>> = []

  constructor(
    private readonly path: string | undefined,
    private readonly metadata: Record<string, unknown>,
  ) {
    this.record("fixture-create")
  }

  record(event: string, details: Record<string, unknown> = {}) {
    if (this.path === undefined) return
    this.events.push({
      timestamp: new Date().toISOString(),
      elapsedMs: Math.round(performance.now() - this.startedAt),
      event,
      ...this.metadata,
      ...details,
    })
    if (this.events.length > 80) this.events.shift()
  }

  failure(
    phase: string,
    error: unknown,
    details: Record<string, unknown> = {},
  ) {
    this.record("startup-failure", {
      phase,
      error: { name: errorName(error), code: errorCode(error) },
      ...details,
      recentEvents: this.events.slice(-40),
    })
    this.flush()
  }

  flush() {
    if (this.path === undefined || this.events.length === 0) return
    appendFileSync(
      this.path,
      `${this.events.map((event) => JSON.stringify(event)).join("\n")}\n`,
    )
    this.events = []
  }
}

/** A real sync server process with its own SQLite file and port. */
export class SyncServer {
  private process: ChildProcess | undefined
  private logFd: number | undefined
  private startAttempt = 0
  constructor(
    readonly port: number,
    readonly filename: string,
    private readonly authEnvironment: Record<string, string>,
    private readonly logPath?: string,
    private readonly diagnostics?: StartupDiagnostics,
  ) {}
  get url() {
    return `http://localhost:${this.port}`
  }
  static async create(
    logPath?: string,
    metadata: Record<string, unknown> = {},
  ) {
    const diagnostics = new StartupDiagnostics(
      logPath === undefined ? undefined : `${logPath}.startup.jsonl`,
      { ...metadata, parentPid: process.pid },
    )
    let phase = "reserve-port"
    let phaseStartedAt = performance.now()
    let port: number | undefined
    let server: SyncServer | undefined
    try {
      const reserveStartedAt = performance.now()
      diagnostics.record("phase-start", { phase })
      port = await reservePort()
      diagnostics.record("port-reserved", {
        port,
        durationMs: Math.round(performance.now() - reserveStartedAt),
      })
      const filename = join(
        mkdtempSync(join(tmpdir(), "sync-e2e-")),
        "server.db",
      )
      const appPort = Number(process.env.APP_PORT ?? 3200)
      const authEnvironment = {
        BETTER_AUTH_SECRET: "e2e-only-not-for-production-0123456789abcdef",
        BETTER_AUTH_URL: `http://localhost:${port}`,
        BETTER_AUTH_TRUSTED_ORIGINS: `http://localhost:${appPort}`,
      }
      const env = { ...process.env, ...authEnvironment, SQLITE_FILE: filename }
      phase = "migrate"
      const migrateStartedAt = performance.now()
      phaseStartedAt = migrateStartedAt
      diagnostics.record("phase-start", { phase, port })
      execFileSync("npx", ["drizzle-kit", "migrate"], {
        env,
        stdio: "ignore",
      })
      diagnostics.record("migration-complete", {
        port,
        durationMs: Math.round(performance.now() - migrateStartedAt),
      })
      phase = "seed"
      const seedStartedAt = performance.now()
      phaseStartedAt = seedStartedAt
      diagnostics.record("phase-start", { phase, port })
      execFileSync("node", ["src/server/seed.ts"], { env, stdio: "ignore" })
      diagnostics.record("seed-complete", {
        port,
        durationMs: Math.round(performance.now() - seedStartedAt),
      })
      phase = "server-start"
      phaseStartedAt = performance.now()
      diagnostics.record("phase-start", { phase, port })
      server = new SyncServer(
        port,
        filename,
        authEnvironment,
        logPath,
        diagnostics,
      )
      await server.start()
      return server
    } catch (error) {
      diagnostics.failure(phase, error, {
        port,
        phaseDurationMs: Math.round(performance.now() - phaseStartedAt),
      })
      if (server !== undefined) await server.stop()
      diagnostics.flush()
      throw error
    }
  }
  async start() {
    const attempt = ++this.startAttempt
    const startedAt = performance.now()
    this.diagnostics?.record("server-start", { attempt, port: this.port })
    if (this.logPath !== undefined) this.logFd = openSync(this.logPath, "a")
    this.process = spawn("node", ["src/server/main.ts"], {
      env: {
        ...process.env,
        ...this.authEnvironment,
        SQLITE_FILE: this.filename,
        PORT: String(this.port),
      },
      stdio:
        this.logFd === undefined
          ? "ignore"
          : ["ignore", this.logFd, this.logFd],
    })
    const child = this.process
    this.diagnostics?.record("child-spawned", {
      attempt,
      port: this.port,
      childPid: child.pid,
    })
    child.once("error", (error) => {
      this.diagnostics?.failure("child-error", error, {
        attempt,
        port: this.port,
        childPid: child.pid,
        syscall: "syscall" in error ? error.syscall : undefined,
      })
      throw error
    })
    child.once("exit", (code, signal) => {
      this.diagnostics?.record("child-exit", {
        attempt,
        port: this.port,
        childPid: child.pid,
        code,
        signal,
      })
    })
    let pollCount = 0
    let lastPoll: Record<string, unknown> | undefined
    try {
      await expect
        .poll(
          async () => {
            pollCount++
            try {
              const response = await fetch(`${this.url}/api/auth/get-session`)
              lastPoll = {
                poll: pollCount,
                elapsedMs: Math.round(performance.now() - startedAt),
                status: response.status,
                statusText: response.statusText,
              }
              this.diagnostics?.record("readiness-poll", {
                attempt,
                port: this.port,
                ...lastPoll,
              })
              return response.ok
            } catch (error) {
              const cause =
                typeof error === "object" && error !== null && "cause" in error
                  ? error.cause
                  : error
              lastPoll = {
                poll: pollCount,
                elapsedMs: Math.round(performance.now() - startedAt),
                error: { name: errorName(error), code: errorCode(cause) },
              }
              this.diagnostics?.record("readiness-poll", {
                attempt,
                port: this.port,
                ...lastPoll,
              })
              return false
            }
          },
          { timeout: 15_000 },
        )
        .toBe(true)
    } catch (error) {
      this.diagnostics?.failure("readiness", error, {
        attempt,
        port: this.port,
        childPid: child.pid,
        pollCount,
        lastPoll,
      })
      throw error
    }
    this.diagnostics?.record("server-ready", {
      attempt,
      port: this.port,
      childPid: child.pid,
      durationMs: Math.round(performance.now() - startedAt),
      pollCount,
    })
    this.diagnostics?.flush()
  }
  async stop() {
    const p = this.process
    this.diagnostics?.record("server-stop", {
      port: this.port,
      childPid: p?.pid,
      exitCode: p?.exitCode,
      signalCode: p?.signalCode,
    })
    try {
      if (p && p.exitCode === null) {
        await new Promise<void>((resolve) => {
          p.once("exit", () => resolve())
          p.kill("SIGTERM")
        })
      }
    } finally {
      this.process = undefined
      if (this.logFd !== undefined) {
        closeSync(this.logFd)
        this.logFd = undefined
      }
      this.diagnostics?.flush()
    }
  }
  async restart() {
    await this.stop()
    await this.start()
  }
}

/** One independent browser context per user = separate IndexedDB, localStorage, cookies. */
export const openAs = async (
  browser: Browser,
  server: SyncServer,
  user: string,
  character = "fox",
) => {
  const context = await browser.newContext()
  return openInContext(context, server, user, character)
}

export const openInContext = async (
  context: BrowserContext,
  server: SyncServer,
  user: string,
  character = "fox",
) => {
  const page = await context.newPage()
  page.on(
    "console",
    (m) => m.type() === "error" && console.log(`[${user}] ${m.text()}`),
  )
  await page.goto(
    `/?character=${character}&server=${encodeURIComponent(server.url)}`,
  )
  const email = page.getByLabel("Email")
  await email.or(page.locator("form.editor")).first().waitFor()
  if (await email.isVisible()) {
    await email.fill(`${user}@example.test`)
    await page.getByLabel("Password").fill("Demo-only-password-123!")
    await page.getByRole("button", { name: "Sign in" }).click()
  }
  await expect(page.getByTestId("name")).toHaveValue(/.+/)
  await expect(page.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )
  return page
}

export const goOffline = (page: Page) =>
  page.getByTestId("toggle-online").click()
export const goOnline = goOffline

export const test = base.extend<{ server: SyncServer }>({
  server: async ({ browser, context }, use, testInfo) => {
    // Each worker has its own Browser and runs one test at a time. Preserve
    // contexts owned by worker fixtures or earlier tests.
    const existingContexts = new Set(browser.contexts())
    const serverLogPath = testInfo.outputPath("sync-server.log")
    const startupLogPath = `${serverLogPath}.startup.jsonl`
    const attachDiagnostics = async () => {
      await attachStartupDiagnostics(
        (
          [
            ["sync-server.log", serverLogPath, "text/plain"],
            ["sync-server-startup.jsonl", startupLogPath, "application/jsonl"],
          ] as const
        ).map(([name, path, contentType]) => ({
          name,
          path,
          contentType,
        })),
        (name, body, contentType) =>
          testInfo.attach(name, { body, contentType }),
      )
    }
    let server!: SyncServer
    try {
      server = await SyncServer.create(serverLogPath, {
        testTitle: testInfo.title,
        workerIndex: testInfo.workerIndex,
        retry: testInfo.retry,
      })
    } catch (error) {
      await rethrowStartupFailure(error, attachDiagnostics)
    }
    try {
      await use(server)
    } finally {
      const testContexts = new Set(
        browser
          .contexts()
          .filter((candidate) => !existingContexts.has(candidate)),
      )
      // Include Playwright's test-scoped context; it may have been in the snapshot.
      testContexts.add(context)
      try {
        await Promise.all(
          [...testContexts].map((testContext) => testContext.close()),
        )
      } finally {
        await server.stop()
        if (testInfo.status !== testInfo.expectedStatus)
          await attachDiagnostics()
      }
    }
  },
})
export { expect }
