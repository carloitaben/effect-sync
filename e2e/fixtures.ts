import { type ChildProcess, execFileSync, spawn } from "node:child_process"
import { closeSync, mkdtempSync, openSync } from "node:fs"
import { createServer } from "node:net"
import { tmpdir } from "node:os"
import { join } from "node:path"
import {
  type Browser,
  type BrowserContext,
  type Page,
  test as base,
  expect,
} from "@playwright/test"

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

/** A real sync server process with its own SQLite file and port. */
export class SyncServer {
  private process: ChildProcess | undefined
  private logFd: number | undefined
  constructor(
    readonly port: number,
    readonly filename: string,
    private readonly authEnvironment: Record<string, string>,
    private readonly logPath?: string,
  ) {}
  get url() {
    return `http://localhost:${this.port}`
  }
  static async create(logPath?: string) {
    const port = await reservePort()
    const filename = join(mkdtempSync(join(tmpdir(), "sync-e2e-")), "server.db")
    const appPort = Number(process.env.APP_PORT ?? 3200)
    const authEnvironment = {
      BETTER_AUTH_SECRET: "e2e-only-not-for-production-0123456789abcdef",
      BETTER_AUTH_URL: `http://localhost:${port}`,
      BETTER_AUTH_TRUSTED_ORIGINS: `http://localhost:${appPort}`,
    }
    const env = { ...process.env, ...authEnvironment, SQLITE_FILE: filename }
    execFileSync("npx", ["drizzle-kit", "migrate"], { env, stdio: "ignore" })
    execFileSync("node", ["src/server/seed.ts"], { env, stdio: "ignore" })
    const server = new SyncServer(port, filename, authEnvironment, logPath)
    try {
      await server.start()
      return server
    } catch (error) {
      await server.stop()
      throw error
    }
  }
  async start() {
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
    await expect
      .poll(
        () =>
          fetch(`${this.url}/api/auth/get-session`).then(
            (r) => r.ok,
            () => false,
          ),
        { timeout: 15_000 },
      )
      .toBe(true)
  }
  async stop() {
    const p = this.process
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
  await expect(page.getByTestId("sync-label")).toHaveText("synchronized")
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
    const server = await SyncServer.create(
      process.env.E2E_CAPTURE_SERVER_LOGS === "1"
        ? testInfo.outputPath("sync-server.log")
        : undefined,
    )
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
      }
    }
  },
})
export { expect }
