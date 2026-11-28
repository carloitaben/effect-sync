import { type ChildProcess, execFileSync, spawn } from "node:child_process"
import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { type Browser, type Page, test as base, expect } from "@playwright/test"

/** A real sync server process with its own SQLite file and port. */
export class SyncServer {
  private process: ChildProcess | undefined
  constructor(
    readonly port: number,
    readonly filename: string,
  ) {}
  get url() {
    return `http://localhost:${this.port}`
  }
  static async create(port: number) {
    const filename = join(mkdtempSync(join(tmpdir(), "sync-e2e-")), "server.db")
    const env = { ...process.env, SQLITE_FILE: filename }
    execFileSync("npx", ["drizzle-kit", "migrate"], { env, stdio: "ignore" })
    execFileSync("node", ["src/server/seed.ts"], { env, stdio: "ignore" })
    const server = new SyncServer(port, filename)
    await server.start()
    return server
  }
  async start() {
    this.process = spawn("node", ["src/server/main.ts"], {
      env: {
        ...process.env,
        SQLITE_FILE: this.filename,
        PORT: String(this.port),
      },
      stdio: "ignore",
    })
    await expect
      .poll(
        () =>
          fetch(`${this.url}/users`).then(
            (r) => r.ok,
            () => false,
          ),
        { timeout: 15_000 },
      )
      .toBe(true)
  }
  async stop() {
    const p = this.process
    if (!p || p.exitCode !== null) return
    await new Promise<void>((resolve) => {
      p.once("exit", () => resolve())
      p.kill("SIGTERM")
    })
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
  const page = await context.newPage()
  page.on(
    "console",
    (m) => m.type() === "error" && console.log(`[${user}] ${m.text()}`),
  )
  await page.goto(
    `/?user=${user}&character=${character}&server=${encodeURIComponent(server.url)}`,
  )
  await expect(page.getByTestId("name")).toHaveValue(/.+/)
  await expect(page.getByTestId("sync-label")).toHaveText("synchronized")
  return page
}

export const goOffline = (page: Page) =>
  page.getByTestId("toggle-online").click()
export const goOnline = goOffline

let nextPort = 4100
export const test = base.extend<{ server: SyncServer }>({
  server: async ({}, use, testInfo) => {
    const server = await SyncServer.create(
      nextPort++ + testInfo.workerIndex * 100,
    )
    await use(server)
    await server.stop()
  },
})
export { expect }
