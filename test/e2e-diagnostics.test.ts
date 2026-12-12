import { describe, expect, it } from "vitest"
import {
  attachStartupDiagnostics,
  rethrowStartupFailure,
} from "../e2e/diagnostics"

const files = [
  { name: "server.log", path: "server.log", contentType: "text/plain" },
]

describe("E2E startup diagnostics", () => {
  it.each([
    ["read", Object.assign(new Error("permission denied"), { code: "EACCES" })],
    ["attach", new Error("attachment rejected")],
  ])("preserves startup and %s failures", async (failure, diagnosticsError) => {
    const startupError = new Error("startup failed")
    const collect = async () => {
      if (failure === "read") {
        await attachStartupDiagnostics(
          files,
          async () => {},
          () => {
            throw diagnosticsError
          },
        )
      } else {
        await attachStartupDiagnostics(
          files,
          async () => {
            throw diagnosticsError
          },
          () => Buffer.from("log"),
        )
      }
    }

    await expect(
      rethrowStartupFailure(startupError, collect),
    ).rejects.toMatchObject({
      cause: startupError,
      errors: [startupError, diagnosticsError],
    })
  })

  it("skips missing optional files and rethrows the startup failure", async () => {
    const startupError = new Error("startup failed")
    await expect(
      rethrowStartupFailure(startupError, () =>
        attachStartupDiagnostics(
          files,
          async () => {},
          () => {
            throw Object.assign(new Error("missing"), { code: "ENOENT" })
          },
        ),
      ),
    ).rejects.toBe(startupError)
  })

  it("attaches bounded diagnostic tails and rethrows the startup failure", async () => {
    const startupError = new Error("startup failed")
    const body = Buffer.alloc(64 * 1024 + 1, 1)
    const attached: Buffer[] = []
    await expect(
      rethrowStartupFailure(startupError, () =>
        attachStartupDiagnostics(
          files,
          async (_name, attachment) => {
            attached.push(attachment)
          },
          () => body,
        ),
      ),
    ).rejects.toBe(startupError)
    expect(attached).toHaveLength(1)
    expect(attached[0]).toHaveLength(64 * 1024)
  })
})
