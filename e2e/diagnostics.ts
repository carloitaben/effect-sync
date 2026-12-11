import { readFileSync } from "node:fs"

const errorCode = (error: unknown): string | undefined => {
  if (typeof error !== "object" || error === null || !("code" in error))
    return undefined
  return typeof error.code === "string" ? error.code : undefined
}

export const attachStartupDiagnostics = async (
  files: ReadonlyArray<{
    name: string
    path: string
    contentType: string
  }>,
  attach: (name: string, body: Buffer, contentType: string) => Promise<void>,
  read: (path: string) => Buffer = (path) => readFileSync(path),
) => {
  for (const { name, path, contentType } of files) {
    let bytes: Buffer
    try {
      bytes = read(path)
    } catch (error) {
      if (errorCode(error) === "ENOENT") continue
      throw error
    }
    const tail = bytes.subarray(Math.max(0, bytes.length - 64 * 1024))
    await attach(name, tail, contentType)
  }
}

export const rethrowStartupFailure = async (
  startupError: unknown,
  attachDiagnostics: () => Promise<void>,
): Promise<never> => {
  try {
    await attachDiagnostics()
  } catch (diagnosticsError) {
    throw new AggregateError(
      [startupError, diagnosticsError],
      "server startup and diagnostic collection failed",
      { cause: startupError },
    )
  }
  throw startupError
}
