import { expect, it } from "@effect/vitest"
import { labelOf } from "../src/editor/SyncPanel.tsx"

it("does not describe transport readiness as completed synchronization", () => {
  expect(
    labelOf(
      {
        wantsOnline: true,
        connection: "connected",
        pending: 0,
        lastProgressAt: undefined,
      },
      0,
    ),
  ).toBe("connected, no pending uploads")
})
