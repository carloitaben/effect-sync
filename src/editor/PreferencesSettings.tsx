import { useAtom, useAtomValue } from "@effect/atom-react"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import { useMemo } from "react"
import {
  preferenceStoreIdFor,
  ReadPreferences,
  WritePreference,
  type UserPreferenceSetting,
  UserPreferenceAssignment,
} from "../preferences/Preferences.ts"
import {
  describeCause,
  replicaAtoms,
  type AccountKey,
} from "../sync/ReplicaRuntime.ts"

const labels: ReadonlyArray<{
  readonly setting: UserPreferenceSetting
  readonly label: string
}> = [
  { setting: "showMatureContent", label: "Show mature content" },
  { setting: "blurSensitiveImages", label: "Blur sensitive images" },
  { setting: "showUnlistedCharacters", label: "Show unlisted characters" },
]

export function PreferencesSettings({ account }: { account: AccountKey }) {
  const graph = replicaAtoms.preferences(account)
  const spaceId = preferenceStoreIdFor(account.userId)
  const preferences = useAtomValue(
    graph.query(spaceId, ReadPreferences)(undefined),
  )
  const mutation = useMemo(
    () => graph.mutation(spaceId, WritePreference),
    [graph, spaceId],
  )
  const [saveResult, save] = useAtom(mutation)
  if (AsyncResult.isFailure(preferences)) {
    return (
      <p role="alert" className="error" data-testid="preferences-error">
        Could not open saved settings: {describeCause(preferences.cause)}
      </p>
    )
  }
  if (!AsyncResult.isSuccess(preferences)) {
    return (
      <p role="status" data-testid="preferences-loading">
        Opening saved settings…
      </p>
    )
  }
  const values = preferences.value
  const saveStatus = AsyncResult.isWaiting(saveResult)
    ? "Saving on this device…"
    : AsyncResult.isFailure(saveResult)
      ? `Could not save locally: ${describeCause(saveResult.cause)}`
      : AsyncResult.isSuccess(saveResult)
        ? "Saved on this device. Sync continues in the background when online."
        : "Changes are saved locally before syncing."

  return (
    <section
      className="editor"
      aria-labelledby="account-preferences-heading"
      data-testid="preferences-settings"
    >
      <h2 id="account-preferences-heading">Settings</h2>
      {labels.map(({ setting, label }) => (
        <label className="row" key={setting}>
          <input
            data-testid={`preference-${setting}`}
            type="checkbox"
            checked={values[setting]}
            onChange={(event) =>
              save(
                UserPreferenceAssignment.set({
                  setting,
                  value: event.currentTarget.checked,
                }).payload,
              )
            }
          />
          {label}
        </label>
      ))}
      <p
        role={AsyncResult.isFailure(saveResult) ? "alert" : "status"}
        className={AsyncResult.isFailure(saveResult) ? "error note" : "note"}
        data-testid="preferences-save-status"
      >
        {saveStatus}
      </p>
    </section>
  )
}
