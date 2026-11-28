import * as Cause from "effect/Cause"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import type { UserPreferenceSetting } from "../preferences/Preferences.ts"
import type { PreferencesReplica } from "../sync/PreferencesReplica.ts"
import type { AccountKey } from "../sync/ReplicaRuntime.ts"
import {
  useAccountPreferences,
  useSubscriptionRef,
} from "../sync/ReplicaRuntime.ts"

const labels: ReadonlyArray<{
  readonly setting: UserPreferenceSetting
  readonly label: string
}> = [
  { setting: "showMatureContent", label: "Show mature content" },
  { setting: "blurSensitiveImages", label: "Blur sensitive images" },
  { setting: "showUnlistedCharacters", label: "Show unlisted characters" },
]

const describeFailure = (cause: Cause.Cause<unknown>) => {
  const error = Cause.squash(cause)
  return error instanceof Error ? error.message : String(error)
}

export function PreferencesSettings({ account }: { account: AccountKey }) {
  const { preferences, saveResult, save } = useAccountPreferences(account)
  if (AsyncResult.isFailure(preferences)) {
    return (
      <p role="alert" className="error" data-testid="preferences-error">
        Could not open saved settings: {describeFailure(preferences.cause)}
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
  return (
    <PreferenceCheckboxes
      replica={preferences.value}
      save={save}
      saveResult={saveResult}
    />
  )
}

function PreferenceCheckboxes<E>({
  replica,
  save,
  saveResult,
}: {
  readonly replica: PreferencesReplica
  readonly save: (assignment: {
    readonly setting: UserPreferenceSetting
    readonly value: boolean
  }) => void
  readonly saveResult: AsyncResult.AsyncResult<void, E>
}) {
  const values = useSubscriptionRef(replica.values)
  const saveStatus = AsyncResult.isWaiting(saveResult)
    ? "Saving on this device…"
    : AsyncResult.isFailure(saveResult)
      ? `Could not save locally: ${describeFailure(saveResult.cause)}`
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
              save({ setting, value: event.currentTarget.checked })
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
