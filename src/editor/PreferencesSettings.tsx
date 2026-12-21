import { useAtom } from "@effect/atom-react"
import type * as Cause from "effect/Cause"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import { useMemo } from "react"
import {
  describeCause,
  type AccountKey,
  replicaAtoms,
} from "../app/AppRuntime.ts"
import {
  classifyProjectionRecovery,
  type ProjectionRecovery,
} from "../app/ProjectionRecovery.ts"
import {
  ReadPreferences,
  WritePreference,
  type UserPreferenceSetting,
  UserPreferenceAssignment,
} from "../preferences/Preferences.ts"
import {
  useReplicaCommand,
  useReplicaQuery,
} from "../replication/ReplicaReact.ts"

const labels: ReadonlyArray<{
  readonly setting: UserPreferenceSetting
  readonly label: string
}> = [
  { setting: "showMatureContent", label: "Show mature content" },
  { setting: "blurSensitiveImages", label: "Blur sensitive images" },
  { setting: "showUnlistedCharacters", label: "Show unlisted characters" },
]

const guidanceOf = (recovery: ProjectionRecovery): string => {
  if (recovery._tag === "Reload") {
    switch (recovery.reason) {
      case "blocked":
        return "Another tab is blocking saved settings. Close the other tabs and reload the page."
      case "newer":
        return "Saved settings were created by a newer version of this app. Reload after updating the app."
      case "released":
        return "Saved settings were closed. Reload the page to continue."
      case "failed":
        return "Saved settings could not be opened in this tab. Reload the page to continue."
      case "session":
        return "Reload the page to reopen saved settings."
    }
  }
  if (recovery._tag === "Rebuild")
    return "Saved settings are out of date with the local journal. Rebuilding only the saved-setting rows from the durable journal is safe offline; history and pending uploads are kept."
  if (recovery._tag === "Storage")
    return "Saved settings could not be read from local storage. Reload the page to retry, or rebuild only the saved-setting rows from the durable journal (the journal is left untouched; rebuild needs the journal to be readable)."
  return "Saved settings could not be read because of an unexpected error. Reload the page to try again."
}

function PreferencesRecovery(props: {
  cause: Cause.Cause<unknown>
  rebuildResult: AsyncResult.AsyncResult<void, unknown>
  rebuild: () => void
}) {
  const recovery = useMemo(
    () =>
      classifyProjectionRecovery(
        props.cause,
        AsyncResult.isFailure(props.rebuildResult)
          ? props.rebuildResult.cause
          : undefined,
      ),
    [props.cause, props.rebuildResult],
  )
  const rebuilding = AsyncResult.isWaiting(props.rebuildResult)
  const reloadButton = (
    <button type="button" onClick={() => window.location.reload()}>
      Reload page
    </button>
  )
  const rebuildButton = (
    <button type="button" disabled={rebuilding} onClick={() => props.rebuild()}>
      {rebuilding ? "Rebuilding saved settings…" : "Rebuild saved settings"}
    </button>
  )
  return (
    <section
      className="editor"
      aria-labelledby="account-preferences-heading"
      data-testid="preferences-settings"
    >
      <h2 id="account-preferences-heading">Settings</h2>
      <p role="alert" data-testid="preferences-error">
        Could not open saved settings: {describeCause(props.cause)}
      </p>
      <p>{guidanceOf(recovery)}</p>
      {recovery._tag === "Reload" || recovery._tag === "Unexpected" ? (
        reloadButton
      ) : recovery._tag === "Rebuild" ? (
        rebuildButton
      ) : (
        <>
          {reloadButton} {rebuildButton}
        </>
      )}
      {AsyncResult.isFailure(props.rebuildResult) && (
        <p role="alert" data-testid="preferences-rebuild-error">
          Could not rebuild saved settings:{" "}
          {describeCause(props.rebuildResult.cause)}
        </p>
      )}
    </section>
  )
}

export function PreferencesSettings({ account }: { account: AccountKey }) {
  const bound = replicaAtoms.preferences(account)
  const preferences = useReplicaQuery({
    bound,
    query: ReadPreferences,
    payload: undefined,
  })
  const [saveResult, save] = useReplicaCommand({
    bound,
    mutation: WritePreference,
  })
  const [rebuildResult, rebuild] = useAtom(
    replicaAtoms.preferencesRebuild(account),
  )
  if (AsyncResult.isFailure(preferences)) {
    return (
      <PreferencesRecovery
        cause={preferences.cause}
        rebuildResult={rebuildResult}
        rebuild={rebuild}
      />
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
