import { useAtom } from "@effect/atom-react"
import * as Cause from "effect/Cause"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import { useMemo } from "react"
import {
  describeCause,
  type AccountKey,
  replicaAtoms,
} from "../app/AppRuntime.ts"
import {
  ReadPreferences,
  WritePreference,
  type UserPreferenceSetting,
  UserPreferenceAssignment,
} from "../preferences/Preferences.ts"
import { SessionError } from "../replication/projection/ProjectionReadError.ts"
import { ProjectionRepairRequired } from "../replication/projection/ProjectionMaterializer.ts"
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

type Recovery =
  | { readonly _tag: "Reload"; readonly guidance: string }
  /** Known out-of-date derived rows; rebuild is the specific repair. */
  | { readonly _tag: "Rebuild"; readonly guidance: string }
  /** A read/storage fault; the rows may be damaged but are not known stale. */
  | { readonly _tag: "Storage"; readonly guidance: string }

const reload = (guidance: string): Recovery => ({ _tag: "Reload", guidance })

/**
 * Terminal owner states need a reload, not a rebuild. A stale derived
 * assignment row set can be rebuilt from the durable journal, offline and
 * without touching history or pending uploads.
 */
const classify = (cause: Cause.Cause<unknown>): Recovery => {
  const error = Cause.squash(cause)
  if (error instanceof SessionError) {
    switch (error.session._tag) {
      case "ReloadRequired":
        return error.session.reason._tag === "Blocked"
          ? reload(
              "Another tab is blocking saved settings. Close the other tabs and reload the page.",
            )
          : reload(
              "Saved settings were created by a newer version of this app. Reload after updating the app.",
            )
      case "Released":
        return reload(
          "Saved settings were closed. Reload the page to continue.",
        )
      case "Failed":
        return reload(
          "Saved settings could not be opened in this tab. Reload the page to continue.",
        )
      default:
        return reload("Reload the page to reopen saved settings.")
    }
  }
  if (
    error instanceof ProjectionRepairRequired &&
    error.reason === "schema-newer"
  )
    return reload(
      "Saved settings were created by a newer version of this app. Reload after updating the app.",
    )
  if (error instanceof ProjectionRepairRequired)
    return {
      _tag: "Rebuild",
      guidance:
        "Saved settings are out of date with the local journal. Rebuilding only the saved-setting rows from the durable journal is safe offline; history and pending uploads are kept.",
    }
  return {
    _tag: "Storage",
    guidance:
      "Saved settings could not be read from local storage. Reload the page to retry, or rebuild only the saved-setting rows from the durable journal (the journal is left untouched; rebuild needs the journal to be readable).",
  }
}

function PreferencesRecovery(props: {
  cause: Cause.Cause<unknown>
  rebuildResult: AsyncResult.AsyncResult<void, unknown>
  rebuild: () => void
}) {
  const recovery = useMemo(() => {
    if (AsyncResult.isFailure(props.rebuildResult)) {
      const afterRebuild = classify(props.rebuildResult.cause)
      if (afterRebuild._tag === "Reload") return afterRebuild
    }
    return classify(props.cause)
  }, [props.cause, props.rebuildResult])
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
      <p>{recovery.guidance}</p>
      {recovery._tag === "Reload" ? (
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
