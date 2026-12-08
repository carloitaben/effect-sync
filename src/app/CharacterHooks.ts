import { useAtomSet, useAtomSuspense, useAtomValue } from "@effect/atom-react"
import * as Option from "effect/Option"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import type * as Atom from "effect/reactivity/Atom"
import { use, useEffect } from "react"
import { browser } from "react-dom"
import type { PermissionStatus } from "../auth/PermissionStatus.ts"
import type { CharacterRuntime } from "../character/CharacterRuntime.ts"
import * as DirectoryRuntime from "../directory/Runtime.ts"
import {
  describeCause,
  replicaAtoms,
  replicaKey,
  type ReplicaKey,
} from "./AppRuntime.ts"

export type ReplicaResult =
  | {
      readonly _tag: "Ready"
      readonly replica: CharacterRuntime & {
        readonly editorAccess: Atom.Atom<
          Option.Option<DirectoryRuntime.ResolvedEditorAccess>
        >
      }
      readonly permission: PermissionStatus
      readonly accessAllowed: boolean
    }
  | { readonly _tag: "Failed"; readonly error: string }

/**
 * Reads the character replica atom owned by the current account registry. A
 * fresh registry starts in `Initial`; it can never observe a previous
 * account's successful replica or a previous character's mutation.
 */
export const useReplica = (
  key: ReplicaKey,
  authority: DirectoryRuntime.EditorAuthority,
): ReplicaResult => {
  use(browser("The character replica is initialized in the browser."))
  const rawKey = replicaKey(key)
  const setAuthority = useAtomSet(replicaAtoms.editorAuthority(rawKey))
  useEffect(() => {
    setAuthority(Option.some(authority))
  }, [authority.permission, authority.sessionExpired, setAuthority])
  const result = useAtomSuspense(replicaAtoms.characterReplica(rawKey), {
    includeFailure: true,
  })
  const effective = useAtomValue(replicaAtoms.editorAccess(rawKey))
  if (AsyncResult.isSuccess(result)) {
    return {
      _tag: "Ready",
      replica: result.value,
      permission: Option.isSome(effective)
        ? effective.value.permission
        : authority.permission,
      accessAllowed: Option.isSome(effective)
        ? effective.value.accessAllowed
        : !authority.sessionExpired && authority.permission._tag !== "NoAccess",
    }
  }
  return { _tag: "Failed", error: describeCause(result.cause) }
}

/** Reads the character replica's native async state without suspending or activating it during SSR. */
export const useReplicaState = (key: ReplicaKey) =>
  useAtomValue(replicaAtoms.characterReplica(replicaKey(key)))
