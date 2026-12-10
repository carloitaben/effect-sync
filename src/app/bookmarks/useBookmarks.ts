import { useAtom } from "@effect/atom-react"
import { ReadBookmarks, WriteBookmark } from "../../bookmarks/Bookmarks.ts"
import {
  useReplicaCommand,
  useReplicaQuery,
} from "../../replication/ReplicaReact.ts"
import { type AccountKey, replicaAtoms } from "../AppRuntime.ts"

export function useBookmarks(account: AccountKey) {
  const bound = replicaAtoms.bookmarks(account)
  const rows = useReplicaQuery({
    bound,
    query: ReadBookmarks,
    payload: undefined,
  })
  const [writeResult, write] = useReplicaCommand({
    bound,
    mutation: WriteBookmark,
  })
  const [rebuildResult, rebuild] = useAtom(
    replicaAtoms.bookmarkRebuild(account),
  )
  return { rows, writeResult, write, rebuildResult, rebuild }
}
