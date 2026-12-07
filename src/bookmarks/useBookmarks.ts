import { useAtom, useAtomValue } from "@effect/atom-react"
import { useMemo } from "react"
import { replicaAtoms, type AccountKey } from "../sync/ReplicaRuntime.ts"
import {
  bookmarkStoreIdFor,
  ReadBookmarks,
  WriteBookmark,
} from "./Bookmarks.ts"

export function useBookmarks(account: AccountKey) {
  const graph = replicaAtoms.bookmarks(account)
  const spaceId = bookmarkStoreIdFor(account.userId)
  const rows = useAtomValue(graph.query(spaceId, ReadBookmarks)(undefined))
  const mutation = useMemo(
    () => graph.mutation(spaceId, WriteBookmark),
    [graph, spaceId],
  )
  const [writeResult, write] = useAtom(mutation)
  const [rebuildResult, rebuild] = useAtom(
    replicaAtoms.bookmarkRebuild(account),
  )
  return { rows, writeResult, write, rebuildResult, rebuild }
}
