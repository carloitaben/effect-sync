import * as Y from "yjs"

/** Origin for edits typed into this textarea (captured by the bridge and written to the log). */
const LOCAL_INPUT = Symbol.for("textareaBinding/input")

/**
 * Minimal incremental binding between a <textarea> and a Y.Text.
 *
 * - Local input: diff old vs new value by common prefix/suffix, and apply only the
 *   changed middle as delete + insert. Never replaces the whole text.
 * - Remote change: re-render the value and restore the caret via Y.RelativePosition,
 *   so it stays next to the same characters even when text is inserted before it.
 *
 * Returns an unbind function.
 */
export const bindTextarea = (
  textarea: HTMLTextAreaElement,
  ytext: Y.Text,
): (() => void) => {
  const doc = ytext.doc!
  let value = ytext.toString()
  textarea.value = value

  let selection:
    | { start: Y.RelativePosition; end: Y.RelativePosition }
    | undefined
  const saveSelection = () => {
    selection = {
      start: Y.createRelativePositionFromTypeIndex(
        ytext,
        textarea.selectionStart,
      ),
      end: Y.createRelativePositionFromTypeIndex(ytext, textarea.selectionEnd),
    }
  }

  const onInput = () => {
    const next = textarea.value
    let start = 0
    while (
      start < value.length &&
      start < next.length &&
      value[start] === next[start]
    )
      start++
    let endOld = value.length
    let endNew = next.length
    while (
      endOld > start &&
      endNew > start &&
      value[endOld - 1] === next[endNew - 1]
    ) {
      endOld--
      endNew--
    }
    doc.transact(() => {
      if (endOld > start) ytext.delete(start, endOld - start)
      if (endNew > start) ytext.insert(start, next.slice(start, endNew))
    }, LOCAL_INPUT)
    value = next
    saveSelection()
  }

  const onRemote = (_event: Y.YTextEvent, transaction: Y.Transaction) => {
    if (transaction.origin === LOCAL_INPUT) return
    const focused = document.activeElement === textarea
    if (focused && selection === undefined) saveSelection()
    value = ytext.toString()
    textarea.value = value
    if (focused && selection !== undefined) {
      const start = Y.createAbsolutePositionFromRelativePosition(
        selection.start,
        doc,
      )
      const end = Y.createAbsolutePositionFromRelativePosition(
        selection.end,
        doc,
      )
      if (start && end) textarea.setSelectionRange(start.index, end.index)
    }
  }

  textarea.addEventListener("input", onInput)
  textarea.addEventListener("select", saveSelection)
  textarea.addEventListener("keyup", saveSelection)
  textarea.addEventListener("click", saveSelection)
  ytext.observe(onRemote)
  return () => {
    textarea.removeEventListener("input", onInput)
    textarea.removeEventListener("select", saveSelection)
    textarea.removeEventListener("keyup", saveSelection)
    textarea.removeEventListener("click", saveSelection)
    ytext.unobserve(onRemote)
  }
}
