import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"

/**
 * Native EventRow handler for journal-only replicas. EventRow still decodes
 * and resolves operations; accepted operations intentionally have no projection.
 */
export const journalOnlyHandler = <
  Tag extends string,
  Fields extends Schema.Struct.Fields,
  Key extends keyof Fields & string,
  Error extends Schema.Top,
  KeySchema extends Schema.Constraint,
>(
  row: EventRow.EventRow<Tag, Fields, Key, Error, KeySchema>,
) =>
  EventRow.handler(row, {
    set: () => Effect.void,
    patch: () => Effect.void,
    remove: () => Effect.void,
  })

export interface RowProjectionView<Row, Key> {
  readonly get: (key: Key) => Effect.Effect<Row | undefined>
  readonly all: Effect.Effect<ReadonlyArray<Row>>
  readonly changes: Stream.Stream<ReadonlyArray<Row>>
}

export interface RowProjection<Row, Key> extends RowProjectionView<Row, Key> {
  readonly ref: SubscriptionRef.SubscriptionRef<ReadonlyMap<Key, Row>>
  readonly view: RowProjectionView<Row, Key>
  readonly set: (row: Row) => Effect.Effect<void>
  readonly patch: (key: Key, fields: Partial<Row>) => Effect.Effect<void>
  readonly remove: (key: Key) => Effect.Effect<void>
}

/**
 * In-memory projection for keyed EventRow data. The row descriptor remains the
 * source of truth for event/key types; this adapter owns only projection rules.
 */
export const makeMapProjection = <Row, Key>(
  keyOf: (row: Row) => Key,
): Effect.Effect<RowProjection<Row, Key>> =>
  Effect.gen(function* () {
    const ref = yield* SubscriptionRef.make<ReadonlyMap<Key, Row>>(new Map())

    const view: RowProjectionView<Row, Key> = {
      get: (key) =>
        Effect.map(SubscriptionRef.get(ref), (rows) => rows.get(key)),
      all: Effect.map(SubscriptionRef.get(ref), (rows) => [...rows.values()]),
      changes: Stream.map(SubscriptionRef.changes(ref), (rows) => [
        ...rows.values(),
      ]),
    }

    return {
      ref,
      view,
      ...view,
      set: (row: Row) =>
        SubscriptionRef.update(ref, (rows) =>
          new Map(rows).set(keyOf(row), row),
        ),
      patch: (key: Key, fields: Partial<Row>) =>
        SubscriptionRef.update(ref, (rows) => {
          const row = rows.get(key)
          return row === undefined
            ? rows
            : new Map(rows).set(key, { ...row, ...fields })
        }),
      remove: (key: Key) =>
        SubscriptionRef.update(ref, (rows) => {
          if (!rows.has(key)) return rows
          const next = new Map(rows)
          next.delete(key)
          return next
        }),
    }
  })
