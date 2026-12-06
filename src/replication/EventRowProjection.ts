import type { IndexedDbVersion } from "@effect/platform-browser"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import * as SchemaAST from "effect/SchemaAST"
import {
  digestRows,
  ProjectionError,
  type NamespacedRows,
  type ProjectionDomain,
} from "./Projection.ts"

type RowOf<Fields extends Schema.Struct.Fields> = Schema.Struct<Fields>["Type"]

/**
 * One resolved row operation. Native Schema views erase the literal `_tag` of
 * the mapped patch/remove payloads, so the factory names the union it actually
 * resolves and writes instead of casting every push.
 */
type PreparedOp<
  Fields extends Schema.Struct.Fields,
  Key extends keyof Fields & string,
  KeySchema extends Schema.Constraint,
> =
  | { readonly _tag: "set"; readonly row: RowOf<Fields> }
  | {
      readonly _tag: "patch"
      readonly key: Schema.Schema.Type<KeySchema>
      readonly fields: Schema.Struct<EventRow.PatchFields<Fields, Key>>["Type"]
    }
  | { readonly _tag: "remove"; readonly key: Schema.Schema.Type<KeySchema> }

/**
 * Only a single field whose own schema is the native key is supported. A
 * declared/derived or multi-field key keeps a custom `ProjectionDomain`.
 */
export class EventRowProjectionConfigError extends Data.TaggedError(
  "EventRowProjectionConfigError",
)<{
  readonly table: string
  readonly keyFields: ReadonlyArray<string>
  readonly reason: "multiple-fields" | "declared-key" | "unknown-key"
}> {
  override readonly message =
    this.reason === "multiple-fields"
      ? `projection table ${this.table} requires a single key field, got ${this.keyFields.join(", ")}`
      : this.reason === "declared-key"
        ? `projection table ${this.table} does not support a declared/derived key; keep a custom ProjectionDomain`
        : `projection table ${this.table} has an unrecognized native key schema`
}

/** The payload key schema must be the row's own field schema for a scalar key. */
const scalarKeyAst = <
  Tag extends string,
  Fields extends Schema.Struct.Fields,
  Key extends keyof Fields & string,
  Error extends Schema.Top,
  KeySchema extends Schema.Constraint,
>(
  row: EventRow.EventRow<Tag, Fields, Key, Error, KeySchema>,
  key: Key,
): SchemaAST.AST | undefined => {
  const ast = row.payload.ast
  if (ast._tag !== "Union") return undefined
  for (const member of ast.types) {
    if (member._tag !== "Objects") continue
    const tag = member.propertySignatures.find(
      (signature) => signature.name === "_tag",
    )?.type
    if (tag?._tag !== "Literal" || tag.literal !== "remove") continue
    const keyAst = member.propertySignatures.find(
      (signature) => signature.name === "key",
    )?.type
    return keyAst === row.schema.fields[key]?.ast ? keyAst : undefined
  }
  return undefined
}

/**
 * The mechanical half of an EventRow-backed `ProjectionDomain`: native payload
 * decoding, EventRow conflict resolution, set/patch/remove against one
 * resource-namespaced row store, read, integrity, and reactivity keys.
 *
 * It owns no schema version, control store, lock, progress, or recovery logic,
 * and it never changes the Model/EventRow schemas. A custom domain keeps using
 * native `IndexedDbQueryBuilder` for business logic, declared/derived or
 * composite keys, or multiple tables; this factory is only for one row table
 * whose single key field's own schema is the native key.
 */
export const eventRowProjection =
  <Version extends IndexedDbVersion.AnyWithProps>() =>
  <
    Tag extends string,
    Fields extends Schema.Struct.Fields & { readonly namespace?: never },
    Key extends keyof Fields & string,
    Error extends Schema.Top,
    KeySchema extends Schema.Constraint,
    const Name extends string,
  >(options: {
    readonly table: NamespacedRows<Name, RowOf<Fields>, Key>
    readonly row: EventRow.EventRow<Tag, Fields, Key, Error, KeySchema>
    readonly schemaVersion: number
    /** Every persisted field that affects a row; order-free within a tuple. */
    readonly digest: (row: RowOf<Fields>) => ReadonlyArray<string | number>
  }): ProjectionDomain<
    Version,
    RowOf<Fields>,
    ReadonlyArray<PreparedOp<Fields, Key, KeySchema>>
  > => {
    if (options.row.keyFields.length !== 1)
      throw new EventRowProjectionConfigError({
        table: options.table.tableName,
        keyFields: options.row.keyFields,
        reason: "multiple-fields",
      })
    const key = options.row.keyFields[0]!
    const keyAst = scalarKeyAst(options.row, key)
    if (keyAst === undefined)
      throw new EventRowProjectionConfigError({
        table: options.table.tableName,
        keyFields: options.row.keyFields,
        reason:
          options.row.schema.fields[key]?.ast === undefined
            ? "unknown-key"
            : "declared-key",
      })
    type Payload = EventRow.Payload<Fields, Key, KeySchema>
    const decode = Schema.decodeUnknownEffect(
      SchemaBinary.toCodec(options.row.payload),
    )
    // A ProjectionDomain.prepare is environment-free. EventRow's static
    // DecodingServices exist only for schemas that need construction services;
    // this factory is for self-contained row schemas, so the requirement channel
    // is erased at this boundary.
    // oxlint-disable effecttsgo/unsafe-effect-type-assertion
    const decodePayload = (
      payload: Uint8Array,
    ): Effect.Effect<Payload, ProjectionError> =>
      Effect.mapError(
        decode(payload),
        (cause) => new ProjectionError({ operation: "apply", cause }),
      ) as Effect.Effect<Payload, ProjectionError>
    const nativeKey = (key: Schema.Schema.Type<KeySchema>): IDBValidKey =>
      // The row field's own value is the storage key. A declared/derived or
      // composite key is rejected above and keeps a custom ProjectionDomain.
      key as unknown as IDBValidKey

    return {
      schemaVersion: options.schemaVersion,
      stores: [options.table],
      isRelevant: (entry) => entry.event === options.row.tag,
      prepare: ({ storeId, entry, conflicts }) =>
        Effect.gen(function* () {
          const payload = yield* decodePayload(entry.payload)
          const decodedConflicts = yield* Effect.forEach(
            conflicts,
            (conflict) =>
              Effect.map(decodePayload(conflict.payload), (payload) => ({
                entry: conflict,
                payload,
              })),
          )
          const resolved: Array<PreparedOp<Fields, Key, KeySchema>> = []
          yield* EventRow.handler(options.row, {
            set: (row) =>
              Effect.sync(() => {
                resolved.push({ _tag: "set", row })
              }),
            patch: (key, fields) =>
              Effect.sync(() => {
                resolved.push({ _tag: "patch", key, fields })
              }),
            remove: (key) =>
              Effect.sync(() => {
                resolved.push({ _tag: "remove", key })
              }),
          })({ storeId, entry, payload, conflicts: decodedConflicts }).pipe(
            (effect) =>
              Effect.mapError(
                effect,
                (cause) => new ProjectionError({ operation: "apply", cause }),
              ) as Effect.Effect<void, ProjectionError>,
          )
          return resolved
        }),
      // oxlint-enable effecttsgo/unsafe-effect-type-assertion
      write: ({ qb, storeId, prepared }) =>
        Effect.gen(function* () {
          for (const op of prepared) {
            switch (op._tag) {
              case "set":
                yield* options.table.write(qb, storeId, op.row)
                break
              case "patch": {
                // Native patch semantics: update an existing row, ignore a missing one.
                const existing = yield* options.table.lookup(
                  qb,
                  storeId,
                  nativeKey(op.key),
                )
                if (existing === undefined) break
                yield* options.table.write(qb, storeId, {
                  ...existing,
                  ...op.fields,
                })
                break
              }
              case "remove":
                yield* options.table.remove(qb, storeId, nativeKey(op.key))
                break
            }
          }
        }).pipe(Effect.orDie),
      read: (qb, storeId) => options.table.read(qb, storeId),
      integrity: (qb, storeId) =>
        options.table.read(qb, storeId).pipe(
          Effect.mapBoth({
            onSuccess: (rows) => ({
              rowCount: rows.length,
              rowDigest: digestRows(rows.map(options.digest)),
            }),
            onFailure: (cause) =>
              new ProjectionError({ operation: "integrity", cause }),
          }),
        ),
      reactivityKeys: (entries) => ({
        [options.table.tableName]: entries.map((entry) => entry.primaryKey),
      }),
    }
  }
