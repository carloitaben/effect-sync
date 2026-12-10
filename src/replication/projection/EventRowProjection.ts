import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventRow } from "effect/eventlog"
import type { EventJournal, EventLogMessage } from "effect/eventlog"
import * as Option from "effect/Option"
import * as Schema from "effect/Schema"
import * as SchemaAST from "effect/SchemaAST"
import {
  ProjectionError,
  type ProjectionRowOp,
} from "./ProjectionMaterializer.ts"

/** A row stored under one bound resource namespace. */
export type ProjectionRow<Fields extends Schema.Struct.Fields> =
  Schema.Struct<Fields>["Type"] & { readonly namespace: string }

export type EventRowDecodingServices<
  Fields extends Schema.Struct.Fields,
  Key extends keyof Fields & string,
  KeySchema extends Schema.Constraint,
> = EventRow.PayloadSchema<Fields, Key, KeySchema>["DecodingServices"]

export type ProjectionConfigReason =
  | "reserved-namespace"
  | "missing-namespace"
  | "namespace-not-string"
  | "key-path"
  | "index"
  | "auto-increment"
  | "key-field"
  | "key-field-type"
  | "row-fields"
  | "multiple-fields"
  | "declared-key"
  | "non-string-key"
  | "not-in-version"
  | "reserved-table"

/** A row or table declaration cannot be used by the generic projection factory. */
export class ProjectionConfigError extends Data.TaggedError(
  "ProjectionConfigError",
)<{
  readonly table: string
  readonly reason: ProjectionConfigReason
  readonly detail?: string | undefined
}> {
  override readonly message = messageOf(this.reason, this.table, this.detail)
}

const messageOf = (
  reason: ProjectionConfigReason,
  table: string,
  detail: string | undefined,
): string => {
  switch (reason) {
    case "reserved-namespace":
      return `projection row ${table} declares the reserved field "namespace"`
    case "missing-namespace":
      return `projection table ${table} does not declare the namespace field`
    case "namespace-not-string":
      return `projection table ${table} must store the namespace as an identity-encoded string`
    case "key-path":
      return `projection table ${table} must use ["namespace", key] as its key path${detail === undefined ? "" : `, got ${detail}`}`
    case "index":
      return `projection table ${table} must declare a byNamespace index on the namespace field`
    case "auto-increment":
      return `projection table ${table} cannot use an auto-increment key`
    case "key-field":
      return `projection table ${table} has no usable key field${detail === undefined ? "" : `, got ${detail}`}`
    case "key-field-type":
      return `projection table ${table} must store its ${detail ?? ""} key as an identity-encoded string; write a numeric or transformed key to an explicit string column`
    case "row-fields":
      return `projection table ${table} fields do not match the EventRow row${detail === undefined ? "" : `: ${detail}`}`
    case "multiple-fields":
      return `projection table ${table} requires a single key field, got ${detail ?? ""}`
    case "declared-key":
      return `projection table ${table} does not support a declared/derived key; use Projection.make with an explicit string row key`
    case "non-string-key":
      return `projection row ${table} key must be an identity-encoded string; write a numeric or transformed key to an explicit string row field with Projection.make`
    case "not-in-version":
      return `projection table ${table} is not the table its native version declares`
    case "reserved-table":
      return `projection table ${table} is a reserved control table, not a resource table`
  }
}

const patchKeyAst = (payload: Schema.Top): SchemaAST.AST | undefined => {
  const ast = payload.ast
  if (ast._tag !== "Union") return undefined
  for (const member of ast.types) {
    if (member._tag !== "Objects") continue
    const tag = member.propertySignatures.find(
      (signature) => signature.name === "_tag",
    )?.type
    if (tag?._tag !== "Literal" || tag.literal !== "patch") continue
    return member.propertySignatures.find(
      (signature) => signature.name === "key",
    )?.type
  }
  return undefined
}

/**
 * A storage key or namespace must be an identity-encoded string: the value that
 * is written is the value that is read back. A transformed schema (including a
 * transformed union) would store one value and look up another, and a numeric
 * key would be written as a number but looked up as a string.
 *
 * Every node is checked for its own `encoding` first, then only `String`,
 * string `Literal`, `TemplateLiteral`, and unions of those are admitted. The
 * preference `Literals` key union stays valid.
 */
export const isIdentityStringAst = (ast: SchemaAST.AST): boolean => {
  if (ast.encoding !== undefined) return false
  switch (ast._tag) {
    case "String":
    case "TemplateLiteral":
      return true
    case "Literal":
      return typeof ast.literal === "string"
    case "Union":
      return ast.types.every(isIdentityStringAst)
    default:
      return false
  }
}

/** One resolved row operation produced by the native EventRow resolver. */
export interface EventRowResolver<Fields extends Schema.Struct.Fields, R> {
  readonly keyField: keyof Fields & string
  readonly isRelevant: (entry: EventJournal.Entry) => boolean
  readonly keyOf: (row: ProjectionRow<Fields>) => string
  readonly parseKey: (key: string) => string | undefined
  readonly prepare: (options: {
    readonly storeId: EventLogMessage.StoreId
    readonly entry: EventJournal.Entry
    readonly conflicts: ReadonlyArray<EventJournal.Entry>
  }) => Effect.Effect<
    ReadonlyArray<ProjectionRowOp<ProjectionRow<Fields>>>,
    ProjectionError,
    R
  >
}

/**
 * Decode and resolve one native EventRow event into namespaced row operations.
 *
 * `EventRow.handler` re-decodes the stored entry itself with `Effect.orDie`, so
 * the entry and every conflict are decoded first. That keeps a malformed
 * payload a typed `ProjectionError` instead of a defect. The handler remains
 * the only conflict resolver; this adapter adds only the row namespace and
 * storage key.
 */
export const eventRowResolver = <
  Tag extends string,
  Fields extends Schema.Struct.Fields & { readonly namespace?: never },
  Key extends keyof Fields & string,
  Error extends Schema.Top,
  KeySchema extends Schema.Constraint,
>(
  row: EventRow.EventRow<Tag, Fields, Key, Error, KeySchema>,
): EventRowResolver<
  Fields,
  EventRowDecodingServices<Fields, Key, KeySchema>
> => {
  if ("namespace" in row.schema.fields)
    throw new ProjectionConfigError({
      table: row.tag,
      reason: "reserved-namespace",
    })
  if (row.keyFields.length !== 1)
    throw new ProjectionConfigError({
      table: row.tag,
      reason: "multiple-fields",
      detail: row.keyFields.join(", "),
    })
  const key = row.keyFields[0]
  if (key === undefined || row.schema.fields[key] === undefined)
    throw new ProjectionConfigError({
      table: row.tag,
      reason: "key-field",
    })
  const keyAst = patchKeyAst(row.payload)
  if (keyAst === undefined)
    throw new ProjectionConfigError({
      table: row.tag,
      reason: "key-field",
      detail: key,
    })
  if (keyAst._tag === "Objects")
    throw new ProjectionConfigError({
      table: row.tag,
      reason: "declared-key",
    })
  if (!isIdentityStringAst(keyAst))
    throw new ProjectionConfigError({
      table: row.tag,
      reason: "non-string-key",
    })

  const decodePayload = Schema.decodeUnknownEffect(
    SchemaBinary.toCodec(row.payload),
  )
  const decode = (payload: Uint8Array) =>
    decodePayload(payload).pipe(
      Effect.mapError(
        (cause) => new ProjectionError({ operation: "prepare", cause }),
      ),
    )
  // The key schema is validated as a plain string schema above, so it needs no
  // decoding services even though the generic EventRow field type cannot say so.
  const decodeKey = Schema.decodeUnknownOption(
    row.schema.fields[key] as unknown as Schema.ConstraintDecoder<unknown>,
  )
  const parseKey = (value: string) => {
    const decoded = decodeKey(value)
    return Option.isNone(decoded) ? undefined : String(decoded.value)
  }
  const keyOf = (value: ProjectionRow<Fields>) =>
    String((value as Record<string, unknown>)[key])

  return {
    keyField: key,
    isRelevant: (entry) => entry.event === row.tag,
    keyOf,
    parseKey,
    prepare: ({ storeId, entry, conflicts }) =>
      Effect.gen(function* () {
        const namespace = String(storeId)
        const payload = yield* decode(entry.payload)
        const decodedConflicts = yield* Effect.forEach(conflicts, (conflict) =>
          Effect.map(decode(conflict.payload), (payload) => ({
            entry: conflict,
            payload,
          })),
        )
        const ops: Array<ProjectionRowOp<ProjectionRow<Fields>>> = []
        let keyMismatch = false
        yield* EventRow.handler(row, {
          set: (row, nativeKey) =>
            Effect.sync(() => {
              if (
                String(nativeKey) !==
                String((row as Record<string, unknown>)[key])
              )
                keyMismatch = true
              ops.push({
                _tag: "set",
                row: { namespace, ...row },
              })
            }),
          patch: (key, fields) =>
            Effect.sync(() => {
              ops.push({
                _tag: "patch",
                key: String(key),
                fields: fields as Partial<ProjectionRow<Fields>>,
              })
            }),
          remove: (key) =>
            Effect.sync(() => {
              ops.push({ _tag: "remove", key: String(key) })
            }),
        })({
          storeId,
          entry,
          payload,
          conflicts: decodedConflicts,
        }).pipe(
          Effect.mapError(
            (cause) => new ProjectionError({ operation: "prepare", cause }),
          ),
        )
        if (keyMismatch)
          return yield* new ProjectionError({
            operation: "prepare",
            cause: new Error(
              `EventRow ${row.tag} primary key disagreed with its ${key} field`,
            ),
          })
        return ops
      }),
  }
}
