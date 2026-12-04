import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { Event, EventGroup, EventLogMessage } from "effect/eventlog"
import * as Result from "effect/Result"
import * as Schema from "effect/Schema"
import * as SchemaIssue from "effect/SchemaIssue"

export interface ReplicaEntry {
  readonly event: string
  readonly primaryKey: string
  readonly payload: Uint8Array
}

export interface DecodedReplicaEntry<Events extends Event.Any = Event.Any> {
  readonly event: Event.TaggedPayload<Events>
  readonly primaryKey: string
  readonly payload: unknown
}

export interface ReplicaResource {
  readonly make: (
    key: string,
  ) => ReturnType<typeof EventLogMessage.StoreId.make>
  readonly keySchema: Schema.ConstraintDecoder<string, never>
  readonly parse: (storeId: string) => string | undefined
  readonly journalDatabase: (key: string) => string
}

export const prefixedStore = (name: string) => {
  const keySchema = Schema.NonEmptyString
  const decode = Schema.decodeUnknownOption(
    Schema.TemplateLiteralParser([`${name}:`, keySchema]),
  )
  return {
    keySchema,
    make: (key: string) => EventLogMessage.StoreId.make(`${name}:${key}`),
    parse: (storeId: string) => {
      const result = decode(storeId)
      return result._tag === "Some" ? result.value[1] : undefined
    },
    journalDatabase: (key: string) => `${name}-journal:${key}`,
  } satisfies ReplicaResource
}

const failReplicaDecode = (
  entry: ReplicaEntry,
): Effect.Effect<never, Schema.SchemaError> =>
  Effect.fail(
    new Schema.SchemaError(
      new SchemaIssue.InvalidType(Schema.String.ast, entry.event),
    ),
  )

const decodeNativeEvent = <Payload extends Schema.Constraint>(
  event: {
    readonly payload: Payload
    readonly primaryKey: (payload: Payload["Type"]) => string
  },
  payload: Uint8Array,
): Effect.Effect<
  { readonly primaryKey: string; readonly payload: unknown },
  Schema.SchemaError,
  Payload["DecodingServices"]
> =>
  Effect.map(
    Schema.decodeUnknownEffect(SchemaBinary.toCodec(event.payload))(payload),
    (decoded) => ({
      primaryKey: event.primaryKey(decoded),
      payload: decoded,
    }),
  )

const decodeEventGroupEntry = <Group extends EventGroup.AnyWithProps>(
  events: Group,
  entry: ReplicaEntry,
): Effect.Effect<
  DecodedReplicaEntry<EventGroup.Events<Group>>,
  Schema.SchemaError,
  EventGroup.ServicesServer<Group>
> => {
  if (!Object.hasOwn(events.events, entry.event))
    return failReplicaDecode(entry)
  const event = events.events[entry.event]
  if (event === undefined) return failReplicaDecode(entry)
  // EventGroup's string lookup exposes Event.Any here, erasing the payload's
  // decoding services. Even a generic Events lookup cannot prove they are
  // included in native Event.ServicesServer<Events>'s conditional type.
  // oxlint-disable effecttsgo/unsafe-effect-type-assertion, effecttsgo/any-unknown-in-error-context
  const decoded = decodeNativeEvent(event, entry.payload) as Effect.Effect<
    { readonly primaryKey: string; readonly payload: unknown },
    Schema.SchemaError,
    EventGroup.ServicesServer<Group>
  >
  // oxlint-enable effecttsgo/unsafe-effect-type-assertion, effecttsgo/any-unknown-in-error-context
  return decoded.pipe(
    Effect.map(
      // The record is keyed by the native event tag, but its type exposes
      // neither the key-to-event mapping nor the matching decoded payload.
      (value) =>
        ({
          ...value,
          event: { _tag: entry.event, payload: value.payload },
        }) as DecodedReplicaEntry<EventGroup.Events<Group>>,
    ),
  )
}

/**
 * Stable, domain-free metadata shared by a replica's server and client definition.
 * The event group remains the source of truth for event tags, payload schemas,
 * service requirements, and native key derivation.
 */
export interface ReplicaDescriptor<Group extends EventGroup.AnyWithProps> {
  readonly events: Group
  readonly decodeEntry: (
    entry: ReplicaEntry,
  ) => Effect.Effect<
    DecodedReplicaEntry<EventGroup.Events<Group>>,
    Schema.SchemaError,
    EventGroup.ServicesServer<Group>
  >
  readonly resource: ReplicaResource
  readonly validateEntry: (
    entry: ReplicaEntry,
    resourceKey: string,
  ) => Effect.Effect<boolean, never, EventGroup.ServicesServer<Group>>
}

export const make = <Group extends EventGroup.AnyWithProps>(options: {
  readonly store: {
    readonly make: (
      key: string,
    ) => ReturnType<typeof EventLogMessage.StoreId.make>
    readonly parse: (storeId: string) => string | undefined
    readonly journalDatabase: (key: string) => string
    readonly keySchema: Schema.ConstraintDecoder<string, never>
  }
  readonly events: Group
  /** Additional domain membership checks after decoding and native key derivation. */
  readonly validateEntry?: (input: {
    readonly entry: ReplicaEntry
    readonly event: Event.TaggedPayload<EventGroup.Events<Group>>
    readonly resourceKey: string
  }) => boolean
}): ReplicaDescriptor<Group> => {
  const parseKey = Schema.decodeUnknownOption(options.store.keySchema)
  const makeKey = Schema.decodeUnknownSync(options.store.keySchema)
  return Object.freeze({
    events: options.events,
    decodeEntry: (
      entry: ReplicaEntry,
    ): Effect.Effect<
      DecodedReplicaEntry<EventGroup.Events<Group>>,
      Schema.SchemaError,
      EventGroup.ServicesServer<Group>
    > => decodeEventGroupEntry(options.events, entry),
    resource: Object.freeze({
      keySchema: options.store.keySchema,
      make: (key: string) => options.store.make(makeKey(key)),
      parse: (storeId: string) => {
        const key = options.store.parse(storeId)
        if (key === undefined) return undefined
        const parsed = parseKey(key)
        return parsed._tag === "Some" ? parsed.value : undefined
      },
      journalDatabase: options.store.journalDatabase,
    }),
    validateEntry: (
      entry: ReplicaEntry,
      resourceKey: string,
    ): Effect.Effect<boolean, never, EventGroup.ServicesServer<Group>> => {
      if (!Object.hasOwn(options.events.events, entry.event))
        return Effect.succeed(false)
      return Effect.map(
        Effect.result(decodeEventGroupEntry(options.events, entry)),
        (result) =>
          Result.isSuccess(result) &&
          result.success.primaryKey === entry.primaryKey &&
          (options.validateEntry?.({
            entry,
            event: result.success.event,
            resourceKey,
          }) ??
            true),
      )
    },
  })
}
