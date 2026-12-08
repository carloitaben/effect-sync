import {
  IndexedDbQueryBuilder,
  IndexedDbTable,
  type IndexedDbVersion,
} from "@effect/platform-browser"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import type { EventJournal, EventLogMessage } from "effect/eventlog"
import type * as Schema from "effect/Schema"
import type * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import type { ProjectionDatabaseService } from "../browser/AccountProjection.ts"
import type { ReplicaPlatform } from "../ReplicaPlatform.ts"
import {
  ProjectionConfigError,
  eventRowResolver,
  isIdentityStringAst,
  type EventRowDecodingServices,
  type ProjectionRow,
} from "./EventRowProjection.ts"
import {
  ProjectionError,
  makeProjectionMaterializer,
  type MaterializationResult,
  type ProjectionDomain,
  type ProjectionRowOp,
} from "./ProjectionMaterializer.ts"
import {
  makeProjectionRuntime,
  type ProjectionRuntimeFailure,
  type ProjectionRuntimeShape,
} from "./ProjectionRuntime.ts"
import {
  ProjectionControlTables,
  ProjectionControls,
  ProjectionMetaTable,
  ProjectionProgressTable,
  type ProjectionControlNames,
  type ProjectionControlTable,
} from "./ProjectionSchema.ts"

export { ProjectionConfigError } from "./EventRowProjection.ts"
/** Compose a feature's native version from its own table and the controls. */
export { projectionVersion as version } from "./ProjectionSchema.ts"
export { ProjectionError } from "./ProjectionMaterializer.ts"
export type {
  EventRowDecodingServices,
  ProjectionConfigReason,
  ProjectionRow,
} from "./EventRowProjection.ts"
export type {
  ProjectionDomain,
  ProjectionRowOp,
} from "./ProjectionMaterializer.ts"

type TablesOf<Version extends IndexedDbVersion.AnyWithProps> =
  IndexedDbVersion.Tables<Version>

/**
 * A table of this native version that a projection factory can target: a
 * namespaced `["namespace", key]` key path, a `byNamespace` index, no
 * auto-increment, and an environment-free storage schema. The factory never
 * derives storage from the row schema; it only accepts a table the version
 * already declares.
 */
export type ProjectionTable<Version extends IndexedDbVersion.AnyWithProps> =
  Exclude<
    Extract<
      TablesOf<Version>,
      {
        readonly keyPath: readonly ["namespace", string]
        readonly indexes: { readonly byNamespace: "namespace" }
        readonly autoIncrement: false
        readonly tableSchema: {
          readonly DecodingServices: never
          readonly EncodingServices: never
        }
      }
    >,
    ProjectionControlTable
  >

/** The decoded native row of one projection table. */
type RowOf<Table extends IndexedDbTable.AnyWithProps> =
  Table["tableSchema"]["Type"]

/**
 * The table the version itself declares under this table's name. A
 * structurally different lookalike resolves to `never`, so it cannot be passed
 * even with the same name; an identical duplicate can only be told apart by the
 * construction-time identity check.
 */
type ExactTable<
  Version extends IndexedDbVersion.AnyWithProps,
  Table extends ProjectionTable<Version>,
> =
  Table extends IndexedDbVersion.TableWithName<Version, Table["tableName"]>
    ? IndexedDbVersion.TableWithName<Version, Table["tableName"]> extends Table
      ? unknown
      : never
    : never

/**
 * The declared row and the native decoded row must be the same shape, so a
 * storage read is exactly the declared row and an upsert never stores a value
 * the native row would decode differently.
 */
type RowAgreement<NativeRow, Row> = [NativeRow] extends [Row]
  ? [Row] extends [NativeRow]
    ? unknown
    : never
  : never

/**
 * The explicit table remains the single source of native key, index, and
 * namespace truth. The factory never rewrites it.
 */
const fieldsOf = (table: IndexedDbTable.AnyWithProps): Schema.Struct.Fields => {
  const schema = table.tableSchema as Schema.Top & {
    readonly fields?: Schema.Struct.Fields
  }
  if (schema.fields === undefined)
    throw new ProjectionConfigError({
      table: table.tableName,
      reason: "missing-namespace",
    })
  return schema.fields
}

/**
 * Validate the explicit native table declaration against the version that owns
 * it and, for an EventRow projection, against the row it will store. The table
 * must be the exact value the version declares under its name: a lookalike with
 * the same name would be queried under the version's table while writes were
 * typed by the lookalike.
 */
const validateTable = (
  version: IndexedDbVersion.AnyWithProps,
  table: IndexedDbTable.AnyWithProps,
  expectedFields?: ReadonlyArray<string>,
  rowKeyField?: string,
): void => {
  if (
    ProjectionControlTables.some(
      (control) => control.tableName === table.tableName,
    )
  )
    throw new ProjectionConfigError({
      table: table.tableName,
      reason: "reserved-table",
    })
  if (version.tables.get(table.tableName) !== table)
    throw new ProjectionConfigError({
      table: table.tableName,
      reason: "not-in-version",
    })
  const fields = fieldsOf(table)
  const namespace = fields.namespace
  if (namespace === undefined)
    throw new ProjectionConfigError({
      table: table.tableName,
      reason: "missing-namespace",
    })
  if (!isIdentityStringAst(namespace.ast))
    throw new ProjectionConfigError({
      table: table.tableName,
      reason: "namespace-not-string",
    })
  if (table.autoIncrement !== false)
    throw new ProjectionConfigError({
      table: table.tableName,
      reason: "auto-increment",
    })
  const keyPath = table.keyPath
  const keyField =
    Array.isArray(keyPath) &&
    keyPath.length === 2 &&
    keyPath[0] === "namespace" &&
    typeof keyPath[1] === "string"
      ? keyPath[1]
      : undefined
  const keyFieldSchema = keyField === undefined ? undefined : fields[keyField]
  if (
    keyField === undefined ||
    keyFieldSchema === undefined ||
    (rowKeyField !== undefined && keyField !== rowKeyField)
  )
    throw new ProjectionConfigError({
      table: table.tableName,
      reason: "key-path",
      detail: JSON.stringify(keyPath),
    })
  // The physical key is read back by string, so a numeric or transformed key
  // would silently miss; the stored value must be the looked-up value.
  if (!isIdentityStringAst(keyFieldSchema.ast))
    throw new ProjectionConfigError({
      table: table.tableName,
      reason: "key-field-type",
      detail: keyField,
    })
  const indexes = table.indexes
  if (
    indexes === null ||
    typeof indexes !== "object" ||
    indexes.byNamespace !== "namespace"
  )
    throw new ProjectionConfigError({
      table: table.tableName,
      reason: "index",
    })
  if (expectedFields !== undefined) {
    const actual = Object.keys(fields)
    const expected = new Set(["namespace", ...expectedFields])
    const missing = [...expected].filter((name) => !actual.includes(name))
    const extra = actual.filter((name) => !expected.has(name))
    if (missing.length > 0 || extra.length > 0)
      throw new ProjectionConfigError({
        table: table.tableName,
        reason: "row-fields",
        detail: [
          missing.length > 0 ? `missing ${missing.join(", ")}` : undefined,
          extra.length > 0 ? `extra ${extra.join(", ")}` : undefined,
        ]
          .filter((part) => part !== undefined)
          .join("; "),
      })
  }
}

type ProjectionStorage<
  Version extends IndexedDbVersion.AnyWithProps,
  Row,
> = Pick<
  ProjectionDomain<Version, Row>,
  "readRows" | "readRow" | "clearRows" | "writeRows"
>

/**
 * The factory accepts only tables whose storage schema needs no decoding or
 * encoding services. A generic native table cannot resolve its schema-derived
 * index and key types, so the storage view names the namespaced key path and
 * `byNamespace` index the factory validated and pins the service channels to
 * `never`. Its decoded row is the native row type it is given, so reads are
 * typed by the actual table and writes are only asserted into the native
 * insert shape.
 */
type StorageView<Name extends string, Row> = IndexedDbTable.IndexedDbTable<
  Name,
  Schema.Top & {
    readonly Type: Row
    /**
     * Only the validated compound key is named; it is a typing skeleton for the
     * native key path and index, never a stored or returned row.
     */
    readonly Encoded: {
      readonly namespace: string
      readonly key: string
    }
    readonly DecodingServices: never
    readonly EncodingServices: never
    readonly fields: Schema.Struct.Fields
  },
  { readonly byNamespace: "namespace" },
  readonly ["namespace", "key"],
  false
>

/**
 * The definition identity a provided projection service must match. `Name` is
 * the native table literal, so two projections can never share a service key
 * while differing only by row type resolution.
 */
export interface ProjectionContract<Name extends string = string> {
  readonly table: Name
  readonly schemaVersion: number
}

/**
 * A provided projection service did not come from this exact definition. Two
 * declarations can only share the projection service key (the table name) when
 * they also share this contract; a same-name differently-typed provider is
 * rejected rather than silently served.
 */
export class ProjectionProviderMismatch extends Data.TaggedError(
  "ProjectionProviderMismatch",
)<{
  readonly table: string
}> {
  override readonly message = `projection ${this.table} was provided by a different projection definition`
}

/**
 * The typed service a feature owns once a persistent replica provides it. The
 * service key is the native table literal `Name`, not just the row type, so a
 * provider for another table cannot statically close this declaration.
 */
export interface ProjectionService<
  Name extends string,
  Row,
> extends ProjectionRuntimeShape<Row> {
  readonly contract: ProjectionContract<Name>
}

/** What a persistent replica supplies to build one feature's projection. */
export interface ProjectionBuildOptions {
  readonly database: ProjectionDatabaseService
  readonly platform: ReplicaPlatform
  readonly journalDatabase: string
  readonly storeId: EventLogMessage.StoreId
  readonly binding: {
    readonly parse: (storeId: string) => string | undefined
    readonly resourceKey: string
  }
}

/**
 * A settled projection declaration. It keeps the low-level native domain it
 * validated (row, key, version, storage) and owns the ordinary consumption
 * surface: a typed service, apply-first `all`, `persisted`, coarse `changes`,
 * and explicit `rebuild`. Ordinary handlers use this surface; they never import
 * the materializer or runtime.
 */
export interface ProjectionDefinition<
  Version extends IndexedDbVersion.AnyWithProps,
  Name extends string,
  Row,
  R = never,
> extends ProjectionDomain<Version, Row, R> {
  /**
   * The provider key. Provisioning only; feature code reads the validated
   * `get` or the ordinary accessors instead of taking the raw runtime.
   *
   * @internal
   */
  readonly service: Context.Service<
    ProjectionService<Name, Row>,
    ProjectionService<Name, Row>
  >
  /** The validated runtime for this exact definition. */
  readonly get: Effect.Effect<
    ProjectionService<Name, Row>,
    ProjectionProviderMismatch,
    ProjectionService<Name, Row>
  >
  readonly all: Effect.Effect<
    ReadonlyArray<Row>,
    ProjectionRuntimeFailure | ProjectionProviderMismatch,
    ProjectionService<Name, Row>
  >
  readonly persisted: Effect.Effect<
    ReadonlyArray<Row>,
    ProjectionRuntimeFailure | ProjectionProviderMismatch,
    ProjectionService<Name, Row>
  >
  readonly changes: Stream.Stream<
    void,
    ProjectionProviderMismatch,
    ProjectionService<Name, Row>
  >
  readonly rebuild: Effect.Effect<
    MaterializationResult,
    ProjectionRuntimeFailure | ProjectionProviderMismatch,
    ProjectionService<Name, Row>
  >
  /** Build the feature service for one persistent replica. */
  readonly build: (
    options: ProjectionBuildOptions,
  ) => Effect.Effect<
    ProjectionService<Name, Row>,
    ProjectionRuntimeFailure,
    Scope.Scope | R
  >
}

/** The control-table names of a version that actually declares them. */
const controlsOf = <Version extends IndexedDbVersion.AnyWithProps>(
  version: Version,
): ProjectionControlNames<Version> => {
  if (
    version.tables.get(ProjectionMetaTable.tableName) !== ProjectionMetaTable ||
    version.tables.get(ProjectionProgressTable.tableName) !==
      ProjectionProgressTable
  )
    throw new ProjectionConfigError({
      table: "projection-meta",
      reason: "not-in-version",
    })
  return ProjectionControls
}

/**
 * A control name the version does declare must be the exact shared instance.
 * Presence is still required only when a materializer is built, so a raw domain
 * declaration can be validated without controls while every `Projection.version`
 * version is complete.
 */
const validateControlInstances = (
  version: IndexedDbVersion.AnyWithProps,
): void => {
  const meta = version.tables.get(ProjectionMetaTable.tableName)
  const progress = version.tables.get(ProjectionProgressTable.tableName)
  if (
    (meta !== undefined && meta !== ProjectionMetaTable) ||
    (progress !== undefined && progress !== ProjectionProgressTable)
  )
    throw new ProjectionConfigError({
      table: "projection-meta",
      reason: "not-in-version",
    })
}

/**
 * Wrap a validated native domain into the settled feature declaration. The
 * service key is the native table name, so it is specific to this projection's
 * table and row; the captured contract instance rejects any foreign provider
 * that happens to share that key.
 */
const makeProjectionDefinition = <
  Version extends IndexedDbVersion.AnyWithProps,
  Name extends string,
  Row,
  R,
>(options: {
  readonly version: Version
  readonly table: Name
  readonly schemaVersion: number
  readonly domain: ProjectionDomain<Version, Row, R>
}): ProjectionDefinition<Version, Name, Row, R> => {
  const { version, table, schemaVersion, domain } = options
  // A same-named lookalike is rejected at declaration time; presence itself is
  // only required where a materializer actually needs the control tables.
  validateControlInstances(version)
  const contract: ProjectionContract<Name> = Object.freeze({
    table,
    schemaVersion,
  })
  const service = Context.Service<ProjectionService<Name, Row>>(
    `Replication/Projection/${table}`,
  )
  const resolve = <A, E>(
    f: (provided: ProjectionService<Name, Row>) => Effect.Effect<A, E, never>,
  ): Effect.Effect<
    A,
    E | ProjectionProviderMismatch,
    ProjectionService<Name, Row>
  > =>
    Effect.flatMap(
      service,
      (provided): Effect.Effect<A, E | ProjectionProviderMismatch> =>
        provided.contract === contract
          ? f(provided)
          : Effect.fail(new ProjectionProviderMismatch({ table })),
    )

  return {
    ...domain,
    service,
    get: resolve(Effect.succeed),
    all: resolve((provided) => provided.all),
    persisted: resolve((provided) => provided.persisted),
    rebuild: resolve((provided) => provided.rebuild),
    changes: Stream.unwrap(
      resolve((provided) => Effect.succeed(provided.changes)),
    ),
    build: (buildOptions) =>
      Effect.map(
        makeProjectionRuntime({
          label: table,
          owner: {
            sessionChanges: buildOptions.database.sessionChanges,
            acquire: buildOptions.database.acquire,
          },
          platform: buildOptions.platform,
          journalDatabase: buildOptions.journalDatabase,
          makeMaterializer: (journal) =>
            makeProjectionMaterializer({
              owner: { use: buildOptions.database.use(version) },
              journal,
              storeId: buildOptions.storeId,
              binding: buildOptions.binding,
              controls: controlsOf(version),
              domain,
            }),
        }),
        (runtime) => ({ ...runtime, contract }),
      ),
  }
}

/**
 * The namespaced storage half shared by ordinary and specialized projections.
 * It only uses the native `IndexedDbQueryBuilder` against the exact table the
 * version declares; there is no new database abstraction and no invented row
 * schema. `parseKey` rejects a key the row schema cannot represent (a malformed
 * preference setting, for example) as an absent row or a delete no-op, matching
 * the existing lookup contract.
 */
const makeStorage = <
  Version extends IndexedDbVersion.AnyWithProps,
  Table extends ProjectionTable<Version>,
  Row,
>(
  table: Table,
  parseKey: (key: string) => string | undefined,
): ProjectionStorage<Version, Row> => {
  // The identity check in the factory proved this name is the version's own
  // table, so the native `from` result is the table's query view.
  const query = (qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>) =>
    qb.from(
      table.tableName,
    ) as unknown as IndexedDbQueryBuilder.IndexedDbQuery.From<
      StorageView<Table["tableName"], Row>
    >

  return {
    readRows: (qb, namespace) =>
      query(qb)
        .select("byNamespace")
        .equals(namespace)
        .pipe(
          Effect.mapError(
            (cause) => new ProjectionError({ operation: "read", cause }),
          ),
        ),
    readRow: (qb, namespace, key) => {
      const storageKey = parseKey(key)
      if (storageKey === undefined) return Effect.undefined
      return query(qb)
        .select()
        .equals([namespace, storageKey])
        .pipe(
          Effect.mapBoth({
            onSuccess: (rows) => rows[0],
            onFailure: (cause) =>
              new ProjectionError({ operation: "read", cause }),
          }),
        )
    },
    clearRows: (qb, namespace) =>
      query(qb)
        .delete("byNamespace")
        .equals(namespace)
        .pipe(
          Effect.mapError(
            (cause) => new ProjectionError({ operation: "rebuild", cause }),
          ),
        ),
    writeRows: (qb, namespace, changes) =>
      Effect.forEach(
        changes,
        (change) =>
          change._tag === "upsert"
            ? query(qb).upsert(
                // The domain row is the table's decoded row, so the native
                // insert shape accepts it unchanged.
                change.row as unknown as IndexedDbQueryBuilder.IndexedDbQuery.ModifyWithKey<
                  StorageView<Table["tableName"], Row>
                >,
              )
            : (() => {
                const storageKey = parseKey(change.key)
                if (storageKey === undefined) return Effect.void
                return query(qb).delete().equals([namespace, storageKey])
              })(),
        { discard: true },
      ).pipe(
        Effect.mapError(
          (cause) => new ProjectionError({ operation: "apply", cause }),
        ),
      ),
  }
}

/**
 * Build a projection domain for a specialized materialization. The caller owns
 * `prepare`, `keyOf`, and relevance; the factory still owns the namespaced
 * read/write/clear calls against the exact native table of `version`, and the
 * domain row is that table's decoded row.
 */
export const make = <
  Version extends IndexedDbVersion.AnyWithProps,
  Table extends ProjectionTable<Version>,
  R = never,
>(options: {
  readonly version: Version
  readonly table: Table & ExactTable<Version, Table>
  readonly schemaVersion: number
  readonly isRelevant: (entry: EventJournal.Entry) => boolean
  readonly keyOf: (row: RowOf<Table>) => string
  readonly prepare: (options: {
    readonly storeId: EventLogMessage.StoreId
    readonly entry: EventJournal.Entry
    readonly conflicts: ReadonlyArray<EventJournal.Entry>
  }) => Effect.Effect<
    ReadonlyArray<ProjectionRowOp<RowOf<Table>>>,
    ProjectionError,
    R
  >
}): ProjectionDefinition<Version, Table["tableName"], RowOf<Table>, R> => {
  validateTable(options.version, options.table)
  return makeProjectionDefinition({
    version: options.version,
    table: options.table.tableName,
    schemaVersion: options.schemaVersion,
    domain: {
      schemaVersion: options.schemaVersion,
      table: options.table.tableName,
      isRelevant: options.isRelevant,
      keyOf: options.keyOf,
      prepare: options.prepare,
      ...makeStorage<Version, Table, RowOf<Table>>(options.table, (key) => key),
    },
  })
}

/**
 * Build the ordinary projection for one native EventRow whose single string
 * key is also its stored field. Payload and conflict decoding, the native
 * conflict resolver, namespaced storage, and set/patch/remove all come from
 * this factory; the explicit table and the EventRow schema stay unchanged.
 */
export const eventRow = <
  Version extends IndexedDbVersion.AnyWithProps,
  Table extends ProjectionTable<Version>,
  Tag extends string,
  Fields extends Schema.Struct.Fields & { readonly namespace?: never },
  Key extends keyof Fields & string,
  Error extends Schema.Top,
  KeySchema extends Schema.Constraint,
>(
  row: EventRow.EventRow<Tag, Fields, Key, Error, KeySchema>,
  options: {
    readonly version: Version
    readonly table: Table & RowAgreement<RowOf<Table>, ProjectionRow<Fields>>
    readonly schemaVersion: number
  },
): ProjectionDefinition<
  Version,
  Table["tableName"],
  ProjectionRow<Fields>,
  EventRowDecodingServices<Fields, Key, KeySchema>
> => {
  const resolver = eventRowResolver(row)
  validateTable(
    options.version,
    options.table,
    Object.keys(row.schema.fields),
    resolver.keyField,
  )
  return makeProjectionDefinition({
    version: options.version,
    table: options.table.tableName,
    schemaVersion: options.schemaVersion,
    domain: {
      schemaVersion: options.schemaVersion,
      table: options.table.tableName,
      isRelevant: resolver.isRelevant,
      keyOf: resolver.keyOf,
      prepare: resolver.prepare,
      ...makeStorage<Version, Table, ProjectionRow<Fields>>(
        options.table,
        resolver.parseKey,
      ),
    },
  })
}
