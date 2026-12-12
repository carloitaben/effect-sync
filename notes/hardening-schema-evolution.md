# IndexedDB schema evolution

The account projection database now has an append-only native migration chain. Its original version-1 migration remains frozen; version 2 is an intentional no-op boundary that upgrades pre-hardening databases without deleting stores or rows. In particular, the `directory-cache` singleton is independently cached and cannot be reconstructed from the account journal, so migrations must preserve it. The journal and pending uploads are in separate databases and are not part of this migration.

## Developer recipe

For every incompatible materialization change, append a physical migration to `AppProjectionSchema` and define the target `IndexedDbVersion` with the complete current set of tables. Append a migration even when it is a no-op: this fences old tabs/binaries, which must not operate against a semantically newer projection and may otherwise attempt an explicit destructive rebuild. Never edit the original v1 setup or delete/recreate the account database as an upgrade strategy.

Also bump the affected resource's semantic projection version so the projection materializer replays that resource from the authoritative journal. A physical migration preserves existing records and handles structural store/index changes; a semantic version bump independently requests regenerated materialized rows. Structural and incompatible materialization changes require both. An additive store/index change still needs a physical migration, but does not require replay unless materialization semantics changed. Keep directory cache data intact in every case.

Do not treat corruption or journal replacement as schema evolution: those remain explicit repair decisions. This chain is only for compatible forward upgrades.

## Pinned implementation evidence

The repository pins `@effect/platform-browser` 4.1.5, resolved to Effect repository commit [`ef12b621f715567f74605cfc9517109964a4a555`](https://github.com/Effect-TS/effect/commit/ef12b621f715567f74605cfc9517109964a4a555). Its [`IndexedDbDatabase.ts`](https://github.com/Effect-TS/effect/blob/ef12b621f715567f74605cfc9517109964a4a555/packages/platform/browser/src/IndexedDbDatabase.ts#L146-L198) specifies `add(version, migrate(fromQuery, toQuery))` and the schema migration chain; [`IndexedDbDatabase.test.ts`](https://github.com/Effect-TS/effect/blob/ef12b621f715567f74605cfc9517109964a4a555/packages/platform/browser/test/IndexedDbDatabase.test.ts#L150-L181) exercises additive migration from an earlier version. IndexedDB's versionchange transaction applies schema edits atomically; a failed upgrade aborts the transaction rather than publishing a partial new version.

Verification: `pnpm exec vitest run test/app-schema-migration-invariants.test.ts test/app-schema-evolution.test.ts test/account-projection.test.ts` passes all 20 tests. `pnpm typecheck` passes. The migration fixture creates every index declared by `AppProjectionVersion`; schema migration tests cover native add/abort/retry, and journal checkpoint/pending-event and identity sentinel preservation.

This adopts LiveStore #1605's separation principle, not its rebuild policy. LiveStore's pinned [`recreate-db.ts`](https://github.com/livestorejs/livestore/blob/092939a6c80862c0b024f44fa500612144e1c8cd/packages/%40livestore/common/src/leader-thread/recreate-db.ts) rebuilds derived SQLite state while retaining its eventlog. Here, directory cache is not journal-derived, so a whole-database rebuild would violate the preservation requirement. See [the recovery evidence note](hardening-livestore-recovery.md) for issue/test provenance.
