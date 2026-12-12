# Projection recovery race coverage

- Stale v1 explicit rebuild: gate preparation after the snapshot, commit a v2 automatic upgrade through a separately opened journal handle, then assert the stale rebuild fails and v2 rows, progress, and metadata remain unchanged.
- Malformed orphan regression: remove metadata and inject an invalid raw IndexedDB row; assert ordinary materializer reads fail, explicit rebuild succeeds, and replayed rows match the native journal replay while journal entries and progress remain.
- Journal reuse: count `entries` reads during a lower-to-higher automatic apply and assert one read, a rebuild, and the expected rows.

These are deterministic in-process IndexedDB transaction tests; they make no power-loss or hardware-durability claim.
