# Projection commit boundary

The projection commit writes resource rows, applied-entry progress, then the
projection metadata row in one native IndexedDB read/write transaction. The
final metadata write is the commit boundary: a synchronous request-creation
failure there must abort the transaction and roll back earlier writes.

`test/projection-commit-boundary.test.ts` injects a narrowly targeted
`QuotaExceededError` from fake IndexedDB's native object-store `put`, only for
the target namespace's metadata after its row and progress writes were issued.
It checks both an initial apply and a semantic-version rebuild, including a
dispose/reopen retry and an unrelated sibling namespace. This models a request
creation failure, not physical power loss.
