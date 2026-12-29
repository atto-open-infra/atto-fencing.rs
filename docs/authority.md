# Conditional fencing authority

Authoritative ownership, epoch, phase, revision and payload share one CAS record per actor. Epoch increments on ownership transfer and reactivation. State mutation uses the version from the same read that validated owner, epoch, revision and phase. No local wall-clock leases, unconditional overwrite, or unsafe check-then-write. Record deletion/rollback must be prohibited at the provider to avoid epoch reuse. This design assumes provider linearizable conditional writes and authenticated, authorized callers; tokens are not credentials. Remote failures or uncertain acknowledgement require reading authoritative state before further action. This is not quorum consensus, network transport, or proof against arbitrary external side effects. Drain and serialization of externally visible effects require a runtime coordinator. Tests use a memory backend, including a race inserted between validation and CAS.

## Point transactions and host worker

Use one dedicated record per actor, initialized with an empty payload. Scope
the provider namespace to the authorized tenant and never reuse a record
after deletion or rollback. Guard equality includes the actor. A guard is
optimistic concurrency metadata. Authenticate and authorize callers before
dispatch. The private actor field breaks direct Guard literals. Use
Record::guard() instead.

transaction::begin snapshots one active record. A transaction owns its
snapshot, records every point read and staged key, and is consumed by commit
or abort. Keys are u64, values are optional i64. Reads see staged values.
The current record retains a revision per key including deleted keys. At most
256 distinct keys including tombstones are allowed per record. No scans,
predicate reads, reclamation or multi-record atomicity are supported.
Use only this API to modify the payload. Mixing raw writes invalidates the
version protocol. Never transfer a direct transaction between stores.

Commit rejects changed points, owner changes and reactivation, preserves
unrelated changes and publishes the full batch under a final conditional
write. A concurrent change after validation can conservatively fail the
whole commit. Read-only transactions serialize at final validation.
These guarantees require linearizable reads and atomic compare-and-swap.

Worker::start moves one store to a blocking thread. Keep its handle on the
trusted host. Submit begin and commit with bounded queue admission and await
the returned futures. A session belongs to the originating worker. Full or
Closed means no dispatch. Cancel returning true prevents dispatch. Dropping a
future after dispatch discards the reply and cannot undo a commit. Backend
errors and lost replies can leave the outcome unknown. Do not replay writes
blindly. The worker provides no durable request deduplication, timeouts or
Atto compiler binding. Close submission and join outside scheduler threads.
