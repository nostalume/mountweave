# Erasure-coded object pool

Pool is an optional Driver module. It exposes exact keys through Core. S3
can export these keys directly, and WebDAV can project slash-delimited
collections from the same key prefix. Private member Drivers provide the shard storage. The host
owns their credentials and lifecycle.

## Open a pool

Give each member a private root, stable identity and failure domain. Supply
the ordered IDs of two members in distinct domains for catalog replicas.

~~~go
opts := pool.Options{
    MetadataPath:     privateMetadataPath,
    CatalogID:        "archive",
    CatalogMembers:   [2]string{"a", "b"},
    LockTimeout:      time.Second,
    DataShards:       2,
    ParityShards:     1,
    ShardBytes:       1 << 20,
    MaxBufferedBytes: 6 << 20,
    Members: []pool.Member{
        {ID: "a", Identity: "account-a/root", FailureDomain: "account-a", Driver: a},
        {ID: "b", Identity: "account-b/root", FailureDomain: "account-b", Driver: b},
        {ID: "c", Identity: "account-c/root", FailureDomain: "account-c", Driver: c},
    },
}
storage, err := pool.New(ctx, opts)
~~~

Use New for explicitly provisioning the pool and OpenExisting for ordinary
opens. Only success transfers member ownership. On success install the
Driver through Core. The metadata parent must exist on a supported local
filesystem. A bbolt lock protects one local owner. Operate with one writer
across machines. Keep the Pool ID, replica member order, member configuration
and access to the same member roots for recovery.

Pool stores exact, non-empty keys. Use Core Key and Keys for reads and
prefix/delimiter enumeration. For example, keys a, a/b, a//b and a/ can all
coexist. Use Create for exclusive upload and Publish for atomic replacement.
Successful publication follows complete input and acknowledgements from
all required shard placements and both catalog replicas. Open pins one
generation until Close. Write and delete conditions compare its strong
validator within the serialized publication boundary. Remove unlinks the key.
Collect releases the abandoned physical data after outstanding readers close.


## Members, capacity, and maintenance

| Host API | Behavior |
| --- | --- |
| `Members(ctx)` | Stable identity, policy, private-byte usage and runtime attachment; attachment is not network health |
| `AddMember(ctx, member)` | Persist membership, then attach; only Applied transfers ownership, including Applied with cancellation error |
| `ReconnectMember(ctx, id, identity, build)` | Retire and close the old native owner, then construct its same-identity replacement; nil build leaves it offline |
| `ConfigureMember(ctx, id, MemberPolicy)` | Change MaxBytes and Draining; existing reservations/reads remain valid |
| `Drain(ctx, id, maxRecords)` | Stop new placement and copy/verify bounded existing shards to eligible members |
| `Collect(ctx, maxRecords)` | Reclaim proven unused private objects and release their reservations |
| `Repair(ctx, maxRecords)` | Verify committed stripes and reconstruct/verify missing or corrupt data/parity shards |
| `RemoveMember(ctx, id)` | Require a non-catalog member with draining and zero reservations, retain an identity tombstone, close the instance once |

Any AddMember result other than Applied leaves its Driver with the caller.
Metadata confirmation failure freezes writes; retry/query cannot silently adopt
a second instance. A removed ID cannot represent another root. Configuration
storage remains a separate host responsibility; saving configuration is not
membership activation. These are trusted management calls, not new public routes.

Reconnect stops new native uses, cancels existing ones and waits for their calls
and returned bodies to acknowledge completion before closing the old Driver.
Only then does `build(ctx)` load the latest credential checkpoint and create the
replacement. Identity is the host's account/root assertion, checked against the
stored mapping; Pool cannot discover credentials or verify that assertion through
the generic Driver interface. Other members and namespace operations remain usable.
`Members` exposes `Retiring` separately from attachment; neither is a health probe.

Reconnect's Applied receipt means retirement began. Cancelled waiting or failed
construction can leave the member offline/retiring; invoke it again to continue.
It never starts a competing credential writer after failed native cleanup. A
non-nil Driver returned by build transfers even with an error and is then closed;
failed cleanup remains owned. Cancellation does not forcibly interrupt native
Close or a blocked build callback. Native refresh/retry policy stays in the member.

Zero MaxBytes leaves member capacity unknown to the Pool. Positive limits count
stored shard bytes, including padding, pending uploads and old generations.
Allow separately for catalog objects, provider versions and other applications.
Reservations are atomic with durable intents before native I/O. Placement ranks
separate failure domains by known remaining whole-shard slots. Uncapped members
remain eligible. Shrinking a limit preserves existing content/reservations
and can stop additional placement. New membership does not alter old manifests
or coding parameters, nor start an implicit whole-pool rebalance.

Maintenance returns `Visited`, `Changed`, `Bytes`, and `More`. Limits count stripe
records and generation boundaries. Changed/Bytes describe confirmed placement
switches or reclamation; errors can accompany partial or unconfirmed effects.
More can remain true with no progress while readers or unresolved intents remain.
Calls keep a runtime scan cursor; restart can rescan durable receipts safely.
One bounded maintenance call runs per Pool at a time, without holding locks or
transactions across member I/O. Submit these functions to the existing generic
task queue when background lifetime is desired; no separate runner is required.

Drain reads and verifies the source shard, writes a fresh immutable destination,
verifies it, then publishes the new location. Old readers protect the abandoned
source until Collect. Cancellation leaves partial confirmed work; policy changes
invalidate stale scan progress, and unrelated uploads do not prevent completion.
If the source is lost, Drain fetches enough verified other shards to reconstruct
it. Repair scrubs all slots, requires at least DataShards valid inputs, reconstructs
data and parity, and verifies stored hashes before using the same destination
publication path. Both reuse one stripe payload buffer and native concurrency.
Insufficient valid inputs or destination capacity fails without discarding the
old manifest. Repair never publishes a partially received user file.
RemoveMember verifies zero reservations rather than trusting a completed scan.

Collect requires confirmed upload effects and no active upload or old reader.
It uses explicit permanent removal for immutable, never-reused private keys.
Set `Member.ReclaimOnDelete` only after verifying that deletion in the member's
private root releases quota. This permits guarded private or ordinary removal
where appropriate. A missing object may confirm reclamation after an admitted
delete. Members without an admitted removal contract keep their reservations.
For Unknown/Incomplete uploads, Collect optionally calls the member's
`UploadResolver.ResolveUpload(ctx, PrivateUpload{Path, Size, SHA256})`. Applied
must prove exact complete content and terminal creation; Unchanged must prove
terminal absence. Both exclude delayed creation at that immutable attempt key.
Only then is its receipt updated and the object reclaimed or reservation released.
Confirmed terminal receipts survive accompanying errors, which are still returned.
The member adapter owns any provider-specific operation IDs/checkpoints needed
for that proof. This capability belongs to Pool integration, not to every Core
Driver. Without it, or while native outcome is unresolved, `ErrUncertain` and the
charge remain. Stat/hash alone cannot fence a delayed remote upload. Missing
deletion capability also retains ownership/usage. Existing S3/alipan adapters do
not yet provide native reconciliation; they do not acquire that promise implicitly.

## Durable maintenance and tasks

Direct Repair/Drain/Collect calls use runtime scan cursors and durable per-object
receipts. For restart continuation, the host can save a finite maintenance pass:

```go
change, err := storage.PlanMaintenance(ctx, "repair-pass-1",
    pool.MaintenanceRequest{Kind: pool.RepairWork})
// Check change/error. Repeating this ID/request does not replay a finished pass.

handle, err := queue.Submit(ctx, task.Work{
    Run: func(ctx context.Context, report func(any)) (any, error) {
        job, err := storage.RunMaintenance(ctx, "repair-pass-1", 32)
        report(job)
        return job, err // Host policy schedules another bounded batch if needed.
    },
})
```

`DrainWork` additionally takes Member; `CollectWork` needs no member. Intent,
checkpoint and latest batch receipt live in the same Pool database and Backup.
`MaintenanceJobs(ctx, afterID, limit)` lists them in ID order for the host to
query/resubmit unfinished work after reopen. RunMaintenance saves native effects
before scan progress, so a crash may safely rescan a batch. `Last` is the last
acknowledged batch, not an exactly-once cumulative count. Done means that finite
pass ended, not that later uploads remain perpetually healthy. Replacement/deletion
during a repair cannot resurrect a generation that no longer has a logical name.

Cancellation/error leaves a resumable intent and all confirmed partial effects.
The host chooses scheduling/backoff when no progress is possible, rather than
spinning on More. `ForgetMaintenance` removes an inactive intent/receipt without
undoing file effects; private resources remain owned by the shard ledger. A
running batch must return first; its task Handle can request cancellation.
The generic queue still accepts arbitrary functions, without serializing closures,
credentials, bodies or a second Pool scheduler.

`MaintenanceStatus(ctx, id)` performs an exact metadata lookup. Every intent has
an immutable `Generation`; optional `MaintenanceOptions{ExpectedGeneration: ...}`
on RunMaintenance/ForgetMaintenance rejects an old command after ID reuse inside
the original maintenance owner. Ordinary calls retain their syntax; method value
types include a variadic options parameter. New intents receive random generations.

The optional `drivers/pool/delivery` package registers maintenance in
`httpapi.Options.JobSources` with `delivery.Jobs(delivery.Options{Scope, Resolve,
Authorize})`. Resolve borrows this same restored Pool; Scope must remain stable
and shared by all registrations of it. Authorization controls resource management,
not a fabricated job owner. Its run action takes id/generation/positive limit;
forget takes id/generation. Both share the existing TaskKind for synchronous
`/api/v1/jobs/actions` or queued `/api/v1/tasks` execution. The base Pool package
does not import HTTP; no new module, runtime or metadata database is required.

## Publication, memory and recovery

Systematic Reed–Solomon uses whole-shard SHA-256 validation. Healthy range
reads fetch intersecting data shards. Degraded reads reconstruct from verified
shards. Full stripes use the configured shard width. New final stripes use
equal shorter shards when possible, padding only to a multiple of DataShards.
Reads and known-length small writes reserve the required width from
MaxBufferedBytes. Streaming writes and maintenance can reserve a full stripe.
Catalog and SDK memory have separate costs.
Insufficient budget fails before waiting on a reader that may hold the same
pool's buffers. Use at least two stripe windows for a same-pool copy.

The catalog records objects, placements and membership as immutable
hash-linked changes. A small primary receipt proves the append reached both
catalog roots before primary-only recovery can see it. Exclusive creates and
exact readback resolve a repeated append using the persisted record. Each
record is limited to 16 MiB. An unconfirmed append retains its local intent
and pauses mutation until reopen confirms both replicas. One intact catalog
replica can supply a lost local index.
Stop the previous owner and open with the same options and a fresh metadata
path. Cold recovery opens read-only while private attempts and replica state
remain unreconciled. Keep the recovered data accessible through Core or a read-only export.

Backup streams a consistent bbolt snapshot with local maintenance and
in-flight records. Store it outside this Pool. A format 3 index upgrades to
format 4 after its catalog opens for writing. Existing full-width shards
remain readable. Opening from the remote catalog accepts format 3 genesis
records and keeps the index read-only. Use a format 4 binary with any updated
pool. Formats 1 and 2 require the older binary to export their data to a new
pool. Keep the old database and roots until logical contents have been copied
and verified.

Run go test ./... within this module. Disposable Local fixtures exercise
exact keys, pinned reads, canceled writes, failure-domain recovery, replica
publication and resumption, and maintenance. Check provider quotas,
independence and readback separately before relying on real accounts.
