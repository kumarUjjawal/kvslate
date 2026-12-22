# Architecture

Kvslate serves one store from one writer. The store is a SlateDB prefix on the local file system or S3.

## Request order and durability

The connection decodes a bounded RESP frame and parses a typed command.
One ordered engine runs data commands and maintenance. It samples time once for each data command.
Commands use SlateDB snapshots. A standalone `GET` in the default scope can use a read-only snapshot. Other data commands use snapshot transactions.
Each command can read earlier committed writes while those writes wait for a flush.

```mermaid
flowchart LR
    Client --> Session[RESP session]
    Session --> Engine[Ordered engine]
    Maintenance --> Engine
    Engine --> Txn[SlateDB transaction]
    Txn --> Store[WAL and sorted tables]
    Store --> Barrier[Durable sequence]
    Barrier --> Session
```

A write reply carries the sequence of its commit. A read or state-dependent error carries the sequence of its snapshot.
Kvslate releases that reply only after SlateDB makes the sequence durable.
SlateDB can flush several commits together. The engine can process more commands while clients wait for that flush.

With a flush interval of 0, a waiting reply starts a flush. Only one flush runs at a time.
Commits that arrive during a flush share the next flush.
If the input buffer contains several eligible commands, the session can admit them as a group.
With a flush interval of 0, the engine requests a flush after it applies the group.
Each command keeps its own commit or snapshot sequence.
The session sends replies in request order.
The group can include `GET` and nonblocking write commands that take key arguments.
Commands inside a transaction use the transaction rules.

Argument errors and session-only commands can return without a storage wait. Replies on each connection are in request order.

If concurrent snapshot slots are enabled, an eligible standalone `GET` captures a snapshot and its time in engine order.
This `GET` reads outside the engine and obeys the same durability rule. When all slots are in use, the engine runs the read.

## Storage and key layout

SlateDB manages the write-ahead log (WAL), sorted tables, the cache, compaction, and writer fencing.
In S3 mode, a replacement writer can replay the store from its prefix with an empty local disk.

Kvslate uses bytewise ordered keys. Each row class has its own prefix.
Numeric components use big-endian order. Binary components escape zero bytes and end with a delimiter.
Deadline keys put a sign-adjusted timestamp first so that maintenance can scan them in time order.

| Record | Contents |
| --- | --- |
| Store metadata | Active formats, generation counter, namespace catalog, pointers to active epochs, and key counts. |
| Root | One row for each stored key in an epoch. The row stores the type, the optional deadline, and the inline value or the collection metadata. |
| Child | A row under the epoch, key, and generation. The row class selects the field, member, position, or index. |
| Expiry index | A deadline and the identity of the root or hash field that owns it. |
| Reclamation job | A retired generation or epoch and the position where cleanup resumes. |

Strings, JSON documents, t-digests, and time series store values in roots.
Hashes and sets use individual fields or members. Lists and streams use ordered positions or IDs.
Bloom filters store layers as child rows. Sorted integers store each member in unsigned order.

Sorted sets keep a member index and a score index in the same transaction.
Stream groups, consumers, and pending deliveries also use generation-scoped rows.

A new collection receives a generation from a durable counter. The root points to its current generation.
If a command deletes or replaces a collection, the same transaction retires the old generation.
A new value at the same key has its own generation. Cleanup of the old generation cannot remove the rows of the new value.

## Expiry and reclamation

Kvslate stores absolute Unix deadlines in milliseconds and applies expiry on reads.
A key expires after its deadline.
If the new deadline of an expiry command is at or before the current time, the command deletes the key.
A hash field expires at its deadline. SlateDB does not apply native row TTL to these records.

Maintenance reloads each expiry candidate and compares its identity and deadline with the live record.
Maintenance deletes expired records. It processes retired generations and epochs in bounded batches.
Each batch updates its resume position with its deletions. SlateDB compaction later reclaims physical space.

Kvslate keeps effective time nondecreasing within a process.
If the clock of a replacement writer runs behind, an unswept expired key can become visible again.
Thus the clocks of all writers must stay synchronized.

## Key counts

Each count belongs to one active epoch. A transaction that adds or removes a root updates the count in the same commit. A deadline that passes does not change the count. The removal of the root changes the count.

If an epoch has no count, the first count request starts a build. After startup or promotion, maintenance also checks each active scope. If a scope has more roots or root bytes than one build step can process, maintenance starts its build. The engine processes a maximum of 1,024 roots per step. It stops processing after 2 MiB of root data plus one record. The next step starts after the saved key. Writes update the count for keys at or before the saved key. The engine saves progress in the same commit as the count. A restart continues the build.

A flush or namespace deletion hides the count and cancels its build. Reclamation removes the count and index rows in bounded steps. Change capture, replica sync, and checkpoints carry the count and index with the root records.

If key deadlines or hash field deadlines can hide roots, `RANDOMKEY` starts a sampling index when necessary. Otherwise, it reads the root order. The index orders keys by the last time that they can be live. If a transaction changes the visibility of a root, it changes the index. `RANDOMKEY` can skip keys that are past this time. `KEYS` can read this index from a snapshot outside the ordered engine. Its large scans use two dedicated slots. Its small scans and collection reads use neither slot. A scan releases engine admission before it waits for a slot.

The first saved count activates storage format 21 or later. A saved sampling index activates format 22. Before you update a primary, update its replicas to a version that supports format 22. To return to a version before the active format, restore a checkpoint from before activation. Then reconcile the writes that Kvslate acknowledged after that checkpoint.

## Transactions

`MULTI` queues commands. `EXEC` evaluates them in one transaction and publishes one commit.
Later commands in the batch can read earlier staged writes. A runtime command error appears in its reply slot.
An invalid queued command aborts the batch. If the aggregate reply is larger than the limit, Kvslate discards the batch.

`WATCH` detects writes, expiry, and changes to the active epoch.
If a watched key changes, `EXEC` returns null and discards the batch.
The [transaction commands](commands/connection.md#transactions) section gives the client rules.

## Namespaces

Default and operator sessions can select databases 0 through 15.
A namespace token selects a separate named scope. A named scope provides DB 0.
Token rotation or deletion invalidates credentials for that scope.
If the operator adds a deleted name again, Kvslate gives it a fresh scope.

Each scope points to one live epoch. `FLUSHDB` replaces the selected epoch.
`FLUSHALL` replaces all active epochs. Kvslate writes the new pointers and retirement records atomically.
Old cursors and watches cannot follow a scope into its new epoch.

## Blocking commands and Pub/Sub

An eligible blocking command parks in a bounded waiter registry and releases its admission permits.
The engine examines parked requests in order after relevant durable changes.
A destructive wake commits its own transaction before Kvslate replies.
A timeout, disconnect, or explicit unblock can end the wait. A restart clears the waiter registry.

Pub/Sub uses the authenticated namespace. Database selection does not change the subscription scope.
The engine orders publications with data commands. It queues deliveries after the relevant sequence becomes durable.

Subscriptions and messages stay in process memory. A restart removes them.
If a subscriber queue becomes full, Kvslate disconnects that subscriber.

## Limits

| Item | Limit |
| --- | --- |
| Connection | 128 concurrent connections. One command or one group of up to 16 pipelined commands per connection. |
| Request and reply | 1 MiB and 1,024 arguments per request. The standard reply limit is 2 MiB. |
| Collection snapshots | Two reads can use the large budget at the same time. The large budget allows 131,072 rows and up to 16 MiB each for temporary data and the encoded reply. |
| Engine admission | 64 commands or groups and 8 MiB of request frames in total. Groups can reserve up to 128 reply slots. |
| Blocked requests | 32 parked requests and 8 MiB total. Each request can use up to 32 keys. |
| Transaction | 128 queued commands and 1 MiB of frames. Up to 256 watched keys and 1 MiB of key bytes. |
| Time | Two seconds for a socket write. Ten seconds each for admission, engine work, and durability. |
| Collection work | Many operations limit work to 4,096 rows and 2 MiB. The applicable [command page](commands/README.md) gives the limit. |

If the engine has no admission capacity, a connection waits for up to 10 seconds.
Each connection can wait with one command or one group. A replica receiver can also wait for one admission.
The connection keeps the waiting command and input that it already received.
If a group has no reply slots, its connection waits with its buffered frames.
This wait uses the same admission deadline.
If the deadline passes for a data command, Kvslate returns a retry error before it runs the command.

For the collection snapshot commands, the ordered engine selects one read-only snapshot.
The standard limit is 4,096 rows and 2 MiB.
When the engine queue is empty, the engine can start a small read with a limit of 64 rows and 64 KiB.
If this probe yields or needs more work, a separate task continues the read.
If the standard budget is too small, the read releases engine admission capacity and waits for a large-read slot until the command deadline.
The large read continues on the same snapshot.
Reads within the standard budget do not need a large-read slot.
The reply waits for the snapshot sequence to become durable.
To find the end of a range, some commands can read one more row.
Hash enumeration and sampling can also visit up to 4,096 expired fields.
Inside `MULTI`/`EXEC` and Lua, the collection snapshot commands use the transaction view, 4,096 rows and a 2 MiB reply limit.

## Change capture

If change capture is enabled, each transaction that changes data stores one versioned record with its final row effects.
The effects include absolute deadlines and epoch changes.
Offsets increase by one per record. The record and its data become visible together at the WAL durability barrier.
A consumer starts from a consistent snapshot and reads from the offset that follows it.

The feed keeps up to 4,096 records, 64 GiB of payload slots, or one hour of history.
Maintenance trims acknowledged and expired history in bounded pages.
If the position of a consumer is outside the retained history, the consumer must bootstrap again.

A restart with capture disabled ends the current stream. A later restart with capture enabled starts a new stream identity.
If you restore a checkpoint, the result is an independent store.
If capture is enabled on that store, its capture stream gets its own identity.

## Replication

Each replica has its own SlateDB prefix and a read-only ordered engine.
The replica installs a consistent checkpoint view.
Then it applies resolved records from the primary that come after the offset of that view.
Each record commits with its applied offset. Gaps require a new checkpoint.
Replicas hide expired values on reads. The stream supplies the deletions for expiry and reclamation.

When a replica lags or disconnects, the primary keeps its usual durable reply rule.
A supervised handoff seals the source and binds its final offset to one replica before promotion.
The [replication commands](commands/replication.md) page gives the setup and handoff steps.

## Search

An index belongs to one database or named namespace. Its definition and document keys are durable.
Writes maintain document keys in the data transaction. Queries read indexed keys and current field values from the same snapshot.
Key and field deadlines apply at the query time. Later commands in `EXEC` see earlier writes in the batch.

A build reads a SlateDB snapshot in bounded pages. `FT.INFO` reports its sequence and progress.
Each page examines the current transaction before it adds a key. Writes that occur during a build keep the same index up to date.
After a restart, the build continues from its stored cursor with a new snapshot.
When the build finishes, the engine publishes the index at the ordinary durability barrier.

A flush switches to an empty epoch and keeps the index definitions. Maintenance reclaims dropped generations and retired epochs in pages.
The [search commands](commands/search.md) page gives the commands and limits.

## Cluster mode

Each primary has one ordered engine and an independent SlateDB prefix.
The operator installs a full slot map before the primary serves clients.
A durable local record binds the node ID, topology version, and ownership epoch.
The session rejects commands for a different primary and commands that use more than one slot.
The ordered engine commits the slot index together with the affected roots. This rule also applies to expiry changes.
For slot enumeration, the engine captures a snapshot and command time in order.
The read worker scans the selected slot and checks deadlines at that time.
The count uses a streaming scan.
The key list also has the standard reply size limit.

An offline transfer fences writes to the slot on the source.
A durable fence and the pause to physical expiry cleanup keep the slot rows stable across requests and restarts.
The source uses a bounded scan outside the ordered engine to read each part.
The scan reads the slot index and root rows in key order.
If the root scan finds a key that is outside the slot, it seeks to the next key in the slot index.
The ordered engine saves the source scan position before it sends the part.
On the target, one commit saves the part, its visibility record, and its copy position.
The source releases ownership only after the target saves the last part.
One commit hides the source keys and changes the slot owner.
Then one commit activates the target and shows its keys.
The source removes its hidden rows in bounded background steps.
The change stream includes the visibility records so that replicas can hide the same keys.

A standard copy part uses a maximum of 512 rows and a 512 KiB work budget.
If one row exceeds this budget, the source can send that row in a part of up to 4 MiB.
The source holds one scan and a maximum of two encoded pending replies.
The target stages one part at a time.
Cluster metadata and SlateDB caches have separate limits.
A live transfer uses the same part reader and writer.
The source pins a durable checkpoint while it serves writes.
The target saves the copy position and the change position with the data.
A change record can continue in the next part.
The target keeps all staged data hidden during catch-up.
If the final change tail fits the fence budget, the source saves the tail and fences writes.
Then the source can release ownership after the target durably applies the tail.
For the final tail, the engine reads a maximum of eight change records, examines at most 128 effects, and uses a 256 KiB work budget and a 250 ms read deadline.
If the tail exceeds a limit, writes continue and the target catches up again.

During the TLS replication handshake, each shard replica makes sure that its topology binding is correct.
The installed image of the replica includes the slot index.

Cluster mode does not support ASK redirects or search.
The [cluster commands](commands/cluster.md) page gives the setup and limits.

## Failover

Standalone failover uses a separate supervisor process, `kvslate-supervisor`.
A lease in the shared object store lets only one supervisor act at a time.
The supervisor sends a durable probe write to the writer to detect a failure.
Then it starts a new writer on the same prefix, or it promotes a warm replica.
The storage fence stops the old writer.
Clients use one stable endpoint and do not connect to the writers directly.

Cluster shard failover uses the same supervisor, lease, and storage fence.
Each primary in a fixed topology has its own supervisor lease.
After the replacement proves that it can write, the supervisor publishes its address and advances the shared version in one journal update.
Cluster peers read the new version and send `MOVED` to the replacement.

The [failover](commands/failover.md) page gives the setup steps.

## Failure and recovery

`READY` means that the writer opened the store, made sure that it can read the format, and started the listener.
If the writer loses storage access or misses the durability deadline, Kvslate stops the service to clients.
If a connection closes before its reply, the write can still be durable.

After recovery, examine the state before you retry a write that has side effects.

To hand off a store to a replacement writer, do these steps:

1. Withdraw the endpoint.
2. Stop the old writer.
3. Start the replacement writer with the same store location.
4. Wait for `READY`.
5. Route clients to the replacement writer.

On a standalone writable primary, the operator can create a background checkpoint with [`BGSAVE`](commands/connection.md#administration).
A stop of the writer is not necessary for this checkpoint.

To take a persistent checkpoint offline, do these steps:

1. Stop the writer that serves the store.
2. Run `kvslated checkpoint` with the same store configuration.
3. To examine the checkpoint, run `kvslated inspect-checkpoint CHECKPOINT`.

To restore a checkpoint, do these steps:

1. Run `kvslated restore CHECKPOINT DESTINATION`. The destination must be a fresh prefix.
2. Start Kvslate on the restored prefix.
3. Examine the restored values.
4. Route clients to the restored prefix.

New layouts become active in the same transaction as the writes that need them.
At startup, Kvslate rejects layouts that it cannot read. It also rejects restores that are not completed.

To use an older binary after a format change, restore a checkpoint from before the change into a separate prefix.
