# Architecture

Kvslate serves one store from one writer. The store is a SlateDB prefix on the local file system or S3.

## Request order and durability

The connection decodes a bounded RESP frame and parses a typed command.
One ordered engine runs data commands and maintenance. It samples time once for each data command.
Commands use SlateDB snapshot transactions. Each command can read earlier committed writes while those writes wait for a flush.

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
Argument errors and session-only commands can return without a storage wait. Replies on each connection follow request order.

With concurrent snapshot slots enabled, an eligible standalone `GET` captures a snapshot and its time in engine order.
It reads outside the engine and follows the same durability rule. When all slots are in use, the engine runs the read.

## Storage and key layout

SlateDB manages the write-ahead log (WAL), sorted tables, caching, compaction, and writer fencing.
In S3 mode, a replacement writer can replay the store from its prefix with an empty local disk.

Kvslate uses bytewise ordered keys. Each row class has its own prefix.
Numeric components use big-endian order. Binary components escape zero bytes and end with a delimiter.
Deadline keys put a sign-adjusted timestamp first so maintenance can scan them in time order.

| Record | Contents |
| --- | --- |
| Store metadata | Active formats, generation counter, namespace catalog, and pointers to active epochs. |
| Root | One row per stored key in an epoch. It stores the type, optional deadline, and inline value or collection metadata. |
| Child | A row under the epoch, key, and generation. The row class selects the field, member, position, or index. |
| Expiry index | A deadline and the identity of the root or hash field that owns it. |
| Reclamation job | A retired generation or epoch and the position where cleanup resumes. |

Strings, JSON documents, t-digests, and time series store values in roots.
Hashes and sets use individual fields or members. Lists and streams use ordered positions or IDs.
Sorted sets keep a member index and a score index in the same transaction.
Stream groups, consumers, and pending deliveries also use generation-scoped rows.
Bloom filters store layers as child rows. Sorted integers store each member in unsigned order.

A new collection receives a generation from a durable counter. The root points to its current generation.
Deleting or replacing a collection retires its old generation in the same transaction.
A new value at the same key has its own generation. Cleanup of the old generation cannot remove its rows.

## Expiry and reclamation

Kvslate stores absolute Unix deadlines in milliseconds and applies expiry on reads.
A key expires after its deadline. An expiry command deletes the key if the new deadline is at or before the current time.
A hash field expires at its deadline. SlateDB does not apply native row TTL to these records.

Maintenance reloads each expiry candidate and compares its identity and deadline with the live record.
It deletes expired records and works through retired generations and epochs in bounded batches.
Each batch updates its resume position with its deletions. SlateDB compaction later reclaims physical space.

Kvslate keeps effective time nondecreasing within a process. If a replacement clock runs behind, an unswept expired key can reappear.
Keep writer clocks synchronized.

## Transactions

`MULTI` queues commands. `EXEC` evaluates them in one transaction and publishes one commit.
Later commands in the batch can read earlier staged writes. A runtime command error appears in its reply slot.
An invalid queued command aborts the batch. If the aggregate reply exceeds the limit, Kvslate discards the batch.

`WATCH` detects writes, expiry, and changes to the active epoch.
If a watched key changes, `EXEC` returns null and discards the batch.
See [transaction commands](commands/connection.md#transactions) for client rules.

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
The engine checks parked requests in order after relevant durable changes.
A destructive wake commits its own transaction before Kvslate replies.
A timeout, disconnect, or explicit unblock can end the wait. A restart clears the waiter registry.

Pub/Sub uses the authenticated namespace. Database selection does not change the subscription scope.
The engine orders publications with data commands. It queues deliveries after the relevant sequence becomes durable.
Subscriptions and messages stay in process memory. A restart drops them.
If a subscriber queue fills, Kvslate disconnects that subscriber.

## Limits

| Item | Limit |
| --- | --- |
| Connection | 64 concurrent connections. One command in flight per connection. |
| Request and reply | 1 MiB and 1,024 arguments per request. 2 MiB per reply. |
| Engine admission | 32 requests and 8 MiB total. |
| Blocked requests | 32 parked requests and 8 MiB total. Each request can use up to 32 keys. |
| Transaction | 128 queued commands and 1 MiB of frames. Up to 256 watched keys and 1 MiB of key bytes. |
| Time | Two seconds for a socket write. Ten seconds each for engine work and durability. |
| Collection work | Many operations limit work to 4,096 rows and 2 MiB. See the applicable [command page](commands/README.md). |

## Failure and recovery

`READY` means the writer has opened the store, verified its format, and started the listener.
If the writer loses storage access or misses the durability deadline, Kvslate stops serving.
If a connection closes before its reply, the write can still be durable.
After recovery, examine the state before you retry a write with side effects.

Withdraw the endpoint and stop the old writer before a handoff. Start the replacement with the same store location.
Wait for `READY` before you route clients to the replacement.

To take a persistent checkpoint, stop the serving writer and run `kvslated checkpoint` with the same store configuration.
Use `kvslated inspect-checkpoint CHECKPOINT` to examine it.
Use `kvslated restore CHECKPOINT DESTINATION` to restore into a fresh prefix.
Before you route clients to the restored prefix, start Kvslate there and examine the restored values.

New layouts become active in the same transaction as the writes that need them.
At startup, Kvslate rejects layouts that it cannot read and incomplete restores.
To use an older binary after a format change, restore a checkpoint from before the change into a separate prefix.
