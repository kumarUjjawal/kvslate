# Kvrocks feature roadmap

**First release goal** — Ship nine string, hash and expiry commands on the existing storage format. Preserve the integrated LunaTV behavior. Keep cloud qualification and migration throughput on their current tracks.

**End goal** — Cover every feature in the gap list, from binary string operations through search, replication and cluster routing. Release standalone families as they pass. Publish compatibility for specific command forms, data sizes and deployment modes. A registered name alone earns no parity claim.

[Command inventory](kvrocks-2.17.0.tsv) · [Probe results and reproduction](../evidence/kvrocks-coverage.md) · [Current wire contract](../../README.md#redis-compatibility) · [Application pilot](application-pilot.md)

## Baseline and scope

The pinned Kvrocks 2.17.0 standalone server advertised **332 command names**. At `b958c1f`, Kvslate registered **60**, all present in that list. That leaves **272 names** absent from Kvslate, including internal operations. Option gaps also exist under shared names. The [inventory](kvrocks-2.17.0.tsv) assigns each name one work item and preserves Kvrocks arity, flags and key positions as observed.

- Both servers negotiate RESP3. Test maps, sets, doubles, nulls, errors, push frames and pipelining per command. Kvslate accepts arrays of bulk strings. Keep its protocol claims tied to the tested subset.
- Preserve Kvslate's conditional `EXPIRE` options. Kvrocks rejected `NX`, `XX`, `GT` and `LT` in the pinned run. Check each `SET` combination separately, including invalid combinations.
- Kvrocks `HSETEXPIRE` sets a deadline on the hash key. Per-field expiry is a separate requested extension. Use the [Redis 7.4 field-expiry contract](https://redis.io/docs/latest/commands/hexpire/) and a pinned supporting fixture. Include legacy `BRPOPLPUSH` against the [Redis fixture](../../scripts/redis-image) even though it was absent from the Kvrocks registry.
- `Regression` rows retain coverage in every release. `Extra` groups the additional time-series and t-digest families. `Review` identifies management, diagnostic and storage-specific commands outside the supplied list. The plan below specifies how to dispose of both groups.

## Sequence and dependencies

| Work | Deliverable | Requires |
| --- | --- | --- |
| P0 | Reference contracts and LunaTV regressions | Integrated pilot on main |
| P1 | Nine compatibility commands | P0 reference fixtures |
| P2 | Remaining string and hash commands, key expiry and unlink | P1 |
| P3 | Set, list and sorted-set operations, typed cursors | P0 collections and shared work limits |
| P4 | Namespaces, keyspace operations, portable values, field expiry | P2 and P3 for all-type validation |
| P5 | Introspection, connection controls, administration | P0 metadata, P4 for scoped controls |
| P6 | Bit operations, geo, probabilistic structures, sorted integers, JSON | P2, P3 and P4 |
| P7 | Blocking commands, Pub/Sub and streams | P3, P4 and P5 session controls |
| P8 | Lua and functions | P4 and P5 with shared transaction execution |
| P9 | Search | P4 and P6 hash/JSON indexing, durable change capture |
| P10 | Replication and controlled promotion | P4 and durable change capture, replay coverage for each enabled type |
| P11 | Cluster mode | P10 plus key extraction for all enabled commands |

Phases indicate dependency order. P2 and P3 can overlap, as can P6, P7 and P8 once their prerequisites land. Begin with a standalone release. Replication and cluster mode each require an independent deployment qualification.

## Architecture

**Selected design** — Expand the existing typed command registry and ordered executor. The alternative is one service per family with its own commit path. That design requires coordination across independent commits for `EXEC`, Lua, multi-key writes and secondary indexes. Keep one transaction owner and separate only delivery, waiting and background work.

Proposed interfaces, introduced when their first caller lands

```rust
// command.rs
impl Spec {
    fn keys<'a>(&self, args: &'a [Bytes]) -> Result<KeyAccess<'a>, Reply>;
    fn allowed(&self, context: ExecutionContext) -> bool;
}

// keyspace.rs and collections/
struct Scope { namespace: NamespaceId, epoch: u64 }
struct Effects { reply: Reply, wake: Vec<WaitKey>, pushes: Vec<Push> }
async fn evaluate(txn: &Txn, scope: Scope, command: DataCommand,
                  now: i64, work: &mut WorkBudget) -> Result<Effects, StorageError>;
```

- [Command parsing](../../src/command.rs) owns syntax, aliases, read/write keys, context restrictions and metadata for introspection and routing. Handle variable key layouts such as store destinations and script key counts. Keep one typed operation per behavior and adapt distinct legacy replies at the boundary.
- [Session](../../src/session.rs) owns protocol, authentication, namespace and transaction queue. [Server](../../src/server.rs) owns socket lifetime, bounded output and cancellation. One ordered socket writer serializes replies and pushes.
- [Engine](../../src/engine.rs) owns admission, command time, ordering, waiter transitions and the durable reply barrier. [Transactions](../../src/transaction.rs) share evaluation and WATCH invalidation with direct commands. Preflight limits and type errors before staging a command's writes, including within EXEC. Publish state-dependent effects after durability even if the issuing client disconnects. No socket waits or external calls inside a transaction.
- [Storage](../../src/storage/mod.rs) owns root replacement, generations, expiry, reclaim and format markers. Resolve the current namespace epoch in order. Scope snapshots, watch revisions, cursors, maintenance, indexes and migration consistently. Keep the default namespace readable on existing stores.
- Apply per-operation ceilings for rows examined, temporary bytes, mutations and output. Preserve the [existing limits](../../README.md#redis-compatibility). A bounded command must return a documented error before a partial write or misleading truncated result. Extend supported sizes in a separate measured change.

## Standalone releases

### P0 · Establish the contract and preserve LunaTV

1. Expand the inventory into option-level fixtures for each incoming family. Compare the pinned Kvrocks and Redis versions independently. Record wire types, errors, TTL effects, ordering, limits and expected differences. Keep administrative and destructive tests on disposable fixtures.
2. Main includes bounded `KEYS`, `LREM`, `LTRIM` and set/list import as of `eb496b1`. Retain the [LunaTV tests and staging evidence](../evidence/lunatv-pilot.md). Keep migration concurrency work at `c47bde4` independent. Base future importer changes on the integrated verifier.
3. Repeat the LunaTV application flow and full migration comparison before and after SIGKILL on the integrated build. Test glob and list limits, binary members, repeated list values, order, expiry, and bounds with zero partial changes. Keep the branch's staging evidence attributed to that build.

### P1 First independent command release

| Pull request | Commands | Required examples |
| --- | --- | --- |
| 1. Read-only | `STRLEN`, `EXPIRETIME` | Binary byte lengths, missing and wrong-type keys, persistent keys, absolute second rounding compared with each reference |
| 2. Conditional writes | `SETNX`, `SETEX`, `PSETEX`, `HSETNX` | Existing and expired keys, positive TTL validation, integer versus status replies, unchanged hash TTL, failed conditions under WATCH |
| 3. Atomic reads with mutation | `GETSET`, `GETDEL`, `GETEX` | Return the previous value, preserve state on type/option errors, test relative, absolute and PERSIST modes, hold replies behind a delayed WAL |

Reuse the existing expiry conversion, string and hash mutation paths. Verify direct execution, pipelining and EXEC, then reopen and compare values and deadlines. No new record tags. The first PR can carry its own P0 fixtures.

### P2 · Complete strings, hashes and simple key operations

- Binary editing with `APPEND`, `GETRANGE`, `SUBSTR`, `SETRANGE` and `LCS`. Bound sparse padding and algorithmic work before allocation. Test negative indexes and embedded nulls.
- Atomic conditions and arithmetic with `MSETNX`, `MSETEX`, `CAS`, `CAD`, `DELEX`, `INCRBYFLOAT`, `HINCRBY` and `HINCRBYFLOAT`. Check duplicate keys, overflow, decimal rendering and nonfinite results. A failed multi-key condition leaves all keys intact.
- Hash operations with `HMSET`, `HSETEXPIRE`, `HKEYS`, `HVALS`, `HSTRLEN`, `HRANDFIELD` and `HRANGEBYLEX`. Check repeated versus unique random sampling, empty fields and enumeration limits. Route `UNLINK` through logical deletion and existing resumable generation cleanup.

### P3 · Collections and multi-key operations

- Generalize [scan scope](../../src/scan.rs) to `SSCAN` and `ZSCAN`, binding continuation to type, key and generation. Check recreation, empty pages, churn and cursor expiry.
- Sets gain `SMISMEMBER`, `SPOP`, `SRANDMEMBER`, `SMOVE`, `SINTER`, `SUNION`, `SDIFF`, all three STORE forms and `SINTERCARD`. Read all inputs before replacing a destination, including when the destination is an input. Verify random replies against membership, cardinality and resulting state.
- Lists gain `LINDEX`, `LSET`, `LINSERT`, `LPOS`, `LPUSHX`, `RPUSHX`, `LMOVE`, `RPOPLPUSH` and `LMPOP`. Exercise same-key moves, negative indexes, duplicate pivots and position overflow. Implement bounded `SORT` and `SORT_RO` with explicit key extraction, ordering, projection and destination checks.
- Sorted sets gain `ZADD NX|XX GT|LT CH INCR`, `ZINCRBY`, `ZRANK`, `ZREVRANK`, `ZMSCORE`, `ZRANDMEMBER`, `ZCOUNT`, `ZLEXCOUNT`. Include score and lex ranges with exclusive bounds. Include reverse order, LIMIT and legacy aliases. Add range removal and `ZRANGESTORE`. Add `ZPOPMIN`, `ZPOPMAX`, `ZMPOP`, `ZINTER`, `ZUNION`, `ZDIFF`, their STORE forms and `ZINTERCARD`. Test weights, aggregation, ties, infinities and invalid option combinations. Verify member and score indexes agree after every mutation and crash. Extend migration to sorted sets with exact member and score comparison.

### P4 · Keyspace, namespace isolation and portable data

1. Resolve `NAMESPACE` credentials to a scope. Specify `SELECT`, `MOVE` and `MOVEX` from observed transcripts. Test identical binary names across scopes, token revocation, cursor reuse and WATCH isolation.
2. Add `DBSIZE` and `RANDOMKEY` over live keys with explicit scan bounds. Give privileged `FLUSHDB` and `FLUSHALL` atomic epoch replacement and resumable retirement. Invalidate old watches and cursors. Verify old data cannot reappear on restart.
3. Implement `RENAME`, `RENAMENX` and `COPY` across every enabled value type. Child rows include the key. A root-only move loses the collection contents. Preflight bounded relocation into fresh generations and preserve the correct absolute deadline. Test aliasing, replace and overwrite cleanup.
4. Pin a portable payload version for `DUMP` and `RESTORE`. Validate lengths, type tags, checksum, TTL, ABSTTL and REPLACE before mutation. Exercise both directions with reference-generated payloads. Reject unsupported codecs explicitly.
5. Add field deadlines with `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME` and `HPERSIST`. Key the expiry index by scope, hash generation, field and deadline. Recheck on sweep. Cover overwrite, live counts, last-field deletion, scan visibility, WATCH and deadline preservation after migration.

### P5 · Introspection and operator controls

Generate bare `COMMAND`, COUNT, INFO and GETKEYS from the registry. Extend `CLIENT` with LIST, INFO, KILL, REPLY, PAUSE and UNPAUSE alongside existing name and metadata forms. Add RESET and TIME. Implement `INFO`, MEMORY, OBJECT, STATS, LATENCY, SLOWLOG and MONITOR using measured values with bounded retention and redaction. Probe each subcommand, including authorization and disabled modes.

Define a separate operator capability before exposing privileged commands. Support validated `CONFIG` reads, changes and persistence for mapped settings. Report unsupported backend-specific fields accurately. Test redaction, unauthorized mutation, invalid update rollback, session cancellation and restart behavior.

## New types and services

### P6 · Data types

Ship these as separate slices with type-specific migration and recovery fixtures. The inventory enumerates each family member.

| Slice | Representation and test gate |
| --- | --- |
| Bitmaps and bitfields | Reuse binary strings for GETBIT, SETBIT, BITCOUNT, BITPOS, BITOP, BITFIELD and BITFIELD_RO. Check byte order, sparse offsets, signed widths and wrap, saturate and fail modes. |
| Geo | Use sorted-set scores for GEOADD, GEOPOS, GEOHASH, GEODIST, radius, search and store variants. Check reference scores, distance tolerances, boundary coordinates, units and tie ordering. |
| HyperLogLog | Implement PFADD, PFCOUNT and PFMERGE with versioned encoding. Verify string interoperability, invalid payloads, merge idempotence and cardinality estimates on fixed inputs. |
| Sorted integers | Implement the SI family with an ordered integer codec. Check numeric extremes, reverse rank and value ranges, existence, count and deletion. |
| Bloom filters | Implement BF reservation, insertion, membership, multi-item operations, cardinality and metadata. Bound growth. Check no false negatives after reopen and measure false positives on a fixed corpus. |
| JSON | Implement the JSON family in slices for paths and document updates, arrays and objects, numbers and strings, then multi-key, RESP and diagnostic forms. Bound depth and result size. Test path multiplicity, missing versus null, numeric fidelity and atomic failure. |
| Additional inventory | Schedule TS and TDIGEST separately after P6 core types. Cover sample retention, labels, range aggregation and rule replay for time series. Check sketch merge, rank and quantile error against the pinned reference. |

### P7 · Waiting, messaging and streams

1. Implement a bounded FIFO waiter registry owned by the engine. Check for an empty result and register in the same ordered step. Release execution capacity while parked. Re-evaluate in order after durable writes. Resolve wakeup, timeout, disconnect and fencing exactly once. Cover `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX` and `BZMPOP`. Test multi-key priority and nonblocking behavior inside EXEC.
2. Add Pub/Sub channel, pattern and shard subscriptions, unsubscribe, publication, introspection and the pinned multi-publish form. Bound queues per connection. Test RESP2 subscribed mode, RESP3 push interleaving, slow readers, disconnect cleanup and scope isolation. Treat messages as ephemeral. Add cross-shard routing in P11.
3. Add streams in two releases. First implement ordered IDs, append, range, length, delete, trim, read and ID management. Then persist groups, consumers, pending entries, acknowledgements and claims. Reuse waiters for XREAD and XREADGROUP. Check monotonic IDs, redelivery, trimming pending entries and group recovery across process kills.

### P8 · Lua and functions

Implement EVAL, EVALSHA, read-only forms and SCRIPT cache management before FUNCTION, FCALL and FCALL_RO. Sandbox execution with explicit CPU, memory, output, key and command limits. Reject blocking, privileged and recursive operations. Use the same transaction, clock and work limits as direct commands. Test runtime errors after successful writes against the reference. Persist function libraries and resolved write effects. Recovery and replicas must never execute user code again.

### P9 · Search

Start with an atomic change record in the same transaction as each relevant mutation. Share this mechanism with P10. Use a stable ordered offset and retain changes until registered consumers advance or are explicitly rebuilt. Bootstrap from a snapshot with a known offset. Catch up before publishing an index.

Implement FT index creation, listing, introspection, drop, tag enumeration, search and explain, then SQL forms. Pin schemas, query operators and result ordering with the target fixture. Keep indexed state consistent with updates, expiry, namespace flushes and deletes. Enforce the chosen visibility boundary on reads, cap query work and compare incremental results with a full rebuild after interruption.

### P10 · Replication

Start with one primary and one isolated read-only replica on distinct storage prefixes. Specify identity, offsets, retained history and acknowledgement semantics for REPLICAOF, SLAVEOF, ROLE, REPLCONF, PSYNC and WAIT. Test Kvslate-to-Kvslate synchronization separately from any cross-product wire compatibility claim. Bootstrap a checkpoint at a recorded offset and replay durable effects, including absolute deadlines, deletes, functions and namespace changes. Deduplicate replay, detect gaps and force a full resync when history is missing.

Promote only after fencing the old writer, withdrawing existing connections and proving the replacement covers the required acknowledged history. Pause on uncertainty. Test interrupted sync, partitions, lag, stale writers and replay under the [handoff contract](writer-handoff.md). Publish the measured data-loss and availability limits of each mode.

### P11 · Cluster mode

Give each shard one writer and an independent storage prefix. A versioned topology authority owns slot assignments, ownership epochs and migration state. Implement CLUSTER, CLUSTERX, hash tags, MOVED, ASK, ASKING, READONLY and READWRITE. Validate all command, transaction, script and store keys before mutation. Reject unsupported cross-slot operations atomically.

Move one slot at a time using snapshot copy, ordered catch-up, fenced ownership transfer and a verified route change. Recover interrupted moves from the recorded epoch. Test resharding with live traffic, stale topology, partitions, sharded Pub/Sub and client redirect loops. Require one serving writer per slot throughout.

## Release and rollback rules

Each work item has two deliverables, an implementation and a versioned compatibility report. The report identifies the exact command forms, supported contexts, limits, migration status, build and test transcripts.

- **Behavior.** Extend [wire tests](../../scripts/check.py) and [client smoke](../../scripts/client-smoke.py) for both protocols. Include malformed input, empty and binary values, wrong types, limit boundaries, WATCH, EXEC, errors and disconnects. Use invariant checks for unordered, approximate and randomized results.
- **Persistence.** Extend [WAL fault tests](../../tests/object_store_faults.rs) and [crash tests](../../tests/durability.rs). Verify no premature dependent replies, exact acknowledged recovery and bounded cleanup after replacement. Check overload and slow-client isolation.
- **Formats.** For every incompatible layout, atomically activate a new format marker with its first write. Test existing stores, mixed records, old-binary rejection, interrupted cleanup and restore of a pre-upgrade checkpoint into a fresh prefix. Reconcile later writes before rollback.
- **Migration.** Track command support, portable serialization and logical import independently. Extend [inspect, copy and verify](../runbooks/KVROCKS_MIGRATION.md) per representable type. Reject unsupported types or missing fidelity at preflight. Require exact comparisons before and after fresh reopen, including expirations and ordering.
- **Operations.** For every `Review` row, record the intended operator task, a supported implementation, a documented equivalent or an explicit unsupported result with rationale. Never return success for a no-op backend control. Keep the [preview release decision](CLOUD_PREVIEW_PLAN.md) independent from broad command coverage.
