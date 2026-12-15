# Kvslate implementation plan

Kvslate is a Redis-compatible key-value server in Rust, with SlateDB as its embedded storage engine and AWS S3 as its first cloud target. The first release serves one logical database from one active process and one object-store prefix. A replacement process can recover from that prefix with an empty local disk. The compatibility target is a published subset of Redis 7.2, with Redis 7.2.17 as the differential test reference. Every data reply reflects a recoverable state. If a client disconnects before a reply, its write can survive.

These are proposed starting points for an empty project. Expect writes to take at least the time needed to reach the configured durability boundary. Measure S3 latency and request cost before setting throughput or latency targets. The target is an object-store-backed database for Redis clients. [SlateDB use cases](https://slatedb.io/docs/get-started/introduction/) · [SlateDB tuning](https://slatedb.io/docs/operations/tuning/) · [Redis 7.2.17 source](https://github.com/redis/redis/tree/7.2.17)

## What to borrow

| Project | Evidence and application to Kvslate |
| --- | --- |
| Apache Kvrocks | Its metadata and generation-scoped subkeys support incremental collection updates and make logical deletion independent of collection size. Adopt that ownership model, binary prefixes and the per-command compatibility matrix. Translate RocksDB column families into explicit key classes and give record reclamation to a Kvslate maintenance worker. [Storage design](https://kvrocks.apache.org/community/data-structure-on-rocksdb/) · [Supported commands](https://kvrocks.apache.org/docs/supported-commands/) |
| PikiwiDB | The Blackwidow design details per-field hash rows, versioned deletes, ordered list positions and two sorted-set indexes. Borrow its concrete data-structure layouts and use its storage-design proposal as a second reference for binary-safe component encoding. Test the protocol and data format with embedded zero bytes. [Blackwidow design](https://github.com/OpenAtomFoundation/pikiwidb/blob/e5887a5bc3a4d60511b1304fe1dc506d053e6529/docs/design/blackwidow_en.md) · [Storage design discussion](https://github.com/OpenAtomFoundation/pikiwidb/discussions/2052) |
| DistributedIO Titan | Titan keeps typed Redis operations above TiKV transactions, distinguishes logical scope from the storage engine, and persists expiry and reclamation work. Adopt one typed key scope and durable work queues. Titan's proposal to shard hash counts also identifies a workload to measure before optimizing hot hash metadata. [Database and transaction path](https://github.com/distributedio/titan/blob/97868f5d24e0c13621658fbcb712064fec59e8be/db/db.go) · [Expiry](https://github.com/distributedio/titan/blob/97868f5d24e0c13621658fbcb712064fec59e8be/db/expire.go) · [Reclamation](https://github.com/distributedio/titan/blob/97868f5d24e0c13621658fbcb712064fec59e8be/db/gc.go) · [Hash design](https://github.com/distributedio/titan/blob/97868f5d24e0c13621658fbcb712064fec59e8be/proposals/hash-design.md) |
| SlateDB | Reuse transactions, bytewise range scans, object-store WAL and replay, writer fencing, caching, compaction, metrics and checkpoints. Keep the adapter concrete and use SlateDB's re-exported object-store types. Read the tagged source when deciding API semantics. [SlateDB v0.18.1](https://github.com/slatedb/slatedb/tree/v0.18.1) · [Data modeling](https://slatedb.io/docs/operations/data-modeling/) · [Checkpoints](https://slatedb.io/docs/design/checkpoints/) |
| Apache DataFusion | Give each subsystem a small typed API. When there is more than one crate, share Cargo settings. Use file-driven SQLLogicTest fixtures for external behavior. Kvslate's equivalent is a transcript of Redis commands and typed replies that can run against both servers. [Workspace manifest](https://github.com/apache/datafusion/blob/7869e46db3afde840a4f09f7685a7c4c54d39e11/Cargo.toml) · [Testing guide](https://datafusion.apache.org/contributor-guide/testing.html) |

Research snapshot on 2026-12-14 covered Kvrocks `69048ff`, PikiwiDB `e5887a5`, Titan `97868f5`, DataFusion `7869e46`, and the released SlateDB `v0.18.1` tag `7351512`. [Kvrocks source](https://github.com/apache/kvrocks/tree/69048ffde5913677adcd4dbbf640e0f145372706) · [PikiwiDB source](https://github.com/OpenAtomFoundation/pikiwidb/tree/e5887a5bc3a4d60511b1304fe1dc506d053e6529) · [Titan source](https://github.com/distributedio/titan/tree/97868f5d24e0c13621658fbcb712064fec59e8be) · [DataFusion source](https://github.com/apache/datafusion/tree/7869e46db3afde840a4f09f7685a7c4c54d39e11) · [SlateDB release metadata](https://crates.io/api/v1/crates/slatedb/0.18.1)

## Execution design

| Shape | Rust sketch | Tradeoff |
| --- | --- | --- |
| Ordered executor with a durability barrier | `Engine::execute(ScopedCommand)` submits to a bounded queue. One task orders data commands and maintenance, opens a transaction per command, and passes the result plus sequence to the reply stage. | Unified ordering, one clock sample per command, straightforward expiry and multi-key semantics, native WAL batching across committed commands. Cold object reads can delay queued commands. |
| Concurrent transaction per command | The engine replaces the executor lane with a transaction runner. `run_attempt(&Store, &ScopedCommand, UnixMillis) -> Result<PendingReply, AttemptError>` owns one `SerializableSnapshot` transaction, and the runner owns conflict retries and publication through the same durability barrier. | Independent keys can execute in parallel. Validation must cover absent keys, ranges and no-op replies. Expiry near a concurrent update needs a defined serialization point. Retries and time changes add behavior to verify. |

Start with the ordered executor. It serializes evaluation and in-memory commit, then releases the execution lane while the connection waits for durability. SlateDB can flush several independent transactions together. For the first spike, keep a test configuration that waits for durability while holding the lane. Compare both under injected faults before enabling overlapping waits. Use queue wait and cold-read measurements to decide whether to prototype the concurrent shape. A transaction spanning several client commands is a separate optimization requiring per-command staging and isolation from runtime errors. Start with one transaction per command, including one transaction for a multi-key command.

```mermaid
flowchart LR
    Client[Redis client] --> Server[Session and RESP codec]
    Server --> Parse[Typed command and scope]
    Parse --> Engine[Bounded ordered engine]
    Maintenance[Expiry and reclamation] --> Engine
    Engine --> Store[SlateDB transaction]
    Store --> S3[WAL and SSTs on S3]
    Store --> Gate[Durable sequence barrier]
    Gate --> Server
```

### Rust modules and ownership

Start with one Cargo package. Use a library for internal modules and integration tests. Use a `kvslated` binary for configuration and startup. Use Rust 2024, Tokio, `bytes`, `tracing` and typed errors. Pin SlateDB to `0.18.1` for the first spike, commit the application lockfile, and verify the supported Rust toolchain in CI. Use `pub(crate)` for implementation details and expose capabilities only as callers need them. Grow into a Cargo workspace when there is a second real package boundary. [Cargo workspace reference](https://doc.rust-lang.org/cargo/reference/workspaces.html) · [Tokio graceful shutdown](https://tokio.rs/tokio/topics/shutdown)

| Module | Ownership |
| --- | --- |
| `resp` | Incremental bounded framing and RESP2/RESP3 reply encoding. Binary argument bytes survive parsing. |
| `server` | Connection and byte budgets, session protocol/auth/DB, in-order response writes, startup and shutdown. The connection applies session changes in command order. |
| `command` | One command registry with arity, parsing and supported options, key positions where declared, and metadata consumed by command introspection and compatibility tests. Typed arguments enter the engine. |
| `engine` | Ordered execution, admission bounds, command time, transaction lifecycle, durability eligibility and health. `keyspace`, `strings` and `hashes` implement semantics using scoped storage operations. |
| `storage::{codec, rows, slate}` | Format version, ordered key and record encoding, typed row APIs, concrete SlateDB transactions and error classification. Engine owns the writer and shares its status with serving tasks. |
| `maintenance` | Timers, budgets and metrics for expiry and reclamation. Work enters the engine queue and uses the same transaction boundary as client commands. |

```rust
struct LogicalDb(u16);
struct Key(Bytes);
struct Field(Bytes);
struct UnixMillis(i64);

enum DataCommand {
    Keyspace(KeyspaceCommand),
    String(StringCommand),
    Hash(HashCommand),
}

struct ScopedCommand {
    db: LogicalDb,
    command: DataCommand,
}

impl Engine {
    async fn execute(&self, request: ScopedCommand) -> Result<DataReply, ExecuteError>;
}

impl Store {
    fn begin(&self) -> Result<StoreTxn, StorageError>;
}

impl StoreTxn {
    fn snapshot_seq(&self) -> u64;
    async fn get_meta(&self, db: LogicalDb, key: &Key) -> Result<Option<Meta>, StorageError>;
    async fn get_field(&self, key: &HashFieldKey) -> Result<Option<Bytes>, StorageError>;
    async fn commit(self) -> Result<Commit, StorageError>;
}

enum Commit {
    NoWrites { snapshot_seq: u64 },
    Applied { sequence: u64 },
}
```

These are interface sketches. Add typed row writes and bounded scans to `StoreTxn` as their first callers arrive. Family handlers receive one transaction and one command timestamp. An error aborts the entire command transaction, including any writes the handler staged before discovering the error. The engine carries the reply's observed sequence alongside the reply, including state-derived semantic errors. TCP framing choices and authentication belong to the session. Storage failures map to explicit command or connection outcomes at the server boundary. Test the concrete storage path by injecting an in-memory, local, or fault-controlled object store.

### What a Redis reply guarantees

1. The executor takes the next admitted data command, samples time once and opens a SlateDB `IsolationLevel::Snapshot` transaction. Use its fixed memory-visible snapshot for the command, including multi-key reads, with dirty reads disabled. Maintenance uses the same lane. A command reads and stages all of its logical changes before commit.
2. A nonempty commit yields a `WriteHandle` and its sequence after in-memory application. The execution lane can advance at this point. A successful empty commit, a read, or a state-dependent error carries the transaction snapshot sequence. Because the execution lane orders both reads and writes, a later command can depend on an earlier applied command even while its reply waits.
3. Release a data reply only when `DbStatus.durable_seq` covers its observed sequence and the instance remains healthy. Use `Db::subscribe()` for waits, with a deadline and observed close state. Confirm this watermark agrees with `WriteHandle::await_durable()` in the spike. Redis-shaped argument errors and session-only replies can return without a storage wait. Keep in-flight count and byte permits through execution and durability resolution. Bound completed responses waiting for the socket separately, and release their byte permits on delivery or disconnect. TCP responses remain in request order within each connection.
4. Once execution starts, the engine owns the work through commit classification even if the client disconnects. A full queue rejects admission with a documented retryable error before execution. A lost reply or uncertain commit closes the affected connection. A storage state that leaves the executor unable to determine whether an operation applied closes admission and triggers supervised recovery. Fencing, fatal storage errors, and a stalled durability frontier beyond the configured service budget also fail readiness. Automatic command replay requires a positive guarantee that the prior attempt failed before application. The first ordered executor treats a transaction conflict as a violated ownership invariant.

SlateDB 0.18.1's default reads include committed in-memory state. Its `Remote` filter is evaluated against the durability frontier and can read below a transaction's start sequence while earlier writes await a flush. Reading the committed snapshot preserves the ordered read-modify-write chain. The reply barrier keeps the chain recoverable. Test two increments followed by a `GET` and a failed `SET NX` while the WAL is paused. After release, the final value is two, each reply reflects its command's turn, and acknowledged state recovers. Include the race between subscribing and advancing the frontier, plus shutdown with outstanding durability waiters. [Transaction implementation](https://github.com/slatedb/slatedb/blob/v0.18.1/slatedb/src/db_transaction.rs) · [Read sequence selection](https://github.com/slatedb/slatedb/blob/v0.18.1/slatedb/src/reader.rs) · [Durable sequence and close status](https://github.com/slatedb/slatedb/blob/v0.18.1/slatedb/src/db_status.rs) · [Error model](https://slatedb.io/docs/operations/errors/)

## Persisted keyspace and expiry

Keep one root row per logical key across all Redis types. Root values carry a record version, a type tag, an optional absolute Unix-millisecond deadline and a type payload. Store strings inline so a common `GET` needs one lookup. Hash roots store the current generation and exact field count. Store one row per hash field to avoid rewriting the collection on each `HSET`. Track the cost of rewriting a large inline string when only TTL changes.

Use bytewise ordering. Numeric components are big-endian. For `E(bytes)`, encode each `00` byte as `00 ff`, terminate with `00 00`, and copy all other bytes. Encode signed deadlines in numeric order by flipping their high bit before writing the big-endian bytes. Each prefix scan uses `[prefix, successor(prefix))`. The successor increments the last byte below `ff` and truncates after it. A prefix with no successor has an unbounded upper endpoint.

| Physical key | Value |
| --- | --- |
| `0x01 ∥ 0x00` | Format marker. |
| `0x01 ∥ 0x01 ∥ db:u16` | Generation high-water mark. |
| `0x10 ∥ db:u16 ∥ E(key)` | Versioned root and payload. Scan this class to enumerate logical keys. |
| `0x20 ∥ db:u16 ∥ E(key) ∥ generation:u64 ∥ E(field)` | Hash field value. The complete parent and generation form the scan prefix. |
| `0x30 ∥ ordered_deadline:i64 ∥ db:u16 ∥ E(key)` | Expiry work record with the collection generation where applicable. Order work by deadline across the keyspace. |
| `0x40 ∥ db:u16 ∥ E(key) ∥ retired_generation:u64` | Reclamation job with collection kind and exclusive resume key. |

Use checked decoding, stable discriminants, checked generation increments, bounded lengths and golden bytes. Initialize the format marker only on a verified empty store and commit it durably before serving. Reject unknown formats at open. A deployment upgrade tests old and new tool versions on a preserved fixture and states whether rollback is supported. Each new hash incarnation allocates a generation by incrementing the persistent counter in the same transaction as root creation. All ordinary writers and maintenance use the ordered executor, so generation assignment and root ownership stay atomic after restart. [SlateDB bytewise key design](https://slatedb.io/docs/operations/data-modeling/)

The root deadline is the authority for Redis expiry. Use explicit no-expiry settings on all physical rows. Every keyspace lookup uses one shared `load_live` policy and one sampled command time. Redis 7.2.17 considers a key passively expired when `now > deadline`, which allows `PTTL` to return `0` at equality. An explicit `EXPIRE` family command with `deadline <= now` deletes an existing key when its conditions pass. Test both boundaries with an injected clock and preserve Redis's nearest-second rounding for `TTL`. Use nondecreasing effective wall time within a process and absolute Unix milliseconds across reopen. Require synchronized clocks and test restarts with clock steps. A replacement whose clock runs behind the previous writer can temporarily expose an expired root that was never swept. [Redis 7.2.17 passive expiry](https://github.com/redis/redis/blob/7.2.17/src/db.c#L1727-L1744) · [Redis 7.2.17 expiration commands and TTL replies](https://github.com/redis/redis/blob/7.2.17/src/expire.c#L478-L709) · [SlateDB time and native TTL](https://slatedb.io/docs/design/time/)

Changing TTL atomically replaces or removes the old expiry entry. The expiry worker pages through deadlines strictly earlier than the current time. Inside the executor it reloads the candidate's index record and matches the root's exact deadline and applicable generation before removing a key. If the index row now represents a newer candidate, leave that row to the next pass. Logical delete, hash replacement and expiry retire the old hash generation by atomically updating the root, expiry entry and reclamation marker. Each reclamation transaction verifies that the target generation is retired, deletes a bounded page of that prefix and advances or removes the marker atomically. Recovery resumes from the durable marker. Limit the share of executor time that maintenance can use. Measure logical expiry lag. Track retired bytes and jobs separately from SlateDB tombstone compaction.

At the hash milestone, test duplicate fields and exact counts. Test deletion of the last field. Verify that updates preserve TTL. Test hash-to-string replacement. Recreate the key while cleanup for the old key waits. Sets can use member rows under the same generation scheme. Lists can use ordered element positions and root bounds. A sorted set needs member-to-score and score-to-member entries committed together, with a tested sortable score encoding and Redis-compatible tie ordering. Specify each layout when its commands are scheduled.

## Redis compatibility contract

The shipped matrix lists each command and accepted option, reply type, error class, and intentional limit. Use a pinned Redis 7.2.17 image digest for reference tests and pinned client versions for smoke tests. Answers that include the implementation name and version identify Kvslate. [RESP specification](https://redis.io/docs/latest/reference/protocol-spec/) · [Redis HELLO](https://redis.io/docs/latest/commands/hello/) · [Redis SET](https://redis.io/docs/latest/commands/set/)

| Slice | Commands and behaviors |
| --- | --- |
| Local walking skeleton | RESP2, `PING`, `ECHO`, `QUIT`, `SELECT 0`, `GET`, plain `SET`, `DEL`, `EXISTS`, and `TYPE`. Test split frames, coalesced frames and ordered pipelines. Missing bulk values, empty strings and empty keys are distinct cases. |
| Durable strings and TTL | Add `MGET`, `MSET`, `INCR`, `INCRBY`, `DECR`, `DECRBY`, `TTL`, `PTTL`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, and `PERSIST`. Match 7.2’s `SET` options `NX`, `XX`, `GET`, `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL` and `EXPIRE` modifiers `NX`, `XX`, `GT`, `LT`, including legal combinations. Test integer syntax and overflow. Test TTL sentinel values, rounding and expiry at the deadline. Check option interactions. Test reply order and repeated keys. `MGET` returns null for missing and non-string values. [MGET](https://redis.io/docs/latest/commands/mget/) · [EXPIRE](https://redis.io/docs/latest/commands/expire/) |
| Cloud preview | Add `HGET`, `HSET`, `HDEL`, `HLEN`, `HEXISTS`, `HMGET`, and size-bounded `HGETALL`. Cover default-user `AUTH`, `HELLO 2`, documented `CLIENT SETNAME/GETNAME/SETINFO` and `COMMAND INFO`. RESP2 is the advertised mode. A request for RESP3 receives `NOPROTO` with the existing session state preserved. Confirm bootstrap interaction with redis-cli, redis-rs, redis-py and go-redis in their supported modes. |
| Broader compatibility | Add RESP3 negotiation and result types, then `SCAN` and `HSCAN`, additional collections, and `MULTI/EXEC/WATCH` as separately verified features. Replication and Sentinel, cluster routing, scripting, Streams, Pub/Sub, Redis persistence formats, and wider ACL support each need a dedicated compatibility decision. |

Begin with one in-flight command per connection and bounded read-ahead. Commands from different connections can interleave between pipeline frames. Accept arrays of bulk strings and use checked arithmetic on bulk and frame lengths before allocation. Cap connections, frame bytes, argument count, outstanding work and bytes globally, and replies and writes per command. Bound response buffering and socket write time so slow clients release their resources. A later pipelining optimization must preserve read-after-write, response order, and connection command semantics. Parse command names case-insensitively as ASCII and preserve every argument byte. Validate reply shapes, including nulls and errors, at the wire boundary.

Use pinned source and differential cases to resolve option interactions. `EXPIRE` accepts `XX` with `GT` or `LT`, `NX` excludes the other flags, and `GT` excludes `LT`. `SET ... GET` checks the old value's type before evaluating `NX` or `XX`. Include database replacements and repeated arguments in the same fixture set. [Redis 7.2.17 expiry option parser](https://github.com/redis/redis/blob/7.2.17/src/expire.c#L491-L537) · [Redis 7.2.17 SET handler](https://github.com/redis/redis/blob/7.2.17/src/t_string.c#L84-L134)

For `SCAN` and `HSCAN`, a proposed numeric cursor maps to a bounded process-local continuation scoped to the database, scan type and hash generation when applicable. Each page resumes after the last examined row in a fresh snapshot. Support continuation across pooled connections. Define lifespan, capacity and error behavior before shipping, including cursor reuse, process restart and generation changes. `COUNT` is a hint. Filters can return an empty page with a nonzero cursor. An expired cursor returns an explicit error. The stable full-iteration guarantee must hold within the advertised lifetime. For `MULTI`, queue typed commands in the session. Watch each key revision in the session. Acquire the store transaction at `EXEC`. Check watches and expiry in the engine. Model queue-time errors separately from runtime command errors inside EXEC. [Redis SCAN guarantees](https://redis.io/docs/latest/commands/scan/) · [Redis transactions](https://redis.io/docs/latest/develop/using-commands/transactions/)

## Cloud serving and operations

- Use a dedicated S3 prefix and one region. Verify conditional object creation for WAL objects and fence markers with the tested provider settings. Let SlateDB manage retention within the active prefix. Local-filesystem and in-memory object stores use the same adapter for development. Qualify real S3 separately from local tests and emulators. Keep the WAL enabled. Use workload credentials, private networking, and authenticated connections with TLS or a verified private TLS terminator for cloud preview. Bind local unauthenticated development to loopback. Keep credentials and raw keys/values out of logs. [SlateDB S3 guide](https://slatedb.io/docs/tutorials/s3/) · [Tagged WAL object-store implementation](https://github.com/slatedb/slatedb/blob/v0.18.1/slatedb/src/wal/slatedb/store.rs) · [Redis network security](https://redis.io/docs/latest/operate/oss_and_stack/management/security/)
- Readiness follows successful writer open, replay, format validation and service routing ownership. On a planned handoff, withdraw the old endpoint and stop its admission before bringing up the replacement. On shutdown, stop intake, drain within a deadline, close SlateDB and join supervised tasks. On observed fencing, drop readiness, close serving connections and exit without racing to reopen the same prefix. Test stale serving during a paused writer and endpoint withdrawal. SlateDB protects the persisted writer history. The deployment owns routing and writer replacement. [SlateDB writer fencing](https://slatedb.io/docs/get-started/introduction/) · [Tagged WAL fencing implementation](https://github.com/slatedb/slatedb/blob/v0.18.1/slatedb/src/wal/slatedb/writer_init.rs)
- Define point-in-time recovery around a SlateDB checkpoint and verify a restore route into a distinct prefix before switching traffic. A checkpoint pins existing objects. A backup intended to survive bucket or prefix loss needs independent storage protection and its own restore drill. Record cold recovery time by data and WAL size. [SlateDB checkpoints](https://slatedb.io/docs/design/checkpoints/) · [Checkpoint and restore tutorial](https://slatedb.io/docs/tutorials/checkpoint/)
- Measure admission and queue wait. Measure execution time, durable reply latency and commit-to-durability lag. Record RSS, cache hits, object requests and errors. Measure expiry and reclamation age, compaction load and readiness time after restart. Publish p50/p95/p99 for warm reads, cold reads and durable writes. Record concurrency and pipeline depth. Record value size, key skew and expiry churn. Report requests and estimated object-store cost per million commands. Choose SLOs from a measured representative workload. [SlateDB tuning](https://slatedb.io/docs/operations/tuning/) · [SlateDB metrics](https://slatedb.io/docs/operations/metrics/)

## Implementation order and gates

| Order | Deliverable | Exit gate |
| --- | --- | --- |
| 0 | Pin SlateDB, reference Redis and toolchain. Record decisions for serving/durability, expiry/format and compatibility. Start with local provider and concurrency experiments. Start S3 characterization when a test bucket is available. | Compare in-memory commit, read/range visibility, no-op replies and the durable frontier with a paused WAL. Run two dependent increments. Test a second writer. Kill the process before durability. Repeat after durability but before reply. Repeat after the client receives the reply. |
| 1 | Small RESP2 daemon, registry, bounded executor, format marker, storage adapter and basic health. | `redis-cli` can write binary bytes, read them back, and read them after killing the process and reopening the same prefix. Verify fragmented requests, malformed length handling, slow-reader limits, FIFO replies and overload behavior. |
| 2 | String and TTL semantics, maintenance scheduler, durable reply barrier and cloud client bootstrap. | Differential transcripts pass for every declared option. Concurrent `SET NX` has one winner, increments show no lost updates, and `MGET` sees one side of an atomic `MSET`. Confirm no dependent reply escapes a paused WAL, including conditional failure and wrong-type. Expiration survives restart and expired records remain invisible before sweeping. |
| 3 | Hashes and resumable reclamation. | Adding hashes changes no socket or transaction ownership. Atomic metadata/field mutation, generation reuse prevention and deletion during churn pass. Bounded cleanup resumes after a forced exit and leaves a recreated key untouched. Run a soak that demonstrates queue catch-up and bounded growth for the selected workload. |
| 4 | Single-writer cloud preview on AWS S3, operations guide, compatibility matrix and measured launch limits. | Verify conditional writes and replay on real S3. Pass fault, takeover, restore and clean-disk reopen drills. Verify auth and supported clients, load/latency, cost and backlog thresholds. Publish the selected workload, deployment assumptions, observability and known compatibility differences. |
| 5 | RESP3, bounded scans and later capabilities from the matrix. | Validate RESP2-to-RESP3 negotiation, cursor guarantees and client behavior per feature. Reassess cold-read head-of-line blocking and only introduce concurrent command execution if the measured workload benefits and the Phase 0 ordering checks still pass. |

Use formatting, Clippy and locked dependency builds in CI. Use small unit/property tests for codec, TTL arithmetic and command decisions. Use file-driven TCP transcripts for end-to-end compatibility and Redis differential testing. Preserve reply type and normalize only documented nondeterminism such as hash order and a real clock's TTL window. Test randomized histories against a small independent semantic model. Run storage fault tests with a real SlateDB adapter and controlled object-store delays/failures. Fuzz the RESP decoder and persisted record decoder. Keep real S3 tests in a separate integration lane and record the region, bucket class and settings with their results. [DataFusion testing guide](https://datafusion.apache.org/contributor-guide/testing.html)

## Design review and verification

Three parallel agents drafted full plans and a fourth read and scored all three. The comparison covered upstream evidence, storage correctness, Redis fidelity, Rust boundaries and implementation gates. The ordered command-granular executor from candidate C was the base and tied the concurrent candidate A at 19/20. Candidate B scored 18/20 and contributed the single-package module boundary and same-transaction generation allocator. Candidate A contributed the sequence barrier for reads and no-op replies. The review favored C's ordered evaluation for the first release because it serializes time-sensitive commands and keeps failures scoped to one transaction. Multi-command transaction grouping increases the failure domain. Concurrent SSI requires a separate proof of expiry ordering and retry behavior. All three designs used a typed Redis layer over concrete SlateDB storage. The review used the agent models available in this environment, from one model family.

Two temporary programs compiled and ran against the published SlateDB 0.18.1 crate. An in-memory probe read a committed write in its transaction snapshot before `Remote` exposed it. After a flush, the durable sequence covered the write. The value survived reopen. A local-file object-store probe flushed a two-row transaction, committed another two-row transaction while its WAL was pending, killed the writer with `SIGKILL`, and reopened. Both flushed rows survived and both pending rows were absent in that run. A separate check exercised 156 binary keys for uniqueness, byte ordering and non-overlapping child-prefix scans. Provider fencing, production latency and cost, and wire-level Redis compatibility are release gates.
