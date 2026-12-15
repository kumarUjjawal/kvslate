# Serving performance under cold reads

The engine evaluates data jobs in order and can apply later jobs while earlier replies wait for WAL durability. A slow object read stalls evaluation itself. The local fault fixture pauses a cold `GET` in an SST fetch and shows an unrelated `SET` waiting while a separate session still answers `PING`. The cold-read audit confirms physical fetches in the Linux fixture. [Engine](../../src/engine.rs) · [Object-store fault tests](../../tests/object_store_faults.rs) · [Cold-read evidence](../evidence/cloud-preview.md#cold-read-evidence)

## Activation

Use the preview's fixed workload and budgets. After tuning cache and WAL flush, repeat the baseline at least three times with the same binary, data distribution, client count and pipeline depth. Attribute tail latency to engine queue, execution, durable publication or the connection path. Build the read prototype when traced cold point reads explain a recurring queue or latency miss. If WAL wait or single-connection pacing explains the miss, use that evidence to scope a separate experiment. [Qualification harness](../../scripts/qualification.py) · [SlateDB tuning](https://slatedb.io/docs/operations/tuning/)

## Design

**Bounded snapshot reads.** Start with standalone `GET`. The engine captures its snapshot at dequeue, after previously ordered mutations have applied, and samples the same monotonic command clock used today. A bounded worker evaluates that read while the ordered lane can continue. The session retains one in-flight command, so a later command on that socket still follows the earlier reply. The public shape stays in the existing engine API. [Session](../../src/session.rs) · [Storage transactions](../../src/storage/mod.rs) · [SlateDB 0.18.1 transaction implementation](https://github.com/slatedb/slatedb/blob/v0.18.1/slatedb/src/db_transaction.rs)

```rust
// storage/mod.rs
impl PointView {
    fn capture(db: &Db) -> Result<Self, StorageError>;
    fn sequence(&self) -> u64;
    async fn load_live(&self, key: &[u8], now: i64) -> Result<Option<Root>, StorageError>;
}

// engine.rs
struct PointRead { view: PointView, key: Bytes, now: i64 }
async fn evaluate_point_read(read: PointRead) -> Result<Reply, StorageError>;
```

`PointView` exposes the same root lookup and expiry rules through a read-only interface. Capture the view in the scheduler and move it into the worker. Release the snapshot as soon as lookup finishes. Share the `GET` reply logic with the ordered path. The engine retains request permits and publishes the result through its existing durability and health checks, including missing and wrong-type replies. Keep the current execution and durable publication deadlines. Limit the number of active snapshots with a separate small cap inside the existing request and byte limits. At the cap, use ordered evaluation before creating a snapshot. Every mutation, `WATCH`, `EXEC`, cursor operation and maintenance job continues through the ordered lane. [Keyspace](../../src/keyspace.rs) · [Durability wait](../../src/lib.rs)

**Bounded session pipelining.** If the connection limits throughput, `Engine::submit(job, bytes) -> Submission` can separate admission from waiting. `server.rs` can own a FIFO of pending responses. `session.rs` can keep authentication and transaction state. Reserve count and reply bytes until each response is written or dropped. Begin with authenticated plain data commands and enforce barriers for protocol, transaction, cursor and connection state changes. This preserves engine application order and can use depth one for rollback. It leaves a cold `GET` on the ordered lane, which is the delay the current fault fixture demonstrates. [Redis pipelining](https://redis.io/docs/latest/manual/pipelining/)

## Milestones and gates

1. Add command-class attribution to the existing qualification report. Rerun the stalled-SST fixture and record the share of delay in each stage plus object requests, memory, snapshot count and expiry/reclaim backlog. Freeze the budget and workload before comparing builds.
2. Run the `GET` path with one off-lane slot. While an SST read is blocked, show a later overwrite can apply and publish and the earlier read returns its captured value. Hold WAL and prove a snapshotted read of applied state cannot publish early. Test missing and wrong-type results, expiry at the captured time, saturation, fencing, disconnect and shutdown. Compare `WATCH`/`EXEC`, scan and same-connection transcripts with the baseline. [Durability tests](../../tests/durability.rs) · [Redis transaction behavior](https://redis.io/docs/latest/develop/using-commands/transactions/)
3. Compare bounded widths against the baseline locally, then on the qualified deployment. Require the fixed latency, throughput and error budgets. Check memory, request cost and backlog against their limits. Recover every acknowledged mutation at the existing crash boundaries. Disable the read lane to roll back through the same binary and storage format.
