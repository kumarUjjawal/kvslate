# Shorter quiesced Kvrocks migration

The importer migrates strings and hashes from a quiesced Kvrocks DB 0. It runs a source preflight, walks the source again to copy, and sends writes through one pipelined target connection. Verification compares the complete keyspaces and absolute deadlines. The local 1,000-key rehearsal recorded 6.260 s for copy, including preflight, and 8.920 s for copy, verification and crash reopen. The 100,000-key rehearsal provides a larger fixture. [Importer](../../src/bin/kvslate-migrate.rs) · [Local preview rehearsal](../evidence/cloud-preview.md#local-migration-rehearsal) · [100,000-key rehearsal](../evidence/kvrocks-migration.md#100000-key-run)

## Activation

Break down the deployed write pause from source freeze through route switch. Measure the source preflight and second walk, time waiting for durable target acknowledgements, independent verification, reopen and route changes. Compare repeated runs under a fixed profile with representative key and hash sizes, expiry windows and a declared pause budget. Activate this plan when repeated source walks account for a budget miss after preview tuning. The importer currently uses raw TCP. Use a private tunnel that verifies the remote certificate and hostname and exposes only loopback endpoints to the importer. [Quiesced copy runbook](../runbooks/KVROCKS_MIGRATION.md#quiesced-copy) · [Cloud preview migration milestone](CLOUD_PREVIEW_PLAN.md#milestone-4-rehearse-and-cut-over-one-migration)

## Design

**One complete frozen export.** An importer module owns capture and validation of a private, bounded artifact. It reuses the existing inventory walk and encodes each deduplicated record with its binary key and payload, type, absolute deadline and canonical fingerprint. Capture succeeds only after a complete traversal with copyability checks. Publish a completion record with the attempt and source identities, freeze reference, format version, record count and integrity digest. Partial, foreign or corrupt artifacts cannot authorize copy or verification. The operator owns the write freeze and keeps it in place through cutover. [Kvrocks command support](https://kvrocks.apache.org/docs/supported-commands/) · [Absolute expiry replies](https://redis.io/docs/latest/commands/pexpiretime/)

```rust
// kvslate-migrate, frozen export path
fn capture(source: &mut Connection, freeze: &Freeze, limits: ExportLimits)
    -> Result<FrozenInventory>;
fn apply(export: &FrozenInventory, stage: &mut Connection) -> Result<CopyReport>;
fn verify_export(export: &FrozenInventory, stage: &mut Connection,
                 source: &mut Connection) -> Result<Comparison>;
```

`apply` streams the artifact into an empty, isolated staging prefix through the current encoder and acknowledgement validator. Preserve `SET PXAT` and the final `PEXPIREAT` for a hash. `verify_export` compares the complete target keyspace independently against the captured records, including after reopen. For an expiry exception, require the captured deadline to have passed and confirm absence on both endpoints. Keep the existing memory and protocol limits. Add a disk limit. Restrict access to the artifact. Remove it when its retention period ends. Keep raw keys and values out of reports. [Importer](../../src/bin/kvslate-migrate.rs) · [Absolute expiry updates](https://redis.io/docs/latest/commands/pexpireat/)

**Repeated live walks and bounded target workers.** Keep `Inventory` as the coordinator's source of truth and dispatch each complete record through `CopyPool::enqueue(record)`. Each worker owns one ordered target connection and the full sequence of commands for each key, including its hash expiry. Share record and byte budgets across workers and drain all replies before reporting success. This is the simpler preview option when target acknowledgements dominate. It preserves the existing repeated source checks and leaves their time in the pause. [Redis pipelining](https://redis.io/docs/latest/manual/pipelining/)

## Milestones and gates

1. Measure each stage on the existing copy path over the qualified transport. Rehearse the write freeze, closing bypasses and draining outstanding writes before capture. A single walk cannot detect every write to an already-visited key if the freeze fails.
2. Run capture and export verification in shadow alongside the original independent source and target verifier. Compare complete results for paged hashes and binary records. Test duplicate and empty scan pages. Compare source drift and extra target keys. Test deadlines that pass during capture, apply or reopen. Inject truncated or wrong-attempt artifacts, disk exhaustion and lost replies mid-hash and after expiry assignment. On ambiguous writes, keep the failed prefix isolated and retry from a new empty prefix with a new capture. [Rehearsal script](../../scripts/kvrocks-migration.py) · [SCAN semantics](https://redis.io/docs/latest/commands/scan/)
3. Require the same result as the original verifier. Before and after SIGKILL reopen, require zero unexplained missing or unexpected records. Require zero unexplained changes to records or deadlines. Promote the shorter path only with a demonstrated write freeze and a measured end-to-end pause within budget. Keep the current `copy` and `verify` path as fallback. Restore source service before cutover if the attempt fails. Reversing after target-only writes requires reconciliation. Online change capture and additional types need separate work.
