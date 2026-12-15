# Kvrocks parity · lane T

The sets lane started at `57bf10c`. Each command group passed the family check and `scripts/parity-p0.sh` at the revision that fast-forwarded into `main`.

| Merged revision | Commands and forms |
| --- | --- |
| `b7ba51d` | `SMISMEMBER` |
| `9f1a6d5` | `SPOP`, `SRANDMEMBER` |
| `67ebd3b` | `SMOVE` |
| `7054ecf` | `SINTER`, `SUNION`, `SDIFF`, `SINTERSTORE`, `SUNIONSTORE`, `SDIFFSTORE`, `SINTERCARD` |
| `e8d8e68` | `COMMAND GETKEYS SINTERCARD` |
| `b5aa7be` | `SSCAN` |

The shared commit `160168e`, **Support set generations in typed scan cursors**, updates `src/command/scans.rs` and `src/scan.rs`. SSCAN uses the type, key and generation binding added by lane Z in `0cfb929`. Set mutations use the existing set representation, generation retirement, expiry and durable reply path.

## Reference differences

- Redis 7.2.17 and Kvslate matched the tested membership, sampling, move and algebra results within Kvslate's work ceilings. Kvslate limits request framing, examined and staged members, temporary bytes and replies. Its SSCAN has bounded pages, binary MATCH and opaque, expiring continuations. It rejects negative, mismatched and unknown tokens that Redis can interpret as numeric cursors.
- Kvrocks 2.17.0 wraps wrong-type errors and differs on arity and numeric parsing. A zero-count random command on a wrong-type key returns an empty reply. SMOVE returns zero when the distinct destination already has the member even though it removes the member from the source. A present same-key move invalidates WATCH, and an aborted RESP2 EXEC is a null bulk.
- Kvrocks can stop intersection commands on a missing input ahead of a wrong-type input. In that case its STORE form deletes the destination. SINTERCARD has different LIMIT bounds and argument errors. For COMMAND GETKEYS it also validates trailing options. In SSCAN it restarted on nonnumeric cursors, accepted NOVALUES, and returned all members for the tested `*\x00*` pattern.

The [compatibility report](../../compatibility/sets.md) records the exact tested forms, reply types and bounds.

## Validation

- `PYTHONPATH=scripts python3 -m wire_checks.sets` compared typed RESP2 and RESP3 replies with the pinned Redis and Kvrocks images. It exercised direct commands, pipelines, WATCH and EXEC, binary and missing data, wrong types, and work-limit failures with intact data and deadlines. Acknowledged mutations and invalidated cursors were checked after killing and reopening the writer.
- Random replies were checked for membership, cardinality, multiplicity and resulting state. An additional local seeded probe checked 720 algebra and STORE sequences per pin across both protocols.
- [P0](../../scripts/parity-p0.sh) passed for every merged command unit. It covered format, strict Clippy, Rust tests, local wire checks, client and TLS smoke, qualification, backup, format rollback, migration faults and expiry, and the Linux arm64 LunaTV rehearsal. The final migration verifier matched 1,000 records before and after SIGKILL with zero missing, unexpected or mismatched keys. The final gate passed 28 active Rust tests and all 12 LunaTV scenarios. The three live S3 tests were outside the local gate.
- Gate logs are under `target/parity-sets/` in the lane worktree. The final SSCAN gate log and qualification and LunaTV JSON use the merged revision in their filenames. Linux release builds used a lane-local Docker target volume.
