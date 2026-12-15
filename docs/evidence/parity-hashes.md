# Kvrocks parity lane H

Wave 1 added ten hash commands on the existing hash records and key deadline index. The four lane files contain the implementation, fixtures and [command-by-command compatibility and limits](../../compatibility/hashes.md).

## Fast-forwarded units

| Commands | Commit | Tested main base | Hash family check | P0 |
| --- | --- | --- | --- | --- |
| `HSETNX` | `415a52f` | `94a3c0b` | Passed | Passed, 28 Rust tests and 12 LunaTV scenarios |
| `HINCRBY`, `HINCRBYFLOAT` | `9bd9135` | `415a52f` | Passed | Passed, 28 Rust tests and 12 LunaTV scenarios |
| `HKEYS`, `HVALS`, `HMSET`, `HSTRLEN` | `7787fa0` | `9bd9135` | Passed | Passed, 28 Rust tests and 12 LunaTV scenarios |
| `HRANDFIELD`, `HRANGEBYLEX` | `e378747` | `7787fa0` | Passed | Passed, 28 Rust tests and 12 LunaTV scenarios |
| `HSETEXPIRE` | `689d71c` | `547b79e` | Passed | Passed, 28 Rust tests and 12 LunaTV scenarios |

## Reference differences

- Redis 7.2.17 takes one HSETNX pair, requires canonical integers for HINCRBY and HRANDFIELD counts, and uses long-double arithmetic with fixed-point rendering for HINCRBYFLOAT. It returns nested HRANDFIELD WITHVALUES pairs in RESP3. HRANGEBYLEX and HSETEXPIRE return unknown-command errors.
- Kvrocks 2.17.0 invalidates WATCH after a no-op HSETNX and returns null for the empty HKEYS field. It emits a RESP2 null bulk for an aborted EXEC and adds `ERR Invalid argument: ` to wrong-type and some arithmetic errors. It rejects malformed increments and HSETEXPIRE TTLs during MULTI queuing. Its lex range count can truncate at 32 bits, and HSETEXPIRE deadline arithmetic can wrap.
- Kvslate preserves WATCH after a no-op HSETNX and preserves the empty HKEYS field as a bulk string. Its HINCRBYFLOAT follows Kvrocks binary64 rendering and its random WITHVALUES reply is flat in both protocols. It enforces the local row, response, request and deadline bounds before returning a result or staging a rejected write.

## Validation

- The arm64 reference fixtures used the Redis and Kvrocks image digests checked into `scripts/`, independently named containers and Docker-assigned host ports. The family check covered both protocols, typed direct replies, pipelines, WATCH/EXEC, binary and empty values, rejection without partial writes, and acknowledged data after SIGKILL.
- On the last command commit, the COMMAND probe verified arities and key positions against both pins. Kvrocks also advertises the slow flag for HKEYS, HVALS and HRANDFIELD. A deterministic supplement matched 136 binary64 increment replies and stored values against Kvrocks.
- P0 covered formatting, strict Clippy, Rust and wire suites, clients, TLS, local backup and qualification, format upgrade and rollback, and the LunaTV rehearsal. Each accepted run verified all 1,000 migration records before and after SIGKILL with zero missing, unexpected or mismatched records. Tests marked for live S3 were outside the local gate.
- Full logs, tested bases, qualification reports and LunaTV reports are in the lane worktree's `target/parity-hashes/`. Rebased candidates ran the full gate before merging. The Linux build reused a lane-specific Cargo target volume and the pinned build image.

## Wave 2

The [field-expiry design note](../../compatibility/hashes.md#wave-2-field-expiry) covers all nine Redis 7.4 commands, the field deadline index and the overwrite, sweep, migration and recovery checks.
