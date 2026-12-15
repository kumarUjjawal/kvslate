# Kvrocks parity foundation

Implemented on `parity/f0` from `278f744`. Verified code at `fcdcf5c`.

## Where to add a command

1. In [`src/command/`](../../src/command), add the command spec, parser and typed variant to its family file. The family names are `strings`, `keys`, `hashes`, `sets`, `lists`, `zsets`, `connection` and `scans`. Existing families register new specs through their own tables.
2. Implement the operation in the evaluator listed in the [lane plan](../plans/kvrocks-parallel-work.md#family-files). The data evaluator receives `Scope` and `WorkBudget`, and returns `Effects` through the ordered engine. F0 uses the default scope, the existing operation ceilings, and empty wake and push lists.
3. Add cases in the matching [wire fixture](../../scripts/wire_checks) and record the verified forms and reference differences in the matching [compatibility report](../../compatibility). Use `compare_references` for shared cases and explicit expectations for known differences. Run the family check and `scripts/parity-p0.sh` before handing off.
4. For a new value type, follow the [value hook contracts](../plans/kvrocks-parallel-work.md#value-hooks) and the [codec allocation table](../../src/storage/codec.rs). The importer uses read and fingerprint hooks for strings, hashes, sets and lists. Copy, dump and restore have documented contracts for P4.

## Merge proof

A disposable clone checked out `parity/f0` at `fcdcf5c`. Both trial branches started at that revision and merged into the clone's `parity/f0` without conflicts.

| Trial branch | Files changed | Merge commit |
| --- | --- | --- |
| `parity/f0-proof-strings` (`3a3d284`) | `src/command/strings.rs`, `src/strings.rs` | `332eaaf` |
| `parity/f0-proof-hashes` (`a8e3c26`) | `src/command/hashes.rs`, `src/hashes.rs` | `0592afb` |

The merged trial passed Clippy and a build. Seven cases matched each pinned reference, including binary lengths and missing keys or fields. Both wrong-type cases returned `WRONGTYPE` from Kvslate and Redis. Kvrocks returned the same message prefixed with `ERR Invalid argument: `. The disposable clone was removed. On the delivery branch both trial names return unknown-command errors, and the 60-entry `COMMAND` replies match `278f744` in RESP2 and RESP3, including order. A dry merge with `migration-write-pause` was also clean.

## Local gate

- Format, strict Clippy, locked build and all 25 active Rust tests passed. The suites exercised the two ignored subprocess fixtures. Three live S3 tests were outside the local run.
- All seven wire milestones passed, including 87 Redis string/expiry, 53 Redis hash, 78 Redis collection and six shared string cases against each pin. Local client smoke, TLS, backup, qualification and the format 1 to 2 upgrade and rollback drill passed.
- Migration fault and expiry checks passed. The verifier matched all 1,000 records before and after SIGKILL with zero missing, unexpected or mismatched keys. The unchanged LunaTV rehearsal passed 12 scenarios with the Linux arm64 build, including TLS and restart.
- Local evidence is under `target/parity-f0/` in `gate-final.log`, `merge-proof-final.log`, `command-metadata-final.log`, `lunatv.json` and `qualification.json`.
