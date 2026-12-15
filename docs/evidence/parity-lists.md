# Kvrocks parity · lane L

The list lane started from `57bf10c`. Each command group passed the standalone list check and `scripts/parity-p0.sh` on its rebased revision before a local fast-forward into `main`.

| Merged revision | Commands |
| --- | --- |
| 9da0636 | `LINDEX`, `LSET`, `LINSERT`, `LPOS`, `LPUSHX`, `RPUSHX` |
| 08e2dba | `LMOVE`, `RPOPLPUSH`, `LMPOP` |
| aec36c6 | `SORT`, `SORT_RO` |

The shared commit `d77f6d7`, “Allow command specs to supply dynamic keys,” changes `src/command.rs` and `src/command/connection.rs`. It lets the SORT, SORT_RO and LMPOP parsers supply dynamic `COMMAND GETKEYS` results. The other production, fixture and compatibility changes are in the lane-owned files. Mutations use the existing list representation, transaction, expiry and retirement paths. Blocking list commands are outside this wave.

## Reference differences

Tested forms and exact scope are in the [list compatibility report](../../compatibility/lists.md).

- Redis 7.2.17 can wrap oversized LSET indexes onto existing elements. Kvslate rejects those indexes. SORT uses deterministic full-byte ALPHA ordering and member-byte tie breaks. Some Redis-specific numeric spellings and set iteration order differ.
- Kvrocks 2.17.0 has different wrong-type and syntax diagnostics, LPOS COUNT output types, and RESP2 null tags for missing LMPOP and aborted EXEC. SORT differs on missing sources, numeric inputs, wildcard suffixes, GETKEYS and STORE behavior. In particular, Kvslate replaces other destination types and invalidates destination watches on successful STORE. One Kvrocks BY/ALPHA probe with missing weights closed the fixture connection, so that form is checked only against Redis.

## Validation

- The [standalone list check](../../scripts/wire_checks/lists.py) passed in RESP2 and RESP3 against the pinned image digests. It exercises direct execution, pipelining, WATCH with committed and aborted EXEC, binary data, missing and wrong-type keys, and zero partial writes on work, position or reply limits. It checks acknowledged edits, moves and stored sorts after killing and reopening the writer.
- [P0](../../scripts/parity-p0.sh) passed on all three merged revisions. The gate covered format, strict Clippy, Rust tests, local wire compatibility, clients, TLS, qualification, backup, format rollback, migration fault and expiry checks, and the Linux arm64 LunaTV rehearsal. The migration verifier matched 1,000 records before and after SIGKILL with zero missing, unexpected or mismatched keys.
- Final per-group gate logs and qualification and LunaTV JSON are under `target/parity-lists/` in the lane worktree. They use the corresponding merged revision in each filename. Linux builds reused a lane-local Docker target volume. An earlier split-cache experiment failed to resolve dependencies and was discarded. A retry passed the existing fenced-writer test after an earlier connection reset.
- An additional seeded mixed sequence on `aec36c6` matched 980 typed command replies and list-state checks against Redis 7.2.17. The sequence and output are under `target/parity-lists/`.
