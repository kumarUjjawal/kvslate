# Parallel work plan for Kvrocks parity

This plan divides the [Kvrocks feature roadmap](kvrocks-coverage.md) into lanes that separate agents can do at the same time. The [command inventory](kvrocks-2.17.0.tsv) is the source for the command lists. The roadmap is the source for design and test gates. This file adds only the division, the file ownership and the merge rules.

Baseline: `b958c1f`. Kvslate registers 60 of the 332 Kvrocks 2.17.0 command names. 272 names are absent.

## Why a foundation lane comes first

Today each new command changes the same few files:

- `src/command.rs` holds one `REGISTRY` table and the `Command` and `DataCommand` enums.
- `scripts/check.py` holds all wire checks in one file.
- `README.md` holds one compatibility table.
- `src/storage/codec.rs` holds the type tags and the format marker.

Six agents that add commands at the same time will conflict in these files on each merge. Lane F0 removes these conflicts before the other lanes start.

## Lane F0. Foundation (one agent, first, blocks all other lanes)

| Deliverable | Detail |
| --- | --- |
| Registry by family | Each file in `src/command/` owns its specs, parser and typed enum. The central registry joins the family tables. |
| Final handler signature | Add `Scope`, `Effects` and `WorkBudget` from the roadmap to the `evaluate` path. Use one default namespace and an empty wake and push list. Later lanes then write against the final signature. |
| Type hooks | The importer uses per-type read and verify hooks. The copy, dump and restore contracts below apply when P4 adds their callers. |
| Tag allocation | Reserve a type tag and a format marker number for each planned type in `src/storage/codec.rs`. A lane uses only its reserved values. |
| Fixtures by family | Split `scripts/check.py` into one fixture file for each family. Use a shared runner to compare Kvslate with Redis 7.2.17 and Kvrocks 2.17.0. |
| Reports by family | Move the command table of the README to one compatibility report file for each family. |
| P0 regression gate | Run [the local gate](#p0-regression-gate) before a merge. |

The exit gate requires the same behavior. All current tests and checks pass. Two trial commands in two different families merge with no conflict.

### Family files

For each family below, the command definition lives in `src/command/<family>.rs`, wire cases in `scripts/wire_checks/<family>.py`, and the compatibility report in `compatibility/<family>.md`. Add command cases in the owning file and use the shared `compare` or `compare_references` helpers to check typed replies. Keep [the collection runner](../../scripts/wire_checks/collections.py) focused on the shared fixture lifecycle.

| Family | Evaluator |
| --- | --- |
| `strings` | `src/strings.rs` |
| `keys` | `src/keyspace.rs` |
| `hashes` | `src/hashes.rs` |
| `sets`, `lists`, `zsets` | The matching file in `src/collections/` |
| `connection` | `src/session.rs` and the engine for ordered jobs |
| `scans` | `src/scan.rs` |

### Value hooks

Each enabled type uses the same five operations. The server uses the transaction and scope it receives from the engine. The importer uses the existing bounded RESP connection.

| Hook | Contract |
| --- | --- |
| `copy_to_new_generation` | Read the live source and check work limits before staging writes. Copy child rows to the destination key and freshly allocated generation, returning the new root value. Inline values copy without a generation. The keyspace caller owns deadline preservation, root replacement and retirement in the same transaction. |
| `dump` | Read the value from one snapshot and emit its bounded, versioned portable payload. The keyspace caller owns the payload envelope, checksum and absolute deadline policy. |
| `restore` | Decode and validate the complete payload and its limits before staging type-specific rows for the destination. Return the new root value. The keyspace caller owns TTL, REPLACE and atomic root installation. |
| `migration_read` | Read the canonical logical value from either RESP endpoint within the existing request and extraction limits. The importer checks metadata before and after the read. Unimplemented types fail preflight. |
| `migration_verify` | Feed deterministic, length-delimited logical content into the existing verifier. Sort unordered members, preserve list order and multiplicity, and include type and absolute deadline in the resulting fingerprint. |

Strings, hashes, sets and lists implement the last two hooks in [the importer](../../src/bin/kvslate_migrate/value_hooks.rs). Sorted sets need migration hooks when their importer support lands. P4 will add the first callers of the other three hooks. Values must use the [reserved tags and markers](../../src/storage/codec.rs).

### P0 regression gate

Run from the repository root.

```sh
scripts/parity-p0.sh
```

The gate runs format, strict Clippy, Rust tests, all local wire checks, client and TLS smoke, local qualification, and checkpoint and format rollback. It runs the migration fault and short-TTL checks, then verifies a 1,000-key fixture before and after SIGKILL. It builds Linux arm64 binaries in the pinned Rust image for the unchanged LunaTV rehearsal. The gate requires Python 3, Docker with Linux arm64 support, redis-cli, OpenSSL, uv, Go and the pinned Rust toolchain. Qualification and LunaTV JSON reports are written to `target/parity-f0/`.

## Wave 1. Existing types (six lanes in parallel, no new storage format)

| Lane | Scope | Commands | Owns |
| --- | --- | --- | --- |
| S. Strings | P1 strings, P2 strings, bitmaps and bitfields, HyperLogLog | `STRLEN` `SETNX` `SETEX` `PSETEX` `GETSET` `GETDEL` `GETEX` `APPEND` `GETRANGE` `SUBSTR` `SETRANGE` `LCS` `MSETNX` `MSETEX` `CAS` `CAD` `DELEX` `INCRBYFLOAT`<br>`GETBIT` `SETBIT` `BITCOUNT` `BITPOS` `BITOP` `BITFIELD` `BITFIELD_RO` `PFADD` `PFCOUNT` `PFMERGE` (28) | string module, string fixtures |
| H. Hashes | P1 and P2 hashes, then field expiry | `HSETNX` `HINCRBY` `HINCRBYFLOAT` `HKEYS` `HVALS` `HMSET` `HSTRLEN` `HRANDFIELD` `HRANGEBYLEX` `HSETEXPIRE` (10), then the nine Redis 7.4 field-expiry commands | `src/hashes.rs`, hash fixtures |
| T. Sets | P3 sets | `SMISMEMBER` `SPOP` `SRANDMEMBER` `SMOVE` `SINTER` `SUNION` `SDIFF` and the three STORE forms, `SINTERCARD` `SSCAN` (12) | `src/collections/sets.rs` |
| L. Lists | P3 lists and sort | `LINDEX` `LSET` `LINSERT` `LPOS` `LPUSHX` `RPUSHX` `LMOVE` `RPOPLPUSH` `LMPOP` `SORT` `SORT_RO` (11) | `src/collections/lists.rs` |
| Z. Sorted sets | P3 sorted sets, importer support, then geo | `ZADD` options and 26 new names from `ZCOUNT` to `ZUNIONSTORE`, `ZSCAN`, then the 10 `GEO*` names (37) | `src/collections/zsets.rs` |
| A. Introspection and administration | P5, expiry and unlink leftovers, the `Review` rows | `EXPIRETIME` `UNLINK` `COMMAND` forms, `CLIENT` forms, `INFO` `TIME` `RESET` `CONFIG` `MEMORY` `OBJECT`<br>`STATS` `LATENCY` `SLOWLOG` `MONITOR` (12), plus a written decision for each of the 20 `Review` names | `src/session.rs`, `src/server.rs`, `src/telemetry.rs` |

Lanes T, L and Z share `src/scan.rs` for `SSCAN` and `ZSCAN`. Lane Z owns the general typed cursor. Lane T adds `SSCAN` after that change merges.

## Wave 2. Cross-type work and new types (five lanes in parallel)

Wave 2 starts when Wave 1 lanes S, H, T, L and Z are merged, because lane K needs the hooks of each type.

| Lane | Scope | Commands | Notes |
| --- | --- | --- | --- |
| K. Keyspace and namespaces | P4 | `NAMESPACE` `MOVE` `MOVEX` `DBSIZE` `RANDOMKEY` `FLUSHDB` `FLUSHALL` `RENAME` `RENAMENX` `COPY` `DUMP` `RESTORE` (12) | The only lane that changes key encoding for all types. One agent. No other lane edits `src/storage/` in this wave without its review. |
| J. JSON | P6 | 25 `JSON.*` names | New type tag. Own module. |
| B. Bloom and sorted integers | P6 | 8 `BF.*` and 8 `SI*` names | Two small new types. Own modules. |
| X. Streams, part 1 | P7 | `XADD` `XRANGE` `XREVRANGE` `XLEN` `XDEL` `XTRIM` `XREAD` without block, `XSETID` `XINFO` | New type tag. Groups come in Wave 3. |
| E. Extra types | Extra | 14 `TDIGEST.*` and 16 `TS.*` names | Lowest priority. Start only if an agent is free. |

## Wave 3. Engine and session services (three lanes in parallel)

These lanes change `src/engine.rs`, `src/session.rs` and `src/server.rs`. Each lane has one owner, and the integrator merges them one at a time.

| Lane | Scope | Commands | Requires |
| --- | --- | --- | --- |
| W. Waiters and blocking | P7 | `BLPOP` `BRPOP` `BLMOVE` `BLMPOP` `BZPOPMIN` `BZPOPMAX` `BZMPOP`, blocking `XREAD`, then `XGROUP` `XREADGROUP` `XACK` `XPENDING` `XCLAIM` `XAUTOCLAIM` | Lanes L, Z and X |
| P. Pub/Sub | P7 | 9 names from `SUBSCRIBE` to `MPUBLISH` | Lane A session controls |
| U. Lua and functions | P8 | `EVAL` forms, `SCRIPT`, `FUNCTION`, `FCALL` forms (8) | Lanes K and A, shared transaction evaluation |

## Wave 4. Distributed features (serial, one lane at a time)

| Order | Lane | Scope | Requires |
| --- | --- | --- | --- |
| 1 | C. Change capture | Atomic change record in each mutation, with a stable offset | All enabled types |
| 2 | R. Replication | P10: `REPLICAOF` `SLAVEOF` `ROLE` `REPLCONF` `PSYNC` `WAIT` | Lane C, the [handoff contract](writer-handoff.md) |
| 2 | F. Search | P9: 9 `FT.*` names. Can run beside lane R. | Lane C, lanes H and J |
| 3 | G. Cluster | P11: `CLUSTER` `CLUSTERX` `ASKING` `READONLY` `READWRITE` | Lane R, key extraction for all commands |

## Roles

| Role | Count | Task |
| --- | --- | --- |
| Integrator | 1 | Owns `main`, `src/engine.rs`, `src/storage/mod.rs`, the central registry file and the tag table. Rebases and merges one lane branch at a time. Runs the full gate on each merge. Does not write family code. |
| Lane agent | 1 for each active lane | Works in its own worktree and branch. Changes only the files that its lane owns. |

## Rules for each lane

1. Create a worktree and a branch named `parity/<lane>` from current `main`.
2. Change only the files that your lane owns. If you need a change in a shared file, write the request in your report. The integrator makes the change.
3. Deliver small merge units: one command group, its fixtures, its crash test and its report rows.
4. For each command, compare with pinned Redis and pinned Kvrocks. Record each difference in the family report. A registered name alone is not parity.
5. Cover direct execution, pipelines, `EXEC` with `WATCH`, RESP2 and RESP3, wrong type, limits, and a reopen after SIGKILL.
6. Use only your reserved type tag and format marker. Activate a new marker atomically with the first write of the new type.
7. Add importer support for your type with exact comparison before and after reopen, or reject the type at preflight.
8. Before a merge request, run format, Clippy, the Rust tests, your family fixtures and the P0 regression gate.
9. Do not push. Do not use AWS. Parity work is local.

## Size

| Wave | Lanes in parallel | New command names |
| --- | --- | --- |
| F0 | 1 | 0 |
| 1 | 6 | 110, plus 20 decisions |
| 2 | 5 | 92 |
| 3 | 3 | 30 |
| 4 | 1 to 2 | 20 |
