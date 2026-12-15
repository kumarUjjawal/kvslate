# Kvrocks parity wave 1 · Strings

Lane S added 28 commands to the string family. All writes use the existing string root and ordered durable commit path. The five command groups touch only the lane's registry, evaluator, fixture and report. The separate shared commit changes `src/command.rs` and `src/command/connection.rs` for `BITOP` key positions. `MSETEX` uses the dynamic extraction introduced by the lists lane. [Compatibility report](../../compatibility/strings.md).

| Fast-forwarded commit | Commands | Gate |
| --- | --- | --- |
| `aec0907` | `STRLEN`, `SETNX`, `SETEX`, `PSETEX`, `GETSET`, `GETDEL`, `GETEX` | String fixture and P0 passed |
| `3c4ce33` | `APPEND`, `GETRANGE`, `SUBSTR`, `SETRANGE`, `LCS` | String fixture and P0 passed |
| `cd90308` | Shared support for explicit first-key positions | String fixture and P0 passed |
| `17a5bf2` | `MSETNX`, `MSETEX`, `CAS`, `CAD`, `DELEX`, `INCRBYFLOAT` | String fixture and P0 passed |
| `3221a6a` | `GETBIT`, `SETBIT`, `BITCOUNT`, `BITPOS`, `BITOP`, `BITFIELD`, `BITFIELD_RO` | String fixture and P0 passed |
| `35c9c65` | `PFADD`, `PFCOUNT`, `PFMERGE` | String fixture and P0 passed |

## Reference differences

- Redis 7.2.17 lacks `MSETEX`, `CAS`, `CAD` and `DELEX`. Kvslate implements the tested Kvrocks forms, including both XXH3-64 digest conditions. `INCRBYFLOAT` follows Kvrocks binary64 rounding and formatting. Redis uses extended precision and supports a wider numeric domain.
- Kvrocks 2.17.0 uses distinct expiry and wrong-type diagnostics. It parses `GETEX` expiry before lookup, can invalidate watches on failed or same-value commands, and returns null bulk for a RESP2 `EXEC` abort. It can return null for empty string ranges where Redis returns an empty bulk string.
- Kvrocks native bitmaps differ from Redis and Kvslate strings in type, supported `BITOP` inputs, bitfield byte order and several edge cases. `COMMAND GETKEYS BITOP` returns the destination and sources in order on all three servers. Kvslate and Kvrocks use the declared count for `COMMAND GETKEYS MSETEX`.
- Kvslate writes Redis-compatible dense `HYLL` strings and reads both sparse and dense forms. Redis can retain sparse encoding or update cached cardinality bytes. Kvrocks uses a separate type and differs on empty creation and merges with a plain string source.
- Kvslate retains the 1 MiB string limit. LCS rejects tables beyond 262,144 cells, BITOP rejects more than 2 MiB of source bytes and HyperLogLog limits a union to 128 inputs. Rejections leave affected keys intact.

## Verification

- The pinned Redis 7.2.17 and Kvrocks 2.17.0 fixtures exercised typed replies in both protocols, binary data, missing and wrong-type keys, pipelines, and `WATCH` with `EXEC`. Each command group also checks acknowledged local state after SIGKILL.
- Delayed WAL replies, absolute deadline recovery and all-or-nothing limit failures passed. Additional generated checks matched 240 Redis LCS replies, 1,050 Redis bitmap and bitfield replies, and 378 Kvrocks XXH3 digests.
- The importer copied and verified two Redis bitmap and sketch records with exact bytes and deadline before and after SIGKILL. Its Kvrocks preflight rejected the native bitmap and HyperLogLog types and the target stayed empty.
- P0 ran format, strict Clippy, Rust tests, local wire, qualification, backup, TLS, clients, format rollback, local migration faults, the 1,000-key migration and reopen, and all 12 LunaTV rehearsal scenarios. Rebase attempts invalidated by a moving main were gated again before fast-forwarding. Live S3 was outside this local lane.
- Lane logs are in `target/parity-strings-*-family.log`, `target/parity-strings-*-p0.log`, `target/parity-strings-generated.log` and `target/parity-strings-migration-final.log`. The gate used a lane-local Docker volume for repeated Linux builds.
