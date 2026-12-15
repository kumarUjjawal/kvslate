# Kvrocks parity lane Z

Lane Z added 37 command names, extended ZADD and ZRANGE, and enabled exact sorted-set migration. The implementation uses the existing member and score indexes and the existing sorted-set storage format.

| Merge unit | Commands and hooks | Checked revision |
| --- | --- | --- |
| Typed cursor | ZSCAN and key, type and generation binding | `0fee2f7` |
| Members and counts | ZADD NX, XX, GT, LT, CH, INCR, ZINCRBY, ZRANK, ZREVRANK, ZMSCORE, ZRANDMEMBER, ZCOUNT, ZLEXCOUNT | `9077bf3` |
| Ranges | ZRANGE BYSCORE, BYLEX, REV, LIMIT, ZRANGEBYSCORE, ZREVRANGEBYSCORE, ZRANGEBYLEX, ZREVRANGEBYLEX, ZREVRANGE, ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZREMRANGEBYLEX, ZRANGESTORE | `e9b6396` |
| Pops | ZPOPMIN, ZPOPMAX, ZMPOP | `5833fb8` |
| Algebra | ZINTER, ZUNION, ZDIFF, ZINTERSTORE, ZUNIONSTORE, ZDIFFSTORE, ZINTERCARD | `10f1670` |
| Migration | Sorted-set inspect, copy and exact verification | `7a06eb7` |
| Geo | GEOADD, GEOPOS, GEOHASH, GEODIST, GEORADIUS, GEORADIUSBYMEMBER, GEORADIUS_RO, GEORADIUSBYMEMBER_RO, GEOSEARCH, GEOSEARCHSTORE | `9f981cf` |

## Reference differences

- Redis 7.2.17 and Kvrocks 2.17.0 use different cursor and page semantics. Kvslate returns single-use continuation tokens that expire after 60 seconds and are invalidated by recreation or restart. ZSCAN emits a flat sequence of bulk member/score pairs in both protocols, as Redis does. Kvrocks emits RESP3 scores as doubles.
- Kvslate follows Redis for ZADD CH on duplicate members, for the nested RESP3 forms of scored algebra, samples and counted pops, and for nested ZMPOP pairs in both protocols. Kvrocks accepts different malformed forms, renders some decimal scores differently and wraps wrong-type errors. Sorted-set algebra accepts plain sets with implicit score 1, as Redis does. Kvrocks rejects those inputs. Redis also accepts hexadecimal float arguments, which are outside the Kvslate decimal score syntax.
- Lex selections compare binary member bytes. Both pins agree on equal-score inputs. Mixed-score lex ordering and negative LIMIT offsets differed in the probes.
- Both pins match exact GEOADD scores and GEOHASH values for the tested coordinates, including geographic boundaries. Kvrocks differs in GEOADD options, COUNT ANY, which keys are reported by some static registry entries, and GEO reply types and formatting. The fixture uses exact hash checks and numeric tolerances for coordinates and distances. The family report records ordering, out-of-range score behavior and argument errors.

See the [form-by-form compatibility report](../../compatibility/zsets.md) for the verified replies, limits and each shared-file change.

## Shared files

- ZSCAN reads the existing member prefix in the same storage format. The shared commit adds the iterator in `src/storage/mod.rs`, exposes the decoder and renderer through `src/collections/mod.rs` and `src/resp.rs`, and routes the typed scan through `src/session.rs`, `src/engine.rs` and `src/transaction.rs`.
- The migration unit extends `src/bin/kvslate-migrate.rs` and `src/bin/kvslate_migrate/value_hooks.rs`. Changes to `scripts/kvrocks-migration.py` keep unsupported-type coverage through streams and let both endpoints observe the exact copied deadline before asserting expiry.

## Validation

- Each revision above passed the sorted-set family fixture against the pinned Redis 7.2.17 and Kvrocks 2.17.0 images and passed `scripts/parity-p0.sh` after rebasing onto main. Each unit was fast-forwarded locally.
- The family fixture checks direct execution, pipelines, WATCH and EXEC, RESP2 and RESP3, wrong types, missing keys, binary data, and work and reply boundaries that leave rejected mutations unapplied. It compares the independent member and score indexes after mutations and after SIGKILL and reopen.
- The migration fixture checks exact binary members, floating-point scores and absolute deadlines after inspect, batched copy and reopen. It detects a one-ULP score change and same-size member substitution, and rejects oversized sorted sets before writing any destination keys.
- P0 covers formatting, strict Clippy and Rust tests, the wire suites, local qualification, clients and TLS, backup and format rollback, migration faults and short deadlines, exact 1,000-key replay, and the unchanged Linux ARM64 LunaTV rehearsal.
- Local transcripts are in `target/parity-zsets/` in the lane worktree. Run the complete family fixture with `PYTHONPATH=scripts python3 -m wire_checks.zsets`.
