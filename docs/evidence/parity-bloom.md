# Kvrocks parity lane B

Lane B added all 16 P6 Bloom and sorted-integer commands. Each family was fast-forwarded locally after its own merge gate.

| Merge unit | Commands | Family and shared commits | Checked revision |
| --- | --- | --- | --- |
| [Bloom](../../compatibility/bloom.md) | BF.RESERVE, BF.ADD, BF.MADD, BF.INSERT, BF.EXISTS, BF.MEXISTS, BF.CARD, BF.INFO | `a111f10`, `3734528` | `c133186` |
| [Sorted integers](../../compatibility/sortedint.md) | SIADD, SIREM, SIEXISTS, SICARD, SIRANGE, SIREVRANGE, SIRANGEBYVALUE, SIREVRANGEBYVALUE | `074e597`, `c718c8f` | `c718c8f` |

## Reference differences

- Stock Redis 7.2.17 exposes none of the 16 names. The fixture queries its registry in RESP2 and RESP3. Kvrocks 2.17.0 is the command reference.
- Bloom matches the pinned block-split filter and the typed BF.INFO fields for supported parameters. Kvslate caps each filter at 512 KiB of bitsets and 16 layers. An operation that would exceed either cap fails before writing. Kvslate also rejects non-finite error rates.
- Sorted integers preserve unsigned order from zero through the maximum u64 value. Rank ranges skip zero for an implicit or zero cursor, matching the pin. Kvslate counts each distinct membership change once and rejects incomplete or trailing range options. The pin can overcount duplicate arguments and silently ignore malformed option tails.
- Both families use standard Kvslate wrong-type and arity diagnostics. The pin wraps wrong type and uses generic arity errors. RESP2 WATCH abort tags differ. The family reports record typed reply forms and generic key diagnostics.

## Storage and migration

- Bloom uses root tag 7 and format marker 4. Sorted integers use tag 8 and marker 5. The root and field helpers use the selected namespace epoch. Marker activation is atomic with the first write, and the active markers include the epoch marker when used. Bloom layers and ordered integer rows are reclaimed through the bounded generation worker.
- The separately committed Bloom integration changes Cargo.toml, Cargo.lock, src/lib.rs, src/command.rs, src/keyspace.rs, src/storage/codec.rs, src/storage/mod.rs and src/telemetry.rs. The marker code preserves JSON and namespace formats already active in the store.
- The separately committed sorted-integer integration changes src/lib.rs, src/command.rs, src/keyspace.rs, src/storage/codec.rs, src/storage/mod.rs and src/telemetry.rs. It adds a bounded field-range helper for ordered cursor and value scans.
- The importer rejects both types at preflight. Bloom has no lossless export in these commands. Sorted-integer importer hooks are deferred. Mixed inputs containing supported keys and either native type leave the destination empty.

## Validation

- Both family suites passed on each side of their final rebase. They covered typed direct replies and pipelines, WATCH and EXEC, RESP2 and RESP3, wrong types, missing keys and binary keys. Limit failures preserved values and deadlines, and the original command fixtures reopened after SIGKILL.
- Bloom matched the pin on 12 false positives among 8,000 fixed probes, with no false negatives among 2,000 inserted items after reopen. Sorted integers matched 750 fixed-seed differential replies, exercised the 4,096-row boundary, and verified exact member order after reopen.
- Old-format startup rejection, mixed marker activation, and generation reclamation passed. The Bloom fixture exercised a namespace flush between two writes in one EXEC. Both families also passed isolation checks using the same binary key in two namespaces, with TYPE, SCAN, UNLINK and SIGKILL. A separate SELECT test recovered different values for the same binary key in two logical databases.
- Full `scripts/parity-p0.sh` passed before the lock and again after rebase for each family. P0 includes format, strict Clippy, Rust tests, wire suites, local qualification, TLS and backup, migration faults and expiry, exact 1,000-key migration verification before and after SIGKILL, and all 12 LunaTV scenarios.
- Local transcripts are under `target/parity-bloom/` in the lane worktree. Run the family checks with `PYTHONPATH=scripts python3 -m wire_checks.bloom` and `PYTHONPATH=scripts python3 -m wire_checks.sortedint`.
