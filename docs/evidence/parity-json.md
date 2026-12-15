# Kvrocks parity lane J

Lane J implemented all 25 JSON command names in the Kvrocks 2.17.0 inventory. The pinned Redis 7.2.17 image returned an absent command entry for each name in RESP2 and RESP3, so Kvrocks is the JSON wire reference. [Kvrocks 2.17.0 JSON command source](https://github.com/apache/kvrocks/blob/v2.17.0/src/commands/cmd_json.cc)

| Merge unit | Commands | Checked revision |
| --- | --- | --- |
| Document operations | JSON.SET, JSON.GET, JSON.DEL, JSON.TYPE | `c41f518` |
| Scalar operations | JSON.NUMINCRBY, JSON.NUMMULTBY, JSON.STRAPPEND, JSON.STRLEN, JSON.TOGGLE | `23ecd75` |
| Containers | JSON.ARRAPPEND, JSON.ARRINDEX, JSON.ARRINSERT, JSON.ARRLEN, JSON.ARRPOP, JSON.ARRTRIM, JSON.OBJKEYS, JSON.OBJLEN, JSON.CLEAR | `26bca57` |
| Multi-key and merge | JSON.MGET, JSON.MSET, JSON.MERGE | `65adf37` |
| Diagnostics and deletion alias | JSON.DEBUG, JSON.FORGET, JSON.INFO, JSON.RESP | `730e026` |
| Portable values | JSON COPY, DUMP and RESTORE hooks | `6230587` |

## Compatibility and limits

- Kvslate uses an inline JSON root with reserved tag 6 and store format marker 3. Format activation and document installation are atomic, including when namespace epoch format 10 is active. Expiration and namespace flushes use the shared root and scope helpers. Inline JSON has no generation rows.
- The family fixture compares typed replies for all 25 names and checks their arities, read/write flags and key positions. It covers default roots, explicit path arrays, multiple matches, missing paths versus JSON null, sorted fields, binary keys, escaped NULs, and the RESP2 and RESP3 forms. Legacy dotted paths are rejected by the pin. Function expressions and compound filters are outside the supported grammar.
- Kvslate limits documents to depth 64 (root depth zero), 4,096 values and 1 MiB of encoded JSON. Kvrocks defaults to 1,024 nesting levels. JSON integers through signed-negative or unsigned-positive 64-bit limits retain their exact value. Larger integer literals and non-finite exponents are rejected. JSON.RESP returns exact decimal bulk strings for unsigned values above the signed range, where Kvrocks returns wrapped RESP integers.
- Generic TYPE returns `json` in Kvslate and `ReJSON-RL` in Kvrocks. SCAN TYPE accepts both spellings. COPY and RENAME preserve the inline document and its absolute expiry. Kvslate DUMP and RESTORE use a versioned JSON module record with CRC64. The pinned Kvrocks server rejects DUMP on JSON. Both pinned servers reject the Kvslate payload on RESTORE.
- The importer rejects JSON from either source at preflight. The fixture checks rejection before the destination receives the JSON or an otherwise copyable string.
- The form-by-form report records error wording, arity metadata, no-op WATCH, optional ARRINDEX and STRAPPEND behavior, JSONPath limitations, and the exact command and reply differences. [JSON compatibility](../../compatibility/json.md)

## Shared files

- `c5db389` registers the family and inline value dispatch in `src/command.rs`, `src/lib.rs` and `src/keyspace.rs`, and updates the storage codec, marker state, tests and OBJECT/MEMORY inspection. `6417391`, `822e223` and `a02d4bd` complete format staging and namespace composition.
- `163fe62` enables round-trip floating-point decoding in the existing `serde_json` dependency and makes the existing transitive `serde` dependency direct. Both use MIT OR Apache-2.0.
- `8f577f0` gives `scripts/parity-p0.sh` an optional lane-local Docker volume for Linux build artifacts. Lane K fixed the Bash 3.2 default invocation in `2497f53`.
- `b24063a` adds the inline copy and rename path in `src/keyspace.rs` and the Kvrocks SCAN TYPE alias in `src/scan.rs`.
- `63392f1` adds the JSON RDB module record to the shared DUMP/RESTORE envelope in `src/keyspace.rs` and updates the namespace rollback fixture in `scripts/wire_checks/keys.py`.

## Validation

- Every implementation unit passed its family fixture and the full P0 gate before the merge lock. Each rebased unit passed the full P0 gate under the lock and was fast-forwarded locally to main.
- The fixture covers direct commands, pipelining, watched EXEC, wrong types, missing keys, binary keys and content, exact node and document-size boundaries, response limits, atomic MSET and numeric failures, SIGKILL recovery, and namespace flush with key recreation.
- An additional path matrix matched 167 recursive, filter, union and slice queries. Numeric probes matched the signed and unsigned integer endpoints, signed zero handling, subnormals, and scientific notation. Probes outside the supported ranges confirmed the documented differences.
- The pre-JSON server at `0ec713f` opened databases after a rejected first JSON write and rejected them after an acknowledged JSON write and SIGKILL. The current server reopened the exact document in both tests, with and without active namespace epochs.
- The portable fixture verified exact payload and expiry after RESTORE and cross-DB COPY, rejected checksums, module versions, trailing bytes, node counts and depth before any mutation, and recovered the data after SIGKILL. A named-namespace probe verified that documents, watches and restored copies stayed in their own scopes through FLUSHDB and SIGKILL. The keyspace fixture passed pre-format-11 rollback and the portability checks passed for streams and the five existing Redis types.
- P0 ran formatting, strict Clippy, Rust and wire tests, qualification, clients and TLS, backup and format rollback, migration fault and expiry cases, exact 1,000-key verification before and after SIGKILL, and the Linux ARM64 LunaTV rehearsal.
- Run the lane fixture with `PYTHONPATH=scripts python3 -m wire_checks.json`. Local gate transcripts, the path and numeric matrices, and the format rollback proof are in `target/parity-json/` in the lane worktree.
