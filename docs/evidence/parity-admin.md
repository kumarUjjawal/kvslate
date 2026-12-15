# Kvrocks parity lane A

Lane A started at `57bf10c` and adds 12 command names and extends CLIENT and
COMMAND. The supported forms and typed reference differences are in
[Keys and expiry](../../compatibility/keys.md) and
[Connection, administration and transactions](../../compatibility/connection.md).
The latter also gives the decision and wire error for each of the inventory's
20 Review rows.

## Merge units

| Unit | Verified merge revision | Family and P0 |
| --- | --- | --- |
| EXPIRETIME and UNLINK | `14b643b` | Passed, including 25 active Rust tests |
| TIME and RESET | `ea4f6c7` | Passed, including 26 active Rust tests |
| COMMAND | `26187cf` | Passed, including 26 active Rust tests |
| CLIENT controls | `bd71ac5` | Passed, including 28 active Rust tests |
| INFO | `1f1cca6` | Passed, including 28 active Rust tests |
| MEMORY, OBJECT, STATS, LATENCY, SLOWLOG and MONITOR | `2b96feb` | Passed, including 28 active Rust tests |
| CONFIG | `547b79e` | Passed, including 28 active Rust tests |
| 20 Review decisions | `f62b9de` | Passed, including 28 active Rust tests |

Each listed revision passed its family fixture and `scripts/parity-p0.sh`
against its integration base before a local fast-forward into main. When
another lane advanced main, this lane rebased and reran both checks.
The fixture containers used automatically allocated names and published ports.
The P0 Linux release build reused a Docker Cargo target volume private to
this lane.

## Reference differences

| Unit | Redis 7.2.17 | Kvrocks 2.17.0 |
| --- | --- | --- |
| EXPIRETIME and UNLINK | Typed expiry and unlink replies match, including half-second rounding, deduplication and a null EXEC array in RESP2. | Floors absolute seconds, counts repeated live UNLINK keys, uses generic wrong-arity errors and returns a RESP2 null bulk for a WATCH abort. |
| TIME and RESET | TIME uses two bulk decimal fields. RESET restores RESP2 and drops authentication, name, WATCH and pending work. | TIME has the same typed fields. RESET clears the transaction and watches and keeps the protocol, name and authentication. It requires authentication. |
| COMMAND | The registry describes Kvslate's supported commands and limits. Redis supplies richer flags and key metadata and encodes flags as RESP3 sets. | Kvrocks uses six metadata fields with bulk flags, requires a name for INFO, returns bulk nulls in RESP3 metadata and validates nested GETKEYS syntax more strictly. |
| CLIENT | LIST and INFO use the shared wire text types with different measured fields. KILL and pause controls require Kvslate's operator capability. Kvslate accepts operator UNPAUSE during ALL. | LIST filters, KILL USER and LADDR, and several fields differ. Kvrocks accepts UNPAUSE during ALL. |
| INFO | Bulk and verbatim text types match. Kvslate exposes its measured server, client and traffic data. | Bulk and verbatim text types match. The available backend fields and accounting points differ. |
| MEMORY, OBJECT, STATS, LATENCY, SLOWLOG and MONITOR | MEMORY measures Redis allocation. OBJECT uses Redis encodings and has no DUMP form. STATS is absent. The latency and slowlog forms share reply shapes. Kvslate redacts monitor and slowlog arguments. | MEMORY measures Kvrocks records and rejects SAMPLES. OBJECT DUMP reports RocksDB metadata. STATS describes RocksDB. LATENCY LATEST and HISTORY are absent, and the default histogram is empty. SLOWLOG treats nonpositive counts as all records. MONITOR and SLOWLOG include command details in the tested SET. |
| CONFIG | GET uses RESP2 pairs and a RESP3 map. Multi-SET validates all mapped fields before applying. REWRITE requires a configured file. Kvslate protects mapped settings behind the operator credential. | The tested single GET and SET wire types match. Kvrocks takes one GET pattern at a time and can REWRITE the pinned container's preconfigured file. |
| Review | Redis advertises BGSAVE, DEBUG, LASTSAVE and SHUTDOWN among the 20 names. | Kvrocks advertises all 20. Kvslate returns an action-specific error or points to the documented operational equivalent. |

## Shared code

- `src/transaction.rs` evaluates TIME and COMMAND queries during EXEC (`15eafed` and `6e28935`).
- `src/resp.rs` and `scripts/wire_checks/runner.py` carry typed verbatim text (`e0f0fb4`).
- `src/command.rs`, `src/keyspace.rs` and `src/storage/mod.rs` carry keyed
  inspection through the registry and ordered executor and measure existing
  records (`46a6c7f`). The storage format and type tags are the existing ones.
- `src/scan.rs` shares the bounded matcher with CONFIG GET (`fb7ff92`).
- `src/command.rs` routes the Review errors without registering unsupported
  commands (`f03ff3f`).

## Verification

The family fixtures check RESP2 and RESP3, direct calls, pipelines, WATCH
and EXEC, binary keys and values, missing keys, cross-type inspection,
connection and request bounds, cancellation, redaction, atomic config
validation and reopen after SIGKILL. Key inspection uses the ordered
executor and its durable reply barrier. Session controls either run outside
MULTI or return an error that prevents a queued write from applying.

P0 ran format, strict Clippy, Rust tests, all local fixtures, client and TLS
smoke, backup, qualification and format rollback. The migration drill
matched 1,000 records before and after SIGKILL with zero missing, unexpected
or mismatched records. The Linux arm64 LunaTV rehearsal passed all 12 scenarios. The local
gate excludes the three live S3 tests. The two subprocess fixtures run
through their parent tests. Per-revision logs are in
`target/parity-admin/` in the lane worktree.
