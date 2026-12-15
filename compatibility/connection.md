# Connection, administration and transactions

| Commands | Reply and supported options |
| --- | --- |
| `PING`, `ECHO`, `QUIT`, `SELECT 0` | PONG or message, bulk echo, OK then close, and OK respectively. |
| `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` | EXEC publishes an atomic batch. Runtime errors appear in its array. Invalid queued command names and arities abort EXEC. WATCH detects intervening mutations, including recreation and expiration. A watched abort returns a null array in RESP2 and null in RESP3. |
| `AUTH`, `HELLO` | Default-user password authentication. `HELLO 2` and `HELLO 3` accept `AUTH default password` and `SETNAME name`. HELLO identifies Kvslate. Unsupported versions return NOPROTO and preserve session state. |
| `CLIENT`, `COMMAND` | `CLIENT SETNAME`, `GETNAME`, `SETINFO LIB-NAME` and `SETINFO LIB-VER`. SETINFO acknowledges client metadata. See the registry forms below. |

## TIME and RESET

- `TIME` returns a two-element array of decimal bulk strings for Unix seconds
  and microseconds within the second. Inside MULTI it samples the clock when
  EXEC runs. Both pinned references match these types in RESP2 and RESP3.
- `RESET` returns the simple string RESET, bypasses MULTI and clears the
  transaction, WATCH, client name, authentication and negotiated protocol.
  Redis 7.2.17 matches these cases. Kvrocks 2.17.0 clears the transaction and
  WATCH but preserves the name, RESP version and authentication. Kvrocks
  requires authentication for RESET; Kvslate and Redis accept it before AUTH.
- Kvrocks uses a generic wrong-arity error for both commands. The fixture
  verifies the reply type and timestamp bounds, executable TIME under WATCH,
  pipelined RESET, credential clearing and the discarded write after SIGKILL.
- Shared change: `src/transaction.rs` adds a queued TIME operation so clock
  sampling takes place after WATCH validation during EXEC.

## COMMAND

- Bare `COMMAND` lists the Kvslate registry. `COMMAND COUNT` counts those
  entries. The fixture checks the count against the same reply table on all
  three servers. The reference registries contain 241 Redis 7.2.17 names and
  332 Kvrocks 2.17.0 names. Kvslate reports its own supported names and limits.
- `COMMAND INFO [name ...]` preserves the requested order, matches names
  case-insensitively and returns a typed null per unknown name in RESP2 and
  RESP3. With no names it lists all entries, as Redis does. Kvrocks requires a
  name. Kvslate reports the ten-field Redis shape with its own read/write flags
  and legacy positions; ACL categories, tips, rich key specs and subcommands
  are empty. Redis encodes command flags as a set in RESP3. Kvslate keeps the
  same flag array in both protocols. Kvrocks uses six fields, bulk-string flags
  and a null bulk reply for an unknown name even in RESP3.
- `COMMAND GETKEYS command [argument ...]` uses the registry's static positions
  or the command family's argument-specific extractor. It accepts binary keys
  and preserves order and repetitions. The integrated LMPOP extractor matched
  both references. SORT with STORE returned the input and destination on
  Kvslate and Redis. Kvrocks returned only the input. GETKEYS
  validates command name and arity and returns an explicit error for keyless
  commands. It does not execute the named command. Like Redis, GETKEYS
  extracts MSET's key positions even with an unmatched trailing key. Kvrocks
  also parses MSET arguments and rejects that form. For GETKEYS and COUNT
  subcommand arity, Kvrocks returns a generic error and Kvslate names the
  subcommand as Redis does.
- The fixture verifies typed metadata in RESP2 and RESP3, the pipeline order,
  EXEC with WATCH and the request argument ceiling. The shared
  `src/transaction.rs` change evaluates registry queries at EXEC to keep the
  queue bounded by request bytes and apply the common reply limit.

## CLIENT

- `GETNAME`, `SETNAME`, `SETINFO LIB-NAME` and `SETINFO LIB-VER` store
  printable session labels up to 4,096 bytes. RESET clears them. Invalid labels
  leave the previous value intact.
- `INFO` and `LIST [TYPE type | ID id ...]` report live IDs, endpoints,
  age, idle time, name, library, protocol, transaction length and user. Both
  references use bulk text in RESP2 and verbatim text in RESP3 for INFO.
  Kvrocks supports bare LIST and omits Redis's TYPE and ID filters. Redis and
  Kvrocks include product-specific fields outside Kvslate's report.
- `KILL address` returns OK after finding a client. Filtered `KILL` supports
  ID, ADDR, LADDR, USER, TYPE and SKIPME and returns a count. Kvslate defaults
  to SKIPME YES as Redis does. Use an explicit SKIPME value for Kvrocks. The
  tested Kvrocks forms support ID, TYPE and SKIPME. They reject USER and LADDR.
  A killed socket stops receiving replies. Any already admitted write still
  completes under the engine's durable publication rule.
- `REPLY ON|OFF|SKIP` controls socket replies in request order. OFF suppresses
  replies until ON, and SKIP suppresses the next command's reply. All three
  servers passed the binary pipelined test.
- `PAUSE milliseconds [ALL|WRITE]` delays admission across connections.
  WRITE includes EXEC batches with queued writes. Existing admissions finish.
  An operator can UNPAUSE during ALL, as on Kvrocks. Redis 7.2.17 waits for ALL
  to expire before handling UNPAUSE. Paused commands observe disconnects
  before admission and retain at most 1 MiB of pipelined input. AUTH and
  HELLO remain available during ALL so an operator can reconnect and unpause.
  Negative timeouts use the Redis message;
  Kvrocks reports an invalid integer. Pause and reply modes are process or
  connection state and start fresh after SIGKILL.
- KILL, PAUSE and UNPAUSE require `AUTH operator <password>` or the equivalent
  HELLO AUTH form. Set `KVSLATE_OPERATOR_PASSWORD` at startup to enable the
  operator, using a nonempty value distinct from `KVSLATE_PASSWORD`.
  RESET drops the operator capability. CLIENT remains unavailable inside
  Kvslate MULTI. The fixture verifies EXECABORT leaves a preceding queued
  write unapplied.
- Shared changes: `src/resp.rs` and `scripts/wire_checks/runner.py` encode and
  decode RESP3 verbatim text for CLIENT and INFO.

## INFO

Bare INFO and the DEFAULT, ALL and EVERYTHING selectors return SERVER,
CLIENTS and STATS. Pass one or more of those section names to select them.
Section names are case-insensitive and unknown names return empty text when
no supported section is selected. All three servers return bulk text in
RESP2 and verbatim text in RESP3.

Kvslate reports its own version, listener port, process and wall-clock time,
uptime, active and maximum client counts, and process-local connection,
command and socket-byte counters. Command accounting counts each decoded and
admitted request once, including queue requests and errors. Network accounting
uses plaintext bytes read and fully written. The references expose broader
product-specific fields and count some requests at different points. The
fixture checks section selection and counter changes without treating those
counts as exact cross-server matches. INFO is unavailable inside Kvslate
MULTI. Its process counters start fresh after SIGKILL.

## Diagnostics

| Form | Kvslate behavior and measured differences |
| --- | --- |
| MEMORY USAGE key [SAMPLES 0] | Integer encoded bytes of the live root and child records, or null for a missing key. Both pins also return an integer or null. Redis measures allocator usage, and Kvrocks measures RocksDB-backed storage using its own representation. Redis accepts SAMPLES 0, while Kvrocks rejects the extra arguments. Kvslate measures exactly up to 4,096 child rows and 2 MiB of encoded bytes. Nonzero sample counts and work beyond those ceilings return errors. |
| OBJECT ENCODING key | Bulk encoding name with a null for a missing key. Kvslate reports inline strings or SlateDB generations. Redis reports its own encodings, such as embstr for the tested string. Kvrocks only accepts DUMP. |
| OBJECT DUMP key | A flat array of bulk name and value pairs for scope, type, live payload size or collection cardinality, expiry and generation. A missing key returns an empty array, as on Kvrocks. Kvrocks reports its own fields and sizes. Redis rejects DUMP. Kvslate returns an explicit error for Redis eviction or allocator metadata such as IDLETIME, FREQ and REFCOUNT. |
| STATS | Bulk JSON with measured process counters and retained diagnostics. Kvrocks returns bulk JSON with RocksDB statistics. Redis has no STATS command. |
| LATENCY HISTOGRAM [command ...] | A cumulative map of call counts and timings by canonical command. RESP2 flattens the maps into arrays. Redis matches that shape. Kvrocks returns an empty histogram in its default configuration. Timings measure from session admission through completion, including the durable reply barrier for data commands. |
| LATENCY LATEST, HISTORY event, RESET [event ...] | Retains one peak per second for the command event, up to 128 seconds with samples. Positive latency thresholds enable retention. LATEST and HISTORY return Redis-shaped arrays. Kvrocks rejects LATEST and HISTORY and its RESET returns 0. Kvslate RESET clears the selected event history and returns its count. |
| SLOWLOG GET [count], LEN, RESET | Six-field entries with a canonical command name and redacted arguments, address and client name. Retains 128 entries by default above or at 10,000 µs. GET -1 returns all records, GET 0 returns an empty array and lower counts return an error, as on Redis. Kvrocks treats nonpositive counts as all entries. The pins include argument and endpoint details on the tested SET. |
| MONITOR | An operator receives simple string events with a Unix timestamp, client ID and canonical command name. The references include addresses and command arguments, and Kvrocks uses a namespace in the bracketed field. Kvslate omits arguments and excludes AUTH, HELLO, CLIENT, CONFIG and MONITOR from the stream. A reader that overruns the 128-event backlog or exceeds the socket write deadline is disconnected. RESET, loss of the operator capability or disconnect terminates the subscription. |

The supported diagnostic forms are listed above. Kvslate returns errors for
LATENCY HELP, DOCTOR and GRAPH, SLOWLOG HELP and MEMORY STATS. The pinned
Redis server exposes help, report and allocator details through those forms.
The pinned Kvrocks server exposes LATENCY HELP and rejects the other tested
forms. Kvslate provides measured timing through HISTOGRAM, HISTORY and LATEST
and per-key record sizes through MEMORY USAGE.

SLOWLOG RESET, LATENCY RESET and MONITOR require the operator capability.
The wire fixture verifies RESP2/RESP3 metadata, pipelined inspection, binary
data, work ceilings, MEMORY/OBJECT in EXEC with WATCH, redaction, and process
history clearing after SIGKILL. Session diagnostics are unavailable inside
MULTI. MEMORY and OBJECT use the ordered data evaluator and its durable reply
barrier.

Shared changes in `src/command.rs`, `src/keyspace.rs` and
`src/storage/mod.rs` route keyed inspection through the existing transaction
and measure existing records. MEMORY and OBJECT use the registry's explicit
second-argument key.

## CONFIG

Authenticate as the configured operator for GET, SET and REWRITE.
GET returns bulk setting names and values as RESP2 pairs or a RESP3 map.
It accepts case-insensitive names and glob patterns of up to 127 bytes,
deduplicates overlapping matches, and excludes credentials. Explicit
RocksDB or SlateDB field queries return an unsupported backend error.
The tested unknown RocksDB field returns an empty result on both pins.

| Setting | Live controls |
| --- | --- |
| `latency-monitor-threshold` | Milliseconds. Zero, the default, disables spike history. Histograms continue measuring command latency. |
| `slowlog-log-slower-than` | Microseconds. Defaults to 10,000. Set -1 to disable new records or 0 to record every eligible request. |
| `slowlog-max-len` | Between 0 and 1,024 entries, default 128. Lower limits immediately discard the oldest excess entries. |

SET validates all name/value pairs before applying any change, including a
multi-field request. The tested single-property GET and SET match Redis
7.2.17 and Kvrocks 2.17.0 in both protocols. Redis also accepts multiple
patterns in one GET. Kvrocks requires a single pattern. Backend settings and
credentials are unavailable through Kvslate CONFIG SET.

Set `KVSLATE_CONFIG_FILE` to the path of a dedicated settings file. Kvslate
reads the file on startup when present. REWRITE atomically replaces it with
the current mapped values and syncs the file and its parent directory before
acknowledging. A missing path setting produces the same error as the pinned
Redis server without a config file. The pinned Kvrocks container has a config
file and REWRITE returns OK. SET without a subsequent successful REWRITE
affects the running process only.

The fixture covers unauthorized requests, invalid-batch rollback, actual
latency collection and reset, retention changes, pipelined REWRITE, IO
failure, MULTI rejection with zero partial writes, and the persisted versus
process-only values after SIGKILL. The shared `src/scan.rs` change exposes
the existing bounded glob matcher to CONFIG GET.

## Review inventory

The [Kvrocks command inventory](../docs/plans/kvrocks-2.17.0.tsv) marks these rows as `Review`.
These commands return a command-specific error with the reason or the
operational equivalent below. They are absent from the Kvslate registry.
Kvrocks 2.17.0 advertises all 20 names. Redis 7.2.17 advertises BGSAVE,
DEBUG, LASTSAVE and SHUTDOWN among them. Reference checks use COMMAND INFO
so that inspection neither starts maintenance nor disrupts a fixture.

| Command | Decision and operator task |
| --- | --- |
| APPLYBATCH | Unsupported. RocksDB write batches contain engine-specific keys and mutations. Use typed Kvslate commands to apply logical changes. |
| BGSAVE | Documented equivalent. Stop the serving writer, then run `kvslated checkpoint` with the same data-store settings and preserve the returned checkpoint ID. The CLI opens a writer and must run offline. |
| COMPACT | Unsupported manual trigger. SlateDB performs automatic background compaction. |
| DEBUG | Unsupported. The daemon exposes no wire fault-injection or RocksDB debug controls. |
| DIGEST | Unsupported. There is no compatible per-key digest codec. For validating a migration, use `kvslate-migrate verify SOURCE TARGET`. |
| DISK | Unsupported per-key physical footprint. `MEMORY USAGE` measures encoded live records, and `kvslated inventory` measures physical bytes at the store-prefix level. |
| FLUSHBACKUP | Unsupported. No wire operation deletes retained SlateDB checkpoints. |
| FLUSHBLOCKCACHE | Unsupported. The running SlateDB cache exposes no wire purge. |
| FLUSHMEMTABLE | Unsupported. The daemon exposes no manual wire flush. A successful data command already observes the WAL durability barrier. |
| KMETADATA | Documented equivalent. `OBJECT DUMP key` reports live type, size, expiration and generation. |
| KPROFILE | Documented equivalent for command timing. `LATENCY HISTOGRAM` and `SLOWLOG GET` report timings measured on Kvslate. There is no RocksDB execution profile. |
| LASTSAVE | Unsupported. Kvslate has no last-background-save timestamp. Record the checkpoint ID and completion time when taking an offline checkpoint. |
| PERFLOG | Documented equivalent. `LATENCY`, `SLOWLOG` and `STATS` expose measured timing and counters. RocksDB event fields are unavailable. |
| POLLUPDATES | Unsupported. No compatible retained update stream is exposed. |
| RDB | Unsupported. The checkpoint and restore CLI uses SlateDB storage. |
| SHUTDOWN | Documented equivalent. Send SIGTERM through the process supervisor to withdraw the listener, drain work and close the writer. |
| SST | Unsupported. SlateDB cannot ingest RocksDB SST files through the wire. |
| _DB_NAME | Unsupported. There is no RocksDB database name to expose. |
| _FETCH_FILE | Unsupported. There is no compatible replication file service. |
| _FETCH_META | Unsupported. There is no compatible replication metadata service. |

The fixture compares the two registries and exercises every error in RESP2
and RESP3, including binary trailing arguments. It checks that an attempted
SHUTDOWN inside a transaction aborts the queued write and keeps the store
readable after SIGKILL. The shared `src/command.rs` change reports these
errors at lookup without adding the reviewed commands to the registry.
