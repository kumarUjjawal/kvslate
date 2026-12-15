# Standalone Kvrocks migration rehearsal

- [x] Read the Poteto principles and frame the run against the compatibility plan.
- [x] Pin the image, probe the current target, and verify the seeded source fixture independently over RESP2.
- [x] Implement the Rust read-only inspector and exact binary inventory. Check assumptions against the pinned source.
- [x] Add preflight, bounded writes and exact independent verification. Exercise malformed or incomplete input, oversize entries and interrupted replies.
- [x] Pin the integrated daemon build. Run the full local copy, compare, SIGKILL, reopen and compare again.
- [x] Audit the evidence and record outstanding qualification.

The local gate uses one quiesced DB 0 with 100,000 keys, 80% strings and 20% hashes. Verification must report zero missing, unexpected or mismatched records before and after a fresh process reopens the staging store. Separately check short expiration deadlines, a lost write reply, and a clean retry on a fresh prefix. Use one client connection per endpoint to make ordering and failure explicit. The critical gates are exact byte and deadline equality and independent process recovery. Timing is observational until an adopter provides budgets.

## Build and run identity

- Source image is the [Kvrocks 2.17.0 image pin](../../scripts/kvrocks-image) on Linux arm64 in Docker Desktop. It ran with the image's standalone configuration, DB 0, password auth, and its default storage settings.
- Target code is `453d81a` over `5853d8a`. The tested debug ARM64 binary SHA-256 was `567451c587bc96dff2f36fed21521ee16cfa9aafce4b7dd8fa300b42d1091810`. The daemon used the local file backend, one writer, a 1 ms WAL flush interval, and the default request and reply bounds.
- The 100,000-key importer build used `305da3b`. Its debug binary SHA-256 was `a11a11fbf28be96bd6a0144d5ca29d07120ed712eb23853ab07cb5277872902d`. It connects over RESP2 to both endpoints and pipelines up to 32 writes. The source fixture used one authenticated connection and up to 128 queued fixture commands, plus whole-database reads. The subsequent `bfdab69` preflight checks read-frame limits for near-1 MiB keys. Its binary SHA-256 was `8ac4d7629c208c40e25c5d5333615425888e6155323f6fed90894c8bf14811b9`. That build passed the [fault checks and 1,000-key recovery](kvrocks-final-check.txt).
- The target baseline accepted SCAN and HSCAN and returned `ERR unknown command` for PEXPIRETIME. The isolated server commit passed the deterministic expiry check at equality. It matched Redis 7.2.17 in 87 string and expiry cases. The scan and cursor lifecycle suite passed. The integrated branch passed 16 Rust tests, with two subprocess fixtures marked ignored as standalone tests. Clippy passed on the migration binary.

## Wire contract exercised

| Wire operation | Fixture and result |
| --- | --- |
| AUTH, SELECT 0, PING, RESP2 ordered pipeline | Authenticated standalone source and target connections. The application-facing read smoke uses redis-py 6.4.0 with a connection name. |
| TYPE, GET, HLEN, HMGET, HSCAN | Binary strings, counters stored as strings, empty payloads and fields, and a 642-field hash with 2,622,756 bytes of field and value payload. |
| Unfiltered SCAN and HSCAN with COUNT | The pinned source returned cursors above 2^53. The relay injected repeated keys and fields, including cross-page duplicates and empty nonterminal pages, for the importer. |
| SET, SET PXAT, HSET, PEXPIREAT | Exact copied bytes and deadlines. Bounded HSET batches imported the large hash. Lost reply and exact-expiry cases ran separately. |
| PEXPIRETIME | Exact millisecond deadline, persistent -1, and absent -2. The short fixture checked disappearance directly on both endpoints after the captured deadline. |
| EXPIRE with NX | The pinned source rejected the option. Kvslate retains Redis option support. The importer uses plain PEXPIREAT. |

## 100,000-key run

| Step | Observed duration | Result |
| --- | ---: | --- |
| Read-only inspection | 76.054 s | 80,000 strings, 20,000 hashes, 50,000 persistent and 50,000 expiring |
| Copy including quiesced preflight | 544.676 s | All 100,000 records acknowledged |

These are debug-build wall times. An earlier scratch run overlapped part of the copy and was canceled. The fixture writer had finished before inspection and copying. There was no application traffic or real cutover.

The first verifier made roughly a quarter of its target read progress in seven minutes. For the full comparison, the original harness was paused to preserve its temporary source container and staging directory. The slow verifier was interrupted and the copy daemon was stopped gracefully. The same staging directory was reopened with `57a6fe8` and `KVSLATE_CACHE_MIB=128`. That debug executable's SHA-256 was `f45692db4f43570b7d699159be99dcfd0757c9ea3ae936078d9d44b103829f15`. The source remained quiescent. The restarted verification uses the final `bfdab69` importer. It compares the complete inventories before SIGKILL and again after a second process opens the same directory. See [recovery transcript](kvrocks-full-recovery.txt).

| Recovery step with 128 MiB read cache | Observed duration | Result |
| --- | ---: | --- |
| Verification before SIGKILL | 182.411 s | 100,000 exact matches and zero differences |
| Spawn and reopen to READY after SIGKILL | 0.017 s | Fresh process opened the same local store |
| Verification after reopen | 119.930 s | 100,000 exact matches and zero differences |
| Redis client smoke after reopen | | redis-py 6.4.0 authenticated and returned the expected binary values and deadline |

The integrated branch passed 17 Rust tests. Two subprocess fixtures and two real-S3 cases are ignored when run as standalone tests. Formatting, Ruff, the importer Clippy gate, the Redis 7.2.17 string and scan comparisons, and the deterministic expiry boundary test also passed.

The cached daemon logged `PutMode::Update` as unsupported by LocalFileSystem when SlateDB attempted manifest and compaction garbage collection. Both full logical checks passed. The server handoff includes that observation. Direct delivery to the first agent was rejected by the active writer. The shared handoff file is `../kvslate/.git/kvrocks-migration-handoff.md`. A cross-vendor reviewer was unavailable in this environment. AWS S3 and application cutover remain unqualified.
