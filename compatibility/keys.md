# Keys and expiry

| Commands | Reply and supported options |
| --- | --- |
| `DEL`, `UNLINK`, `EXISTS`, `TYPE` | Integer counts and a simple type name. EXISTS counts repeated keys. DEL and UNLINK delete each key once, retire its collection generation in the same write and reclaim child rows through resumable maintenance. |
| `TTL`, `PTTL` | Integer remaining seconds or milliseconds. Missing returns -2 and persistent returns -1. Seconds round to the nearest second. |
| `EXPIRETIME`, `PEXPIRETIME` | Integer Unix expiration deadline in seconds or milliseconds. EXPIRETIME rounds to the nearest second, with ties rounded up. Missing returns -2 and persistent returns -1 for every value type. |
| `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `PERSIST` | Integer 0 or 1. Expiry accepts `NX`, `XX`, `GT`, and `LT`. XX combines with GT or LT. NX excludes the other flags, and GT excludes LT. |

The EXPIRETIME and UNLINK wire cases cover binary keys, hash keys, missing keys,
pipelines, EXEC and WATCH in RESP2 and RESP3. Redis 7.2.17 matches the tested
replies. Kvrocks 2.17.0 floors absolute seconds and counts each occurrence of a
repeated live key in one UNLINK. Kvrocks also returns a generic wrong-arity
error and uses a null bulk reply for an aborted RESP2 EXEC. The local fixture checks the
1,024-argument limit, verifies that an oversized request leaves the key intact
and reopens after SIGKILL to check the deadline and collection recreation.

## Live key counts, random sampling and flushes

| Form | Kvslate | Redis 7.2.17 | Kvrocks 2.17.0 |
| --- | --- | --- | --- |
| `DBSIZE` | Exact live count in the selected scope. | Integer count. | Integer count from the last scan. |
| `DBSIZE SCAN` | Runs the same bounded live scan synchronously and replies `OK`. | Arity error. | Schedules a background count and replies `OK`. |
| `RANDOMKEY` | Random live binary key or null for an empty scope. | Bulk key or null. | Bulk key or empty bulk string. |
| `FLUSHDB [SYNC\|ASYNC]`, `FLUSHALL [SYNC\|ASYNC]` | Operator commands. The epoch switch is durable before `OK`. Both flags use bounded background reclamation. | Both flags accepted. `SYNC` waits for removal. | Flags rejected. Bare commands work directly. A queued flush returns a DeleteRange error inside EXEC. |

A scan returns an error if it would examine more than 4,096 root records or 2 MiB of root key and value bytes. Expired roots consume the scan budget. A successful flush invalidates the scope's watches and scan cursors, including watches on missing keys. Redis retains a watch on a missing key across a flush.

Store format 10 is activated by the first epoch rotation. Legacy epoch zero keeps its existing root, child, expiry, and retirement key encodings. Later epochs use a distinct prefix with a big-endian 64-bit epoch. A flush switches the live pointer and records retirement in the same transaction. Maintenance reclaims the retired roots and their generations incrementally. Rollback uses a checkpoint taken before format activation.

## Relocation

`RENAME`, `RENAMENX` and `COPY [REPLACE] [DB db]` preserve absolute TTL and binary contents for strings, hashes, sets, lists and sorted sets. The destination receives fresh child rows and a fresh generation. RENAME returns OK. RENAMENX and COPY return 1 for success and 0 when an existing destination prevents copying. RENAME on an existing same key returns OK, while RENAMENX returns 0. Both return `ERR no such key` for a missing source, including a same-key request.

Kvslate follows Redis 7.2.17 for COPY of a missing source (integer 0) and same-key COPY (error, including with REPLACE). Kvrocks 2.17.0 returns a missing-key error, returns 0 for same-key COPY and returns 1 with REPLACE. Kvrocks supports DB 0 only and accepts some noncanonical integers. Redis supports COPY to another logical DB.

A relocation budgets at most 4,087 child mutations and 2 MiB of temporary data, including space for encoded destination keys. Sorted-set members use two child rows. Rejected operations preserve both keys, including their deadlines. Existing destination types can be replaced by a different type. Unsupported source layouts produce a type-specific error before root or child writes.

## DUMP and RESTORE

`DUMP key` returns a binary RDB version 6 value with a CRC64 checksum, or null for a missing key. The value has no TTL. `RESTORE key milliseconds payload [REPLACE] [ABSTTL]` accepts portable values from both pins. A zero TTL creates a persistent key. ABSTTL sets the exact absolute deadline. A past absolute deadline returns OK and leaves the key absent. A valid restore without REPLACE returns BUSYKEY when the key exists, as Redis does. Kvrocks uses an ERR reply for this case. Kvrocks may round-trip a deadline through a relative TTL, producing millisecond drift.

The fixture sends Kvslate payloads to Redis and Kvrocks and restores payloads from both. Redis 7.2.17 produces version 11 and uses compact encodings. Kvrocks 2.17.0 produces version 6. Kvslate decodes scalar RDB values, integer and LZF strings, plain hashes and sets, intsets, listpacks, ziplists, quicklists and exact binary sorted-set scores. Decoding checks the version, CRC, record lengths, duplicate members, bounds and complete payload before writes. Unsupported record types return an error. RESTORE rejects relative TTL overflow and the IDLETIME and FREQ access metadata options. The references accept IDLETIME and FREQ.

The standard RESP request and reply size limits apply. A restore can stage up to 4,087 child rows and uses a 2 MiB work budget. [Redis 7.2.17 RDB types](https://raw.githubusercontent.com/redis/redis/7.2.17/src/rdb.h) and [listpack format](https://raw.githubusercontent.com/redis/redis/7.2.17/src/listpack.c).

## Namespaces

`NAMESPACE CURRENT` returns the session namespace. `NAMESPACE ADD name token`, `SET name token`, `GET name`, `GET *` and `DEL name` require the operator capability. ADD and SET require the configured default password. SET creates a missing namespace and rotates an existing token. GET returns a bulk token or null. GET * returns flat name/token pairs with an empty token for the default namespace. Kvrocks exposes the default password in this listing. Redis 7.2.17 has no NAMESPACE command.

AUTH with a namespace token and HELLO AUTH default bind a connection to its scope. Existing clients must authenticate again after token rotation or deletion. Kvrocks revokes the old credential for new authentication and keeps already authenticated sessions active. Kvslate assigns a fresh scope when a deleted name is added again. Kvrocks exposes the old data again under the same name. Watches and cursors are epoch-scoped. In the pinned Kvrocks fixture, a tenant write to the same key bytes aborted a default namespace watch. Kvslate keeps both watches independent.

Named scopes accept binary names and tokens within limits of 128 and 256 bytes. The catalog holds up to 128 namespaces and reserves `*` and `__namespace`. Kvrocks rejects some binary names. Namespace tokens authorize scoped FLUSHDB. FLUSHALL requires an operator and rotates every active scope. The namespace catalog activates format 11 in the same transaction as its first namespace. Rollback restores a pre-activation checkpoint.

## Logical databases and moves

`SELECT 0..15` selects a logical database for default and operator sessions. Kvrocks accepts numeric SELECT as an alias for its current namespace. A namespace token can select DB 0 within its own namespace. A queued SELECT takes effect for subsequent commands inside EXEC and persists on the connection when EXEC succeeds. WATCH aborts leave the selection intact.

`MOVE key db` matches Redis 7.2.17 for numeric DB selection, rejection of a same-DB move, and an atomic move only when the key exists and the destination is unoccupied. Kvrocks 2.17.0 accepts any parsed integer. Its MOVE returns 1 for an existing key and leaves it in the current namespace. `COPY key newkey DB db` also supports cross-DB copies for default and operator sessions. Redis supports this form. Kvrocks accepts DB 0 only.

`MOVEX key token` follows Kvrocks. It moves to the token's namespace, or to DB 0 for the default password. It returns 1 for a successful move and 0 for a missing source, existing destination or same scope. Unknown tokens return an error. Redis 7.2.17 has no MOVEX command.

Both moves use the five relocation hooks, preserve absolute TTL and invalidate source and destination watches only where data changed. Bounds and rejection behavior match COPY and RENAME. The first successful write to a nonzero logical DB activates format 10 if needed, so older writers refuse a live upgraded store. Read-only selection and a rejected move leave the marker alone.
