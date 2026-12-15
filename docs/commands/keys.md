# Keys, expiry, and namespaces

| Commands | Options and replies |
| --- | --- |
| `DEL`, `UNLINK`, `EXISTS`, `TYPE` | Deletion counts each key once. `EXISTS` counts repeated keys. `TYPE` returns the live type or `none`. |
| `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME` | Return remaining time or the Unix deadline. Seconds round to the nearest second. Missing keys return -2 and persistent keys return -1. |
| `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` | Accept `NX`, `XX`, `GT`, and `LT`. `XX` can combine with `GT` or `LT`. `NX` excludes other conditions. |
| `PERSIST` | Clears the key deadline. Returns 1 for a change or 0 otherwise. |
| `DBSIZE`, `RANDOMKEY` | Return an exact live count or a random live key in the current scope. Kvslate also accepts `DBSIZE SCAN`, which scans synchronously and returns `OK`. |
| `FLUSHDB`, `FLUSHALL` | Accept `SYNC` or `ASYNC`. Both options switch the active epoch before replying and reclaim old rows later. |
| `RENAME`, `RENAMENX`, `COPY` | Preserve the absolute deadline. `COPY` accepts `REPLACE` and `DB db`. |
| `MOVE key db`, `MOVEX key token` | Move only to an unoccupied destination. `MOVE` selects a logical database. `MOVEX` selects the token's namespace, or DB 0 for the default password. |
| `DUMP key` | Returns a checksummed binary RDB value or null. The value excludes its deadline. |
| `RESTORE key milliseconds payload [REPLACE] [ABSTTL]` | Zero makes the key persistent. `ABSTTL` uses an absolute Unix deadline. Without `REPLACE`, an occupied destination returns `BUSYKEY`. |

`COPY` supports DB 0 through 15 for default and operator sessions. `MOVE` rejects the current database.
`MOVEX` returns 0 for a missing source, occupied destination, or same scope. An unknown token returns an error.
Redis 7.2 does not have `MOVEX`.

## Namespaces

`NAMESPACE` is a Kvslate command. Redis 7.2 does not have it.

| Form | Behavior |
| --- | --- |
| `NAMESPACE CURRENT` | Returns the authenticated namespace. |
| `NAMESPACE ADD name token`, `NAMESPACE SET name token` | Add a namespace. `SET` also rotates the token for an existing name. |
| `NAMESPACE GET name`, `NAMESPACE GET *` | Return one token or flat name/token pairs. The default namespace has an empty token in the listing. |
| `NAMESPACE DEL name` | Deletes the namespace and retires its data. |

Use the operator identity for all forms except `CURRENT`. `ADD` and `SET` require a configured default password.
Use `AUTH token` or `HELLO ... AUTH default token` for a namespace session.
Token rotation or deletion requires affected clients to authenticate again.
Kvslate accepts up to 128 named namespaces. Names and tokens can use up to 128 and 256 bytes, respectively.
The names `*` and `__namespace` are reserved.

## Limits and Redis differences

- `DBSIZE` and `RANDOMKEY` scan up to 4,096 roots and 2 MiB, including expired records.
- `FLUSHALL` requires the operator. `FLUSHDB` accepts the operator or namespace token. A flush invalidates watches on missing keys too.
- Relocation and restore can stage up to 4,087 child rows within a 2 MiB work budget. Sorted-set members use two child rows.
- `RESTORE` supports Redis string, hash, set, list, sorted-set, and supported stream payloads. It rejects `IDLETIME` and `FREQ`.
- Kvslate uses its own RDB module payloads for JSON, t-digest, and time series. See each family page for portability limits.
- `DUMP` rejects hashes with live field deadlines. `RESTORE` rejects hash-field expiry payloads.
