# Keys, expiry, and namespaces

| Commands | Options and replies |
| --- | --- |
| `DEL`, `UNLINK`, `EXISTS`, `TYPE` | Deletion counts each key one time. `EXISTS` counts repeated keys. `TYPE` returns the live type or `none`. |
| `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME` | Return the remaining time or the Unix deadline. Seconds round to the nearest second. For a missing key, return -2. For a persistent key, return -1. |
| `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` | Accept `NX`, `XX`, `GT`, and `LT`. `XX` can combine with `GT` or `LT`. `NX` excludes the other conditions. |
| `PERSIST` | Clears the key deadline. Returns 1 for a change or 0 for no change. |
| `DBSIZE`, `RANDOMKEY` | Return the stored key count or a random live key in the current scope. Kvslate also accepts `DBSIZE SCAN` to start a count build. |
| `FLUSHDB`, `FLUSHALL` | Accept `SYNC` or `ASYNC`. With each option, the command switches the active epoch before the reply. It reclaims old rows later. |
| `RENAME`, `RENAMENX`, `COPY` | Preserve the absolute deadline. `COPY` accepts `REPLACE` and `DB db`. |
| `MOVE key db`, `MOVEX key token` | Move a key only to an unoccupied destination. `MOVE` selects a logical database. `MOVEX` selects the namespace of the token. For the default password, `MOVEX` selects DB 0. |
| `DUMP key` | Returns a checksummed binary RDB value or null. The value does not include the deadline. |
| `RESTORE key milliseconds payload [REPLACE] [ABSTTL]` | A value of zero makes the key persistent. `ABSTTL` uses an absolute Unix deadline. Without `REPLACE`, an occupied destination returns `BUSYKEY`. |

`COPY` supports DB 0 through 15 for default and operator sessions. `MOVE` rejects the current database.
`MOVEX` returns 0 for a missing source, an occupied destination, or the same scope. An unknown token returns an error.
Redis 7.2 does not have `MOVEX`.

## Namespaces

`NAMESPACE` is a Kvslate command. Redis 7.2 does not have it.

| Form | Behavior |
| --- | --- |
| `NAMESPACE CURRENT` | Returns the authenticated namespace. |
| `NAMESPACE ADD name token`, `NAMESPACE SET name token` | Add a namespace. `SET` also rotates the token for an existing name. |
| `NAMESPACE GET name`, `NAMESPACE GET *` | Return one token or flat name/token pairs. In the list, the default namespace has an empty token. |
| `NAMESPACE DEL name` | Deletes the namespace and retires its data. |

All forms except `CURRENT` require the operator identity. `ADD` and `SET` require a configured default password.
A namespace session starts with `AUTH token` or `HELLO ... AUTH default token`.
After token rotation or deletion, the affected clients must authenticate again.

Kvslate accepts up to 128 named namespaces. A name can use up to 128 bytes. A token can use up to 256 bytes.
Kvslate reserves the names `*` and `__namespace`.

## Limits and Redis differences

- `DBSIZE` reads a count for the selected database or namespace. The count includes expired keys until Kvslate removes their records.
- If a large database or namespace has no count, startup schedules a build. In any scope without a count, `DBSIZE` or `DBSIZE SCAN` starts the build. If the count is still in progress, `DBSIZE` returns null. `DBSIZE SCAN` returns `OK`.
- `RANDOMKEY` selects from a moving window of up to 64 live keys. Each key in a window has approximately the same chance of selection. If the keyspace stays stable and the byte limit does not apply, the windows give each key the same chance over a full cycle. Successive selections are related because the windows move in key order.
- If all roots can use the root order, `RANDOMKEY` uses it. If key deadlines or hash field deadlines can hide roots and the sampling index is absent, `RANDOMKEY` starts its build. If the sampling index is ready, `RANDOMKEY` skips expired entries. During an index build, it reads up to 64 root records and stops at 2 MiB plus one record. If this part of the store contains no live key, it returns null. A later call continues from the last key that it read.
- `INFO KEYSPACE` gives the `keys`, `expires`, and `avg_ttl` fields for each nonempty database with a count. `expires` counts stored keys that have a key deadline. `avg_ttl` is zero. `kvslate_counts_pending` lists databases that contain keys and have no complete count.
- `FLUSHALL` requires the operator. `FLUSHDB` accepts the operator or the namespace token. A flush also invalidates watches on missing keys.
- Direct `COPY`, `RENAME`, and `RENAMENX` can stage up to 8,183 child rows. Other relocation commands and `RESTORE` can stage up to 4,087 child rows. Inside `MULTI`/`EXEC` and Lua, all relocation commands use the 4,087-row limit. The 2 MiB work limit applies to these operations. A sorted-set member uses two child rows.
- `COPY`, `RENAME`, `RENAMENX`, `MOVE`, and `MOVEX` support Bloom filters and sorted integers.
- `RESTORE` supports Redis payloads for strings, hashes, sets, lists, sorted sets, and supported streams. It rejects `IDLETIME` and `FREQ`.
- Kvslate uses its own RDB module payloads for JSON, t-digest, and time series. For portability limits, see the page of each family.
- `DUMP` rejects hashes with live field deadlines. `RESTORE` rejects hash-field expiry payloads.
- `DUMP` exports a sorted integer value as a set of decimal strings. `RESTORE` loads these strings into an ordinary set.
