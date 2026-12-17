# Lua scripting

## Script commands

| Commands | Options and replies |
| --- | --- |
| `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO` | Accept a script or a SHA-1 digest, a key count, declared keys, and arguments. |
| `SCRIPT LOAD`, `EXISTS`, `FLUSH [SYNC\|ASYNC]` | Manage the script cache. |
| `SCRIPT KILL` | Cancels an active script before its first write command. |

In this table, `EXISTS` and `FLUSH` are forms of `SCRIPT`.
The script cache is volatile. The default databases share a limit of 128 sources and 4 MiB. Each named namespace has a limit of 32 sources and 128 KiB.

## Function commands

| Commands | Options and replies |
| --- | --- |
| `FCALL`, `FCALL_RO` | Take a function name, a key count, declared keys, and arguments. `FCALL_RO` requires the `no-writes` flag. |
| `FUNCTION LOAD [REPLACE]`, `DELETE`, `LIST [LIBRARYNAME pattern] [WITHCODE]`, `FLUSH [SYNC\|ASYNC]` | Manage durable libraries. |
| `DUMP`, `RESTORE [APPEND\|REPLACE\|FLUSH]` | Exchange Redis 7.x function payloads. |
| `STATS` | Returns the counts of loaded libraries and loaded functions. |
| `KILL` | Cancels an active function before its first write command. |

In this table, each form after `FUNCTION LOAD [REPLACE]` is a form of `FUNCTION`.

## Execution rules

A namespace shares its script cache and its function libraries across its logical databases.
A script or a function runs in one ordered transaction.
If a Lua error or a limit stops an invocation, the earlier successful writes stay visible together.
Replies wait for WAL durability.

## Limits

Lua scripts and functions can use `cjson.encode`, `cjson.decode`, `cjson.null`, the `cmsgpack` pack and unpack functions, and the `bit` functions.
Use `redis.log` with `LOG_DEBUG`, `LOG_VERBOSE`, `LOG_NOTICE`, or `LOG_WARNING` from the `redis` table. A log message can use up to 4,096 bytes.
The encoding helpers use the script instruction budget. Each helper accepts or returns up to 256 KiB and examines up to 4,096 values and table entries. JSON and MessagePack decoding allow up to 32 levels. MessagePack packing writes null in place of a table at level 16.

Each invocation has these limits.

| Item | Limit |
| --- | --- |
| Source | 128 KiB |
| Lua instructions | 200,000 |
| Lua memory | 4 MiB |
| Reply | 2 MiB |
| Declared keys | 32 |

A direct invocation has a limit of 32 nested calls and 1 MiB of nested arguments.
All the invocations in one `EXEC` share this limit.

Each namespace can store 16 libraries, 64 functions, and 512 KiB of library source.

## Differences from Redis

Kvslate requires declared keys. Kvslate rejects these commands:

- Blocking commands
- Admin commands
- Pub/Sub commands
- Cursor commands
- Recursive commands
- Random key commands
- Commands that derive undeclared keys.

Lua 5.1 runs with a subset of libraries. It uses plain string search.
`TIME` uses the transaction clock at millisecond precision.
Each invocation starts from the same random seed and a fresh Lua state.

If state must survive function calls, store the state in keys.
