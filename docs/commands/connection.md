# Connection, administration, and transactions

| Commands | Options and replies |
| --- | --- |
| `PING [message]`, `ECHO message`, `QUIT` | Return `PONG` or the message, echo the message, or return `OK` and close. |
| `AUTH [user] password` | Accepts `default` and the optional `operator`. One-argument authentication also accepts a namespace token. |
| `HELLO [2\|3] [AUTH user password] [SETNAME name]` | Reports Kvslate and selects RESP2 or RESP3. A failed negotiation leaves the session unchanged. |
| `SELECT db` | Selects DB 0 through 15 for default and operator sessions. Named namespace sessions can select only DB 0. |
| `TIME` | Returns Unix seconds and microseconds within the second as bulk decimals. |
| `RESET` | Clears authentication, subscriptions, transaction state, database selection, client name, and protocol selection. Returns `RESET`. |
| `COMMAND`, `COMMAND COUNT`, `COMMAND INFO [name ...]` | List or count supported commands. `INFO` returns null for each unknown name. |
| `COMMAND GETKEYS command [argument ...]` | Extracts keys in argument order without running the command. |

`COMMAND INFO` uses the Redis ten-field shape. Flags use arrays in both protocols.
ACL categories, tips, rich key specifications, and subcommand details are empty.

## Client control

| Form | Behavior |
| --- | --- |
| `CLIENT GETNAME`, `SETNAME name`, `SETINFO LIB-NAME value`, `SETINFO LIB-VER value` | Read or set printable connection labels up to 4,096 bytes. |
| `CLIENT INFO`, `LIST [TYPE type\|ID id ...]` | Reports client IDs, endpoints, and session state. Available fields differ from Redis. |
| `CLIENT KILL address` | Closes a client socket. An admitted write can still complete. |
| `CLIENT KILL filter value [filter value ...]` | Accepts `ID`, `ADDR`, `LADDR`, `USER`, `TYPE`, and `SKIPME`. The default is `SKIPME YES`. |
| `CLIENT REPLY ON\|OFF\|SKIP` | Enables replies, suppresses replies, or skips the next reply. |
| `CLIENT PAUSE milliseconds [ALL\|WRITE]`, `UNPAUSE` | Delays new admissions. Existing work can finish. An operator can unpause during `ALL`. |
| `CLIENT UNBLOCK id [TIMEOUT\|ERROR]` | Ends a parked request. The default is `TIMEOUT`. |

`KILL`, `PAUSE`, `UNPAUSE`, and `UNBLOCK` require the operator. `CLIENT` is unavailable inside `MULTI`.

## Transactions

| Commands | Behavior |
| --- | --- |
| `MULTI`, `EXEC`, `DISCARD` | Start a queue, execute it atomically, or discard it. A runtime error occupies its own reply slot. |
| `WATCH key [key ...]`, `UNWATCH` | Track changes to keys or clear the watch list. Use these commands outside `MULTI`. |

Invalid queued commands abort `EXEC`. A watched conflict returns a RESP2 null array or RESP3 null.
Queued `SELECT` applies to later commands in `EXEC` and updates the session after success.
Queued `TIME` reads the clock during `EXEC`. Blocking commands run without waiting.
Use [Pub/Sub](pubsub.md) outside `MULTI` for subscription changes.
See [limits](../architecture.md#limits) for queue, reply, and watch sizes.

## Diagnostics

| Form | Behavior and Redis differences |
| --- | --- |
| `INFO [section ...]` | Supports `SERVER`, `CLIENTS`, and `STATS`. `DEFAULT`, `ALL`, and `EVERYTHING` select all three. Fields and counters differ from Redis. |
| `MEMORY USAGE key [SAMPLES 0]` | Measures encoded live bytes. Redis measures allocator use. Kvslate examines up to 4,096 child rows and 2 MiB. |
| `OBJECT ENCODING key`, `OBJECT DUMP key` | Reports the Kvslate encoding or flat key metadata. Redis 7.2 does not have `OBJECT DUMP`. |
| `STATS` | Returns JSON with counters and diagnostic data. Redis 7.2 does not have this command. |
| `LATENCY HISTOGRAM [command ...]` | Reports calls and cumulative duration buckets, including durability wait time. |
| `LATENCY LATEST`, `HISTORY event`, `RESET [event ...]` | Reads or clears up to 128 seconds of retained peaks for the `command` event. |
| `SLOWLOG GET [count]`, `LEN`, `RESET` | Reports slow commands with arguments and client details removed. `GET -1` returns all entries. |
| `MONITOR` | Reports timestamps, client IDs, and command names. Omits arguments and sensitive commands. Kvslate disconnects readers that exceed the 128-event backlog. |
| `CONFIG GET pattern [pattern ...]`, `SET name value [name value ...]`, `REWRITE` | Reads, changes, or saves diagnostic settings. `SET` validates all pairs before applying any. Patterns can use up to 127 bytes. |

`CONFIG`, `MONITOR`, `SLOWLOG RESET`, and `LATENCY RESET` require the operator.
Of these diagnostic commands, only `MEMORY` and `OBJECT` can run inside `MULTI`.

| Setting | Default and range |
| --- | --- |
| `latency-monitor-threshold` | Milliseconds. The default, 0, disables peak history. Histograms remain active. |
| `slowlog-log-slower-than` | Microseconds. The default is 10,000. Use -1 to disable new records or 0 to record each eligible command. |
| `slowlog-max-len` | The default is 128. The range is 0 to 1,024. |

Set `KVSLATE_CONFIG_FILE` to use `CONFIG REWRITE`. Without a successful rewrite, changes apply only to the current process.
