# Connection, administration, and transactions

| Commands | Options and replies |
| --- | --- |
| `PING [message]`, `ECHO message`, `QUIT` | `PING` returns `PONG` or the message. `ECHO` returns the message. `QUIT` returns `OK` and closes the connection. |
| `AUTH [user] password` | Accepts `default` and the optional `operator`. One-argument authentication also accepts a namespace token. |
| `HELLO [2\|3] [AUTH user password] [SETNAME name]` | Reports Kvslate and selects RESP2 or RESP3. A failed negotiation does not change the session. |
| `SELECT db` | Selects DB 0 through 15 for default and operator sessions. Named namespace sessions can select only DB 0. |
| `TIME` | Returns Unix seconds and microseconds in the second as bulk decimals. |
| `RESET` | Clears authentication, subscriptions, transaction state, database selection, client name, and protocol selection. Returns `RESET`. |
| `COMMAND`, `COMMAND COUNT`, `COMMAND INFO [name ...]` | List or count supported commands. `INFO` returns null for each unknown name. |
| `COMMAND DOCS [name ...]` | In standalone mode, returns an empty map for each known name. The reply omits unknown names. |
| `COMMAND GETKEYS command [argument ...]` | Extracts keys in argument order. Does not run the command. |

`COMMAND INFO` uses the Redis ten-field shape. Flags use arrays in both protocols.
ACL categories, tips, rich key specifications, and subcommand details are empty.

## Client control

| Form | Behavior |
| --- | --- |
| `CLIENT GETNAME`, `SETNAME name`, `SETINFO LIB-NAME value`, `SETINFO LIB-VER value` | Read or set printable connection labels up to 4,096 bytes. |
| `CLIENT INFO`, `LIST [TYPE type\|ID id ...]` | Reports client IDs, endpoints, and session state. The available fields are different from Redis. |
| `CLIENT KILL address` | Closes a client socket. An admitted write can still finish. |
| `CLIENT KILL filter value [filter value ...]` | Accepts `ID`, `ADDR`, `LADDR`, `USER`, `TYPE`, and `SKIPME`. The default is `SKIPME YES`. |
| `CLIENT REPLY ON\|OFF\|SKIP` | Enables replies, suppresses replies, or skips the next reply. |
| `CLIENT PAUSE milliseconds [ALL\|WRITE]`, `UNPAUSE` | Delays new admissions. Existing work can finish. An operator can unpause during `ALL`. |
| `CLIENT UNBLOCK id [TIMEOUT\|ERROR]` | Ends a parked request. The default is `TIMEOUT`. |

`KILL`, `PAUSE`, `UNPAUSE`, and `UNBLOCK` require the operator. `CLIENT` is unavailable inside `MULTI`.

`CLIENT INFO` describes the current connection. `CLIENT LIST` shows all connections to the operator.
If you use the default user, `CLIENT LIST` shows only default connections. If you use a namespace token, it shows only connections in your namespace.
The same rules apply when you use a filter.

## Transactions

| Commands | Behavior |
| --- | --- |
| `MULTI`, `EXEC`, `DISCARD` | Start a queue, run the queue atomically, or discard the queue. A runtime error occupies its own reply slot. |
| `WATCH key [key ...]`, `UNWATCH` | Track changes to keys or clear the watch list. Use these commands outside `MULTI`. |

Invalid queued commands abort `EXEC`. A watched conflict returns a RESP2 null array or RESP3 null.
A queued `SELECT` applies to later commands in `EXEC`. After success, it updates the session.
A queued `TIME` reads the clock during `EXEC`. Blocking commands run and do not wait.

For subscription changes, use [Pub/Sub](pubsub.md) outside `MULTI`.
For queue, reply, and watch sizes, see [limits](../architecture.md#limits).

## Administration

These commands require the `operator` user. To enable this user, set `KVSLATE_OPERATOR_PASSWORD`.

| Form | Behavior |
| --- | --- |
| `SHUTDOWN [SAVE\|NOSAVE] [NOW] [FORCE]` | Accepts no more commands and closes the connections. A successful stop exits with code 0. The connection that sent the command closes without a reply. |
| `SHUTDOWN ABORT` | Returns `ERR No shutdown in progress.` while the server accepts commands. |
| `BGSAVE [SCHEDULE]` | Starts one background SlateDB checkpoint and returns `Background saving started`. During a save, a request returns `ERR Background save already in progress`. This reply also applies to `SCHEDULE`. |
| `LASTSAVE` | Returns the time of the latest successful checkpoint as Unix seconds. Returns 0 until the first checkpoint. |

The server recovers the `LASTSAVE` time from the stored checkpoints. While those checkpoints exist, the time never decreases across restarts.

Use `BGSAVE` on a standalone writable primary or a supervised cluster primary with permission to serve writes.
Use `SHUTDOWN SAVE` on a standalone writable primary.

Checkpoints stay until you remove them outside the server. Ordinary writes and flushes do not change `LASTSAVE`.

`NOSAVE` is the default. Each stop flushes and closes the writer. `SAVE` also creates a final checkpoint. If a flush, a checkpoint, or a close fails, the process exits with an error.

The server accepts `NOW` and `FORCE`. A stop does not add a wait for replica acknowledgments. After shutdown starts, you cannot abort it.

Replies for writes that the server already processed still require durability. Requests in the queue and parked requests can end with a closed connection. Subscriber connections close. A replica stops its local follower. A cluster node stops locally and keeps its durable slot state. After a restart, an interrupted slot transfer can resume from its recorded phase.

A managed writer records a planned stop and withdraws its route. The supervisor keeps the endpoint down, also after a supervisor restart. After a completed stop, you can do an explicit supervisor switchover to an available prepared host. A stop that overlaps a handoff is refused.

The server rejects `SHUTDOWN` inside `MULTI`, and `SHUTDOWN` aborts `EXEC`. `BGSAVE` inside `EXEC` returns `Background saving scheduled` and starts after the transaction commits. The server evaluates `LASTSAVE` during `EXEC`.

`INFO PERSISTENCE` reports `rdb_last_save_time`, `rdb_bgsave_in_progress` and `rdb_last_bgsave_status`. The last background status starts at `ok` on each daemon launch. If a background save fails, the status changes to `err`.

## Diagnostics

| Form | Behavior and Redis differences |
| --- | --- |
| `INFO [section ...]` | Supports `SERVER`, `CLIENTS`, `STATS`, `PERSISTENCE`, and standalone `REPLICATION`. `DEFAULT`, `ALL`, and `EVERYTHING` include these sections. Fields and counters are different from Redis. |
| `MEMORY USAGE key [SAMPLES 0]` | Measures encoded live bytes. Redis measures allocator use. Kvslate examines up to 4,096 child rows and 2 MiB. |
| `OBJECT ENCODING key`, `OBJECT DUMP key` | Reports the Kvslate encoding or flat key metadata. Redis 7.2 does not have `OBJECT DUMP`. |
| `STATS` | Returns JSON with counters and diagnostic data. Redis 7.2 does not have this command. |
| `LATENCY HISTOGRAM [command ...]` | Reports calls and cumulative duration buckets. The durations include the durability wait time. |
| `LATENCY LATEST`, `HISTORY event`, `RESET [event ...]` | Reads or clears up to 128 seconds of retained peaks for the `command` event. |
| `SLOWLOG GET [count]`, `LEN`, `RESET` | Reports slow commands without arguments and without client details. `GET -1` returns all entries. |
| `MONITOR` | Reports timestamps, client IDs, and command names. Omits arguments and sensitive commands. Kvslate disconnects readers that exceed the 128-event backlog. |
| `CONFIG GET pattern [pattern ...]`, `SET name value [name value ...]`, `REWRITE` | Reads, changes, or saves diagnostic settings. `SET` validates all pairs before it applies them. Patterns can use up to 127 bytes. |

`CONFIG`, `MONITOR`, `SLOWLOG RESET`, and `LATENCY RESET` require the operator.
If you use a namespace token, `INFO` omits client, traffic, persistence, and replication data. `STATS`, `LATENCY`, and `SLOWLOG` are unavailable with a namespace token.
Of these diagnostic commands, only `MEMORY` and `OBJECT` can run inside `MULTI`.

| Setting | Default and range |
| --- | --- |
| `latency-monitor-threshold` | Milliseconds. The default, 0, disables peak history. Histograms stay active. |
| `slowlog-log-slower-than` | Microseconds. The default is 10,000. Use -1 to disable new records. Use 0 to record each eligible command. |
| `slowlog-max-len` | The default is 128. The range is 0 to 1,024. |

To use `CONFIG REWRITE`, set `KVSLATE_CONFIG_FILE`. Without a successful rewrite, changes apply only to the current process.
