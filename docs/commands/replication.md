# Replication

Kvslate streams durable changes from one primary to a maximum of eight connected read-only replicas.
Chains and automatic failover are unsupported.
The replication stream is Kvslate v1. The primary and each replica must run Kvslate.

Use a separate storage prefix for each node.

## Setup

CAUTION: Send `REPLICAOF host port` only to the node that will be the replica. This command replaces the dataset of that node.

1. Set `KVSLATE_REPLICATION=1` and `KVSLATE_CHANGE_CAPTURE=1` on each node.
2. Configure TLS and `KVSLATE_REPLICATION_CA`. The certificate of the primary must match the host or IP that you give to `REPLICAOF`.
3. Configure the same `KVSLATE_OPERATOR_PASSWORD` on each node. This password must be different from `KVSLATE_PASSWORD`.
4. Use the same default password on each node. Then namespace authentication stays consistent.
5. Keep the clocks synchronized. Replicas apply absolute deadlines for keys and hash fields.
6. Authenticate as `operator` on the node that will be the replica.
7. Send `REPLICAOF host port` to this node. `SLAVEOF` is an alias.
8. To see the link status and the offset, send `ROLE` or `INFO replication`.

When you open a managed prefix again, keep replication enabled.

Reads can return `LOADING` during a full sync.
After the replica installs a checkpoint, it can serve its last applied state during a disconnect.
Replication copies namespaces and function libraries as data. Each node handles Pub/Sub locally.

## Commands and replies

If replication and cluster mode are off, `ROLE` returns `[master, 0, []]`.
`INFO replication` reports zero connected replicas, an offset of zero, and a replication backlog size of zero.
`REPLICAOF NO ONE` and `SLAVEOF NO ONE` return `OK` for the default and operator users.
`REPLICAOF host port`, `SLAVEOF host port`, `REPLCONF`, and `PSYNC` return an error that names `KVSLATE_REPLICATION`.

If the requested count is zero, standalone `WAIT` returns zero immediately.
If the count and timeout are positive, it returns zero after the timeout.
If the count is positive and the timeout is zero, it waits until the connection closes or an operator unblocks it.

| Form | Reply and behavior |
| --- | --- |
| `REPLICAOF host port`, `SLAVEOF host port` | Simple `OK` after the primary is verified and the replica configuration is durable. |
| `REPLICAOF NO ONE`, `SLAVEOF NO ONE` | Simple `OK` on a primary or after a proven promotion. An unproven promotion returns an error. |
| `ROLE` | Array with the role, the offsets, and the link data. The details follow this table. |
| `INFO replication` | RESP2 bulk string or RESP3 verbatim text. Shows peer identity, role, stream ID, offsets and connection state. The fields `kvslate_fenced`, `kvslate_fence_offset`, and `kvslate_promotion_ready` report handoff progress. |
| `REPLCONF`, `PSYNC` | Protocol commands for the operator and for peers. `REPLCONF CAPA kvslate-v1` identifies the protocol before authentication. A regular Redis `PSYNC` receives an error. |
| `WAIT replicas timeout-ms` | Integer count of connected replicas that durably applied the last captured commit of this connection. The details follow this table. |

A primary returns `[master, offset, replicas]` for `ROLE`. Each entry for an online replica contains bulk strings for the IP, the port, and the applied offset.
If replication is on, a namespace token does not give access to `ROLE`.
A replica returns `[slave, host, port, state, applied-offset]`. The top-level offsets and the replica port are integers.
A replica without an installed checkpoint reports offset `-1`.

If the connection has no captured commit, `WAIT` counts the replicas that installed a checkpoint on the current timeline.
A timeout returns the count at that time. If the requested count is zero, `WAIT` returns immediately.
With a timeout of zero, `WAIT` waits until the count is equal to the requested count or the connection closes.

Write commands on a replica return `READONLY You can't write against a read only replica.`
For read-only scripts and functions, use `EVAL_RO`, `EVALSHA_RO`, or `FCALL_RO`.

`WAIT` runs on the primary. Inside `MULTI`, `WAIT` queues a zero reply and does not block.

Offsets count captured transactions. Offsets start at zero. An offset is equal to the capture continuation minus one.
A new timeline gets a new replication ID. This ID is the capture UUID, padded to 40 hex digits.

The primary keeps a maximum of 4,096 records, 64 GiB of capture payload slots, or one hour.
If the history is missing, a replica that is behind uses a new checkpoint.
If a record is larger than the 32 MiB replay limit, the replica also uses a new checkpoint.
The primary never waits for a replica to catch up. A normal write reply still waits for its own store.

### Differences from Redis 7.2.17

- `ROLE` has the same RESP2 and RESP3 types. A fresh primary reports offset 0 in Kvslate and 1 in the pinned Redis fixture. Offsets count transactions in Kvslate and stream bytes in Redis.
- The tested primary `WAIT` returns integers in both protocols. Kvslate counts durable application. Redis counts acknowledgment of the replication stream. On a replica, Kvslate and Redis reject `WAIT`. Kvslate omits the Redis explanation of writable replicas. A queued `WAIT` returns zero in Kvslate.
- `INFO replication` uses the same RESP2 and RESP3 text types for the shared fields. The shared fields are role, link, read-only, peer count, ID and offset. Kvslate counts only the replicas that acknowledged an installed checkpoint. In replication mode, Kvslate omits the second replication ID, byte backlog, election, priority and announcement fields. Kvslate adds node IDs, fence counters, sync counters, and a link error.
- The tested read-only `SET` error is the same as the Redis error. Kvslate has no writable-replica mode. Promotion requires a proven fence and starts a new stream.
- Redis `REPLCONF` announcements of the listening port and of capabilities return `OK`. Kvslate uses its own authenticated stream handshake and acknowledgment frames.

## Supervised promotion

1. Withdraw the application routes to the old primary.
2. Close the established connections.
3. Block new connections.
4. Get the node ID of the chosen replica from `INFO replication` on that replica.
5. While the chosen replica is connected, send `REPLCONF KVSLATE-FENCE replica-node-id` to the source as an operator. The source durably seals its final offset and rejects later writes, also after a restart.
6. Make sure that the chosen replica shows `kvslate_promotion_ready:1`.
7. Make sure that the applied offset of the replica is equal to the fence offset of the source.
8. Stop the old writer.
9. Make sure that the invocation of the old writer cannot start again.
10. Send `REPLICAOF NO ONE` to the replica.
11. Make sure that the replica has the expected data and the new primary role. Do this step before you publish the route of the replica.

If a step is uncertain, pause the procedure.

If a partition occurs, the replica stays read-only. If the source is lost before it seals its offset, the replica also stays read-only.
You cannot restore a checkpoint from a replica or from a fenced primary as an independent writer.
