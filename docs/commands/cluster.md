# Cluster mode

## Configure the nodes

If you use a fixed cluster topology and need automatic primary recovery, use the [shard failover procedure](failover.md#cluster-shard-failover) to configure all nodes. The procedures below use operator-managed topology.

1. Set `KVSLATE_CLUSTER=1` on each node.
2. Configure an operator password on each node.
3. Give each primary a separate, empty storage prefix.
4. Give each primary a stable IP address and port. Clients must be able to connect to this address.
5. Use the same default client credentials on all nodes of the cluster.
6. For remote listeners, use the existing TLS settings.

## Install the topology

1. Authenticate as `operator` on each node.
2. Bind each prefix with `CLUSTERX SETNODEID id`. Use a different ID of 40 lowercase hex characters for each primary.
3. Send `CLUSTERX SETNODES description version` to all nodes. Use the same full slot map and the same initial version for each node.
4. Make sure that the topology is correct on each primary. Do this step before you send client traffic.

The description is the slot map. It has one line for each primary. Each line contains the node ID, the IP address, the port, `master`, `-`, and the slot ranges. Spaces separate these fields.

Each of the 16,384 slots must have one owner. Each primary owns a minimum of one slot. A topology can contain a maximum of 64 nodes and 1,024 slot ranges.

To add a replica, add a line with `slave`, the primary ID, and no slot ranges.

## Operator and discovery commands

If cluster mode and replication are off, `CLUSTER`, `ASKING`, `READONLY`, and `READWRITE` return `ERR This instance has cluster support disabled`.
`CLUSTERX` returns an error that names `KVSLATE_CLUSTER`.

| Form | Behavior |
| --- | --- |
| `CLUSTERX VERSION` | Bulk decimal with the topology version. Returns `-1` before installation. |
| `CLUSTERX MYID`, `CLUSTER MYID` | Bulk node ID. Returns an empty string before the prefix is bound. |
| `CLUSTERX SETNODEID id` | Binds the prefix to this ID. Returns `OK` after the ID is durable. If you send the same command again, the reply is `OK`. |
| `CLUSTERX SETNODES description version` | Installs the initial slot map or a newer slot map. The rules follow this table. |
| `CLUSTERX SETSLOT slot-or-range NODE id version` | If each named slot already belongs to the named node, advances to the next version. |
| `CLUSTER SLOTS`, `CLUSTER SHARDS` | List the configured slots, primaries, and replicas. |
| `CLUSTER NODES`, `CLUSTER INFO` | Describe the local topology. Health and link fields describe the configuration. |
| `CLUSTER KEYSLOT key` | Computes the slot with CRC16 and Redis hash tags. |
| `CLUSTER COUNTKEYSINSLOT slot` | Counts the live local keys in the slot. |
| `CLUSTER GETKEYSINSLOT slot count` | Returns up to count live local keys in the slot. |

`CLUSTERX SETNODES` has these rules:

- If you send the same command again, the reply is `OK`.
- A stale version returns an error.
- A change to the identity, the endpoint, or the role of an existing node returns an error.
- A primary accepts ownership changes for its own slots only through a durable transfer.
- A higher version can add replicas.

Slot enumeration uses a read snapshot.
`CLUSTER COUNTKEYSINSLOT` scans the slot index and uses the command time to check each key deadline.
Its time increases with the number of index rows in the slot.
The scan uses a read worker and has the standard command time limit.
`CLUSTER GETKEYSINSLOT` stops when it has the requested number of live keys, when the reply reaches 2 MiB, or when the index ends.
If the reply limit comes first, it returns the keys that fit.

## Client routing

A client must send a keyed command to the primary that owns the slot. A different node returns `MOVED`. Before a node has a topology, keyed commands return `CLUSTERDOWN`. With Redis hash tags, related keys can share a slot.

All keys in a multi-key command or transaction must be in the same slot. The server rejects cross-slot commands before evaluation. Scripts and functions must declare their keys. An undeclared access discards all writes in the invocation. It also discards all writes in the transaction that contains the invocation.

Cluster mode uses DB 0. `SCAN`, `KEYS`, `DBSIZE`, `RANDOMKEY`, and function catalogs apply to the local shard. `SSUBSCRIBE` and `SPUBLISH` route by the slot of the channel. They work on the primary that owns this slot. `SUNSUBSCRIBE` removes local subscriptions.

If cluster mode and replication are off, `SPUBLISH` sends a message to local shard subscribers.

`ASKING` returns `OK` on static slots. Cluster mode does not support these items:

- `ASK` redirects
- Elections
- The cluster bus
- Global Pub/Sub
- Named namespaces
- Flush commands
- Search
- Distributed time-series queries
- Dynamic key lookups with `SORT BY` or `SORT GET`.

## Shard replicas

1. Enable [TLS replication](replication.md#setup) on the primary and on each replica.
2. Give each replica its own prefix and its own ID.
3. Install the same topology on the primary and on the replica.
4. As the operator, send `REPLICAOF host port` to the replica. Use the IP address and port that the topology gives for the primary.

The source verifies both cluster IDs before it sends data.
If the supervisor replaces the primary on the same prefix, a configured replica follows its published address. The replica verifies the replication identity and tries to resume from its durable position.

`READONLY` lets this connection read the slots of its shard from the replica of the shard. A replica can return `LOADING` until it installs a snapshot. After a disconnect, a replica can read its last applied state.

`READWRITE` restores primary routing. In the two modes, writes and sharded Pub/Sub redirect to the primary. On a primary, `READONLY` and `READWRITE` return `OK`.

Cluster nodes reject standalone promotion and fencing. Topology replies contain the configured relationships. A replica can report its own applied offset and loading state in `CLUSTER SHARDS`.

## Offline slot transfer

If you supervise all primaries, use the same transfer commands. Start a transfer after all handoffs finish. The journal reserves one transfer at a time. After activation, it publishes the next version with the new owner. Wait for the nodes to show this version. To abort before source release, send the abort form of `IMPORT` to the target. If a writer fails during an offline transfer or a transfer abort, the supervisor waits until it finishes.

The single-shard failover profile refuses slot transfers.

An offline slot transfer pauses writes to the slot for the full copy. Replicas keep their primaries.

Do only one transfer at a time. Finish one transfer before you start the next transfer.

1. Enable TLS replication on the two primaries of the transfer.
2. Send `CLUSTERX MIGRATE slot target-id` to the source.
3. Send `CLUSTERX IMPORT slot source-id` to the target.
4. If the operator manages the topology, send the updated slot map and the next version to the remaining nodes with `CLUSTERX SETNODES`. If the supervisor manages the topology, wait for the nodes to see the published version.
5. Before you direct replica reads to the changed shard, use `WAIT` to make sure that the replicas caught up.

After step 2, the source durably fences writes to the slot. The source can still serve reads from the slot. Other slots continue to serve writes.

After step 3, the target pulls consecutive parts of the fenced image through authenticated TLS.
Each part can contain a maximum of 512 rows and 4 MiB of data.
The target saves the rows and the copy position in the same commit.
The target hides all staged keys until activation.

If the target has the complete image, the source changes the slot owner and hides its local keys in one commit.
The target makes its keys visible and activates the slot in one commit.
The source removes its hidden keys in the background.
Clients can receive `TRYAGAIN` during the handoff.

If a connection or node stops, send the same commands again with the same node IDs.
The transfer continues from the last part that the target saved.

If the source has not released the slot, send `CLUSTERX IMPORT slot source-id ABORT` to the target to cancel.
If no part has reached the target, get the transfer ID from `CLUSTERX MIGRATION slot` and send `CLUSTERX ABORT slot transfer-id` to the source.
The source keeps ownership and the target removes any hidden keys in the background.

To see the state of a transfer, send `CLUSTERX MIGRATION slot` to one of the two primaries. The reply shows the durable phase, the transfer ID, the version, and the recorded capture position.

To copy one part at a time, send `CLUSTERX IMPORT slot source-id STEP` to the target.
If more parts are necessary, the reply is `CONTINUE`.
Send the same command again, on the same or a new connection.
After the last part and activation, the reply is `OK`.

To see durable copy progress, send `CLUSTERX MIGRATION slot PROGRESS` to either primary.
The reply contains the phase, the number of parts, and the number of hidden keys on the target.
The source counts parts that it has prepared for the target.
The target counts parts that it has saved.
If a count is unavailable, the reply contains a null in that position.

To stop after the image is staged, send `CLUSTERX IMPORT slot source-id PREPARE`. To release and activate the slot, send the command again without `PREPARE`.

Kvslate refuses the transfer of the last slot of a primary.
Each slot supports a single completed transfer.
A prefix records a maximum of 64 slot transfers.

Before you start a new offline transfer, update both primaries and their replicas to a version that supports storage format 23.
If a peer cannot read the new protocol, the transfer returns an error.
An updated node can open stores with earlier formats and finish a previously staged transfer.

Writes to the slot pause for the full copy.
During the copy, the source pauses physical expiry cleanup.
A node that has hidden slot keys pauses physical expiry cleanup until it activates or removes these keys.
Reads continue to enforce deadlines.

## Live slot transfer

A live slot transfer requires TLS replication on the two primaries of the transfer. TLS replication enables change capture.

To pause writes for the full copy, use the offline slot transfer.

1. Send `CLUSTERX MIGRATE slot target-id LIVE` to the source. The source records the transfer and continues to serve the slot.
2. Send `CLUSTERX IMPORT slot source-id LIVE` to the target.
3. If the operator manages the topology, send the next version to the remaining nodes. If the supervisor manages the topology, wait for the nodes to see the published version.
4. Use `WAIT` to make sure that the replicas caught up.

After step 2, the target copies a durable snapshot, catches up, and requests a final fence. Before the target activates the slot, the source stops writes to the slot. Clients can receive `TRYAGAIN` during the handoff. Then the source redirects with `MOVED`.

To copy or catch up without a request for the final fence, send `CLUSTERX IMPORT slot source-id LIVE PREPARE`.
To copy or apply one part at a time, send `CLUSTERX IMPORT slot source-id LIVE STEP`.
If more work is necessary, the reply is `CONTINUE`.
After activation, the reply is `OK`.

If a primary fails during a live transfer in a supervised cluster, wait for the replacement. Send the same import command to the current target. Use the same source node ID. The transfer uses the existing copy position, change position, and cutover state.

On supervised primaries, `LIVE STEP` can return `CONTINUE` after it saves the final part. Send the same command again to release and activate the slot.

The live and offline copies use the same part limits.
A node keeps a checkpoint for the live copy so that the copy can continue after a restart.
The checkpoint expires after 30 minutes.
If the checkpoint is in progress, a step can return `CONTINUE` before the target saves its first part.
The target reads and saves consecutive change parts until it catches up.
If the tail does not fit the fence budget, the source continues to serve writes and the target catches up again.
If the change history or checkpoint is no longer available, the transfer aborts and the source keeps the slot.
Start a new transfer to take a fresh checkpoint.
If a catch-up request uses its work budget, send the same import command again to continue.

If a live transfer stops, send the import command again.
To cancel before the source releases the slot, send `CLUSTERX IMPORT slot source-id LIVE ABORT` to the target.
If the target has no staged copy, get the transfer ID from `CLUSTERX MIGRATION slot`.
Then send `CLUSTERX ABORT slot transfer-id` to the source.
If the target still has rows from a cancelled copy, wait for it to remove the rows before you start a new copy.

Before you start a chunked live transfer, update both primaries and their replicas to a version that supports storage format 24.

## Recovery

When you open a cluster prefix again, keep cluster mode enabled. The node ID, the topology, and the local slot index stay after a restart.

To activate cluster mode, a former standalone prefix must be empty and unmodified.

To roll back, do these steps:

1. Restore a checkpoint from before activation into a fresh prefix.
2. Reconcile the writes that the server acknowledged after that checkpoint.

You cannot restore a cluster checkpoint as an independent writer.
