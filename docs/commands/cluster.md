# Cluster mode

## Configure the nodes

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

Slot enumeration can examine a maximum of 4,096 index rows and 2 MiB of encoded index data. If slot enumeration cannot finish in these limits, it returns an error. These commands check the deadline on each slot entry.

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

`READONLY` lets this connection read the slots of its shard from the replica of the shard. A replica can return `LOADING` until it installs a snapshot. After a disconnect, a replica can read its last applied state.

`READWRITE` restores primary routing. In the two modes, writes and sharded Pub/Sub redirect to the primary. On a primary, `READONLY` and `READWRITE` return `OK`.

Cluster nodes reject standalone promotion and fencing. Topology replies contain the configured relationships. A replica can report its own applied offset and loading state in `CLUSTER SHARDS`.

## Offline slot transfer

An offline slot transfer pauses writes to the slot for the full copy. Replicas keep their primaries.

Do only one transfer at a time. Finish one transfer before you start the next transfer.

1. Enable TLS replication on the two primaries of the transfer.
2. Send `CLUSTERX MIGRATE slot target-id` to the source.
3. Send `CLUSTERX IMPORT slot source-id` to the target.
4. Send the updated slot map and the next version to the remaining nodes with `CLUSTERX SETNODES`.
5. Before you direct replica reads to the changed shard, use `WAIT` to make sure that the replicas caught up.

After step 2, the source verifies the image size and durably fences writes to the slot. The source can still serve reads from the slot. Other slots continue to serve writes.

After step 3, the target pulls the image through authenticated TLS and stages the image durably. The source verifies the staged image, removes its local keys, and redirects to the target. The target activates the slot in one commit. Clients can receive `TRYAGAIN` during the transfer.

If a transfer stops, send the same commands again with the same node IDs.

To see the state of a transfer, send `CLUSTERX MIGRATION slot` to one of the two primaries. The reply shows the durable phase, the transfer ID, the version, and the recorded capture position.

To stop after the image is staged, send `CLUSTERX IMPORT slot source-id PREPARE`. To release and activate the slot, send the command again without `PREPARE`.

Kvslate accepts an image of a maximum of 4,096 rows and less than 2 MiB. A separate limit applies to encoded child keys. Kvslate refuses the transfer of the last slot of a primary. Each slot supports a single transfer. A prefix records a maximum of 64 slot transfers.

Writes to the slot pause for the full copy. During the copy, the source pauses physical expiry cleanup. Reads continue to enforce deadlines.

## Live slot transfer

A live slot transfer requires TLS replication on the two primaries of the transfer. TLS replication enables change capture.

To pause writes for the full copy, use the offline slot transfer.

1. Send `CLUSTERX MIGRATE slot target-id LIVE` to the source. The source records the transfer and continues to serve the slot.
2. Send `CLUSTERX IMPORT slot source-id LIVE` to the target.
3. Send the next topology version to the remaining nodes.
4. Use `WAIT` to make sure that the replicas caught up.

After step 2, the target copies a durable snapshot, catches up, and requests a final fence. Before the target activates the slot, the source stops writes to the slot. Clients can receive `TRYAGAIN` during the handoff. Then the source redirects with `MOVED`.

To copy or catch up without a request for the final fence, send `IMPORT slot source-id LIVE PREPARE`. If history is not available, the target takes a fresh snapshot.

The offline transfer and the live transfer have the same limits for the image size. A live catch-up round reads a maximum of 64 change records. The final fence allows a maximum of eight change records. If the target cannot converge, it stops and aborts after four rounds.

If a live transfer stops, send `IMPORT slot source-id LIVE` again.

To cancel a transfer before the source releases the slot, send `IMPORT slot source-id LIVE ABORT` to the target. If the target has no staged copy, get the transfer ID from `CLUSTERX MIGRATION slot`. Then send `CLUSTERX ABORT slot transfer-id` to the source.

## Recovery

When you open a cluster prefix again, keep cluster mode enabled. The node ID, the topology, and the local slot index stay after a restart.

To activate cluster mode, a former standalone prefix must be empty and unmodified.

To roll back, do these steps:

1. Restore a checkpoint from before activation into a fresh prefix.
2. Reconcile the writes that the server acknowledged after that checkpoint.

You cannot restore a cluster checkpoint as an independent writer.
