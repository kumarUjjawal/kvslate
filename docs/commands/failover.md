# Failover

Kvslate failover uses the `kvslate-supervisor` program. Sentinel is unsupported.

## Supervisor commands

Use the same JSON configuration for all commands.
If the configuration has `cluster_shards`, give the primary ID to `run` and `switchover`.
If you omit the primary ID from `status`, it shows the full journal.

| Example | Effect |
| --- | --- |
| `kvslate-supervisor init failover.json` | Initialize the failover journal. Run this command once before you start the supervisor. |
| `kvslate-supervisor run failover.json` | Start the supervisor on the controller. It monitors the writer and manages handoffs. |
| `kvslate-supervisor route failover.json` | Listen at the stable endpoint and forward connections to the active writer. Use this command for standalone failover. |
| `kvslate-supervisor status failover.json` | Show the current generation, active writer, and pending changes as JSON. |
| `kvslate-supervisor switchover failover.json` | Request a planned handoff. Keep the supervisor running so that it can do the handoff. |
| `kvslate-supervisor retire cluster.json` | Retire the supervised cluster and stop writer admission. Use this command in the offline detach procedure. |
| `kvslate-supervisor prepare-detach cluster.json primary-1` | Save the final topology for one primary and keep its startup guard. |
| `kvslate-supervisor release-detached cluster.json primary-1` | Verify the saved topology and release the primary startup guard. First finish preparation for all primaries. |

## Standalone failover

Standalone clients use one stable endpoint.

The supervisor is the process that `kvslate-supervisor run` starts. The controller is the host that runs the supervisor.

Run `kvslate-supervisor` on a host that is not a writer host.

### Prepare a deployment

- Prepare two private writer listeners and a controller.
- Block application access to the writer listeners.
- Keep managed writer restart disabled.
- Use one shared object store that has conditional create and update.
- Use a dedicated prefix and one controller record for each deployment.
- Give all controllers synchronized clocks.
- Allow room in the lease for the latency of the object store.

The local store is for same-host fixtures.

### Run a deployment

1. Prepare an unused writer prefix, or stop each writer on the existing prefix.
2. Install the same failover configuration (a JSON file) on the controller and on the writer hosts. The bytes must be identical.
3. Run `kvslate-supervisor init /etc/kvslate/failover.json` one time.
4. Start one `kvslate-supervisor route /etc/kvslate/failover.json` process at the stable endpoint.
5. Start `kvslate-supervisor run /etc/kvslate/failover.json` on the controller. A second supervisor can wait for the lease.
6. Configure the clients to connect to the stable endpoint.

#### Configuration fields

The configuration must contain `deployment`, `prefix`, `stable`, `store` and `targets`. Each target has an index in the configuration. `primary` selects the initial writer. Each target has an `address` and a `host`. An optional `probe_address` can give the controller a separate path to the same listener.

All TLS certificates must be valid for the client hostname on the stable endpoint. For each target, `tls_name` is the name that the controller verifies. `tls_ca` and `password_file` are paths to credential files. Loopback fixtures can omit TLS and authentication.

The store accepts `{"kind":"s3","bucket":"BUCKET","region":"REGION"}` or `{"kind":"local","directory":"/absolute/path"}`.

Give the controller, the route, and the managed writers access to their deployment record under `_kvslate_failover`. The managed writers read that record to get their authorized prefix and listener.

Keep workload credentials out of the configuration.

An operator must reserve each target address for its related invocation.

Configure these timings in milliseconds.

| Field | Effect |
| --- | --- |
| `probe_interval_ms` | Delay between probes. |
| `probe_timeout_ms` | Deadline for a full connect, authentication and write. |
| `failures` | Necessary number of consecutive failed rounds. Set a minimum of two. |
| `cooldown_ms` | Minimum time between a completed handoff and the start of the next handoff. |
| `lease_ms` | Duration of the controller lease. Use more than four probe deadlines. |
| `handoff_timeout_ms` | Deadline for each step before the controller pauses. Include the time for replay and for service startup. |

Each probe writes the reserved key `__kvslate:failover:DEPLOYMENT` with a short expiry. Then the probe verifies the durable reply. A successful direct probe or stable-endpoint probe clears the failure count.

Use this key only for the supervisor.

#### Host and route adapters

Do these steps for Linux hosts:

1. Use `{"kind":"systemd","machine":"user@private-host"}`. For the local systemd manager, omit `machine`.
2. Install the template and the launcher from `deploy/systemd/`.
3. Set `KVSLATE_FAILOVER_CONFIG` and `KVSLATE_FAILOVER_TARGET` in `/etc/kvslate/failover-writer.env`. `KVSLATE_FAILOVER_TARGET` is specific to each host.
4. Install the TLS files and the password files that the unit names.
5. For replication, also set the environment for capture and replication.
6. For replication, also supply a `redis-operator-password` credential through a unit drop-in.
7. Give the controller permission to inspect, start, and stop only the managed units.

The systemd adapter uses one unit for each launch ticket. It verifies the invocation ID, the main PID, and the pending job.

The local fixture adapter accepts `{"kind":"local","binary":"/path/to/kvslated","environment_file":"/path/to/environment.json"}`. Its environment file maps variable names to strings. Process arguments contain only the launch ticket.

Limit access to the credential files.

The route adapter compares the expected generation and operation ID. Before the route adapter acknowledges a withdrawal, it must stop admission and cancel backend connects. It must also close both directions of established sessions. Publication accepts only the verified replacement at the exact withdrawn generation. If an adapter cannot attribute a result, it must report the result as unknown. The bundled adapter forwards TCP and passes TLS through.

Run one route process for each stable endpoint.

### Warm replica

1. Provision an isolated TLS replica.
2. Connect the replica to the current writer with the documented replication commands.
3. Use a target with `{"kind":"warm"}`.
4. Set `warm` to an object with the `target` index, the independent `prefix`, and the `node` UUID of the replica. Get the `node` UUID from `INFO replication`.
5. Set `operator_password_file` for the controller.
6. Keep the replica address reserved.
7. Disable automatic restart.

If the warm replica is disconnected or a sync is in progress, the supervisor uses same-prefix recovery. A promotion requires a source seal that names the warm replica. A promotion also requires proof that the replica applied the changes through the final durable offset. A seal or a promotion with an unknown result pauses the handoff.

Same-prefix recovery stays available after a successful promotion. Then it uses the promoted prefix.

### Observe and reconcile

To see the serving generation, the pending step, the last cause, and the duration, run `kvslate-supervisor status /etc/kvslate/failover.json`.

To request a planned handoff from the active supervisor, run `kvslate-supervisor switchover /etc/kvslate/failover.json`. The supervisor must continue to run so that it can consume the request.

Normal `ROLE` and `INFO replication` replies describe the server that answered.

If a successor supervisor can attribute the results, it resumes from the journal. An ambiguous pending operation stops automation.

Before you intervene, do these steps:

1. Make sure that you know the serving route.
2. Close the old sessions.
3. Reconcile all service operations and all replication operations.

CAUTION: While the result is unknown, do not remove the journal. Do not open a fenced prefix again. Only an authorized managed invocation can open a supervised writer prefix.

Clients must treat a lost reply as uncertain.

The built-in route is a single endpoint process. The lease can replace the supervisor. The lease does not supply a second network listener. The lease does not recover an unavailable object store.

## Cluster shard failover

The supervisor can replace primaries in a cluster with a fixed slot map.
The replacement opens the same prefix and keeps the same cluster node ID and slots.
The storage fence stops the old writer.
The supervisor publishes a higher topology version after the replacement proves that it can write.
Nodes read this version from the journal.
They send `MOVED` to the new address.

### Prepare the cluster

1. Reserve at least two addresses for the supervised shard. Make each address reachable by the cluster clients.
2. Install the same release on all nodes. This release uses storage format 25 for the fixed topology.
3. If the cluster already exists, stop all nodes and disable automatic restart. Use the exact installed slot map and version. Each prefix must have no slot transfer records.
4. Use the standalone controller and host settings above. Use the same object store for the supervised prefix and the control journal.
5. Set `"cluster": true`. Remove `stable` and `warm`. Use only startable targets.
6. Set `shard` to an object with `id`, `topology`, and `version`. Use the primary node ID, the complete `CLUSTERX SETNODES` description, and its version. The address in the description must match the initial target.
7. Install the same failover configuration on the controller and all nodes. Give the controller write access to its journal and cluster binding under `_kvslate_failover`. Give the managed writers read and write access to the journal. Give peer nodes read access to the journal.
8. Use the target settings for each managed writer host. Set `KVSLATE_CLUSTER=1`. The supervisor starts the writer.
9. On each other node, set `KVSLATE_CLUSTER=1`, `KVSLATE_CLUSTER_FAILOVER_CONFIG` to the configuration path, and `KVSLATE_CLUSTER_NODE_ID` to that node's ID. Keep its own prefix and listener address.

### Start and operate the cluster

1. Run `kvslate-supervisor init CONFIG` one time.
2. Start the other nodes. Start `kvslate-supervisor run CONFIG` on the controller. Cluster clients use node addresses and `MOVED`.
3. Use `kvslate-supervisor status CONFIG` to check the active target and the published version. Check `CLUSTERX VERSION` and `CLUSTER SLOTS` on each node before you send traffic.
4. Configure clients with a surviving seed address. Reserve keys that start with `__kvslate:failover:DEPLOYMENT:` for the supervisor.

To request a planned replacement, use `kvslate-supervisor switchover CONFIG`.
If the supervisor pauses, use the journal to reconcile the handoff.
Keep the cluster binding and the journal.
An old launch ticket cannot open the prefix again.

### Supervise all primaries

1. Start with fresh prefixes or a cluster that does not use the single-shard profile.
2. Use the common settings from the preceding procedure. Keep `cluster` set to `true`. Remove `shard`, `prefix`, `primary`, and `targets` from the top level.
3. Set `cluster_shards` to an object with `topology`, `version`, and `writers`. Use the full slot map and its version.
4. In `writers`, use each primary node ID as a key. For each primary, set its `prefix`, `primary` target index, and `targets`. To use a separate data store, set that writer's `store`. The top-level store holds the control journal.
5. Give each primary separate storage and reserved target addresses. Give every controller and managed writer access to the shared journal. Give the other nodes read access.
6. Set `KVSLATE_FAILOVER_SHARD` to the primary node ID on each systemd writer host. Keep the target index specific to that host.
7. Run `kvslate-supervisor init CONFIG` once for the cluster.
8. Run `kvslate-supervisor run CONFIG SHARD_ID` for each primary. A second process for the same ID can wait for its lease.
9. Run `kvslate-supervisor status CONFIG` to see the shared version and the shard records. To see one record, add its shard ID. For a planned replacement, run `kvslate-supervisor switchover CONFIG SHARD_ID`.

The supervisors use separate leases and one conditional journal.
If one supervisor stops, the other supervisors can continue.
If the journal store stops, managed writers cannot renew permission to serve.

### Limits

- To change from a single-shard profile to a configuration that supervises all primaries, use unenrolled prefixes.
- The profile refuses operator topology edits and enrollment of prefixes with transfer records. If all primaries are supervised, use the cluster slot transfer procedure. If an offline slot transfer or a transfer abort is in progress, automatic replacement waits until it finishes. During a live transfer, the replacement can resume from the durable copy or cutover position.
- To create a checkpoint from the supervised writer, use `BGSAVE`.
- Use the same configuration and control store for the entire cluster.
- If a replica already follows the shard, it reconnects to the published address. The replica verifies the upstream identity before it changes the address. During reconnection, it can redirect reads to the replacement. Set up each new replica with `REPLICAOF` one time.
- If the managed writer cannot read the journal, its permission to serve expires. Other nodes can continue to serve their own slots.
- During a handoff, a node can return the old address until it reads the new version. A client can retry through a surviving seed.
- Automatic recovery requires the original object store and an available prepared target. The profile does not support warm promotion.

### Return to operator management

This offline procedure applies to a configuration with `cluster_shards`. Retirement ends failover for that configuration.

1. Stop client traffic and finish all handoffs and slot transfers. Make a checkpoint of each primary.
2. Record the published topology version and addresses. Stop the supervisors.
3. Run `kvslate-supervisor retire CONFIG`. Wait for the managed writers to stop. Stop the replicas.
4. For each primary, run `kvslate-supervisor prepare-detach CONFIG SHARD_ID`. This command saves the final topology on the prefix. It keeps the startup guard. If preparation stops, repeat the command before you release any guards.
5. After all preparations finish, run `kvslate-supervisor release-detached CONFIG SHARD_ID` for each primary. This command verifies the saved topology before it releases the startup guard.
6. Start each primary on its published address and original prefix with `KVSLATE_CLUSTER=1`. Use the normal cluster configuration. Start one writer for each prefix.
7. Rebuild the read-only replicas in fresh prefixes with the same topology. Use the replica setup procedure.

Keep the retired journal and cluster binding. The retired configuration cannot launch writers again. Use the operator topology commands for subsequent changes.
