# Standalone failover

Standalone failover uses the `kvslate-supervisor` program. Clients use one stable endpoint. Sentinel and cluster shard failover are unsupported.

The supervisor is the process that `kvslate-supervisor run` starts. The controller is the host that runs the supervisor.

Run `kvslate-supervisor` on a host that is not a writer host.

## Prepare a deployment

- Prepare two private writer listeners and a controller.
- Block application access to the writer listeners.
- Keep managed writer restart disabled.
- Use one shared object store that has conditional create and update.
- Use a dedicated prefix and one controller record for each deployment.
- Give all controllers synchronized clocks.
- Allow room in the lease for the latency of the object store.

The local store is for same-host fixtures.

## Run a deployment

1. Prepare an unused writer prefix, or stop each writer on the existing prefix.
2. Install the same failover configuration (a JSON file) on the controller and on the writer hosts. The bytes must be identical.
3. Run `kvslate-supervisor init /etc/kvslate/failover.json` one time.
4. Start one `kvslate-supervisor route /etc/kvslate/failover.json` process at the stable endpoint.
5. Start `kvslate-supervisor run /etc/kvslate/failover.json` on the controller. A second supervisor can wait for the lease.
6. Configure the clients to connect to the stable endpoint.

### Configuration fields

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

### Host and route adapters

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

## Warm replica

1. Provision an isolated TLS replica.
2. Connect the replica to the current writer with the documented replication commands.
3. Use a target with `{"kind":"warm"}`.
4. Set `warm` to an object with the `target` index, the independent `prefix`, and the `node` UUID of the replica. Get the `node` UUID from `INFO replication`.
5. Set `operator_password_file` for the controller.
6. Keep the replica address reserved.
7. Disable automatic restart.

If the warm replica is disconnected or a sync is in progress, the supervisor uses same-prefix recovery. A promotion requires a source seal that names the warm replica. A promotion also requires proof that the replica applied the changes through the final durable offset. A seal or a promotion with an unknown result pauses the handoff.

Same-prefix recovery stays available after a successful promotion. Then it uses the promoted prefix.

## Observe and reconcile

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
