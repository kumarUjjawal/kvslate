# Operator-supervised writer handoff

Kvslate starts one writer on the active prefix. SlateDB fences an older writer at the storage layer. The deployment controls which process clients can reach, including already-open connections. The local qualification route closes both ends of existing tunnels on withdrawal. The deployed service still needs its own evidence for that behavior and for recovery timing. [Systemd handoff runbook](../runbooks/systemd.md#handoff-and-recovery) · [Local route fixture](../../scripts/qualification_route.py) · [SlateDB 0.18.1 writer initialization](https://github.com/slatedb/slatedb/blob/v0.18.1/slatedb/src/wal/slatedb/writer_init.rs)

## Activation

Qualify the selected route's ability to block new and established paths to the old writer. Require provider replay and fencing evidence from the preview. Measure the handoff from withdrawal to the first validated request over the stable endpoint. Record separate times for isolation, old process exit, replay and the direct probe. Add a runner when rehearsals show steps are missed or the handoff exceeds the agreed recovery-time objective. If the route cannot enforce withdrawal, resolve that before automating promotion. [Cloud preview gates](../evidence/cloud-preview.md#outstanding-preview-gates)

## Design

Extend `deploy/systemd/` around the existing service operations. An operator selects the source deployment and replacement, starts the handoff, and chooses whether to resume or intervene if it halts. The runner holds an exclusive deployment lock for each invocation. An unfinished journal reserves the deployment across runner restarts, so another invocation can resume that handoff or report it in progress. Manual interventions use the same lock and reconcile the same journal. Keep the journal on the operations controller, outside the writer hosts.

The host adapter reports the actual service invocation, listener, and pending service operations. The route owns the serving generation, target, and session closure. Kvslate and SlateDB own replay, readiness, and storage fencing. Disable automatic writer restart and reserve each backend address for its selected service invocation until the route is withdrawn. Restrict application access to the stable route and restrict direct access to the operator probe path. [Systemd service](../../deploy/systemd/kvslated.service) · [Server shutdown](../../src/server.rs)

```text
Host.inspect(unit) -> ServiceState { invocation, listener, active, pending_job }
Host.stop(expected_invocation, operation_id) -> Stopped
Host.start(prepared_unit, operation_id) -> ServiceInvocation
Route.inspect() -> RouteState { generation, phase, target, last_operation }
Route.withdraw(expected_generation, operation_id) -> WithdrawnGeneration
Route.publish(expected_withdrawal, verified_target, operation_id) -> ServingGeneration
```

Before each mutation, durably record its operation ID, expected generation or service state, and intended target. Afterward, record the observed result. The journal also records the selected hosts and prefix, artifact and configuration identities, probe results, and transition timestamps. Resolve credentials and probe secrets separately. Use the same operation ID to retry the same intent. Each adapter must expose whether the action completed, is still pending, or can be retried without duplicating the effect. If an action cannot be attributed or a pending action cannot be ruled out, pause for operator reconciliation.

## Handoff and resume

| Step | Evidence required to advance | After interruption |
| --- | --- | --- |
| Prepare | Verify the artifact, configuration, TLS trust, credentials, and clean destination state. Select a known value durably acknowledged by the source and stable for the duration of the move. Keep the replacement service stopped during preparation. | Recheck the inputs and confirm that the route still serves the recorded source generation before issuing withdrawal. |
| Withdraw | Reject new client connections until publication, cancel in-flight backend connects, and close both sides of all old tunnels. Acknowledge the withdrawn generation only after forwarding has stopped in both directions and all old sessions are closed. Account separately for bytes sent before closure and already in network or client buffers. | Reconcile against the withdrawal operation ID and the live generation. If withdrawal is still in progress, keep new admission disabled and finish closing the sessions. Advance only after confirmed closure. |
| Stop the old writer | Confirm that the recorded service invocation has exited, its listener is gone, and no restart is pending. | Adopt an observed stop only after checking the old unit and process. Wait for a pending stop. If a different invocation appears, halt. |
| Start and verify the replacement | Start with empty local database and cache state on the same active prefix. Match the current service invocation and listener to the prepared host and its own `READY` record. Directly dial the isolated listener, verify the certificate chain and expected DNS name, authenticate, and compare the read with the expected acknowledged value. | Inspect the destination before retrying a start. If the intended invocation is already running, probe it again. If the invocation or listener changes, discard the previous probe result. Keep the route withdrawn on any failed check. |
| Publish and confirm | Recheck the current invocation and publish its verified listener only from the exact withdrawn generation. Repeat the authenticated read over the stable endpoint and record success. | If the publish reply was lost, inspect the live route. Adopt the result only if the operation, generation, and verified target match, then repeat the stable-endpoint read. If the route is still withdrawn, resolve the outstanding operation and re-probe before retrying. On a failed stable check, withdraw the published generation and confirm session closure. |

Route mutations reject stale generations and conflicting operation IDs. If the route restarts, it must preserve the generation and operation outcome or stay closed until reconciled. The runner halts when it loses the lock, observes conflicting state, or cannot prove a prerequisite. If it cannot confirm withdrawal, report the route as unknown and have the operator verify isolation before starting or publishing another writer. If a replacement opens the prefix or its state is uncertain, start a fresh process for recovery. Verify that process even when you return to the original host. Reconcile lost client replies as uncertain writes. [Manual handoff](../runbooks/systemd.md#handoff-and-recovery) · [Restore and retry guide](../runbooks/checkpoint-restore.md)

## Qualification

1. Start with the local route fixture for socket-closure tests and add an adapter that implements the generation and operation checks. Interrupt the runner before and after every host and route action, including after the effect but before journaling its result. Exercise a concurrent start, stale generations, pending or partial withdrawal, and a route restart. Require resumed moves to preserve ordering and to publish each generation at most once. [Local route fixture](../../scripts/qualification_route.py) · [Takeover and recovery harness](../../scripts/qualification.py)
2. Keep clients connected in both directions during withdrawal and include a paused old writer and a backend connection in progress. Verify EOF or reset on established client paths and rejection of new paths. Observe zero newly forwarded bytes in either direction after the withdrawal acknowledgment. Reject publication if the TCP port is open but TLS, authentication or value verification fails. Reject publication if the service invocation changes after the probe. Verify the recovered acknowledged history, including binary values and exact expiry deadlines. Run the separate provider fencing drill to show that the isolated old writer cannot acknowledge a stale write. [Crash and fencing tests](../../tests/durability.rs)
3. Repeat through the real private route before using the runner with application traffic. Record withdrawal start and session closure. Record the old process exit and replay readiness. Record the direct probe and publication. Record the first successful read on the stable endpoint. Measure the outage from withdrawal start through that read and compare it with the agreed recovery-time objective. [Cloud preview evidence](../evidence/cloud-preview.md#outstanding-preview-gates)

## Unattended failover

A lease-driven controller needs lease ownership and expiry. It needs route enforcement when the lease changes. It must coordinate restart and fencing across a partition. Revisit it when a proven route and measured recovery objective require unattended failover.
