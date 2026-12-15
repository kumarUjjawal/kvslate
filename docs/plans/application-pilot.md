# First application pilot

**Proposed milestone after synthetic cloud qualification.** Can one existing standalone Kvrocks application run on Kvslate with only connection configuration changes, within its owner's service limits?

The [cloud preview](CLOUD_PREVIEW_PLAN.md) owns provider tests, format rollback, storage cleanup, benchmark measurements and the synthetic migration rehearsal. Reuse the [results](../evidence/cloud-preview.md#outstanding-preview-gates) for the tested build and topology. Carry forward unresolved gates as blockers. The new deliverable is an application-specific staging decision with a named owner and reproducible evidence.

## First increment

Select one DB 0 application using strings and hashes. Record its client library and version. Record startup and health checks. Record command variants and transaction boundaries. Record key and payload sizes. Record concurrency, pipeline depth and expiry behavior. Compare the inventory with the [command contract](../../README.md#redis-compatibility) and [import limits](../runbooks/KVROCKS_MIGRATION.md#quiesced-copy). Give each gap a minimal reproducible case before scheduling implementation.

Start with a local test using the application's existing connection factory and one complete business flow. For a session store, create a session, refresh its TTL, update the profile, reconnect, then check the profile and session expiration. Use the [seeded fixture](KVROCKS_COMPATIBILITY_PLAN.md#pilot-workload-and-references) for harness development until an adopter supplies a representative scenario. Keep the pilot pending without that input.

## Design

| Approach | What it can establish |
| --- | --- |
| Replay a sanitized RESP transcript through a proxy | Pinpoint a command mismatch. A fixed transcript misses client decisions made in response to errors, reconnects and changed values. |
| Run the application's own integration suite twice, selected | Exercise actual startup, connection pooling, retries and user-visible results. Requires a deterministic fixture and isolated stores. |

The application owns the scenarios and expected business outcomes. The [existing importer](../../src/bin/kvslate-migrate.rs) owns exact data and deadline comparisons. The [qualification harness](../../scripts/qualification.py) owns service metrics and budget evaluation. Keep the comparison outside the daemon.

```text
run_scenario(app_build, connection_config, scenario, seed) -> Outcome
compare(source: Outcome, target: Outcome, allowed_differences) -> Findings
decide(findings, migration_report, budget_report, preview_gates) -> PilotVerdict
```

## Evidence for the decision

1. **Freeze the contract.** Pin one application build, dataset, command inventory and service versions. Agree on expected differences, latency, errors, recovery, cost and maximum write pause with the application owner before measuring. Keep credentials and customer payloads out of the report.
2. **Establish parity.** Prepare identical isolated starting states using the [migration runbook](../runbooks/KVROCKS_MIGRATION.md#quiesced-copy). Verify the frozen dataset before and after fresh reopen, then run the same scenarios independently against each copy. Compare returned values, errors, expiration behavior and final application state. Record uncertainty after lost replies. Avoid duplicate writes to live systems.
3. **Record the verdict.** Publish a redacted staging report. Include versions, scenario results and measured limits. Identify the rollback owner. Link to the preview evidence. To accept the pilot, require zero unexplained differences and no application code changes. Verify that the pilot passes each required preview gate and meets every agreed limit. A reproducible mismatch or budget miss is **no-go** with its smallest failing case and owner. Missing inputs or evidence mean **pending**.

Production traffic remains a separate decision. If the pilot fails, use the result to select the next change. Check for a command gap, [serving delay](serving-performance.md), [migration delay](kvrocks-migration-throughput.md) or [handoff issue](writer-handoff.md).
