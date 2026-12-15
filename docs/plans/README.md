# Kvslate follow-on plans

**Next · [Kvrocks feature roadmap](kvrocks-coverage.md).** Start with nine string, hash and expiry commands. The [versioned inventory](kvrocks-2.17.0.tsv) tracks all 332 command names advertised by the pinned Kvrocks release.

**Qualification** · [LunaTV passed its staging exercise](../evidence/lunatv-pilot.md). Keep the [application pilot](application-pilot.md) and [preview gates](../evidence/cloud-preview.md#outstanding-preview-gates) for adopter-specific acceptance.

## Follow-on work driven by measured limits

| Plan | Start when | Next increment |
| --- | --- | --- |
| [Serving performance](serving-performance.md) | Cold point reads explain a recurring latency or queue budget miss after cache and WAL tuning. | Compare zero and one [snapshot read slot](../evidence/serving-performance.md) on the deployed workload. |
| [Kvrocks migration throughput](kvrocks-migration-throughput.md) | Repeated source walks cause the frozen migration to exceed the approved write pause. | Shadow-check one complete frozen export against the existing source and target verifier. |
| [Writer handoff](writer-handoff.md) | The qualified route can withdraw existing connections and operator steps cause missed handoffs or recovery targets. | Rehearse a journaled handoff under one route authority, then add the deployed route adapter. |

Start with the handoff rehearsal if moving the writer is unreliable. Once the handoff meets its recovery target, let the first adopter's pause or latency budget decide between migration and serving work. Add further Kvrocks compatibility by workload, beginning with exact command and option gaps from the adopter's client. [Compatibility decisions](../design/compatibility.md)

## Design review

Three drafts and an independent GPT reviewer compared the designs against the serving, migration and routing code at `bc6d4bb`. The reviewer scored draft A 19/20, B 18/20 and C 17/20. A supplied the bounded destination-worker reference, the handoff journal and the session-pipeline design. B contributed stage attribution, verified TLS for migration and established-connection tests. C supplied the selected snapshot-read and frozen-export designs and the offline handoff preparation. All three favored operator-supervised handoff and measured activation. The selected read path targets the reproduced cold object stall. The selected migration path adds the source-side option to the preview's existing destination-worker experiment. The review used one vendor because the available agent models are GPT.

Six local durability and object-store fault tests passed during planning. The budgets and activation decisions still depend on preview and adopter measurements. [Durability tests](../../tests/durability.rs) · [Object-store fault tests](../../tests/object_store_faults.rs)
