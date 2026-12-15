# Checkpoint and restore

## Checkpoint

1. Withdraw the endpoint.
2. Stop its writer.
3. Run the checkpoint command on the source prefix.

The command prints a persistent SlateDB checkpoint ID. A checkpoint references existing objects.

## Restore

The restore command copies the pinned physical rows into a fresh prefix in bounded batches. Kvslate admits requests on that prefix after the copy completes.

For a local rehearsal, run these commands from the repository root after you stop the source writer.

```sh
checkpoint=$(target/debug/kvslated checkpoint)
target/debug/kvslated restore "$checkpoint" restored
KVSLATE_LOCAL_PREFIX=restored target/debug/kvslated
```

Before you redirect clients, verify the output and replay. If the restore fails, keep the partial destination isolated. For a new attempt, use a fresh prefix.

A restored prefix owns its data. Use `restore CHECKPOINT DESTINATION --local-dir DIRECTORY` to copy into a separate, existing filesystem root. To copy into a separate bucket, use `restore CHECKPOINT DESTINATION --s3-bucket BUCKET --region REGION`.

The restore identity needs read access to the source and write access to the destination. Use independent access controls and retention for backup storage.

The local backup drill restores data and absolute deadlines with the original store offline. [SlateDB checkpoint guidance](https://slatedb.io/docs/design/checkpoints/)

## Uncertain writes

If a client disconnects or times out before a reply, the write outcome is uncertain. The WAL object can already be durable.

1. Pause retries of operations such as `INCR` and `LPUSH`.
2. Recover the writer.
3. Before you retry, reconcile the operation against an application operation ID or the source of truth.

For a pipeline, record the replies that arrived. Treat each mutation without a reply as uncertain.

During a migration, keep a failed staging prefix out of service. Restart the copy in a fresh prefix.
