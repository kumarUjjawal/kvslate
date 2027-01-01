# Command-line programs

Use `--help` or `-h` to show the available commands. Use `--version` or `-V` to show the program version.
Both options write to standard output and return exit status 0.
If the command line is invalid, the program writes an error and usage information to standard error and returns exit status 2.

## kvslated

Run `kvslated` with no arguments to start the server.
For storage commands, use the same [environment settings](../README.md#configuration) as the source server.
The examples use `CHECKPOINT` for the UUID that `kvslated checkpoint` prints.

| Command and example | Effect |
| --- | --- |
| `kvslated inventory` | List the counts and sizes of stored objects as JSON. |
| `kvslated checkpoint` | Create a persistent checkpoint and print its UUID. Stop the writer first. For a running writer, use [`BGSAVE`](commands/connection.md#administration). |
| `kvslated checkpoint-position CHECKPOINT` | Print the change stream ID and the next offset at the checkpoint. Use a checkpoint with change capture. |
| `kvslated inspect-checkpoint CHECKPOINT` | Show the expired index entries and pending cleanup work in the checkpoint as JSON. |
| `kvslated verify-changes replayed` | Replay captured changes and compare the result with the source. Stop the source writer first. Keep the full change history and use a fresh, separate prefix in the same store. |
| `kvslated restore CHECKPOINT restored` | Copy the checkpoint into a fresh prefix and print the number of rows. The default destination uses the same store. |
| `kvslated probe-conditional-create` | In the `qualification` subprefix, create an object and check that the store rejects a duplicate create. The command leaves the test object in the store. |
| `kvslated managed-launch TICKET` | Start a writer for an active failover ticket. This command is for the supervisor and its launcher. Use [`kvslate-supervisor run`](commands/failover.md#supervisor-commands) to operate failover. |

For an independent restore, specify an existing local folder or a different S3 bucket.
The local folder must be separate from the source folder.

```sh
kvslated restore CHECKPOINT restored --local-dir /var/lib/kvslate-backup
kvslated restore CHECKPOINT restored --s3-bucket BACKUP_BUCKET --region REGION
```

See [failure and recovery](architecture.md#failure-and-recovery) for the order of operations and storage format rules.

## kvslate-migrate

Use `IP:PORT` for each endpoint. If an endpoint uses IPv6, put the address in square brackets.
Keep the source data stable during the copy and verification. Use an empty target for the copy.

| Command and example | Effect |
| --- | --- |
| `kvslate-migrate inspect 127.0.0.1:6379` | List key counts and data types. Check for data that the program cannot copy. |
| `kvslate-migrate copy 127.0.0.1:6379 127.0.0.1:6380` | Copy supported data and expiry times to the target. To set the number of workers, add `--workers N`. The range is 1 to 8. The default is 1. |
| `kvslate-migrate verify 127.0.0.1:6379 127.0.0.1:6380` | Compare source and target data and expiry times. If the comparison finds a difference, return an error. |

If an endpoint requires authentication, set `KVSLATE_MIGRATE_SOURCE_PASSWORD` or `KVSLATE_MIGRATE_TARGET_PASSWORD` for that endpoint.
If the source has named namespaces, use `KVSLATE_MIGRATE_TARGET_OPERATOR_PASSWORD` to give the program access to the target namespace catalog.
For a Kvslate source, use `KVSLATE_MIGRATE_SOURCE_OPERATOR_PASSWORD` to read the source namespace catalog.

## kvslate-supervisor

See [supervisor commands](commands/failover.md#supervisor-commands) for examples and configuration.
