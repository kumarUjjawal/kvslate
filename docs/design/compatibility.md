# Compatibility decisions for the single-writer preview

The family reports above give the shipped command contract. Treat each secondary surface as its own compatibility increment with the following acceptance requirements.

| Area | Preview decision and evidence needed to extend it |
| --- | --- |
| Replication and Sentinel | Use object-store replay for writer replacement. Introduce the Redis replication and Sentinel protocols after defining replication offsets, election and routing ownership, and a failover transcript that checks acknowledged history. |
| Cluster routing | Keep one logical DB and one writer prefix. Introduce cluster commands after specifying slot placement, migration, routing redirects, and atomic behavior for cross-slot requests. |
| Scripting | Schedule Lua or functions as a separate execution surface after defining bounded work, deterministic effects, runtime-error behavior, and the same durable publication contract as EXEC. |
| Streams | Schedule streams as a separate collection after specifying ordered entry IDs, retention, durable consumer group state, and replay and concurrency tests. |
| Pub/Sub | Reserve Pub/Sub for a delivery contract covering disconnects, subscription ordering and bounded client output. Verify durable keyspace commands independently of message delivery. |
| Redis persistence formats | Use Kvslate checkpoints and logical exports for recovery. Schedule RDB/AOF interoperability after pinning the format versions, type and expiry coverage, and import/export recovery tests. |
| Wider ACLs | Use the authenticated default user for preview. Introduce additional users after defining command and key permission inheritance, credential rotation, and authorization checks for transactions and protocol negotiation. |
