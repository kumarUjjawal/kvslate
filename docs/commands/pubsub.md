# Pub/Sub

| Commands | Options and replies |
| --- | --- |
| `SUBSCRIBE`, `PSUBSCRIBE`, `SSUBSCRIBE` | Add ordinary channels, glob patterns, or shard channels. Each argument gets an acknowledgment. Counts use distinct subscriptions. |
| `UNSUBSCRIBE`, `PUNSUBSCRIBE`, `SUNSUBSCRIBE` | Remove the specified names. Without names, remove all subscriptions of that kind. |
| `PUBLISH channel message` | Returns the count of direct and pattern deliveries. Each pattern that matches adds one delivery. |
| `MPUBLISH channel message [message ...]` | Publishes all messages in order. Returns the total number of deliveries. |
| `PUBSUB CHANNELS [pattern]`, `SHARDCHANNELS [pattern]` | Return the active ordinary channels or the active shard channels. |
| `PUBSUB NUMSUB [channel ...]`, `SHARDNUMSUB [channel ...]` | Return flat channel/count pairs in request order. |
| `PUBSUB NUMPAT` | Returns the count of distinct active patterns. |

RESP2 uses arrays for acknowledgments and messages. RESP3 uses push frames.
A subscribed RESP2 session accepts subscription commands, `PING`, `QUIT`, and `RESET`.
RESP3 keeps regular commands available.

`PUBLISH`, `MPUBLISH`, and `PUBSUB` queries can run inside `EXEC`. An aborted transaction sends no publications.

## Limits and Redis differences

- Redis 7.2 does not have `MPUBLISH`. Kvslate tracks shard subscriptions separately. Kvslate has no `SPUBLISH` command.
- Kvslate rejects subscription changes inside `MULTI`. A push for a self-publication can arrive before the reply to its command or to `EXEC`.
- The glob `*` matches an empty channel name. Channel names can use up to 256 bytes. Patterns can use up to 127 bytes.
- Each connection can hold 32 distinct subscriptions. Its push queue holds up to 64 entries and 2 MiB.
- The authenticated namespace determines the scope. A database change leaves subscriptions in the same scope.
- A disconnect, reset, or identity change clears subscriptions. A restart removes all subscriptions and queued messages.
