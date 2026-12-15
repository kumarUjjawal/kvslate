# Pub/Sub

| Commands | Options and replies |
| --- | --- |
| `SUBSCRIBE`, `PSUBSCRIBE`, `SSUBSCRIBE` | Add ordinary channels, glob patterns, or shard channels. Each argument gets an acknowledgement. Counts use distinct subscriptions. |
| `UNSUBSCRIBE`, `PUNSUBSCRIBE`, `SUNSUBSCRIBE` | Remove the specified names. Without names, remove all subscriptions of that kind. |
| `PUBLISH channel message` | Returns the count of direct and pattern deliveries. Each matching pattern contributes a delivery. |
| `MPUBLISH channel message [message ...]` | Publishes all messages in order and returns the total number of deliveries. |
| `PUBSUB CHANNELS [pattern]`, `SHARDCHANNELS [pattern]` | List active ordinary or shard channels. |
| `PUBSUB NUMSUB [channel ...]`, `SHARDNUMSUB [channel ...]` | Return flat channel/count pairs in request order. |
| `PUBSUB NUMPAT` | Counts distinct active patterns. |

RESP2 uses arrays for acknowledgements and messages. RESP3 uses push frames.
A subscribed RESP2 session accepts subscription commands, `PING`, `QUIT`, and `RESET`.
RESP3 keeps regular commands available.
`PUBLISH`, `MPUBLISH`, and `PUBSUB` queries can run inside `EXEC`. An aborted transaction sends no publications.

## Limits and Redis differences

- Redis 7.2 does not have `MPUBLISH`. Kvslate tracks shard subscriptions separately and has no `SPUBLISH` command.
- Kvslate rejects subscription changes inside `MULTI`. A self-publication push can arrive before its command or `EXEC` reply.
- The glob `*` matches an empty channel name. Channel names can use up to 256 bytes and patterns up to 127 bytes.
- Each connection can hold 32 distinct subscriptions. Its push queue holds up to 64 entries and 2 MiB.
- The authenticated namespace determines scope. A database change leaves subscriptions in the same scope.
- A disconnect, reset, or identity change clears subscriptions. A restart drops all subscriptions and queued messages.
