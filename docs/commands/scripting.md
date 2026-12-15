# Lua scripting

- `EVAL`, `EVALSHA`, `EVAL_RO`, and `EVALSHA_RO` accept a script or SHA-1 digest, a key count, declared keys, and arguments.
- `SCRIPT LOAD`, `EXISTS`, `FLUSH [SYNC|ASYNC]`, and `KILL` manage a volatile cache shared across databases in the same namespace. The server retains up to 128 cached sources or 4 MiB. KILL can interrupt an active script before its first write command.
- Scripts run in one ordered transaction. Successful writes before a runtime error or a later limit remain visible together. The reply waits for WAL durability.
- Limits per execution are 128 KiB of source, 200,000 Lua instructions, 4 MiB of Lua memory, a 2 MiB reply, 32 keys, and 32 Redis calls. Every nested command uses the server's normal command limits.
- Compared with Redis, all accessed keys must be declared. The sandbox rejects blocking, admin, Pub/Sub, cursor, and recursive commands, along with random key commands and commands that derive undeclared keys. It exposes a subset of Lua 5.1 libraries with plain string search, sorted scalar-key table iteration, and no file, OS, or debug access. `TIME` uses the transaction clock at millisecond precision. `math.random` starts from the same seed on every invocation.
