# Deployed client smoke

1. Set `KVSLATE_SMOKE_PASSWORD` to the deployment password.
2. For an authorized TLS endpoint, run `python3 scripts/client-smoke.py --host <hostname> --port <port> --ca-cert <pem>`.

Without a CA file, the clients use the host trust store. The clients write unique scratch keys with a one-minute TTL. After they check the values, they remove the acknowledged keys.

The smoke test verifies RESP2 and RESP3 with redis-py 6.4.0, go-redis 9.12.1 and redis-rs 0.32.7. The S3 workflow also uses redis-cli 7.2.17 from the pinned image through Linux Docker host networking. Local runs record the installed CLI version.

Without a host argument, the smoke test starts isolated plaintext and TLS fixtures.
