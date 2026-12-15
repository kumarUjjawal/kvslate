# Private Linux preview writer

The systemd unit runs the qualified arm64 Linux binary as one S3 writer.

1. Use a systemd host that supports `LoadCredential=`.
2. Scope the EC2 instance profile to the approved bucket and writer prefix.
3. Verify the project's selected Region in AWS Settings.
4. Use that Region for the host and both buckets.
5. Keep the listener on a private IP address.
6. Allow access from the private route and authorized test clients.
7. Give clients the certificate trust chain.
8. Use a certificate that covers the route's DNS name.

[EC2 instance roles](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html) · [AWS project Regions](https://docs.aws.amazon.com/accounts/latest/reference/project-regions.html)

## Install and start

On the approved host, verify that the binary matches the recorded SHA-256. Then run these commands from the repository root.

```sh
sudo install -d -m 0700 /etc/kvslate
sudo install -d -m 0755 /usr/local/libexec
sudo install -m 0755 /path/to/qualified/kvslated /usr/local/bin/kvslated
sudo install -m 0755 deploy/systemd/kvslated-start /usr/local/libexec/kvslated-start
sudo install -m 0644 deploy/systemd/kvslated.service /etc/systemd/system/kvslated.service
if ! sudo test -e /etc/kvslate/kvslated.env; then
    sudo install -m 0600 deploy/systemd/kvslated.env.example /etc/kvslate/kvslated.env
fi
```

1. In the installed environment file, set the AWS Region, bucket, prefix, private listen IP address and port.
2. Put the TLS certificate chain in `/etc/kvslate/tls.crt`.
3. Put the TLS private key in `/etc/kvslate/tls.key`.
4. Put the Redis password in `/etc/kvslate/password`.
5. Set the files' owner to root.
6. Set the files' mode to `0600`.

The wrapper reads the credentials that systemd gives the service. It passes the password through the existing environment variable. Use the workload role for AWS access. Keep AWS access keys out of the environment file. [systemd execution environment](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html)

With the configuration and credentials in place, start the service.

1. Run `sudo systemctl daemon-reload`.
2. Run `sudo systemctl start kvslated`.
3. In `sudo journalctl -u kvslated -b`, find the current process's `READY` line.
4. Before you declare readiness, complete an authenticated read through the private route with certificate verification.
5. During qualification, run the [pinned client smoke](client-smoke.md).

An active unit shows that the process started. Record the host, architecture, role, route, TLS names, binary hash, object prefix and workload settings. The unit's 512 MiB memory limit and the example 64 MiB cache are provisional settings.

## Handoff and recovery

1. Record when withdrawal starts.
2. Block new traffic to the old writer.
3. Close both ends of existing client tunnels.
4. Verify withdrawal of the stable route.
5. Verify that clients have no direct path to the old writer.
6. On the old host, run `sudo systemctl stop kvslated`.
7. Before you start the replacement, verify that the old process stopped.
8. Keep automatic restart disabled.
9. On the isolated replacement, start the same binary with empty local database and cache state.
10. Use the same S3 writer prefix.
11. Check the current service's `READY` line.
12. Connect directly through the restricted probe path.
13. Verify the certificate chain and DNS name.
14. Authenticate with the replacement.
15. Compare a read with a known acknowledged value.
16. Before you publish the address, verify that the tested process still owns the listener.
17. Repeat the authenticated read through the stable route.
18. Record the first successful read and the time since withdrawal began.

If the check fails, withdraw the replacement. Before you reconcile, verify that its client connections are closed.

After an interruption, inspect the live route, the host process and pending actions. Pause the move until you verify withdrawal and the old process's exit. If a replacement can have opened the prefix, start and verify a fresh process for recovery. Follow that rule when you return to the old host.

## Fencing drill

For the paused-writer fencing drill, withdraw the route before you start the replacement. Close existing connections before you start the replacement. Resume the old process in isolation. Verify that it sends no acknowledgement for a stale write. Keep application traffic on the replacement. [Uncertain writes](checkpoint-restore.md#uncertain-writes)

## Backup and rollback drill

Run the restore job with read access to the source checkpoint and write access to the separate backup destination. Use a writer role scoped to the backup prefix for verification. This role must receive a denial when it reads the source.

Check the known string and hash bytes, absolute deadlines, the checkpoint boundary and elapsed time. On a disposable prefix, test the old binary with a restored checkpoint from before the upgrade. Record the route and provider results. [Cloud preview evidence](../evidence/cloud-preview.md)

On the qualification host, use the pinned old and current Linux binaries. Set `AWS_REGION`, `KVSLATE_S3_BUCKET`, `KVSLATE_S3_PREFIX` and `KVSLATE_PASSWORD` in the test process. Give its role access to fresh child prefixes in the approved scratch scope. Both daemons bind to loopback so the old binary can serve format 1 data.

```sh
python3 scripts/check.py formats --s3 \
  --baseline-binary /work/artifacts/kvslated-format1 \
  --binary /work/artifacts/kvslated
```

The check prints the source prefix, rollback prefix, checkpoint ID and verification time. It verifies exact expiry after restore. It also verifies that the old binary rejects the upgraded source and opens the restored checkpoint.

Before you remove the two printed prefixes, save the evidence.
