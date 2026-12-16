# Security policy

## Supported version

The project supports the `main` branch. Kvslate is a preview. There is no stable release.

## Report a vulnerability

Use GitHub private vulnerability reporting. Do not open a public issue for a vulnerability.

1. Open the **Security** tab of the repository.
2. Open **Advisories**.
3. Select **Report a vulnerability**.
4. Complete the private report form.
5. Submit the report.

Include these items in the report:

- The affected component and commit ID.
- The operating system and relevant configuration.
- Steps to reproduce the problem with test data.
- The behavior that you expected and the behavior that you saw.
- The possible impact and the logs with sensitive data removed.

Remove passwords, credentials and private data from attachments. [GitHub reporting instructions](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/report-privately)

## Scope

This policy covers these components:

- The `kvslated` daemon.
- The `kvslate-migrate` tool.
- The [deployment files](deploy/).
- The [scripts](scripts/).

## Security model

Kvslate requires authenticated TLS for addresses outside loopback. Kvslate supports the `default` user and an optional `operator` user with a separate password. Kvslate uses workload credentials to access S3.
