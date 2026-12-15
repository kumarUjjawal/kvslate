"""Get an expiring AWS CLI session for an individual subprocess."""

from datetime import datetime, timezone
import json
import os
import subprocess


def session_environment(profile):
    output = subprocess.check_output([
        "aws", "configure", "export-credentials", "--profile", profile,
        "--format", "process", "--no-cli-pager",
    ], timeout=30)
    session = json.loads(output)
    if not all(session.get(field) for field in ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")):
        raise ValueError("the profile must provide an expiring AWS session")
    if datetime.fromisoformat(session["Expiration"].replace("Z", "+00:00")) <= datetime.now(timezone.utc):
        raise ValueError("the AWS session has expired")

    env = dict(os.environ)
    for name in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_SECURITY_TOKEN", "AWS_TOKEN"):
        env.pop(name, None)
    env.update(
        AWS_ACCESS_KEY_ID=session["AccessKeyId"],
        AWS_SECRET_ACCESS_KEY=session["SecretAccessKey"],
        AWS_SESSION_TOKEN=session["SessionToken"],
    )
    return env
