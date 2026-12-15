"""Build a scratch certificate and client trust context for local qualification."""

from pathlib import Path
import ssl
import subprocess


def fixture(directory):
    directory = Path(directory)
    ca, ca_key = directory / "ca.pem", directory / "ca-key.pem"
    cert, key, request = (directory / name for name in ("cert.pem", "key.pem", "server.csr"))
    extensions = directory / "server.ext"
    extensions.write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
        "subjectAltName=DNS:localhost,IP:127.0.0.1\n"
        "authorityKeyIdentifier=keyid:always\n"
        "subjectKeyIdentifier=hash\n"
    )
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=Kvslate fixture CA", "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-addext", "subjectKeyIdentifier=hash",
        "-keyout", ca_key, "-out", ca,
    ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run([
        "openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
        "-keyout", key, "-out", request,
    ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run([
        "openssl", "x509", "-req", "-in", request, "-CA", ca, "-CAkey", ca_key,
        "-set_serial", "1", "-days", "1", "-extfile", extensions, "-out", cert,
    ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return {"KVSLATE_TLS_CERT": str(cert), "KVSLATE_TLS_KEY": str(key)}, ssl.create_default_context(cafile=ca), ca
