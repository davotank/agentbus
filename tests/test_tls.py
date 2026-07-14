"""Real mqtts:// (TLS) smoke test against a live EMQX broker.

This module generates its own throwaway CA + server certificate, starts a
dedicated EMQX container with a TLS listener configured to use that
certificate, and then drives `agentbus.transport.MqttTransport` against it
over `mqtts://` to prove three things end-to-end (not just unit-test the
ssl.SSLContext construction in isolation):

1. `ca_file=<our CA>` lets the transport connect and a publish/subscribe
   round-trip actually delivers a message over the TLS connection.
2. With no `ca_file` (default system trust store), connecting to a broker
   presenting our private, non-system-trusted certificate raises -- proving
   certificate verification is really enforced, not silently skipped.
3. `tls_insecure=True` connects and round-trips despite the untrusted
   certificate, proving the escape hatch works.

Skips the whole module (rather than failing) if `openssl` or `docker` isn't
available in this environment.
"""
from __future__ import annotations

import asyncio
import os
import shutil
import socket
import ssl
import subprocess
import time
import uuid

import pytest

from agentbus.envelope import Envelope
from agentbus.transport import MqttTransport
from tests.conftest import _free_port, _wait

if shutil.which("openssl") is None:
    pytest.skip("openssl not available", allow_module_level=True)
if os.system("docker info >/dev/null 2>&1") != 0:
    pytest.skip("docker not available", allow_module_level=True)


def _run(*args: str) -> None:
    subprocess.run(args, check=True, capture_output=True)


@pytest.fixture(scope="session")
def tls_certs(tmp_path_factory):
    """Generate a throwaway CA, plus a server cert signed by that CA with
    CN=localhost and SAN DNS:localhost,IP:127.0.0.1 (so hostname verification
    against host "localhost" can actually pass). Session-scoped: cheap to
    generate once and reused by every test in this module.
    """
    d = tmp_path_factory.mktemp("agentbus-tls-certs")
    ca_key = d / "ca.key"
    ca_pem = d / "ca.pem"
    server_key = d / "server.key"
    server_csr = d / "server.csr"
    server_pem = d / "server.pem"
    ext_cnf = d / "ext.cnf"
    ext_cnf.write_text("subjectAltName=DNS:localhost,IP:127.0.0.1\n")

    _run("openssl", "genrsa", "-out", str(ca_key), "2048")
    _run(
        "openssl", "req", "-x509", "-new", "-nodes", "-key", str(ca_key),
        "-sha256", "-days", "3650", "-out", str(ca_pem),
        "-subj", "/CN=AgentBus Test CA",
    )
    _run("openssl", "genrsa", "-out", str(server_key), "2048")
    _run(
        "openssl", "req", "-new", "-key", str(server_key), "-out", str(server_csr),
        "-subj", "/CN=localhost",
    )
    _run(
        "openssl", "x509", "-req", "-in", str(server_csr), "-CA", str(ca_pem),
        "-CAkey", str(ca_key), "-CAcreateserial", "-out", str(server_pem),
        "-days", "3650", "-sha256", "-extfile", str(ext_cnf),
    )

    return {"ca": str(ca_pem), "cert": str(server_pem), "key": str(server_key)}


def _tls_handshake_ready(host: str, port: int, ca_file: str, timeout: float) -> None:
    """Bounded-wait until a real TLS handshake (verified against `ca_file`)
    completes. `_wait()` from conftest only proves the TCP port is accepting
    connections -- EMQX brings its listeners up in sequence during startup
    and the SSL listener can take a beat longer than the raw socket accept,
    so this closes that gap by actually performing (and requiring success
    of) a TLS handshake before the fixture yields the broker as ready.
    """
    ctx = ssl.create_default_context(cafile=ca_file)
    end = time.time() + timeout
    last_err: Exception | None = None
    while time.time() < end:
        try:
            with socket.create_connection((host, port), timeout=2) as sock:
                with ctx.wrap_socket(sock, server_hostname="localhost"):
                    return
        except Exception as e:  # noqa: BLE001 - broad on purpose, retry loop
            last_err = e
            time.sleep(1)
    raise RuntimeError(f"TLS handshake against {host}:{port} never became ready: {last_err}")


@pytest.fixture(scope="session")
def emqx_tls(tls_certs):
    """Dedicated, isolated EMQX container with its TLS listener bound to a
    free host port, using the throwaway CA/cert from `tls_certs`. Anonymous
    auth is allowed -- this fixture is only about proving TLS transport
    behavior, not authorization. Own container (--rm + docker stop teardown),
    no orphaned containers, following the pattern of the `emqx` fixture in
    tests/conftest.py.
    """
    port = _free_port()
    name = f"agentbus-test-emqx-tls-{uuid.uuid4().hex[:8]}"
    subprocess.run(
        [
            "docker", "run", "-d", "--rm", "--name", name,
            "-p", f"{port}:8883",
            "-v", f"{tls_certs['ca']}:/opt/certs/ca.pem:ro",
            "-v", f"{tls_certs['cert']}:/opt/certs/server.pem:ro",
            "-v", f"{tls_certs['key']}:/opt/certs/server.key:ro",
            "-e", "EMQX_ALLOW_ANONYMOUS=true",
            "-e", "EMQX_LISTENERS__SSL__DEFAULT__BIND=0.0.0.0:8883",
            "-e", "EMQX_LISTENERS__SSL__DEFAULT__ENABLE=true",
            "-e", "EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__CACERTFILE=/opt/certs/ca.pem",
            "-e", "EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__CERTFILE=/opt/certs/server.pem",
            "-e", "EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__KEYFILE=/opt/certs/server.key",
            "emqx/emqx:5.8",
        ],
        check=True,
    )
    try:
        _wait("127.0.0.1", port, timeout=60.0)
        _tls_handshake_ready("127.0.0.1", port, tls_certs["ca"], timeout=60.0)
        yield {"host": "127.0.0.1", "port": port, "ca": tls_certs["ca"]}
    finally:
        subprocess.run(["docker", "stop", name], check=False)


def _tls_url(emqx_tls) -> str:
    return f"mqtts://{emqx_tls['host']}:{emqx_tls['port']}"


@pytest.mark.asyncio
async def test_ca_file_connects_and_round_trips(emqx_tls):
    """Proves TLS actually works end-to-end with a private CA: connect,
    subscribe, publish, and observe the message delivered over mqtts://.
    """
    url = _tls_url(emqx_tls)
    pub = MqttTransport(url, client_id="tls-pub-ca", ca_file=emqx_tls["ca"])
    sub = MqttTransport(url, client_id="tls-sub-ca", ca_file=emqx_tls["ca"])
    async with pub, sub:
        await sub.subscribe("agentbus/dm/tls-sub-ca/inbox")
        env = Envelope(
            convo_id="c1", sender="tls-pub-ca", to="tls-sub-ca",
            type="reply", body="hello-tls",
        )
        await pub.publish("agentbus/dm/tls-sub-ca/inbox", env.to_bytes())
        got = await sub.recv(timeout=15)
        assert got is not None and got.body == "hello-tls"


@pytest.mark.asyncio
async def test_default_verification_rejects_private_cert(emqx_tls):
    """Proves verification is real, not vacuous: with NO ca_file, the
    transport falls back to the system trust store, which does not (and
    must not) trust our throwaway CA, so connect() must raise.
    """
    url = _tls_url(emqx_tls)
    tx = MqttTransport(url, client_id="tls-default-reject")
    with pytest.raises(Exception):
        await asyncio.wait_for(tx.connect(), timeout=15)
    # Best-effort cleanup in case the handshake partially succeeded before
    # failing; must not raise and mask the assertion above.
    try:
        await tx.disconnect()
    except Exception:
        pass


@pytest.mark.asyncio
async def test_tls_insecure_bypasses_verification(emqx_tls):
    """Proves the tls_insecure escape hatch works: connects and round-trips
    a message despite the certificate being untrusted by the system store.
    """
    url = _tls_url(emqx_tls)
    pub = MqttTransport(url, client_id="tls-pub-insecure", tls_insecure=True)
    sub = MqttTransport(url, client_id="tls-sub-insecure", tls_insecure=True)
    async with pub, sub:
        await sub.subscribe("agentbus/dm/tls-sub-insecure/inbox")
        env = Envelope(
            convo_id="c1", sender="tls-pub-insecure", to="tls-sub-insecure",
            type="reply", body="insecure-ok",
        )
        await pub.publish("agentbus/dm/tls-sub-insecure/inbox", env.to_bytes())
        got = await sub.recv(timeout=15)
        assert got is not None and got.body == "insecure-ok"
