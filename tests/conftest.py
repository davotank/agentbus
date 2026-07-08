import json, os, socket, subprocess, time, uuid, urllib.request
import pytest

def _free_port() -> int:
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def _wait(host: str, port: int, timeout: float = 60.0) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            with socket.create_connection((host, port), timeout=2):
                return
        except OSError:
            time.sleep(1)
    raise RuntimeError(f"timeout waiting for {host}:{port}")

def _start_emqx(name_prefix: str):
    if os.system("docker info >/dev/null 2>&1") != 0:
        pytest.skip("docker not available")
    mqtt_port, api_port = _free_port(), _free_port()
    name = f"{name_prefix}-{uuid.uuid4().hex[:8]}"
    subprocess.run([
        "docker", "run", "-d", "--rm", "--name", name,
        "-p", f"{mqtt_port}:1883", "-p", f"{api_port}:18083",
        "-e", "EMQX_ALLOW_ANONYMOUS=true",
        "emqx/emqx:5.8",
    ], check=True)
    try:
        _wait("127.0.0.1", mqtt_port)
        _wait("127.0.0.1", api_port)
        time.sleep(3)  # let the dashboard API come up
        yield {"host": "127.0.0.1", "port": mqtt_port,
               "api_port": api_port, "api_url": f"http://127.0.0.1:{api_port}"}
    finally:
        subprocess.run(["docker", "stop", name], check=False)

@pytest.fixture(scope="session")
def emqx():
    yield from _start_emqx("agentbus-test-emqx")

@pytest.fixture(scope="module")
def emqx_provision():
    # tests/test_provision.py runs scripts/provision-agent.sh against a real
    # broker. Provisioning mutates broker-wide authn/authz config (it adds a
    # built_in_database authenticator), which would break every other test
    # in this session that relies on the shared, anonymous-only `emqx`
    # fixture (test_registry.py, test_server.py, test_transport.py, etc. all
    # connect with no credentials). So provisioning gets its own throwaway,
    # module-scoped container instead of reusing the session-scoped `emqx`.
    yield from _start_emqx("agentbus-test-emqx-provision")

def mqtt_url(emqx) -> str:
    return f"mqtt://{emqx['host']}:{emqx['port']}"


def _api(api_url: str, token: str, method: str, path: str, body=None) -> tuple[int, bytes]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"{api_url}{path}", method=method, data=data,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


@pytest.fixture(scope="session")
def emqx_acl():
    """A dedicated EMQX instance with real authn/authz enforcement, for ACL
    tests (tests/test_acl.py). Unlike the `emqx` fixture (anonymous auth on,
    default allow-all file-based authorization), this one:

      - starts with NO EMQX_ALLOW_ANONYMOUS env (anonymous access in EMQX 5.x
        is only possible when *no authenticator is configured*, so simply
        adding a password_based:built_in_database authenticator below is
        sufficient to reject anonymous/unauthenticated connections).
      - creates the `password_based:built_in_database` authentication source
        via POST /api/v5/authentication (verified against a live emqx:5.8:
        a fresh instance has authentication == [] and this endpoint is the
        one named in the task brief).
      - creates the `built_in_database` authorization source via
        POST /api/v5/authorization/sources (verified: a fresh instance's
        authz sources list is just the default `file` source with an
        allow-all catch-all rule).
      - disables the default `file` authorization source so it can't shadow
        (allow) anything the built_in_database source doesn't explicitly
        allow -- otherwise its `{allow, all}` catch-all would still grant
        access for any client/topic the new rules don't cover.
      - sets authorization.no_match = deny via PUT /api/v5/authorization/settings
        so anything not matched by an explicit rule is denied (EMQX 5.8
        defaults no_match to "allow"; deny-by-default only became the
        factory default from EMQX 6.0 per the docs).
    """
    if os.system("docker info >/dev/null 2>&1") != 0:
        pytest.skip("docker not available")
    mqtt_port, api_port = _free_port(), _free_port()
    name = f"agentbus-test-emqx-acl-{uuid.uuid4().hex[:8]}"
    subprocess.run([
        "docker", "run", "-d", "--rm", "--name", name,
        "-p", f"{mqtt_port}:1883", "-p", f"{api_port}:18083",
        "emqx/emqx:5.8",
    ], check=True)
    try:
        _wait("127.0.0.1", mqtt_port)
        _wait("127.0.0.1", api_port)
        time.sleep(3)  # let the dashboard API come up

        api_url = f"http://127.0.0.1:{api_port}"

        # bootstrap an admin token (default dashboard creds admin/public)
        token = None
        end = time.time() + 30
        while time.time() < end:
            req = urllib.request.Request(
                f"{api_url}/api/v5/login", method="POST",
                data=json.dumps({"username": "admin", "password": "public"}).encode(),
                headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=10) as r:
                    token = json.loads(r.read())["token"]
                    break
            except Exception:
                time.sleep(1)
        if not token:
            pytest.skip("could not obtain EMQX admin token for ACL fixture")

        # authn source: password_based:built_in_database
        status, body = _api(api_url, token, "POST", "/api/v5/authentication", {
            "backend": "built_in_database",
            "mechanism": "password_based",
            "password_hash_algorithm": {"name": "sha256", "salt_position": "suffix"},
            "user_id_type": "username",
        })
        if status not in (200, 201, 204, 409):
            pytest.skip(f"could not create authn source: {status} {body!r}")

        # authz source: built_in_database
        status, body = _api(api_url, token, "POST", "/api/v5/authorization/sources", {
            "type": "built_in_database",
            "enable": True,
        })
        if status not in (200, 201, 204, 409):
            pytest.skip(f"could not create authz source: {status} {body!r}")

        # disable the default `file` source's allow-all catch-all so it
        # can't shadow the built_in_database deny/allow rules
        status, body = _api(api_url, token, "PUT", "/api/v5/authorization/sources/file", {
            "type": "file", "enable": False, "rules": "{deny, all}.\n",
        })
        if status not in (200, 204):
            pytest.skip(f"could not disable default file authz source: {status} {body!r}")

        # deny-by-default for anything not matched by an explicit rule
        status, body = _api(api_url, token, "PUT", "/api/v5/authorization/settings", {
            "no_match": "deny", "deny_action": "ignore", "cache": {"enable": True},
        })
        if status not in (200, 204):
            pytest.skip(f"could not set authorization no_match=deny: {status} {body!r}")

        yield {"host": "127.0.0.1", "port": mqtt_port,
               "api_port": api_port, "api_url": api_url, "token": token}
    finally:
        subprocess.run(["docker", "stop", name], check=False)


@pytest.fixture(scope="session")
def emqx_acl_permissive():
    """Identical to the `emqx_acl` fixture EXCEPT authorization.no_match =
    "allow" instead of "deny".

    Why this exists (non-vacuous deny-all coverage):

    The `emqx_acl` fixture sets no_match = deny, which means ANY topic not
    covered by an explicit allow rule is denied by the fixture itself --
    including `agentbus/#`. That makes the "denial on agentbus/#" tests on
    that broker VACUOUS with respect to provision-agent.sh's Step-2 one-time
    all-users deny rule: the deny-all rule could be missing, mis-shaped, or
    never sent, and denial on agentbus/# would STILL happen purely because
    of no_match=deny. (A reviewer confirmed this by deleting Step-2 and
    seeing all ACL tests still pass.)

    On THIS broker, no_match = allow. So the ONLY thing that can produce a
    denial on `agentbus/#` is an explicit `deny` rule -- i.e. exactly the
    Step-2 all-users deny rule that provision-agent.sh installs. A passing
    denial here therefore PROVES Step-2 is present and correctly shaped, and
    FAILS if Step-2 is removed. See tests/test_acl.py
    ::TestDenyAllRuleNonVacuous.

    Its own isolated container (`agentbus-test-emqx-acl-permissive-*`) with
    `--rm` + `docker stop` teardown, so no orphaned containers.
    """
    if os.system("docker info >/dev/null 2>&1") != 0:
        pytest.skip("docker not available")
    mqtt_port, api_port = _free_port(), _free_port()
    name = f"agentbus-test-emqx-acl-permissive-{uuid.uuid4().hex[:8]}"
    subprocess.run([
        "docker", "run", "-d", "--rm", "--name", name,
        "-p", f"{mqtt_port}:1883", "-p", f"{api_port}:18083",
        "emqx/emqx:5.8",
    ], check=True)
    try:
        _wait("127.0.0.1", mqtt_port)
        _wait("127.0.0.1", api_port)
        time.sleep(3)  # let the dashboard API come up

        api_url = f"http://127.0.0.1:{api_port}"

        # bootstrap an admin token (default dashboard creds admin/public)
        token = None
        end = time.time() + 30
        while time.time() < end:
            req = urllib.request.Request(
                f"{api_url}/api/v5/login", method="POST",
                data=json.dumps({"username": "admin", "password": "public"}).encode(),
                headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=10) as r:
                    token = json.loads(r.read())["token"]
                    break
            except Exception:
                time.sleep(1)
        if not token:
            pytest.skip("could not obtain EMQX admin token for permissive ACL fixture")

        # authn source: password_based:built_in_database
        status, body = _api(api_url, token, "POST", "/api/v5/authentication", {
            "backend": "built_in_database",
            "mechanism": "password_based",
            "password_hash_algorithm": {"name": "sha256", "salt_position": "suffix"},
            "user_id_type": "username",
        })
        if status not in (200, 201, 204, 409):
            pytest.skip(f"could not create authn source: {status} {body!r}")

        # authz source: built_in_database
        status, body = _api(api_url, token, "POST", "/api/v5/authorization/sources", {
            "type": "built_in_database",
            "enable": True,
        })
        if status not in (200, 201, 204, 409):
            pytest.skip(f"could not create authz source: {status} {body!r}")

        # disable the default `file` source's allow-all catch-all so it
        # can't shadow the built_in_database deny/allow rules
        status, body = _api(api_url, token, "PUT", "/api/v5/authorization/sources/file", {
            "type": "file", "enable": False, "rules": "{deny, all}.\n",
        })
        if status not in (200, 204):
            pytest.skip(f"could not disable default file authz source: {status} {body!r}")

        # ALLOW-by-default for anything not matched by an explicit rule. This
        # is the ONE line that differs from `emqx_acl` (which uses "deny"):
        # with no_match=allow, only an explicit `deny` rule (i.e.
        # provision-agent.sh Step-2) can deny a topic, which is what makes
        # the agentbus/# denial test on this broker non-vacuous.
        status, body = _api(api_url, token, "PUT", "/api/v5/authorization/settings", {
            "no_match": "allow", "deny_action": "ignore", "cache": {"enable": True},
        })
        if status not in (200, 204):
            pytest.skip(f"could not set authorization no_match=allow: {status} {body!r}")

        yield {"host": "127.0.0.1", "port": mqtt_port,
               "api_port": api_port, "api_url": api_url, "token": token}
    finally:
        subprocess.run(["docker", "stop", name], check=False)
