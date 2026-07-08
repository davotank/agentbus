import os, subprocess, urllib.request, pytest


def _bootstrap_api_token(api_url: str) -> str | None:
    # EMQX 5 default dashboard creds admin/public; obtain a bearer token.
    import json, urllib.request
    req = urllib.request.Request(f"{api_url}/api/v5/login", method="POST",
        data=json.dumps({"username": "admin", "password": "public"}).encode(),
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read())["token"]
    except Exception:
        return None


def test_provision_creates_user(emqx_provision):
    emqx = emqx_provision
    token = _bootstrap_api_token(emqx["api_url"])
    if not token:
        pytest.skip("could not obtain EMQX admin token")
    env = {**os.environ, "EMQX_ADMIN_URL": emqx["api_url"], "EMQX_ADMIN_TOKEN": token}
    out = subprocess.run(["bash", "scripts/provision-agent.sh", "mini-hermes"],
                         env=env, capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    assert "password=" in out.stdout
    # verify the user now exists
    import urllib.request
    req = urllib.request.Request(
        f"{emqx['api_url']}/api/v5/authentication/password_based:built_in_database/users/mini-hermes",
        headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(req, timeout=10) as r:
        assert r.status == 200
