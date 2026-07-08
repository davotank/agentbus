import pytest
from agentbus.secrets import resolve_password

def test_env_wins():
    assert resolve_password("x", env={"AGENTBUS_PASSWORD": "p1"}) == "p1"

def test_keyring_fallback():
    class KR:  # fake keyring
        def get_password(self, s, a): return "p2" if a == "x" else None
    assert resolve_password("x", env={}, keyring_mod=KR()) == "p2"

def test_ssm_fallback():
    assert resolve_password("x", env={}, keyring_mod=None, ssm_getter=lambda a: "p3") == "p3"

def test_fail_closed():
    with pytest.raises(RuntimeError):
        resolve_password("x", env={}, keyring_mod=None, ssm_getter=None)
