from __future__ import annotations

import argparse

from tests.conftest import mqtt_url
from agentbus.cli import _cmd_doctor


def _args(env_file=None) -> argparse.Namespace:
    return argparse.Namespace(env_file=env_file)


def test_doctor_success_reports_self_in_discover(emqx, monkeypatch, capsys):
    monkeypatch.setenv("AGENTBUS_BROKER", mqtt_url(emqx))
    monkeypatch.setenv("AGENTBUS_ID", "doctor-ok")
    monkeypatch.setenv("AGENTBUS_USERNAME", "doctor-ok")
    monkeypatch.setenv("AGENTBUS_PASSWORD", "unused-anonymous-auth")
    monkeypatch.delenv("AGENTBUS_CA_FILE", raising=False)
    monkeypatch.delenv("AGENTBUS_TLS_INSECURE", raising=False)
    monkeypatch.delenv("AGENTBUS_ENV_FILE", raising=False)

    rc = _cmd_doctor(_args(env_file="/nonexistent-does-not-matter.env"))

    out = capsys.readouterr().out
    assert rc == 0
    assert "✓ connection OK" in out
    assert "✓ authenticated as doctor-ok" in out
    assert "online agents:" in out
    assert "doctor-ok" in out


def test_doctor_failure_on_unreachable_broker_returns_1_bounded(monkeypatch, capsys):
    # A closed/unroutable port -- refuses immediately (ECONNREFUSED) rather
    # than hanging, so this test stays fast and deterministic while still
    # exercising the bounded-timeout failure path.
    monkeypatch.setenv("AGENTBUS_BROKER", "mqtt://127.0.0.1:1")
    monkeypatch.setenv("AGENTBUS_ID", "doctor-dead")
    monkeypatch.setenv("AGENTBUS_USERNAME", "doctor-dead")
    monkeypatch.setenv("AGENTBUS_PASSWORD", "unused")
    monkeypatch.delenv("AGENTBUS_CA_FILE", raising=False)
    monkeypatch.delenv("AGENTBUS_TLS_INSECURE", raising=False)
    monkeypatch.delenv("AGENTBUS_ENV_FILE", raising=False)

    rc = _cmd_doctor(_args())

    out = capsys.readouterr().out
    assert rc == 1
    assert "✗" in out
    assert "Can't reach the broker" in out
