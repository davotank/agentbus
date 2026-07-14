from __future__ import annotations

import pytest

from agentbus.cli import main, mcp_server_main


def test_setup_dry_run(capsys, tmp_path):
    rc = main(["setup", "--id", "mini-hermes", "--broker", "mqtts://h:8883",
               "--role", "worker", "--dry-run", "--config", str(tmp_path / "c.json")])
    out = capsys.readouterr().out
    assert rc == 0 and "agentbus" in out and "mini-hermes" in out


def test_mcp_server_main_routes_to_mcp_server_subcommand(monkeypatch):
    """
    `agentbus-mcp` (the console script uvx/uv tool install expects, since the
    package is named agentbus-mcp) must delegate to `main(["mcp-server"])`.
    We don't want to actually start a broker/stdio server here, so we spy on
    `main` instead of calling through.
    """
    calls = []
    monkeypatch.setattr("agentbus.cli.main", lambda argv=None: calls.append(argv) or 0)

    import agentbus.cli as cli_module

    rc = cli_module.mcp_server_main()

    assert rc == 0
    assert calls == [["mcp-server"]]


@pytest.mark.asyncio
async def test_mcp_lifespan_connects_and_disconnects_fake_transport():
    """
    C2 regression test: the mcp-server lifespan must connect() the transport
    and disconnect() it on shutdown, entirely within the caller's event loop
    (no separate `run_until_complete` on a different loop than FastMCP's).
    """
    from agentbus.server import mqtt_lifespan

    calls = []

    class FakeTransport:
        async def connect(self):
            calls.append("connect")

        async def disconnect(self):
            calls.append("disconnect")

    class FakeApp:
        pass

    tx = FakeTransport()
    lifespan_cm = mqtt_lifespan(tx)

    async with lifespan_cm(FakeApp()):
        assert calls == ["connect"]

    assert calls == ["connect", "disconnect"]
