from __future__ import annotations

import pytest

from agentbus.cli import main


def test_setup_dry_run(capsys, tmp_path):
    rc = main(["setup", "--id", "mini-hermes", "--broker", "mqtts://h:8883",
               "--role", "worker", "--dry-run", "--config", str(tmp_path / "c.json")])
    out = capsys.readouterr().out
    assert rc == 0 and "agentbus" in out and "mini-hermes" in out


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
