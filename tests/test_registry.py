import pytest

from tests.conftest import mqtt_url
from agentbus.transport import MqttTransport
from agentbus import registry


@pytest.mark.asyncio
async def test_announce_and_discover(emqx):
    tx = MqttTransport(
        mqtt_url(emqx), client_id="mini-hermes", will=registry.make_will("mini-hermes")
    )
    async with tx:
        await registry.announce_online(tx, "mini-hermes", ["debug", "test"])
        finder = MqttTransport(mqtt_url(emqx), client_id="finder")
        async with finder:
            agents = await registry.discover(finder, timeout=3)
            ids = {a["agent"] for a in agents if a["status"] == "online"}
            assert "mini-hermes" in ids
