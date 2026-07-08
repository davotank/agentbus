import asyncio
import json

import pytest

from tests.conftest import mqtt_url
from agentbus.transport import MqttTransport
from agentbus.config import AgentConfig
from agentbus.dispatcher import run_dispatcher
from agentbus.envelope import Envelope
from agentbus import topics


@pytest.mark.asyncio
async def test_dispatcher_invokes_launcher_on_new(emqx):
    cfg = AgentConfig(mqtt_url(emqx), "mini-hermes", "mini-hermes", "p")
    seen = []

    async def launcher(env):
        seen.append(env)

    stop = asyncio.Event()
    task = asyncio.create_task(run_dispatcher(cfg, launcher, stop))
    await asyncio.sleep(1)  # let it subscribe + announce
    a = MqttTransport(mqtt_url(emqx), client_id="A")
    async with a:
        env = Envelope(convo_id="c9", sender="A", to="mini-hermes", type="new_convo", body="job")
        await a.publish(topics.new_lane("mini-hermes"), env.to_bytes(), qos=1)
    await asyncio.sleep(2)
    stop.set()
    await task
    assert len(seen) == 1 and seen[0].convo_id == "c9"


@pytest.mark.asyncio
async def test_duplicate_new_convo_spawns_once(emqx):
    cfg = AgentConfig(mqtt_url(emqx), "mini-hermes-2", "mini-hermes-2", "p")
    seen = []

    async def launcher(env):
        seen.append(env)

    stop = asyncio.Event()
    task = asyncio.create_task(run_dispatcher(cfg, launcher, stop))
    await asyncio.sleep(1)  # let it subscribe + announce

    a = MqttTransport(mqtt_url(emqx), client_id="A2")
    async with a:
        # Two DIFFERENT msg_ids but the SAME convo_id -- transport-level msg_id
        # dedup must NOT be what prevents the double-spawn; the dispatcher's
        # claim-before-spawn check (via retained convo presence) must.
        env1 = Envelope(convo_id="c10", sender="A2", to="mini-hermes-2", type="new_convo", body="job")
        env2 = Envelope(convo_id="c10", sender="A2", to="mini-hermes-2", type="new_convo", body="job")
        assert env1.msg_id != env2.msg_id
        await a.publish(topics.new_lane("mini-hermes-2"), env1.to_bytes(), qos=1)
        await a.publish(topics.new_lane("mini-hermes-2"), env2.to_bytes(), qos=1)

    await asyncio.sleep(3)
    stop.set()
    await task
    assert len(seen) == 1 and seen[0].convo_id == "c10"


@pytest.mark.asyncio
async def test_dispatcher_skips_already_claimed_convo(emqx):
    # If a retained claim for a convo already exists before the dispatcher
    # even sees the new_convo envelope, it must not spawn at all.
    cfg = AgentConfig(mqtt_url(emqx), "mini-hermes-3", "mini-hermes-3", "p")
    seen = []

    async def launcher(env):
        seen.append(env)

    # Pre-seed a retained "claimed" presence for convo c11 as if another
    # dispatcher instance already handled it.
    seeder = MqttTransport(mqtt_url(emqx), client_id="seeder-3")
    async with seeder:
        await seeder.publish(
            topics.convo_presence("c11"),
            json.dumps({"status": "claimed", "convo": "c11", "ts": "x"}).encode(),
            qos=1,
            retain=True,
        )

    stop = asyncio.Event()
    task = asyncio.create_task(run_dispatcher(cfg, launcher, stop))
    await asyncio.sleep(1.5)  # let it subscribe + receive the retained claim

    a = MqttTransport(mqtt_url(emqx), client_id="A3")
    async with a:
        env = Envelope(convo_id="c11", sender="A3", to="mini-hermes-3", type="new_convo", body="job")
        await a.publish(topics.new_lane("mini-hermes-3"), env.to_bytes(), qos=1)

    await asyncio.sleep(2)
    stop.set()
    await task
    assert len(seen) == 0
