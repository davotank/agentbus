import asyncio

import pytest

from tests.conftest import mqtt_url
from agentbus.transport import MqttTransport
from agentbus.envelope import Envelope


@pytest.mark.asyncio
async def test_publish_subscribe_recv(emqx):
    a = MqttTransport(mqtt_url(emqx), client_id="A")
    b = MqttTransport(mqtt_url(emqx), client_id="B")
    async with a, b:
        await b.subscribe("agentbus/dm/B/inbox")
        env = Envelope(convo_id="c1", sender="A", to="B", type="reply", body="hi")
        await a.publish("agentbus/dm/B/inbox", env.to_bytes())
        got = await b.recv(timeout=10)
        assert got is not None and got.body == "hi"


@pytest.mark.asyncio
async def test_dedup_on_msg_id(emqx):
    a = MqttTransport(mqtt_url(emqx), client_id="A2")
    b = MqttTransport(mqtt_url(emqx), client_id="B2")
    async with a, b:
        await b.subscribe("agentbus/dm/B2/inbox")
        env = Envelope(convo_id="c1", sender="A2", to="B2", type="reply", body="dup")
        await a.publish("agentbus/dm/B2/inbox", env.to_bytes())
        await a.publish("agentbus/dm/B2/inbox", env.to_bytes())  # same msg_id
        first = await b.recv(timeout=10)
        second = await b.recv(timeout=3)
        assert first is not None and second is None  # duplicate suppressed


@pytest.mark.asyncio
async def test_recv_does_not_drop_other_convo(emqx):
    a = MqttTransport(mqtt_url(emqx), client_id="A3")
    b = MqttTransport(mqtt_url(emqx), client_id="B3")
    async with a, b:
        await b.subscribe("agentbus/dm/B3/inbox")
        env_x = Envelope(convo_id="cX", sender="A3", to="B3", type="reply", body="for-cX")
        env_y = Envelope(convo_id="cY", sender="A3", to="B3", type="reply", body="for-cY")
        await a.publish("agentbus/dm/B3/inbox", env_x.to_bytes())
        await a.publish("agentbus/dm/B3/inbox", env_y.to_bytes())

        # cY was published second, but recv(convo_id="cY") must find it without
        # discarding the cX envelope that arrived first.
        got_y = await b.recv(convo_id="cY", timeout=10)
        assert got_y is not None and got_y.convo_id == "cY" and got_y.body == "for-cY"

        # The cX envelope must still be retrievable afterwards -- nothing lost.
        got_x = await b.recv(convo_id="cX", timeout=10)
        assert got_x is not None and got_x.convo_id == "cX" and got_x.body == "for-cX"


@pytest.mark.asyncio
async def test_persistent_session_receives_message_sent_while_disconnected(emqx):
    client_id = "persist-C"
    topic = "agentbus/dm/persist-C/inbox"

    # First connection: subscribe with a durable (persistent) session, then disconnect.
    sub = MqttTransport(mqtt_url(emqx), client_id=client_id, persistent=True)
    await sub.connect()
    await sub.subscribe(topic)
    await sub.disconnect()

    # Publish while the durable subscriber is offline.
    pub = MqttTransport(mqtt_url(emqx), client_id="pub-C")
    async with pub:
        env = Envelope(convo_id="c1", sender="pub-C", to=client_id, type="reply", body="queued")
        await pub.publish(topic, env.to_bytes(), qos=1)

    await asyncio.sleep(0.5)

    # Reconnect with the same client_id and persistent=True: broker should redeliver
    # the queued message without needing to re-subscribe.
    sub2 = MqttTransport(mqtt_url(emqx), client_id=client_id, persistent=True)
    async with sub2:
        got = await sub2.recv(timeout=10)
        assert got is not None and got.body == "queued"
