import asyncio
import pytest

from tests.conftest import mqtt_url
from agentbus.transport import MqttTransport
from agentbus.registry import make_will
from agentbus.context_store import ContextStore
from agentbus.config import AgentConfig
from agentbus.server import build_handlers
from agentbus.envelope import Envelope
from agentbus import topics


@pytest.mark.asyncio
async def test_bounded_pingpong_until_goal(emqx, tmp_path):
    """End-to-end acceptance test: orchestrator A and worker B ping-pong
    over a real EMQX broker. A drives turns up to max_turns but reaches its
    goal at turn 3 and calls signal_done, so the loop must terminate BOUNDED
    (turn < max_turns) rather than by exhausting the turn cap. B must have
    received and acked at least 2 continue messages before the goal fires.
    """
    # Worker B: replies "ack N" to each `continue`; also watches the
    # conversation's control topic so it can observe `goal_reached` and stop.
    # `send()` now routes ordinary turns (type="continue") to the
    # RECIPIENT's personal inbox rather than a shared convo topic, so B
    # subscribes to its own dm inbox instead of the convo inbox. `listen`
    # still auto-subscribes the convo ctl topic on first use, and matches
    # incoming envelopes by convo_id regardless of which subscribed topic
    # they arrived on, so this "receive turns via personal inbox, receive
    # control via convo ctl" split just works through the same `listen` loop.
    txb = MqttTransport(mqtt_url(emqx), client_id="B", will=make_will("B"))
    await txb.connect()
    await txb.subscribe(topics.dm_inbox("B"))
    await txb.subscribe(topics.convo_ctl("c1"))
    hb = build_handlers(AgentConfig("x", "B", "B", "p"), txb, ContextStore(tmp_path / "b"))

    # Orchestrator A
    txa = MqttTransport(mqtt_url(emqx), client_id="A")
    await txa.connect()
    await txa.subscribe(topics.dm_inbox("A"))
    ha = build_handlers(AgentConfig("x", "A", "A", "p"), txa, ContextStore(tmp_path / "a"))

    async def worker():
        while True:
            msg = await hb["listen"](convo_id="c1", timeout=10)
            if msg.get("status") == "timeout" or msg.get("type") == "goal_reached":
                return
            await reply(msg)

    async def reply(msg):
        r = Envelope(
            convo_id="c1", sender="B", to="A", type="reply",
            body=f"ack {msg['turn']}", turn=msg["turn"] + 1,
        )
        await txb.publish(topics.dm_inbox("A"), r.to_bytes(), qos=1)

    wtask = asyncio.create_task(worker())

    # Orchestrator drives up to max_turns, but stops at goal_turn (< max_turns).
    turn, max_turns, goal_turn = 1, 8, 3
    await ha["send"](to="B", convo_id="c1", type="continue", body="start", turn=turn)

    replies = 0
    while turn < max_turns:
        rep = await txa.recv(convo_id="c1", timeout=10)
        assert rep is not None and rep.body.startswith("ack")
        replies += 1
        turn = rep.turn
        if turn >= goal_turn:
            await ha["signal_done"]("c1")
            break
        await ha["send"](to="B", convo_id="c1", type="continue", body="next", turn=turn)

    await asyncio.wait_for(wtask, timeout=10)

    # Bounded: terminated by goal_reached, not by exhausting max_turns.
    assert replies >= 2
    assert turn < max_turns

    await txa.disconnect()
    await txb.disconnect()
