import asyncio
import json
import pytest
from tests.conftest import mqtt_url
from agentbus.transport import MqttTransport
from agentbus.registry import make_will
from agentbus.context_store import ContextStore
from agentbus.config import AgentConfig
from agentbus.server import build_handlers


@pytest.mark.asyncio
async def test_send_and_listen_between_two(emqx, tmp_path):
    # worker B
    txb = MqttTransport(mqtt_url(emqx), client_id="B", will=make_will("B"))
    await txb.connect()
    from agentbus import topics
    # Non-new_convo sends land in the RECIPIENT's personal inbox now, not a
    # shared convo topic -- subscribe there so `listen`'s queue picks it up
    # (listen matches by convo_id in the envelope, not by the topic it
    # arrived on).
    await txb.subscribe(topics.dm_inbox("B"))
    hb = build_handlers(AgentConfig("x", "B", "B", "p"), txb, ContextStore(tmp_path / "b"))
    # orchestrator A
    txa = MqttTransport(mqtt_url(emqx), client_id="A")
    await txa.connect()
    ha = build_handlers(AgentConfig("x", "A", "A", "p"), txa, ContextStore(tmp_path / "a"))

    mid = await ha["send"](to="B", convo_id="c1", type="continue", body="ping", turn=1)
    assert isinstance(mid, str)
    got = await hb["listen"](convo_id="c1", timeout=10)
    assert got["body"] == "ping" and got["type"] == "continue"
    await txa.disconnect()
    await txb.disconnect()


@pytest.mark.asyncio
async def test_listen_auto_subscribes_convo_inbox(emqx, tmp_path):
    # Worker B: NO manual tx.subscribe on B's transport -- `listen` itself
    # must subscribe to the convo inbox on first use for this convo_id.
    #
    # `send()` no longer routes ordinary turns (type="continue"/"reply"/...)
    # to the shared convo inbox -- those land in the recipient's personal
    # dm inbox now (see test_send_routes_non_new_convo_types_to_dm_inbox
    # below). This test is about `listen`'s OWN auto-subscribe mechanism,
    # which is unchanged, so we publish directly to the convo inbox topic
    # (bypassing `send`'s routing) to exercise it in isolation.
    from agentbus import topics
    from agentbus.envelope import Envelope

    txb = MqttTransport(mqtt_url(emqx), client_id="B4", will=make_will("B4"))
    await txb.connect()
    hb = build_handlers(AgentConfig("x", "B4", "B4", "p"), txb, ContextStore(tmp_path / "b4"))

    # Orchestrator A
    txa = MqttTransport(mqtt_url(emqx), client_id="A4")
    await txa.connect()

    # B starts listening first (this is what should trigger the subscribe).
    listen_task = asyncio.ensure_future(hb["listen"](convo_id="c4", timeout=10))
    # Give the subscribe a moment to land before A publishes.
    await asyncio.sleep(1)

    env = Envelope(convo_id="c4", sender="A4", to="B4", type="continue", body="ping", turn=1)
    await txa.publish(topics.convo_inbox("c4"), env.to_bytes(), qos=1)

    got = await listen_task
    assert got["body"] == "ping" and got["type"] == "continue"

    await txa.disconnect()
    await txb.disconnect()


@pytest.mark.asyncio
async def test_listen_auto_subscribes_convo_ctl(emqx, tmp_path):
    # Worker B: NO manual tx.subscribe on B's transport -- `listen` must
    # also auto-subscribe to the convo's ctl topic so goal_reached/stop
    # signals are received (kill-switch regression guard).
    txb = MqttTransport(mqtt_url(emqx), client_id="B5", will=make_will("B5"))
    await txb.connect()
    hb = build_handlers(AgentConfig("x", "B5", "B5", "p"), txb, ContextStore(tmp_path / "b5"))

    # Orchestrator A
    txa = MqttTransport(mqtt_url(emqx), client_id="A5")
    await txa.connect()
    ha = build_handlers(AgentConfig("x", "A5", "A5", "p"), txa, ContextStore(tmp_path / "a5"))

    listen_task = asyncio.ensure_future(hb["listen"](convo_id="c5", timeout=10))
    await asyncio.sleep(1)

    await ha["signal_done"]("c5")

    got = await listen_task
    assert got["type"] == "goal_reached"

    await txa.disconnect()
    await txb.disconnect()


@pytest.mark.asyncio
async def test_listen_timeout(emqx, tmp_path):
    tx = MqttTransport(mqtt_url(emqx), client_id="Csolo")
    await tx.connect()
    h = build_handlers(AgentConfig("x", "Csolo", "Csolo", "p"), tx, ContextStore(tmp_path))
    got = await h["listen"](convo_id="none", timeout=1)
    assert got == {"status": "timeout"}
    await tx.disconnect()


@pytest.mark.asyncio
async def test_send_writes_audit_log_without_body(emqx, tmp_path, monkeypatch):
    audit_path = tmp_path / "audit.log"
    monkeypatch.setenv("AGENTBUS_AUDIT_LOG", str(audit_path))

    txb = MqttTransport(mqtt_url(emqx), client_id="B2", will=make_will("B2"))
    await txb.connect()
    from agentbus import topics
    await txb.subscribe(topics.dm_inbox("B2"))

    txa = MqttTransport(mqtt_url(emqx), client_id="A2")
    await txa.connect()
    ha = build_handlers(AgentConfig("x", "A2", "A2", "p"), txa, ContextStore(tmp_path / "a2"))

    secret_body = "super-secret-token-xyz"
    mid = await ha["send"](to="B2", convo_id="c2", type="continue", body=secret_body, turn=1)

    await txa.disconnect()
    await txb.disconnect()

    assert audit_path.exists()
    lines = [line for line in audit_path.read_text().splitlines() if line.strip()]
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["event"] == "send"
    assert record["msg_id"] == mid
    assert record["type"] == "continue"
    assert "body" not in record
    assert secret_body not in audit_path.read_text()


@pytest.mark.asyncio
async def test_send_survives_broken_audit_sink(emqx, tmp_path, monkeypatch):
    # Point AGENTBUS_AUDIT_LOG at a path whose parent is an existing *file*,
    # not a directory, so mkdir(parents=True) inside audit() cannot succeed.
    blocker_file = tmp_path / "not_a_dir"
    blocker_file.write_text("i am a file, not a directory")
    broken_audit_path = blocker_file / "sub" / "audit.log"
    monkeypatch.setenv("AGENTBUS_AUDIT_LOG", str(broken_audit_path))

    txb = MqttTransport(mqtt_url(emqx), client_id="B3", will=make_will("B3"))
    await txb.connect()
    from agentbus import topics
    await txb.subscribe(topics.dm_inbox("B3"))

    txa = MqttTransport(mqtt_url(emqx), client_id="A3")
    await txa.connect()
    ha = build_handlers(AgentConfig("x", "A3", "A3", "p"), txa, ContextStore(tmp_path / "a3"))

    # Should not raise despite the audit sink being unwritable; message path
    # must still succeed and return a normal msg_id.
    mid = await ha["send"](to="B3", convo_id="c3", type="continue", body="ping", turn=1)
    assert isinstance(mid, str) and mid

    got = await txb.recv(convo_id="c3", timeout=10)
    assert got is not None and got.body == "ping"

    await txa.disconnect()
    await txb.disconnect()


# ---------------------------------------------------------------------------
# Poll-based personal-inbox messaging
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_send_routes_non_new_convo_types_to_dm_inbox(emqx, tmp_path):
    """reply/continue/msg (anything but new_convo) must land in the
    RECIPIENT's personal inbox (agentbus/dm/<to>/inbox) -- proven by a
    subscriber that ONLY listens there, for each of those types."""
    from agentbus import topics

    tx_inbox = MqttTransport(mqtt_url(emqx), client_id="B7-inbox")
    await tx_inbox.connect()
    await tx_inbox.subscribe(topics.dm_inbox("B7"))

    txa = MqttTransport(mqtt_url(emqx), client_id="A7")
    await txa.connect()
    ha = build_handlers(AgentConfig("x", "A7", "A7", "p"), txa, ContextStore(tmp_path / "a7"))

    for msg_type in ("reply", "continue", "msg"):
        convo_id = f"c7-{msg_type}"
        await ha["send"](to="B7", convo_id=convo_id, type=msg_type, body=msg_type, turn=1)
        got = await tx_inbox.recv(convo_id=convo_id, timeout=10)
        assert got is not None and got.body == msg_type and got.type == msg_type

    await txa.disconnect()
    await tx_inbox.disconnect()


@pytest.mark.asyncio
async def test_send_new_convo_routes_to_new_lane_not_dm_inbox(emqx, tmp_path):
    """new_convo must keep going to the dispatcher's cold-start lane
    (agentbus/dm/<to>/new), not the personal inbox."""
    from agentbus import topics

    tx_new = MqttTransport(mqtt_url(emqx), client_id="B8-new")
    await tx_new.connect()
    await tx_new.subscribe(topics.new_lane("B8"))

    txa = MqttTransport(mqtt_url(emqx), client_id="A8")
    await txa.connect()
    ha = build_handlers(AgentConfig("x", "A8", "A8", "p"), txa, ContextStore(tmp_path / "a8"))

    await ha["send"](to="B8", convo_id="c8", type="new_convo", body="start", turn=1)
    got = await tx_new.recv(convo_id="c8", timeout=10)
    assert got is not None and got.type == "new_convo"

    await txa.disconnect()
    await tx_new.disconnect()


@pytest.mark.asyncio
async def test_poll_drains_offline_queued_messages(emqx, tmp_path):
    """Proves the queue-while-away behavior that's the entire point of
    poll(): B's personal-inbox session connects with a PERSISTENT (durable)
    MQTT session and subscribes to its own inbox, then disconnects. While
    B is "away", A sends it a message -- the broker queues that QoS1
    publish for B's durable session since nobody's connected to deliver it
    to. B then reconnects with the SAME client_id (so the broker resumes
    the same session instead of starting a fresh, empty one) and poll()
    must drain the message that queued up while it was offline.
    """
    from agentbus import topics

    client_id = "B9-inbox"
    txb1 = MqttTransport(mqtt_url(emqx), client_id=client_id, persistent=True)
    await txb1.connect()
    await txb1.subscribe(topics.dm_inbox("B9"))
    await txb1.disconnect()

    txa = MqttTransport(mqtt_url(emqx), client_id="A9")
    await txa.connect()
    ha = build_handlers(AgentConfig("x", "A9", "A9", "p"), txa, ContextStore(tmp_path / "a9"))
    await ha["send"](to="B9", convo_id="c9", type="reply", body="while-away", turn=1)
    await txa.disconnect()

    txb2 = MqttTransport(mqtt_url(emqx), client_id=client_id, persistent=True)
    await txb2.connect()
    hb = build_handlers(AgentConfig("x", "B9", "B9", "p"), txb2, ContextStore(tmp_path / "b9"))
    got = await hb["poll"](max_wait=5.0)

    assert len(got) == 1
    assert got[0]["body"] == "while-away"
    assert got[0]["type"] == "reply"
    assert got[0]["convo_id"] == "c9"

    await txb2.disconnect()


@pytest.mark.asyncio
async def test_poll_returns_empty_promptly_when_inbox_empty(emqx, tmp_path):
    tx = MqttTransport(mqtt_url(emqx), client_id="B10-inbox")
    await tx.connect()
    h = build_handlers(AgentConfig("x", "B10", "B10", "p"), tx, ContextStore(tmp_path / "b10"))

    loop = asyncio.get_event_loop()
    start = loop.time()
    got = await h["poll"](max_wait=3.0)
    elapsed = loop.time() - start

    assert got == []
    # Promptly: well under the 3.0s max_wait ceiling (the quiet-period
    # short-circuit should fire in well under a second).
    assert elapsed < 1.5

    await tx.disconnect()
