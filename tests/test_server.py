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
    await txb.subscribe(topics.convo_inbox("c1"))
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
    await txb.subscribe(topics.convo_inbox("c2"))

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
