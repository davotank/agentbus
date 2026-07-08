from agentbus.envelope import Envelope, new_msg_id, now_iso


def test_roundtrip_and_from_alias():
    e = Envelope(convo_id="c1", sender="laptop-orch", to="mini-hermes",
                 type="new_convo", body="do X", turn=1, max_turns=12)
    raw = e.to_bytes()
    assert b'"from": "laptop-orch"' in raw
    back = Envelope.from_bytes(raw)
    assert back.sender == "laptop-orch"
    assert back.to == "mini-hermes"
    assert back.type == "new_convo"
    assert back.turn == 1
    assert back.msg_id == e.msg_id  # preserved across roundtrip


def test_auto_fields_unique():
    assert new_msg_id() != new_msg_id()
    assert "T" in now_iso()
