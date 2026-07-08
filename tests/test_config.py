from agentbus.config import AgentConfig

def test_from_env():
    cfg = AgentConfig.from_env({"AGENTBUS_BROKER": "mqtts://h:8883",
        "AGENTBUS_ID": "mini-hermes", "AGENTBUS_PASSWORD": "p"})
    assert cfg.broker == "mqtts://h:8883" and cfg.username == "mini-hermes" and cfg.password == "p"
