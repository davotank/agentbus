from agentbus.installer.config_merge import merge_agentbus_block


def test_merge_preserves_others():
    existing = {"mcpServers": {"context7": {"command": "x"}}}
    out = merge_agentbus_block(existing, "mqtts://h:8883", "mini-hermes", "mini-hermes")
    assert "context7" in out["mcpServers"]
    ab = out["mcpServers"]["agentbus"]
    assert ab["args"] == ["agentbus-mcp"] and ab["command"] == "uvx"
    assert ab["env"]["AGENTBUS_PASSWORD"] == "${AGENTBUS_PASSWORD}"
    assert ab["env"]["AGENTBUS_ID"] == "mini-hermes"
