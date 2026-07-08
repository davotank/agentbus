from __future__ import annotations


def merge_agentbus_block(existing: dict, broker: str, agent_id: str, username: str) -> dict:
    out = dict(existing)
    servers = dict(out.get("mcpServers", {}))
    servers["agentbus"] = {
        "command": "uvx",
        "args": ["agentbus-mcp"],
        "env": {
            "AGENTBUS_BROKER": broker,
            "AGENTBUS_ID": agent_id,
            "AGENTBUS_USERNAME": username,
            "AGENTBUS_PASSWORD": "${AGENTBUS_PASSWORD}",
        },
    }
    out["mcpServers"] = servers
    return out
