from __future__ import annotations
from dataclasses import dataclass
import os
from .secrets import resolve_password

@dataclass
class AgentConfig:
    broker: str
    agent_id: str
    username: str
    password: str

    @classmethod
    def from_env(cls, env=None) -> "AgentConfig":
        env = os.environ if env is None else env
        agent_id = env["AGENTBUS_ID"]
        return cls(
            broker=env["AGENTBUS_BROKER"],
            agent_id=agent_id,
            username=env.get("AGENTBUS_USERNAME", agent_id),
            password=resolve_password(agent_id, env=env),
        )
