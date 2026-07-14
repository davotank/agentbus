from __future__ import annotations
from dataclasses import dataclass
import os
from .secrets import resolve_password

_TRUTHY = {"1", "true", "yes"}


@dataclass
class AgentConfig:
    broker: str
    agent_id: str
    username: str
    password: str
    ca_file: str | None = None
    tls_insecure: bool = False

    @classmethod
    def from_env(cls, env=None) -> "AgentConfig":
        env = os.environ if env is None else env
        agent_id = env["AGENTBUS_ID"]
        return cls(
            broker=env["AGENTBUS_BROKER"],
            agent_id=agent_id,
            username=env.get("AGENTBUS_USERNAME", agent_id),
            password=resolve_password(agent_id, env=env),
            ca_file=env.get("AGENTBUS_CA_FILE") or None,
            tls_insecure=env.get("AGENTBUS_TLS_INSECURE", "").strip().lower() in _TRUTHY,
        )
