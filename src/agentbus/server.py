from __future__ import annotations

from mcp.server.fastmcp import FastMCP

from .audit import audit
from .config import AgentConfig
from .context_store import ContextStore
from .envelope import Envelope
from .transport import MqttTransport
from . import topics, registry


def build_handlers(cfg: AgentConfig, tx: MqttTransport, store: ContextStore) -> dict:
    async def send(to: str, convo_id: str, type: str, body: str = "",
                    turn: int = 0, max_turns: int = 12) -> str:
        env = Envelope(convo_id=convo_id, sender=cfg.agent_id, to=to, type=type,
                       body=body, turn=turn, max_turns=max_turns,
                       reply_to_topic=topics.dm_inbox(cfg.agent_id))
        topic = topics.new_lane(to) if type == "new_convo" else topics.convo_inbox(convo_id)
        await tx.publish(topic, env.to_bytes(), qos=1)
        store.append(convo_id, cfg.agent_id, body)
        audit("send", env)
        return env.msg_id

    async def listen(convo_id: str | None = None, timeout: float = 300) -> dict:
        env = await tx.recv(convo_id=convo_id, timeout=timeout)
        if env is None:
            return {"status": "timeout"}
        store.append(env.convo_id, env.sender, env.body)
        audit("recv", env)
        return env.to_dict()

    async def register(capabilities: list[str] | None = None) -> str:
        await registry.announce_online(tx, cfg.agent_id, capabilities or [])
        return cfg.agent_id

    async def discover() -> list[dict]:
        return await registry.discover(tx, timeout=3)

    async def signal_done(convo_id: str) -> str:
        e = Envelope(convo_id=convo_id, sender=cfg.agent_id, to="*", type="goal_reached")
        await tx.publish(topics.convo_ctl(convo_id), e.to_bytes(), qos=1, retain=True)
        return "done"

    async def stop(convo_id: str) -> str:
        e = Envelope(convo_id=convo_id, sender=cfg.agent_id, to="*", type="stop")
        await tx.publish(topics.convo_ctl(convo_id), e.to_bytes(), qos=1, retain=True)
        return "stopped"

    return {"register": register, "discover": discover, "send": send,
            "listen": listen, "signal_done": signal_done, "stop": stop}


def build_server(cfg: AgentConfig, tx: MqttTransport, store: ContextStore) -> FastMCP:
    mcp = FastMCP("agentbus")
    h = build_handlers(cfg, tx, store)

    @mcp.tool()
    async def send(to: str, convo_id: str, type: str, body: str = "",
                    turn: int = 0, max_turns: int = 12) -> str:
        """Send a message to another agent (routes new_convo to the new lane, else the convo inbox)."""
        return await h["send"](to=to, convo_id=convo_id, type=type, body=body,
                                turn=turn, max_turns=max_turns)

    @mcp.tool()
    async def listen(convo_id: str | None = None, timeout: float = 300) -> dict:
        """Wait for the next message on a conversation (or any convo if unset); returns the envelope or {"status": "timeout"}."""
        return await h["listen"](convo_id=convo_id, timeout=timeout)

    @mcp.tool()
    async def register(capabilities: list[str] | None = None) -> str:
        """Announce this agent as online in the registry with the given capabilities."""
        return await h["register"](capabilities=capabilities)

    @mcp.tool()
    async def discover() -> list[dict]:
        """List agents currently known to be online, with their capabilities."""
        return await h["discover"]()

    @mcp.tool()
    async def signal_done(convo_id: str) -> str:
        """Mark a conversation as goal-reached (retained control message)."""
        return await h["signal_done"](convo_id=convo_id)

    @mcp.tool()
    async def stop(convo_id: str) -> str:
        """Stop a conversation (retained control message)."""
        return await h["stop"](convo_id=convo_id)

    return mcp
