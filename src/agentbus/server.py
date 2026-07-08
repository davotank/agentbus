from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncIterator, Callable

from mcp.server.fastmcp import FastMCP

from .audit import audit
from .config import AgentConfig
from .context_store import ContextStore
from .envelope import Envelope
from .transport import MqttTransport
from . import topics, registry


def build_handlers(cfg: AgentConfig, tx: MqttTransport, store: ContextStore) -> dict:
    # Convo ids we've already subscribed (inbox + ctl) for, via `listen`.
    # Tracked on the handler closure so repeated `listen(convo_id)` calls
    # don't re-subscribe every time.
    _subscribed_convos: set[str] = set()

    async def send(to: str, convo_id: str, type: str, body: str = "",
                    turn: int = 0, max_turns: int = 12) -> str:
        env = Envelope(convo_id=convo_id, sender=cfg.agent_id, to=to, type=type,
                       body=body, turn=turn, max_turns=max_turns)
        topic = topics.new_lane(to) if type == "new_convo" else topics.convo_inbox(convo_id)
        await tx.publish(topic, env.to_bytes(), qos=1)
        store.append(convo_id, cfg.agent_id, body)
        audit("send", env)
        return env.msg_id

    async def listen(convo_id: str | None = None, timeout: float = 300) -> dict:
        if convo_id is not None and convo_id not in _subscribed_convos:
            await tx.subscribe(topics.convo_inbox(convo_id))
            await tx.subscribe(topics.convo_ctl(convo_id))
            _subscribed_convos.add(convo_id)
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


def mqtt_lifespan(
    tx: MqttTransport,
) -> Callable[[FastMCP], "AsyncIterator[None]"]:
    """Build a FastMCP `lifespan` callable that connects `tx` on server
    startup and disconnects it on shutdown.

    This MUST be used instead of connecting the transport before calling
    `FastMCP.run()`: `run()` starts its own event loop (via `anyio.run`), and
    a transport connected on a different loop would have its background
    reader task and `recv()` futures bound to that other loop, causing
    "future attached to a different loop" errors on the first tool call.
    Wiring the connect/disconnect through `lifespan=` guarantees they happen
    inside the same loop FastMCP serves on.
    """

    @asynccontextmanager
    async def _lifespan(app: FastMCP):
        await tx.connect()
        try:
            yield None
        finally:
            await tx.disconnect()

    return _lifespan


def build_server(
    cfg: AgentConfig,
    tx: MqttTransport,
    store: ContextStore,
    lifespan: Callable[[FastMCP], "AsyncIterator[None]"] | None = None,
) -> FastMCP:
    mcp = FastMCP("agentbus", lifespan=lifespan)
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
