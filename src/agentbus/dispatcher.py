from __future__ import annotations

import asyncio
import json
import shlex
from typing import Awaitable, Callable

from .config import AgentConfig
from .envelope import Envelope, now_iso
from .registry import announce_online, make_will
from .transport import MqttTransport
from . import topics

# Wildcard subscription for retained convo-presence claims. There is no
# dedicated topics.py builder for the wildcard form (only convo_presence(id)
# for a concrete convo), so the wildcard is spelled out here to match the
# transport's presence-topic detection regex (`agentbus/convo/<id>/presence`).
_CONVO_PRESENCE_WILDCARD = f"{topics.ROOT}/convo/+/presence"

_CLAIMED_STATUSES = {"claimed", "online"}


def _claim_payload(convo_id: str) -> bytes:
    return json.dumps({"status": "claimed", "convo": convo_id, "ts": now_iso()}).encode()


def _already_claimed(tx: MqttTransport, convo_id: str) -> bool:
    for entry in tx.presence_snapshot():
        if entry.get("convo") == convo_id and entry.get("status") in _CLAIMED_STATUSES:
            return True
    return False


async def run_dispatcher(
    cfg: AgentConfig,
    launcher: Callable[[Envelope], Awaitable[None]],
    stop_event: asyncio.Event,
) -> None:
    tx = MqttTransport(
        cfg.broker,
        client_id=f"{cfg.agent_id}-dispatch",
        username=cfg.username,
        password=cfg.password,
        will=make_will(cfg.agent_id),
        persistent=True,
    )
    # In-process claim set. This is the primary guard against double-spawn
    # within a single dispatcher run: publishing our own retained claim only
    # updates tx.presence_snapshot() after a round trip through the broker
    # (we observe our own publish via the read loop, same as any other
    # subscriber), so two new_convo envelopes for the same convo arriving
    # back-to-back could both pass the presence check before the first
    # claim's echo comes back. The retained publish below is still what
    # makes the claim durable/idempotent across dispatcher restarts and
    # across independent dispatcher processes.
    claimed_locally: set[str] = set()

    async with tx:
        await announce_online(tx, cfg.agent_id, ["dispatcher"])
        # Subscribe to the convo-presence wildcard FIRST so retained claims
        # (published by this or a prior dispatcher instance) have arrived in
        # tx.presence_snapshot() before we start draining new_convo envelopes.
        await tx.subscribe(_CONVO_PRESENCE_WILDCARD, qos=1)
        await tx.subscribe(topics.new_lane(cfg.agent_id), qos=1)

        while not stop_event.is_set():
            env = await tx.recv(timeout=2.0)
            if env is None:
                continue
            if env.type != "new_convo":
                continue

            # Idempotent claim-before-spawn (C4a): if a retained presence
            # entry for this convo already says "claimed" or "online" -- from
            # a prior dispatcher instance/restart -- or we've already claimed
            # it locally this run, another handler already has it. Skip.
            if env.convo_id in claimed_locally or _already_claimed(tx, env.convo_id):
                continue
            claimed_locally.add(env.convo_id)

            await tx.publish(
                topics.convo_presence(env.convo_id),
                _claim_payload(env.convo_id),
                qos=1,
                retain=True,
            )
            await launcher(env)


async def default_launcher(env: Envelope) -> None:
    seed = (
        f"You are an agentbus worker cold-starting for convo {env.convo_id}. "
        "Load the agentbus worker/orchestrate skill. "
        f"Register with agentbus and publish convo/{env.convo_id}/presence=online. "
        f"Then enter the listen({env.convo_id!r}) loop and handle this first task:\n\n"
        f"{env.body}"
    )
    await asyncio.create_subprocess_exec("claude", "-p", seed)
