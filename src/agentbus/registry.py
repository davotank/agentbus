from __future__ import annotations

import asyncio
import json

from .envelope import now_iso
from .transport import MqttTransport, Will
from . import topics


def presence_payload(agent_id: str, status: str, capabilities: list[str]) -> bytes:
    return json.dumps(
        {"agent": agent_id, "status": status, "capabilities": capabilities, "ts": now_iso()}
    ).encode()


def make_will(agent_id: str) -> Will:
    return Will(
        topic=topics.registry(agent_id),
        payload=presence_payload(agent_id, "offline", []),
        retain=True,
        qos=1,
    )


async def announce_online(tx: MqttTransport, agent_id: str, capabilities: list[str]) -> None:
    await tx.publish(
        topics.registry(agent_id),
        presence_payload(agent_id, "online", capabilities),
        qos=1,
        retain=True,
    )


async def discover(tx: MqttTransport, timeout: float = 2.0) -> list[dict]:
    # Subscribe to the registry wildcard; the transport's own reader loop
    # (Task 3) routes retained registry/presence payloads into its internal
    # `_presence` dict. We never touch `client.messages` here -- that stream
    # is owned exclusively by the transport's reader task. Instead we poll
    # `presence_snapshot()` in small increments until retained messages have
    # had a chance to arrive, or the timeout elapses.
    await tx.subscribe(topics.registry_wildcard(), qos=1)

    step = 0.1
    waited = 0.0
    while waited < timeout:
        await asyncio.sleep(step)
        waited += step

    return tx.presence_snapshot()
