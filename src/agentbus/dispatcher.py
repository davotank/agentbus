from __future__ import annotations

import asyncio
import json
import logging
import os
import pathlib
import shutil
import subprocess
import sys
from typing import Awaitable, Callable

from .config import AgentConfig
from .envelope import Envelope, now_iso
from .registry import announce_online, make_will
from .transport import MqttTransport
from . import topics

logger = logging.getLogger(__name__)

# Wildcard subscription for retained convo-presence claims. There is no
# dedicated topics.py builder for the wildcard form (only convo_presence(id)
# for a concrete convo), so the wildcard is spelled out here to match the
# transport's presence-topic detection regex (`agentbus/convo/<id>/presence`).
_CONVO_PRESENCE_WILDCARD = f"{topics.ROOT}/convo/+/presence"

_CLAIMED_STATUSES = {"claimed", "online"}


def _claim_payload(convo_id: str) -> bytes:
    return json.dumps({"status": "claimed", "convo": convo_id, "ts": now_iso()}).encode()


def _failed_claim_payload(convo_id: str, reason: str = "") -> bytes:
    # "failed" is deliberately NOT in _CLAIMED_STATUSES, so a retained publish
    # of this payload makes `_already_claimed` return False for this convo --
    # i.e. it retracts the claim rather than merely clearing it, leaving an
    # audit trail of the failed launch attempt in the retained message. The
    # `reason` is included so the failure can be diagnosed by reading the
    # retained presence topic, without needing the worker host's logs.
    return json.dumps(
        {"status": "failed", "convo": convo_id, "reason": reason[:300], "ts": now_iso()}
    ).encode()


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
        ca_file=cfg.ca_file,
        tls_insecure=cfg.tls_insecure,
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
            try:
                await launcher(env)
            except Exception as e:
                # One bad launch must not crash the dispatcher (it would stop
                # ALL further new_convo processing) and must not leave a
                # stuck "claimed" presence (it would block a legitimate
                # retry forever). Retract the claim and keep looping.
                try:
                    await tx.publish(
                        topics.convo_presence(env.convo_id),
                        _failed_claim_payload(env.convo_id, reason=f"{type(e).__name__}: {e}"),
                        qos=1,
                        retain=True,
                    )
                except Exception:
                    pass  # best-effort; do not let claim retraction crash us either
                claimed_locally.discard(env.convo_id)
                try:
                    logger.exception(
                        "launcher failed for convo %s: %s", env.convo_id, e
                    )
                except Exception:
                    pass  # logging must never crash the dispatcher


def _resolve_claude_bin() -> str:
    # An explicit absolute path wins. Set AGENTBUS_CLAUDE_BIN on hosts where the
    # dispatcher's PATH does not include the claude install dir -- common under
    # Windows Task Scheduler / systemd services, whose PATH differs from an
    # interactive shell's (e.g. C:\Users\<you>\.local\bin\claude.exe is on the
    # user's interactive PATH but not the service's).
    explicit = os.environ.get("AGENTBUS_CLAUDE_BIN")
    if explicit:
        if not pathlib.Path(explicit).exists():
            raise RuntimeError(
                f"AGENTBUS_CLAUDE_BIN={explicit!r} does not exist"
            )
        return explicit
    found = shutil.which("claude")
    if found:
        return found
    raise RuntimeError(
        "`claude` not found on the dispatcher's PATH; set AGENTBUS_CLAUDE_BIN to "
        "its absolute path in ~/.agentbus/agent.env "
        "(e.g. C:\\Users\\<you>\\.local\\bin\\claude.exe)"
    )


async def default_launcher(env: Envelope) -> None:
    seed = (
        f"You are an agentbus worker cold-starting for convo {env.convo_id}. "
        "Load the agentbus worker/orchestrate skill. "
        f"Register with agentbus and publish convo/{env.convo_id}/presence=online. "
        f"Then enter the listen({env.convo_id!r}) loop and handle this first task:\n\n"
        f"{env.body}"
    )
    exe = _resolve_claude_bin()
    if sys.platform == "win32":
        # On Windows the dispatcher runs on a SelectorEventLoop (forced in
        # cli.py so aiomqtt can connect), and that loop cannot spawn asyncio
        # subprocesses -- create_subprocess_exec would raise NotImplementedError.
        # subprocess.Popen is loop-independent and fire-and-forget like the
        # async spawn. A spawn failure (e.g. missing exe) still raises here and
        # is handled by run_dispatcher's launcher try/except (claim retraction).
        subprocess.Popen([exe, "-p", seed])
    else:
        await asyncio.create_subprocess_exec(exe, "-p", seed)
