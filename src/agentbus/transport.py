from __future__ import annotations

import asyncio
import json
import logging
import re
import ssl
from collections import deque
from contextlib import AsyncExitStack
from dataclasses import dataclass

import aiomqtt

from .envelope import Envelope

_PRESENCE_RE = re.compile(r"^agentbus/convo/[^/]+/presence$")

logger = logging.getLogger(__name__)


@dataclass
class Will:
    topic: str
    payload: bytes
    qos: int = 1
    retain: bool = True


def _is_presence_topic(topic: str) -> bool:
    return topic.startswith("agentbus/registry/") or bool(_PRESENCE_RE.match(topic))


class MqttTransport:
    def __init__(
        self,
        url: str,
        client_id: str,
        username: str | None = None,
        password: str | None = None,
        will: Will | None = None,
        tls: bool = False,
        persistent: bool = False,
        ca_file: str | None = None,
        tls_insecure: bool = False,
    ):
        # url like mqtt://host:port or mqtts://host:port
        proto, rest = url.split("://", 1)
        host, port = rest.split(":")
        self._host, self._port = host, int(port)
        self._client_id, self._username, self._password = client_id, username, password
        self._will, self._tls = will, tls or proto == "mqtts"
        self._persistent = persistent
        self._ca_file = ca_file
        self._tls_insecure = tls_insecure
        self._client: aiomqtt.Client | None = None
        self._queue: asyncio.Queue[Envelope] = asyncio.Queue()
        # Envelopes pulled off `_queue` that didn't match the requested convo_id
        # during a `recv()` call get parked here so they are never lost.
        self._holding: deque[Envelope] = deque()
        self._seen: set[str] = set()
        self._presence: dict[str, dict] = {}
        self._reader: asyncio.Task | None = None
        self._stack: AsyncExitStack | None = None

    async def connect(self) -> None:
        will = None
        if self._will:
            will = aiomqtt.Will(
                self._will.topic,
                self._will.payload,
                qos=self._will.qos,
                retain=self._will.retain,
            )
        tls_ctx = None
        if self._tls:
            if self._tls_insecure:
                tls_ctx = ssl.create_default_context()
                tls_ctx.check_hostname = False
                tls_ctx.verify_mode = ssl.CERT_NONE
                logging.warning(
                    "AGENTBUS_TLS_INSECURE: TLS certificate verification DISABLED"
                )
            elif self._ca_file:
                tls_ctx = ssl.create_default_context(cafile=self._ca_file)
            else:
                tls_ctx = ssl.create_default_context()
        self._client = aiomqtt.Client(
            hostname=self._host,
            port=self._port,
            identifier=self._client_id,
            username=self._username,
            password=self._password,
            will=will,
            tls_context=tls_ctx,
            # Clean session TRUE (ephemeral, no leaked broker state) by default.
            # persistent=True gives a durable session that survives disconnects.
            clean_session=not self._persistent,
        )
        self._stack = AsyncExitStack()
        await self._stack.enter_async_context(self._client)
        self._reader = asyncio.create_task(self._read_loop())

    async def _read_loop(self) -> None:
        assert self._client
        async for msg in self._client.messages:
            topic = str(msg.topic)
            try:
                payload = bytes(msg.payload)
            except TypeError:
                continue

            if _is_presence_topic(topic):
                try:
                    data = json.loads(payload.decode())
                except Exception:
                    continue
                self._presence[topic] = data
                continue

            try:
                env = Envelope.from_bytes(payload)
            except Exception:
                continue
            if env.msg_id in self._seen:
                continue
            self._seen.add(env.msg_id)
            await self._queue.put(env)

    async def subscribe(self, topic: str, qos: int = 1) -> None:
        assert self._client
        await self._client.subscribe(topic, qos=qos)

    async def publish(self, topic: str, payload: bytes, qos: int = 1, retain: bool = False) -> None:
        assert self._client
        await self._client.publish(topic, payload, qos=qos, retain=retain)

    def presence_snapshot(self) -> list[dict]:
        return list(self._presence.values())

    async def recv(self, convo_id: str | None = None, timeout: float = 300.0) -> Envelope | None:
        # Envelopes previously held aside (didn't match convo_id in an earlier
        # recv()) are checked first so they are never permanently lost.
        if convo_id is None:
            if self._holding:
                return self._holding.popleft()
        else:
            for env in list(self._holding):
                if env.convo_id == convo_id:
                    self._holding.remove(env)
                    return env

        loop = asyncio.get_event_loop()
        deadline = loop.time() + timeout
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return None
            try:
                async with asyncio.timeout(remaining):
                    env = await self._queue.get()
            except TimeoutError:
                return None
            if convo_id is None or env.convo_id == convo_id:
                return env
            # Not our convo: hold it aside for a later recv() rather than
            # discarding it.
            self._holding.append(env)

    def drain(self) -> list[Envelope]:
        """Non-blocking: pop and return every envelope currently buffered --
        both anything parked in `_holding` (didn't match a convo_id filter
        in an earlier `recv()`) and anything sitting in `_queue` -- without
        waiting for more to arrive. Used by `poll` for a check-your-inbox
        model instead of a blocking `recv()`. Dedup is already handled by
        the reader loop's `_seen` set, so nothing here needs to re-check.
        """
        out = list(self._holding)
        self._holding.clear()
        while not self._queue.empty():
            out.append(self._queue.get_nowait())
        return out

    async def disconnect(self) -> None:
        if self._reader:
            self._reader.cancel()
            try:
                await self._reader
            except (asyncio.CancelledError, Exception):
                pass
            self._reader = None
        if self._stack:
            await self._stack.aclose()
            self._stack = None

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, *exc):
        await self.disconnect()
