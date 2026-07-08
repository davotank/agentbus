from __future__ import annotations

import json
import uuid
import datetime
from dataclasses import dataclass, field, asdict


def new_msg_id() -> str:
    return uuid.uuid4().hex


def now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


@dataclass
class Envelope:
    convo_id: str
    sender: str
    to: str
    type: str
    body: str = ""
    turn: int = 0
    max_turns: int = 12
    reply_to: str | None = None
    reply_to_topic: str | None = None
    meta: dict = field(default_factory=dict)
    v: int = 1
    msg_id: str = field(default_factory=new_msg_id)
    ts: str = field(default_factory=now_iso)

    def to_dict(self) -> dict:
        d = asdict(self)
        d["from"] = d.pop("sender")
        return d

    def to_bytes(self) -> bytes:
        return json.dumps(self.to_dict(), indent=None).encode()

    @classmethod
    def from_bytes(cls, b: bytes) -> Envelope:
        d = json.loads(b.decode())
        d["sender"] = d.pop("from")
        return cls(**d)
