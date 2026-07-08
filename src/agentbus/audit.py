from __future__ import annotations

import json
import os
import pathlib

from .envelope import Envelope, now_iso


def _audit_log_path() -> pathlib.Path:
    env_path = os.environ.get("AGENTBUS_AUDIT_LOG")
    if env_path:
        return pathlib.Path(env_path)
    return pathlib.Path.home() / ".agentbus" / "audit.log"


def audit(event: str, env: Envelope) -> None:
    """Append one JSON line describing `event` for envelope `env`.

    Never includes `env.body` (may contain secrets).

    Best-effort: audit is observability, not the message path. Any failure
    (unresolvable path, uncreatable directory, unwritable file, etc.) is
    swallowed so a broken audit sink can never affect message delivery.
    """
    try:
        path = _audit_log_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "event": event,
            "msg_id": env.msg_id,
            "from": env.sender,
            "to": env.to,
            "convo_id": env.convo_id,
            "type": env.type,
            "turn": env.turn,
            "ts": now_iso(),
        }
        with path.open("a") as f:
            f.write(json.dumps(record) + "\n")
    except Exception:
        return
