from __future__ import annotations

import json
import pathlib

from .envelope import now_iso


class ContextStore:
    def __init__(self, root: pathlib.Path):
        self.root = pathlib.Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, convo_id: str) -> pathlib.Path:
        return self.root / f"{convo_id}.jsonl"

    def exists(self, convo_id: str) -> bool:
        return self._path(convo_id).exists()

    def load(self, convo_id: str) -> list[dict]:
        p = self._path(convo_id)
        if not p.exists():
            return []
        return [json.loads(line) for line in p.read_text().splitlines() if line.strip()]

    def append(self, convo_id: str, role: str, content: str) -> None:
        line = json.dumps({"role": role, "content": content, "ts": now_iso()})
        with self._path(convo_id).open("a") as f:
            f.write(line + "\n")

    def render(self, convo_id: str) -> str:
        return "\n\n".join(f"[{t['role']}] {t['content']}" for t in self.load(convo_id))
