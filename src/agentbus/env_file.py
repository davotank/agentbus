from __future__ import annotations

import os
import pathlib

# Default per-host env file. Kept OUTSIDE any git repo, in the app's own
# data dir, so real secrets never sit in a repo working copy.
DEFAULT_ENV_PATH = pathlib.Path.home() / ".agentbus" / "agent.env"


def load_env_file(path=None, *, override=False, environ=None) -> dict[str, str]:
    """Load KEY=VALUE lines from an env file into `environ`.

    Resolution of `path`: explicit arg → `AGENTBUS_ENV_FILE` env var →
    `~/.agentbus/agent.env`. A missing file is not an error (returns {}).

    By default a variable already present in the environment WINS over the
    file (`override=False`) — so an explicitly-exported value or one injected
    by systemd/launchd takes precedence over the dotfile. Returns the dict of
    keys actually applied.
    """
    environ = os.environ if environ is None else environ
    if path is None:
        path = environ.get("AGENTBUS_ENV_FILE") or DEFAULT_ENV_PATH
    p = pathlib.Path(path)
    if not p.exists():
        return {}
    applied: dict[str, str] = {}
    for raw in p.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        if "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip()
        # strip a single pair of matching surrounding quotes
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        if not key:
            continue
        if not override and key in environ:
            continue
        environ[key] = val
        applied[key] = val
    return applied
