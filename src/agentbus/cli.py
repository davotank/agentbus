from __future__ import annotations

import argparse
import asyncio
import json
import pathlib
import platform
import sys

from .config import AgentConfig
from .installer.config_merge import merge_agentbus_block
from .installer.services import render


def _cmd_setup(a) -> int:
    cfg_path = pathlib.Path(a.config)
    existing = json.loads(cfg_path.read_text()) if cfg_path.exists() else {}
    merged = merge_agentbus_block(existing, a.broker, a.id, a.id)
    kind = {"Darwin": "launchd", "Linux": "systemd", "Windows": "taskscheduler"}[platform.system()]
    svc = render(kind, a.id, sys.executable, ["-m", "agentbus.cli", "dispatch"]) if a.role == "worker" else ""
    if a.dry_run:
        print(json.dumps(merged, indent=2))
        print("---SERVICE---")
        print(svc)
        return 0
    cfg_path.write_text(json.dumps(merged, indent=2))
    print(f"wrote {cfg_path}")
    return 0


def _cmd_dispatch(a) -> int:
    from .dispatcher import run_dispatcher, default_launcher
    from .env_file import load_env_file

    load_env_file(getattr(a, "env_file", None))
    cfg = AgentConfig.from_env()
    stop = asyncio.Event()
    asyncio.run(run_dispatcher(cfg, default_launcher, stop))
    return 0


def _cmd_mcp_server(a) -> int:
    from .transport import MqttTransport
    from .registry import make_will
    from .context_store import ContextStore
    from .server import build_server, mqtt_lifespan
    from .env_file import load_env_file

    load_env_file(getattr(a, "env_file", None))
    cfg = AgentConfig.from_env()
    tx = MqttTransport(
        cfg.broker,
        cfg.agent_id,
        cfg.username,
        cfg.password,
        will=make_will(cfg.agent_id),
        ca_file=cfg.ca_file,
        tls_insecure=cfg.tls_insecure,
    )
    store = ContextStore(pathlib.Path.home() / ".agentbus" / "convos")
    # C2: do NOT connect `tx` here. Connecting on this (the CLI's) event loop
    # and then calling `.run()` -- which starts its OWN event loop via
    # anyio.run() -- would leave the transport's background reader task and
    # every `await tx.recv()` future bound to a different loop than the one
    # FastMCP actually serves on, causing "future attached to a different
    # loop" errors on the first tool call. Instead, connect/disconnect are
    # wired through FastMCP's `lifespan=`, which runs inside the same loop
    # `run()` creates.
    build_server(cfg, tx, store, lifespan=mqtt_lifespan(tx)).run()
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="agentbus")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("setup")
    s.add_argument("--id", required=True)
    s.add_argument("--broker", required=True)
    s.add_argument("--role", default="worker")
    s.add_argument("--dry-run", action="store_true")
    s.add_argument("--config", default=str(pathlib.Path.home() / ".claude.json"))
    s.set_defaults(fn=_cmd_setup)

    d = sub.add_parser("dispatch")
    d.add_argument("--env-file", default=None, help="env file to load (default ~/.agentbus/agent.env)")
    d.set_defaults(fn=_cmd_dispatch)

    m = sub.add_parser("mcp-server")
    m.add_argument("--env-file", default=None, help="env file to load (default ~/.agentbus/agent.env)")
    m.set_defaults(fn=_cmd_mcp_server)

    a = p.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
