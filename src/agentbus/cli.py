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
from .installer.skills import install_skills

# Windows' default ProactorEventLoop has no add_reader/add_writer, which
# aiomqtt/paho require for their socket loop -- on a stock Windows install every
# broker connect (doctor, dispatch, mcp-server) would hang until timeout. Force
# the selector loop policy before any asyncio.run()/anyio.run() in this process.
# NOTE: the selector loop cannot spawn asyncio subprocesses, so the dispatcher's
# launcher uses subprocess.Popen on Windows (see dispatcher.default_launcher).
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


def _cmd_setup(a) -> int:
    cfg_path = pathlib.Path(a.config)
    existing = json.loads(cfg_path.read_text()) if cfg_path.exists() else {}
    merged = merge_agentbus_block(existing, a.broker, a.id, a.id)
    kind = {"Darwin": "launchd", "Linux": "systemd", "Windows": "taskscheduler"}[platform.system()]
    svc = render(kind, a.id, sys.executable, ["-m", "agentbus.cli", "dispatch"]) if a.role == "worker" else ""
    skills_dest = pathlib.Path.home() / ".claude" / "skills"
    if a.dry_run:
        print(json.dumps(merged, indent=2))
        print("---SERVICE---")
        print(svc)
        print("---SKILLS---")
        would_install = install_skills(skills_dest, dry_run=True)
        print(f"would install skills {would_install} -> {skills_dest}")
        return 0
    cfg_path.write_text(json.dumps(merged, indent=2))
    print(f"wrote {cfg_path}")
    installed = install_skills(skills_dest)
    print(f"installed skills {installed} -> {skills_dest}")
    return 0


def _cmd_dispatch(a) -> int:
    from .dispatcher import run_dispatcher, default_launcher
    from .env_file import load_env_file

    load_env_file(getattr(a, "env_file", None))
    cfg = AgentConfig.from_env()
    stop = asyncio.Event()
    asyncio.run(run_dispatcher(cfg, default_launcher, stop))
    return 0


def _cmd_doctor(a) -> int:
    from .env_file import load_env_file

    load_env_file(getattr(a, "env_file", None))
    cfg = AgentConfig.from_env()

    tls_on = cfg.broker.startswith("mqtts://")
    print(f"broker:  {cfg.broker}")
    print(f"agent:   {cfg.agent_id}")
    print(f"tls:     {'on' if tls_on else 'off'}")
    if tls_on:
        print(f"  ca_file:      {cfg.ca_file or '(system default)'}")
        print(f"  tls_insecure: {cfg.tls_insecure}")

    try:
        online = asyncio.run(_doctor_probe(cfg))
    except Exception as exc:  # noqa: BLE001 - this IS the catch-all diagnostic path
        _print_doctor_failure(exc)
        return 1

    print(f"✓ TLS + connection OK" if tls_on else "✓ connection OK")
    print(f"✓ authenticated as {cfg.agent_id}")
    ids = sorted(p.get("agent", "?") for p in online)
    print(f"online agents: {ids}")
    return 0


async def _doctor_probe(cfg: AgentConfig) -> list[dict]:
    from . import registry
    from .transport import MqttTransport

    tx = MqttTransport(
        cfg.broker,
        cfg.agent_id,
        cfg.username,
        cfg.password,
        will=registry.make_will(cfg.agent_id),
        ca_file=cfg.ca_file,
        tls_insecure=cfg.tls_insecure,
    )
    await asyncio.wait_for(tx.connect(), timeout=15)
    try:
        await registry.announce_online(tx, cfg.agent_id, ["doctor"])
        return await registry.discover(tx, timeout=3.0)
    finally:
        await tx.disconnect()


def _print_doctor_failure(exc: Exception) -> None:
    import aiomqtt

    # Verified against the installed aiomqtt 2.5.1 + paho-mqtt 2.x by
    # actually connecting to live EMQX containers in three failure modes:
    #
    # 1. Bad credentials / not-authorized CONNACK: aiomqtt's `_on_connect`
    #    callback sets `self._connected.set_exception(MqttConnectError(reason_code))`
    #    (aiomqtt/client.py). `MqttConnectError` is a subclass of
    #    `MqttCodeError` and carries the CONNACK reason on `.rc`. paho-mqtt
    #    2.x normalizes reason codes for BOTH legacy MQTTv3.1.1 int codes
    #    (4 = bad username/password, 5 = not authorised) and MQTTv5 codes
    #    (134 = "Bad user name or password", 135 = "Not authorized", 133 =
    #    "Client identifier not valid") into a `ReasonCode` object whose
    #    `.value` is always the MQTTv5-style number -- confirmed empirically:
    #    connecting with a wrong password to an EMQX broker configured with
    #    a built_in_database authenticator raised
    #    `MqttConnectError()` with `exc.rc.value == 135` ("Not authorized").
    #
    # 2. TLS cert failure / connection-refused / DNS failure: these do NOT
    #    surface as `ssl.SSLError`/`OSError` to our caller. aiomqtt's
    #    `__aenter__` catches `(OSError, mqtt.WebsocketConnectionError)`
    #    around the blocking `Client.connect()` call and re-raises as a
    #    plain `MqttError(str(exc))` (`aiomqtt/client.py`, "Convert all
    #    possible paho-mqtt Client.connect exceptions to our MqttError") --
    #    the original exception type/traceback is discarded, only its
    #    string survives. Confirmed empirically against live EMQX:
    #      - untrusted cert, no ca_file:
    #        MqttError('[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify
    #        failed: self-signed certificate in certificate chain ...')
    #      - dead port (connection refused):
    #        MqttError('[Errno 61] Connection refused')
    #      - unresolvable host (DNS failure):
    #        MqttError('[Errno 8] nodename nor servname provided, or not
    #        known')
    #    So these can only be told apart by inspecting the message text.
    _AUTH_RC = {4, 5, 133, 134, 135}

    if isinstance(exc, aiomqtt.MqttCodeError):
        rc = exc.rc
        rc_value = getattr(rc, "value", rc)
        if rc_value in _AUTH_RC:
            print(f"✗ broker rejected the connection ({exc})")
            print(
                "  hint: Broker rejected credentials -- check "
                "AGENTBUS_USERNAME/PASSWORD and that the user exists + has ACLs."
            )
            return
        print(f"✗ connection refused by broker ({exc})")
        return

    if isinstance(exc, aiomqtt.MqttError):
        low = str(exc).lower()
        if "ssl" in low or "certificate" in low:
            print(f"✗ TLS handshake failed ({exc})")
            print(
                "  hint: TLS cert not trusted -- if the broker uses a private CA "
                "set AGENTBUS_CA_FILE, or AGENTBUS_TLS_INSECURE=1 for a test."
            )
            return
        print(f"✗ could not reach broker ({exc})")
        print(
            "  hint: Can't reach the broker -- check AGENTBUS_BROKER host/port "
            "and network/VPN."
        )
        return

    if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
        print(f"✗ timed out connecting to broker ({exc})")
        print(
            "  hint: Can't reach the broker -- check AGENTBUS_BROKER host/port "
            "and network/VPN."
        )
        return

    print(f"✗ {type(exc).__name__}: {exc}")


def _cmd_mcp_server(a) -> int:
    from .transport import MqttTransport
    from .registry import make_will
    from .context_store import ContextStore
    from .server import build_server, mqtt_lifespan
    from .env_file import load_env_file

    load_env_file(getattr(a, "env_file", None))
    cfg = AgentConfig.from_env()
    # persistent=True (durable MQTT session) so this resident mcp-server's
    # personal inbox keeps queuing messages at the broker across
    # reconnects/turns, and a stable client_id so the broker recognizes it
    # as the SAME session on reconnect rather than starting a fresh
    # (empty) one.
    tx = MqttTransport(
        cfg.broker,
        f"{cfg.agent_id}-mcp",
        cfg.username,
        cfg.password,
        will=make_will(cfg.agent_id),
        persistent=True,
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
    #
    # `on_connect` subscribes this resident server to its own personal
    # inbox on startup (rather than lazily on first `poll`), so the durable
    # session starts queuing messages at the broker from the moment the
    # server comes up.
    async def _subscribe_own_inbox() -> None:
        from . import topics

        await tx.subscribe(topics.dm_inbox(cfg.agent_id))

    build_server(
        cfg, tx, store,
        lifespan=mqtt_lifespan(tx, on_connect=_subscribe_own_inbox),
    ).run()
    return 0


def _cmd_poll(a) -> int:
    from .transport import MqttTransport
    from .registry import make_will
    from .server import poll_drain
    from .env_file import load_env_file
    from . import topics

    load_env_file(getattr(a, "env_file", None))
    cfg = AgentConfig.from_env()

    async def _run() -> list[dict]:
        # Stable client_id + persistent session: this is the "connect,
        # drain what's queued, disconnect" scriptable poll -- using the
        # SAME client_id every time is what lets the broker recognize this
        # as the same durable session and hand back anything that queued
        # up since the last poll.
        tx = MqttTransport(
            cfg.broker,
            f"{cfg.agent_id}-inbox",
            cfg.username,
            cfg.password,
            will=make_will(cfg.agent_id),
            persistent=True,
            ca_file=cfg.ca_file,
            tls_insecure=cfg.tls_insecure,
        )
        await tx.connect()
        try:
            await tx.subscribe(topics.dm_inbox(cfg.agent_id))
            envs = await poll_drain(tx, a.max_wait)
            return [env.to_dict() for env in envs]
        finally:
            await tx.disconnect()

    envelopes = asyncio.run(_run())

    if a.json:
        print(json.dumps(envelopes))
    elif not envelopes:
        print("(inbox empty)")
    else:
        for e in envelopes:
            print(f"[{e['ts']}] from={e['from']} type={e['type']} convo={e['convo_id']} turn={e['turn']}: {e['body']}")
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

    doc = sub.add_parser("doctor", help="validate this host's broker connection end-to-end")
    doc.add_argument("--env-file", default=None, help="env file to load (default ~/.agentbus/agent.env)")
    doc.set_defaults(fn=_cmd_doctor)

    po = sub.add_parser("poll", help="check your personal inbox: connect, drain queued messages, disconnect")
    po.add_argument("--env-file", default=None, help="env file to load (default ~/.agentbus/agent.env)")
    po.add_argument("--max-wait", type=float, default=3.0, help="seconds to wait for queued messages to flush (default 3.0)")
    po.add_argument("--json", action="store_true", help="print raw JSON envelopes instead of a readable summary")
    po.set_defaults(fn=_cmd_poll)

    a = p.parse_args(argv)
    return a.fn(a)


def mcp_server_main() -> int:
    """Zero-arg entry point for the `agentbus-mcp` console script.

    uvx/uv tool installs and `.mcp.json` launcher configs invoke the package
    by its distribution name (`agentbus-mcp`), but the only console script
    historically shipped was `agentbus` (see [project.scripts] in
    pyproject.toml). `uvx agentbus-mcp` therefore failed with "An executable
    named `agentbus-mcp` is not provided by package `agentbus-mcp`". This
    wrapper gives the package an `agentbus-mcp` executable that goes straight
    to the `mcp-server` subcommand (which self-loads ~/.agentbus/agent.env).
    """
    return main(["mcp-server"])


if __name__ == "__main__":
    sys.exit(main())
