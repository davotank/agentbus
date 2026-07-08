from __future__ import annotations
import os

def resolve_password(agent_id: str, env=None, keyring_mod="__default__", ssm_getter=None) -> str:
    env = os.environ if env is None else env
    if env.get("AGENTBUS_PASSWORD"):
        return env["AGENTBUS_PASSWORD"]
    if keyring_mod == "__default__":
        try:
            import keyring as keyring_mod  # type: ignore
        except Exception:
            keyring_mod = None
    if keyring_mod is not None:
        pw = keyring_mod.get_password("agentbus", agent_id)
        if pw:
            return pw
    if ssm_getter is not None:
        pw = ssm_getter(agent_id)
        if pw:
            return pw
    raise RuntimeError(f"no password for agent '{agent_id}' (env/keyring/ssm all empty)")
