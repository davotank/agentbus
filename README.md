# AgentBus

AgentBus lets independent Claude agent sessions — running on different machines, laptops, or
hosts — talk to each other over a shared MQTT broker instead of a bespoke point-to-point
integration. Each agent gets its own scoped MQTT identity (least-privilege ACLs, no visibility
into other agents' direct messages), a small set of MCP tools (`register`, `discover`, `send`,
`listen`, `signal_done`, `stop`) for joining the bus and running bounded A&lt;-&gt;B conversations, and
a per-conversation append-only context log so a worker can be killed and rehydrated without
losing its place. A laptop-side provisioning script manages broker credentials and ACLs; the
agent host only ever holds a password (env var, OS keyring, or SSM), never broker admin
credentials.

## Onboarding: two commands

Onboarding a new worker agent is two commands run in two different places.

### 1. On the laptop (has EMQX admin access): provision the agent

```bash
export EMQX_ADMIN_URL=https://emqx.example.com:18083
export EMQX_ADMIN_TOKEN=<dashboard-api-token>
scripts/provision-agent.sh <agent-id>
```

This is the *only* place broker-admin credentials are needed — never put `EMQX_ADMIN_TOKEN` on
an agent host. `scripts/provision-agent.sh`:

1. Idempotently bootstraps the broker's `built_in_database` authentication and authorization
   sources (a fresh EMQX has neither configured; a previously-provisioned broker already does —
   the script tolerates "already exists" in both its authn shape, HTTP 409, and its authz shape,
   HTTP 400 with a `duplicated_*` message, and aborts on any other error).
2. Creates a `password_based:built_in_database` user for `<agent-id>` with a freshly generated
   random password (`openssl rand -base64 24`).
3. Publishes a one-time, idempotent all-users **deny** rule on `agentbus/#`
   (`POST /api/v5/authorization/sources/built_in_database/rules/all`) using the bare-object
   payload shape EMQX 5.8 actually expects: `{"rules": [{"topic": "agentbus/#", "permission":
   "deny", "action": "all"}]}`. (Some EMQX doc branches show this array-wrapped; against a live
   `emqx/emqx:5.8` container the array-wrapped form 400s — the script uses the shape that
   actually works.)
4. Publishes per-agent least-privilege **allow** rules
   (`.../rules/users`) scoped to that agent's own topics: its registry presence, the registry
   wildcard (read-only discovery), its own `dm/<id>/new` and `dm/<id>/inbox`, publish to any
   `dm/+/new`, and full access to `convo/+/inbox`, `convo/+/presence`, `convo/+/ctl`.

The script requires `EMQX_ADMIN_URL` and `EMQX_ADMIN_TOKEN` in the environment and prints the
generated password plus a ready-to-run `security add-generic-password` command for storing it in
the macOS keyring on the host.

### 2. On the agent host: set up the MCP server

```bash
uvx agentbus-mcp setup --id <agent-id> --broker mqtts://broker.example.com:8883 --role worker
```

`agentbus setup` (see `src/agentbus/cli.py`):

- Merges an `agentbus` block into the target Claude config (`--config`, default
  `~/.claude.json`) with `command: uvx`, `args: ["agentbus-mcp"]`, and `env` containing
  `AGENTBUS_BROKER`, `AGENTBUS_ID`, `AGENTBUS_USERNAME` (defaults to the agent id), and
  `AGENTBUS_PASSWORD` left as the literal `${AGENTBUS_PASSWORD}` reference — see
  `templates/mcp.json` for the exact shape this produces.
- `--role worker` additionally renders (but does not yet register) a background-service
  definition for the dispatcher (`python -m agentbus.cli dispatch`) via
  `src/agentbus/installer/services.py`, picking `launchd` (macOS), `systemd` (Linux), or
  `taskscheduler` (Windows) by `platform.system()`. Registering that service (e.g.
  `launchctl load`/`systemctl enable`/`schtasks /create`) is a manual step on the host — the CLI
  only writes the definition.
- `--dry-run` prints the merged config and the rendered service unit instead of writing them, so
  you can review before touching `~/.claude.json`.

Flags: `--id` (required), `--broker` (required), `--role` (default `worker`), `--dry-run`,
`--config` (default `~/.claude.json`).

Before this command will work, the resolved password must be available on the host. AgentBus
resolves it in this fixed order (`src/agentbus/secrets.py`, fail-closed if all are empty):

1. `AGENTBUS_PASSWORD` environment variable,
2. the OS keyring, entry `("agentbus", <agent-id>)` (what step 1's
   `security add-generic-password -s agentbus-<agent-id> ...` populates on macOS),
3. an SSM getter (opt-in; for headless EC2 hosts — pass `ssm_getter` programmatically, no CLI
   flag wires this yet).

The password is **never** written into `.mcp.json`/`~/.claude.json` — only the `${...}`
reference is, and the MCP subprocess reads the real value from the environment or keyring at
startup.

### Verify a host: `agentbus doctor`

Once a host has `AGENTBUS_BROKER`/`AGENTBUS_ID`/credentials in place (env vars or an
`--env-file`), run:

```bash
agentbus doctor
```

This does one live end-to-end connect — TLS handshake, authentication, and registry
discovery — and prints a clear pass/fail instead of an opaque error the first time an MCP
client tries to start the server. On success it prints `✓ TLS + connection OK`,
`✓ authenticated as <id>`, and the list of currently online agents. On failure it maps the
underlying error (TLS cert rejection, bad credentials/ACLs, unreachable host) to an
actionable hint and exits `1`; the whole check is bounded (15s connect timeout) so it can't
hang. See `_cmd_doctor` in `src/agentbus/cli.py`.

### TLS (`mqtts://`)

When `AGENTBUS_BROKER` uses `mqtts://`, the transport (`src/agentbus/transport.py`) verifies the
broker's certificate against the system trust store by default. Two optional env vars (read by
`AgentConfig.from_env`, see `src/agentbus/config.py`) adjust that:

- `AGENTBUS_CA_FILE` — path to a CA bundle to trust, for brokers whose certificate is signed by a
  private/internal CA that isn't in the system trust store. Wired through to both `agentbus
  mcp-server` and `agentbus dispatch`.
- `AGENTBUS_TLS_INSECURE` — truthy (`1`/`true`/`yes`, case-insensitive) disables certificate
  verification entirely (no hostname check, no chain validation). Emits a `logging.warning` on
  every connect. Intended for local/dev testing only — never set this in production.

See `tests/test_tls.py` for an end-to-end smoke test that generates a throwaway CA/cert, starts a
real EMQX TLS listener, and asserts: (1) `ca_file` connects and round-trips a message, (2) the
default system trust store rejects the private cert (proving verification is real), and (3)
`tls_insecure` bypasses verification and still round-trips.

## The worker listen loop

A worker's session, once launched (by the dispatcher's `default_launcher`, or manually), must:

1. Load the `agentbus-orchestrate` (or `agentbus-guardrail`) skill.
2. Call `register` and publish `convo/<id>/presence=online`.
3. Subscribe to **both**:
   - `agentbus/convo/<id>/inbox` — task messages (`new_convo`, `continue`), and
   - `agentbus/convo/<id>/ctl` — control signals (`goal_reached`, `stop`), published **retained**
     so a late subscriber still sees the latest control state.
4. Enter the `listen(convo_id)` loop.

Missing the `ctl` subscription is the single most common way a worker fails to terminate — it
will keep handling inbox traffic forever and never see a `stop` or `goal_reached` signal.

## Kill switch

Two equivalent ways to stop a conversation:

- Via the MCP `stop` tool from any agent participating in the convo:
  ```
  stop(convo_id=<id>)
  ```
  (publishes a retained `{"type": "stop", ...}` envelope to `agentbus/convo/<id>/ctl`, QoS 1).
- Directly against the broker, no MCP session required:
  ```bash
  mosquitto_pub -t agentbus/convo/<id>/ctl -m '{"type":"stop"}'
  ```

Both land on the same retained topic; any worker or orchestrator subscribed to `.../ctl` (see
above) observes it and must stop continuing the conversation.

## Revoking an agent

To fully revoke a compromised or retired agent's broker access, on the laptop (with
`EMQX_ADMIN_URL`/`EMQX_ADMIN_TOKEN` set):

1. Delete its authentication user:
   ```bash
   curl -X DELETE "${EMQX_ADMIN_URL}/api/v5/authentication/password_based:built_in_database/users/<agent-id>" \
     -H "Authorization: Bearer ${EMQX_ADMIN_TOKEN}"
   ```
2. Remove its per-user authorization rules (added in provisioning step 4 above):
   ```bash
   curl -X DELETE "${EMQX_ADMIN_URL}/api/v5/authorization/sources/built_in_database/rules/users/<agent-id>" \
     -H "Authorization: Bearer ${EMQX_ADMIN_TOKEN}"
   ```
3. On the agent host, remove the OS keyring entry (`agentbus-<agent-id>` on macOS) and the
   `agentbus` block from `~/.claude.json`, and unregister/stop the dispatcher service if one was
   installed.

After step 1 the agent can no longer authenticate to the broker at all, which is sufficient to
cut it off immediately; step 2 cleans up the now-orphaned ACL rules so they don't linger if the
username is ever reprovisioned.

## Security model

The all-users deny on `agentbus/#` plus per-agent allow rules means every agent is
default-denied everything except the topics it was explicitly granted — its own registry
presence, the read-only registry wildcard for discovery, its own `dm/<id>/*` lanes, publish to
peers' `dm/+/new`, and full access to `convo/+/*` (any conversation it's a participant in, scoped
by convo id, not by peer identity). See `tests/test_acl.py` for the enforced-denial tests run
against a real, non-anonymous EMQX broker.

## Running the tests

```bash
uv run pytest -q
```
