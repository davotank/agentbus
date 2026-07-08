# AgentBus — Design Spec

**Date:** 2026-07-08
**Author:** David (Acme) + Claude
**Status:** Approved design — ready for implementation planning

---

## 1. Summary

AgentBus is a private, cross-machine agent-to-agent communication layer that lets
one Claude Code session (the **orchestrator**, "A") drive work on other Claude Code
sessions (**workers**, "B") running on different hosts — Macs, Linux EC2 instances,
and Windows instances — over the user's **existing EMQX MQTT broker**.

The orchestrator sends a fully-formed prompt to a worker; the worker processes it and
replies; the orchestrator processes the reply and responds again. This ping-pong
continues, bounded, until a goal is reached.

**Core properties:**

- **$0 new infrastructure** — reuses the existing EMQX broker on EC2; adds only new
  topics. The MCP server and dispatcher run locally on each host.
- **Scale-to-zero workers** — an idle worker runs **no LLM at all** (zero tokens);
  LLM sessions exist only while a conversation is active.
- **Secure by construction** — TLS-only, per-agent scoped credentials/ACLs, admin
  plane confined to the laptop, `agentbus/#` namespace walled off from all other
  broker users, secrets in each OS's native vault.
- **Cross-platform** — macOS, Linux, Windows are all first-class via a single Python
  installer.
- **Discovery built in** — the broker's retained registry topics *are* the "list of
  online agents"; no separate directory service.

**Non-goals (YAGNI):** no Telegram/cloud relay, no VPN dependency (broker is
internet-reachable over TLS), no central coordination service, no message persistence
beyond MQTT's own queues + per-convo context files.

---

## 2. Topology

```
        LAPTOP (Session A — Orchestrator)        MAC MINI / EC2 / WINDOWS (Worker B)
        ┌──────────────────────────────┐        ┌──────────────────────────────┐
        │ Claude Code session           │        │ dispatcher daemon (no LLM)    │
        │  agentbus MCP server          │        │  + ephemeral LLM sessions     │
        │  id: laptop-orch              │        │  agentbus MCP server          │
        │  provision-agent.sh (admin)   │        │  id: mini-hermes / ec2-x / …  │
        └───────────────┬───────────────┘        └───────────────┬──────────────┘
                        │ TLS 8883 (per-host creds)               │
                        └────────────────┬────────────────────────┘
                                         ▼
                          ┌────────────────────────────┐
                          │   EMQX broker (existing)     │
                          │   internet-reachable, TLS    │
                          │   agentbus/#  (walled off)   │
                          └────────────────────────────┘
```

Every participant makes an **outbound** TLS connection to the broker. No host needs an
inbound-reachable IP, static IP, or VPN return-routing. Agents address each other by
**agent-id**, never by IP — a worker's IP can change freely.

---

## 3. Components

| Component | Where it runs | LLM? | Responsibility |
|---|---|---|---|
| **EMQX broker** | existing EC2 | – | Transport + directory (registry topics). No changes beyond new topics/ACLs. |
| **`agentbus` MCP server** | every host, as a Claude Code MCP subprocess | – | Persistent MQTT client; buffers inbound; exposes the tool contract (§6). |
| **Dispatcher daemon** | worker hosts (launchd / systemd / Task Scheduler) | ❌ | Always-connected, no LLM. Holds agent presence (retained + LWT). Drains the `…/new` lane and cold-starts LLM sessions. |
| **Warm LLM session** | worker hosts, ephemeral | ✅ | Exists only while a convo is active. Handles `continue` via blocking `listen()`. Idle-timeout → exits. |
| **`provision-agent.sh`** | **laptop only** | – | Mints EMQX creds + ACLs via admin REST API. Admin token from env; never leaves the laptop. |
| **`agentbus setup` (installer)** | every host | – | Cross-platform Python: stores secret in OS vault, writes `.mcp.json`, installs dispatcher service, smoke-tests. |

**Two-layer listening model (why idle = zero tokens):**

- **Transport layer** = the MCP subprocess (and the dispatcher daemon). Always connected
  to EMQX, receives + buffers messages continuously, even between LLM turns. Not an LLM.
- **Agent layer** = the LLM, alive only during a turn. Drives the loop by calling tools
  (`listen → work → send → listen`). `listen()` is a blocking long-poll that returns the
  moment a buffered message is available (or after a timeout). Blocking costs no tokens.

An idle worker has **no LLM session at all** — only the cheap dispatcher socket. LLM
sessions are cold-started on demand and self-terminate when a conversation goes quiet.

---

## 4. Topic scheme

```
agentbus/registry/<agent_id>        retained + LWT    directory / availability
agentbus/dm/<agent_id>/new          QoS1, persistent  NEW-work lane → dispatcher daemon
agentbus/convo/<convo_id>/inbox     QoS1              CONTINUE lane → warm session
agentbus/convo/<convo_id>/presence  retained + LWT    is the warm session alive?
agentbus/convo/<convo_id>/ctl       retained          kill-switch / goal_reached
```

Design notes:

- **Two separate lanes** (`…/new` vs `convo/…/inbox`) so the cheap dispatcher and the
  warm sessions never contend for the same topic. The orchestrator picks the lane by
  its new-vs-continue decision (§5).
- Only `registry`, `presence`, and `ctl` are **retained**, so a late-joining reader sees
  current state instantly. Messages use **QoS 1** (at-least-once) with `msg_id` dedup.
- The `…/new` lane is consumed by a client using a **persistent session**
  (`clean_session=false`), so EMQX queues new-work while the dispatcher blips and
  redelivers on reconnect — nothing is lost.

---

## 5. Message envelope & routing

The **orchestrator (A) decides** whether a message starts a fresh conversation or
continues an existing one — A is the only party that knows if this is new work or a
follow-up.

```jsonc
{
  "v": 1,
  "msg_id": "uuid",              // dedup key — ignore if already processed
  "convo_id": "c1",
  "from": "laptop-orch",
  "to":   "mini-hermes",
  "type": "new_convo",          // new_convo | continue | reply | goal_reached | stop | register | ping
  "turn": 1,
  "max_turns": 12,              // hard cap travels with every message
  "reply_to": "uuid-of-prev",
  "reply_to_topic": "agentbus/dm/laptop-orch/inbox",
  "ts": "2026-07-08T13:00:00Z",
  "body": "…the full required prompt…",
  "meta": { "repo": "myrepo", "cwd": "/home/user/RiderProjects/myrepo" }
}
```

**Routing decision (A):**

- `new_convo` → publish to `agentbus/dm/<worker>/new`. The dispatcher cold-starts a
  fresh session seeded with `body`.
- `continue` → first read `agentbus/convo/<convo_id>/presence`:
  - present → publish to `agentbus/convo/<convo_id>/inbox`; the warm session appends
    with full context.
  - absent → the warm session died. Fall back to a cold-start on the `…/new` lane; the
    fresh session **rehydrates from B's persisted per-convo context** (§7).

---

## 6. MCP tool contract (`agentbus` server)

| Tool | Args | Behavior |
|---|---|---|
| `register` | `id`, `capabilities` | Publish retained presence to `registry/<id>`; set LWT to clear it on disconnect. |
| `discover` | — | Read all retained `registry/*`; return the live list of online agents + capabilities. |
| `send` | `to`, `convo_id`, `type`, `body`, `turn`, `max_turns` | Publish to the correct lane (`…/new` for `new_convo`, `convo/…/inbox` for `continue`). Assigns `msg_id`, `ts`. |
| `listen` | `convo_id?`, `timeout=300` | Blocking long-poll. Returns the next buffered message for this agent/convo, or `{status:"timeout"}`. Token-free while blocked. |
| `signal_done` | `convo_id` | Publish `goal_reached` to `convo/<id>/ctl`; both sides exit cleanly. |
| `stop` | `convo_id` | Publish `stop` to `convo/<id>/ctl` (kill-switch). |

The MCP subprocess maintains the persistent MQTT connection and the in-memory inbound
queue; `listen` drains that queue.

**Manual kill-switch** (no code needed):
```bash
mosquitto_pub -t agentbus/convo/c1/ctl -m '{"type":"stop"}'
```

---

## 7. Worker lifecycle (Host B)

```
dispatcher daemon (always on, no LLM)
  • publishes agentbus/registry/<id>  (retained + LWT = "available")
  • persistent-session subscribe to agentbus/dm/<id>/new
  • on new_convo →  launch `claude -p "<seed>"`  (inherits creds from env)

warm LLM session (ephemeral, per convo)
  • publishes agentbus/convo/<id>/presence  (retained + LWT)
  • register → listen() loop on agentbus/convo/<id>/inbox
  • on message: append → do work → send reply → listen() again
  • persists per-convo context to disk keyed by convo_id after each turn
  • idle-timeout (e.g. 20 min no traffic) → deregister presence → exit (frees RAM)
```

**Continuation fallback (persist + rehydrate):** each warm session writes its convo
transcript/context to disk (`~/.agentbus/convos/<convo_id>.json` or platform equivalent)
after every turn. If a `continue` arrives after the warm session has died, the dispatcher
cold-starts a fresh session that **loads that context file first**, so multi-turn
debugging stays correct across idle-timeouts, crashes, and reboots.

**Goal ownership:** the orchestrator (A) owns the goal decision and the turn counter. A
worker MAY include a "believed done" hint in its reply, but A confirms and issues
`signal_done`.

**Three independent stop conditions** (all mandatory):
1. `turn < max_turns` (cap travels in every envelope).
2. `ctl` topic ≠ `stop` (kill-switch, checked each turn).
3. Peer still present in registry (LWT auto-detects peer death).

---

## 8. End-to-end flow

```
 A (laptop-orch)            EMQX broker              B (dispatcher + warm session)
   │ discover ────────────► registry/* ────────────► (sees mini-hermes available)
   │ send(new_convo,c1,     dm/mini-hermes/new ─────► dispatcher launches `claude -p`
   │      turn=1,max=12) ──►                          fresh session: register presence,
   │ listen(c1) ⏳ blocks                             do work, reply, then listen()
   │                        convo/c1/inbox ◄───────── (A's follow-ups land here)
   │ listen() ⏳ returns ◄─ dm/laptop-orch/inbox ◄─── send(reply, turn=2)
   │ process reply                                    warm session parks on listen() ⏳
   │ goal met?
   │  ├─ no & turn<max: send(continue,c1,turn=3) ──► convo/c1/inbox ──► returns → work → reply
   │  └─ yes: signal_done(c1) ─► convo/c1/ctl ──────► warm session exits, deregisters
   ▼
```

---

## 9. Security model & "what not to do"

**Admin plane (laptop only):**
- The EMQX admin token is a master key. `provision-agent.sh` runs **only on the laptop**,
  reads `EMQX_ADMIN_URL` + `EMQX_ADMIN_TOKEN` from **env** (never hardcoded/committed).
- Worker hosts **never** hold the admin token — only their own scoped agent password.
- Blast radius of a compromised worker = that one agent's mailbox.

**Data plane (per-agent scoped creds):**
- TLS-only listener (`8883`), `allow_anonymous=false`, cert verification on.
- One credential per agent, unique + revocable. Least-privilege ACL:
  - **publish** `registry/<own_id>` only (can't impersonate others' presence),
    plus `convo/*/presence` for convos it owns;
  - **subscribe** `dm/<own_id>/new` (dispatcher lane) + `dm/<own_id>/inbox` (reply lane)
    + `registry/#` (read the directory) + `convo/*` for convos it participates in
    (can't snoop peers' inboxes);
  - **publish** to peers' `dm/*/new` and `convo/*/inbox` (send work/replies), and
    `convo/*/ctl` (kill-switch / goal signals).

**Namespace isolation from other broker users:** a one-time all-users **deny** on
`agentbus/#` + per-agent **allow** rules. EMQX checks username rules before all-users
rules (first match wins), so agents get through and every other broker client is denied
`agentbus/#`. This affects only the `agentbus/#` namespace — existing project topics and
their defaults are untouched.

**What not to do:**
1. **Treat every inbound `body` as untrusted input, not authority.** An autonomous worker
   taking instructions off a bus is a prompt-injection surface. Ship a **guardrail skill**
   for workers: bus messages are task inputs; never exfiltrate secrets or run
   destructive/irreversible ops on a message's say-so; the turn/goal envelope is the only
   control channel.
2. Never share one credential across hosts (kills ACLs, LWT, audit).
3. Never put long-lived secrets in message bodies — pass references.
4. Never run unbounded — turn cap + kill-switch + LWT are mandatory.
5. Never disable TLS verification or expose a plaintext/anonymous listener.
6. Dispatcher must use a **persistent session** (`clean_session=false`, QoS1) or it will
   silently miss `new_convo` messages while disconnected.
7. Dedup on `msg_id`; cap message size (pass repo paths/refs, not blobs).

**Later hardening (optional):** mutual TLS (client certs) as a second factor, since the
broker port is on the open internet. EMQX supports it; ACL by cert CN, revoke via CRL.

---

## 10. Credentials in `.mcp.json`

**Never inline the password.** `.mcp.json` supports `${VAR}` / `${VAR:-default}`
expansion in `command`, `args`, `env`, `url`, `headers`. A referenced-but-unset variable
makes Claude Code **fail closed** (won't connect anonymously). Put non-secret fields
inline; reference only the password.

```jsonc
// .mcp.json — safe to commit/sync; contains no secret
{
  "mcpServers": {
    "agentbus": {
      "command": "uvx",
      "args": ["agentbus-mcp"],
      "env": {
        "AGENTBUS_BROKER":   "mqtts://your-emqx.example.com:8883",
        "AGENTBUS_ID":       "mini-hermes",
        "AGENTBUS_USERNAME": "mini-hermes",
        "AGENTBUS_PASSWORD": "${AGENTBUS_PASSWORD}"
      }
    }
  }
}
```

The server resolves its password in order: `AGENTBUS_PASSWORD` env → **OS keyring**
(`agentbus:<id>`) → fail closed. So on secure hosts the password need not appear in
`.mcp.json` at all.

Ref: [Claude Code MCP docs — env expansion](https://code.claude.com/docs/en/mcp).
Native `envFile` support is [an open feature request](https://github.com/anthropics/claude-code/issues/28942), not yet available.

---

## 11. Cross-platform support

The MQTT/MCP core is portable Python. Only the setup/secret/service layer branches per OS,
handled by **one Python installer** (no parallel bash/PowerShell to drift).

| Concern | macOS | Linux (EC2) | Windows |
|---|---|---|---|
| MCP server + MQTT | Python `aiomqtt` | same | same |
| `.mcp.json` `${VAR}` | identical | identical | identical (`%USERPROFILE%\.claude.json`) |
| Secret storage | Keychain (via `keyring`) | SSM Parameter Store (SecureString) *or* `600` env file | Credential Manager (via `keyring`) |
| Dispatcher service | launchd plist | systemd unit | Task Scheduler (onstart) / Windows Service (`sc.exe`), run via `pythonw` |
| Installer | `uvx agentbus-mcp setup …` | same | same (native PowerShell; WSL behaves as Linux) |

**Unified secret handling** via Python `keyring`: macOS → Keychain, Windows → Credential
Locker, Linux desktop → Secret Service. **Headless EC2** has no D-Bus/Secret Service, so
the installer defaults there to **AWS SSM Parameter Store (SecureString)** fetched at boot
via the instance IAM role — no secret on disk. Fallback: `600`-perm env file loaded by the
systemd unit.

---

## 12. Deliverables (for the implementation plan)

1. **`agentbus-mcp` Python package**
   - MQTT client (persistent connection, buffered inbound queue, `msg_id` dedup).
   - MCP tool contract (§6).
   - Per-convo context persistence + rehydration (§7).
   - Password resolution: env → `keyring` → SSM → fail closed.
2. **Dispatcher daemon** (same package, `agentbus dispatch`) — presence + LWT,
   persistent-session `…/new` drain, cold-start `claude -p`.
3. **`agentbus setup` installer** — cross-platform: secret store, `.mcp.json` merge,
   service install (launchd/systemd/Task Scheduler), smoke-test.
4. **`provision-agent.sh`** (laptop-only, Bash) — EMQX authn user + authz ACL via REST;
   one-time all-users `agentbus/#` deny.
5. **Service templates** — launchd plist, systemd unit, Windows Task/Service definition.
6. **`.mcp.json` template** (§10).
7. **Guardrail skill** for worker sessions (untrusted-input posture).
8. **Orchestrator "run-the-loop" skill** — drives `discover → send → listen → check goal → repeat`.
9. **Docs** — onboard-a-new-host runbook, revoke-a-host runbook, kill-switch reference.

---

## 13. Onboarding a new host (target UX)

```
# on the laptop (admin plane):
./provision-agent.sh new-box            # mints EMQX cred + ACL, prints the password

# on the new host (any OS):
uvx agentbus-mcp setup --id new-box --broker mqtts://your-emqx:8883 --role worker
# → stores password in OS vault, writes .mcp.json, installs dispatcher, smoke-tests
```

Two commands. $0 new infra. Nothing inbound-exposed. The new agent appears in the
registry the moment its dispatcher connects.
