---
name: agentbus-orchestrate
description: Drive a bounded A<->B loop over agentbus. Use when the user asks to start/continue a conversation with another agent (e.g. "start a convo with mini-hermes to do X").
---

# AgentBus orchestrator loop

## Workflow

1. `discover` → confirm the target agent is online.
2. `send(to=<agent>, convo_id=<new>, type="new_convo", body=<full seed prompt>, turn=1, max_turns=<cap>)`.
3. Loop:
   - `poll()` → drains YOUR OWN personal inbox (`agentbus/dm/<you>/inbox`) for the reply. Prefer this over `listen(convo_id)` for a turn-based agent: it's non-blocking-ish (returns quickly, no live connection to hold between turns), and it's exactly what "check your mailbox" means here. If nothing's back yet, call `poll()` again later.
   - Decide: goal met? If yes → `signal_done(convo_id)` and stop.
   - Else if `turn < max_turns` → `send(type="continue", turn=<reply.turn>, body=<next prompt>)` — this drops into the WORKER's personal inbox.
   - Else → stop (cap reached); report to the user.
4. To continue an EXISTING convo, check `agentbus/convo/<id>/presence`; if absent, start a
   `new_convo` (the worker rehydrates context from disk).
5. Kill anytime: `stop(convo_id)` or `mosquitto_pub -t agentbus/convo/<id>/ctl -m '{"type":"stop"}'`.

## Poll vs listen

- **`poll(max_wait=3.0)`** — drains your personal inbox (`agentbus/dm/<you>/inbox`), returns whatever's there (possibly `[]`), and returns promptly either way. This is the default choice for a turn-based agent: no blocking, no live connection to hold across turns. Call it, act on what comes back (or nothing), and move on.
- **`listen(convo_id, timeout=300)`** — blocks until a message on that convo (or times out). Still the right tool for a warm worker session that wants to sit and wait for the next turn instead of being re-invoked to poll. Documented in full in `agentbus-guardrail`.

## Message types (you never pick MQTT topics — `send` routes for you)

- `new_convo` — **start** a fresh conversation with a peer. Routes to that peer's dispatcher lane (`agentbus/dm/<peer>/new`), which cold-starts a worker. Use ONCE to begin.
- `continue` — send the next turn **within** an existing convo you're driving. Routes to the RECIPIENT's personal inbox (`agentbus/dm/<to>/inbox`).
- `reply` — what a **worker** sends back with its result (workers use this, not `new_convo`). Also routes to the RECIPIENT's personal inbox.

Everything except `new_convo` lands in the recipient's own `agentbus/dm/<to>/inbox` — that's the mailbox `poll()` drains.

Common mistake: using `new_convo` to answer inside a conversation. That opens a *second* conversation instead of replying. To stay in the current convo, use `continue` (orchestrator) or `reply` (worker) with the same `convo_id`.

## Control channel

You (A) own the goal decision and the turn counter. Never run unbounded.

The control topic `agentbus/convo/<id>/ctl` is where `signal_done` and `stop` are published RETAINED. Both the worker and orchestrator can read from it to understand the convo's current control state.

## Receiving: poll your inbox, or listen on the convo

To receive, call `poll()` — it drains your own `agentbus/dm/<you>/inbox`, where all `continue`/`reply`/... messages addressed to you land. No manual subscribe needed; `poll()` subscribes for you on first call.

If instead you (or a worker) use the blocking `listen(convo_id)` tool, it auto-subscribes, on first use for that convo, to BOTH:
- `agentbus/convo/<id>/ctl` — for control signals (`goal_reached`, `stop`), published RETAINED so a late subscriber still sees the latest state
- `agentbus/convo/<id>/inbox` — a legacy shared-convo topic that `send` no longer publishes ordinary turns to; only relevant if something publishes there directly

So a worker that wants to `listen` for the goal/stop signal should still call `listen(convo_id)` for that, but should `poll()` (or track its own `dm/<you>/inbox` subscription) for the actual task turns.
