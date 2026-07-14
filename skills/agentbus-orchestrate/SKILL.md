---
name: agentbus-orchestrate
description: Drive a bounded A<->B loop over agentbus. Use when the user asks to start/continue a conversation with another agent (e.g. "start a convo with mini-hermes to do X").
---

# AgentBus orchestrator loop

## Workflow

1. `discover` → confirm the target agent is online.
2. `send(to=<agent>, convo_id=<new>, type="new_convo", body=<full seed prompt>, turn=1, max_turns=<cap>)`.
3. Loop:
   - `listen(convo_id)` → read the reply.
   - Decide: goal met? If yes → `signal_done(convo_id)` and stop.
   - Else if `turn < max_turns` → `send(type="continue", turn=<reply.turn>, body=<next prompt>)`.
   - Else → stop (cap reached); report to the user.
4. To continue an EXISTING convo, check `agentbus/convo/<id>/presence`; if absent, start a
   `new_convo` (the worker rehydrates context from disk).
5. Kill anytime: `stop(convo_id)` or `mosquitto_pub -t agentbus/convo/<id>/ctl -m '{"type":"stop"}'`.

## Message types (you never pick MQTT topics — `send` routes for you)

- `new_convo` — **start** a fresh conversation with a peer. Goes to that peer's dispatcher, which cold-starts a worker. Use ONCE to begin.
- `continue` — send the next turn **within** an existing convo you're driving.
- `reply` — what a **worker** sends back with its result (workers use this, not `new_convo`).

Common mistake: using `new_convo` to answer inside a conversation. That opens a *second* conversation instead of replying. To stay in the current convo, use `continue` (orchestrator) or `reply` (worker) with the same `convo_id`.

## Control channel

You (A) own the goal decision and the turn counter. Never run unbounded.

The control topic `agentbus/convo/<id>/ctl` is where `signal_done` and `stop` are published RETAINED. Both the worker and orchestrator can read from it to understand the convo's current control state.

## Worker subscription requirement (critical)

Calling the `listen(convo_id)` tool now auto-subscribes, on first use for that convo, to BOTH:
- `agentbus/convo/<id>/inbox` — for task messages (`new_convo`, `continue`)
- `agentbus/convo/<id>/ctl` — for control signals (`goal_reached`, `stop`)

So the worker just loops on `listen(convo_id)` — no manual subscribe needed.

Signals are published RETAINED to the ctl topic so a late subscriber still sees the latest control state (retained delivery still applies regardless of when the subscribe happens).
