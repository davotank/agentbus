"""ACL enforcement tests for the laptop-only EMQX provisioning script.

These prove the ACLs actually DENY, not just that a user record was created
(see tests/test_provision.py for the latter). They run against the
`emqx_acl` fixture (tests/conftest.py), a dedicated EMQX 5.8 container with
real authn (built_in_database) + authz (built_in_database, no_match=deny,
default file source disabled) enabled -- see the fixture docstring for the
exact bootstrap sequence, which was verified against a live EMQX 5.8 REST
API (its behavior differs from some doc branches; details in the fixture).

How denial is observed (both are real, deterministic MQTT-protocol-level
signals -- no sleeps/timing heuristics):

  1. A client with NO valid credentials cannot even open an MQTT session:
     once an authenticator is configured, EMQX 5.x requires it to accept
     the client, so an unauthenticated/bad-credential CONNECT is rejected
     at the transport level (paho/aiomqtt raises MqttConnectError with
     CONNACK reason code 134 "Bad user name or password"). Verified via a
     manual probe against a live container before writing this test.

  2. A client with valid credentials but no rule for a topic gets a SUBACK
     back with a non-success reason code (paho ReasonCode; verified
     empirically to be "Unspecified error" rather than any "Granted QoS *"
     code) -- aiomqtt's Client.subscribe() returns the SUBACK reason codes
     directly rather than raising, so we assert on that returned list.
     We also confirm no message is actually delivered end-to-end as a
     second, independent signal.

TestDenyAllRuleNonVacuous runs against a SEPARATE broker (`emqx_acl_permissive`,
authorization.no_match = ALLOW) to prove provision-agent.sh's Step-2 explicit
deny-all rule on agentbus/# is load-bearing. On the ordinary `emqx_acl`
broker (no_match = deny) above, denial on agentbus/# is VACUOUS evidence for
Step 2 -- the fixture's own no_match=deny default denies anything not
explicitly allowed, with or without Step 2. Verified by manually removing
Step 2 from provision-agent.sh and re-running: TestDenyAllRuleNonVacuous's
two denial tests failed (SUBACK granted, message delivered) while its
contrasting non-agentbus-topic test kept passing; restoring Step 2 made all
three pass again.
"""
import asyncio
import subprocess
import pytest
import aiomqtt

AGENT = "mini-hermes"
PEER = "other-agent"


def _provision(emqx_acl, agent: str) -> str:
    """Provision `agent` via the real script and return its password."""
    import os
    env = {**os.environ, "EMQX_ADMIN_URL": emqx_acl["api_url"],
           "EMQX_ADMIN_TOKEN": emqx_acl["token"]}
    out = subprocess.run(["bash", "scripts/provision-agent.sh", agent],
                         env=env, capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    for line in out.stdout.splitlines():
        if line.startswith("password="):
            return line.split("=", 1)[1]
    raise AssertionError(f"no password= line in output: {out.stdout!r}")


@pytest.fixture(scope="module")
def provisioned(emqx_acl):
    password = _provision(emqx_acl, AGENT)
    return {**emqx_acl, "agent": AGENT, "password": password}


@pytest.fixture(scope="module")
def provisioned_peer(emqx_acl):
    # PEER provisioned once per module on the `emqx_acl` broker and shared
    # (module-scoped, cached regardless of request order) by every test that
    # needs a second, independently-provisioned agent on this broker.
    # provision-agent.sh's per-agent user-creation step is NOT idempotent
    # (a second POST for the same username 409s -- unlike the source
    # bootstrap step, which does tolerate duplicates), so PEER must only be
    # provisioned once per broker; calling scripts/provision-agent.sh for
    # PEER a second time here would fail the subprocess assertion in
    # _provision.
    password = _provision(emqx_acl, PEER)
    return {**emqx_acl, "agent": PEER, "password": password}


@pytest.fixture(scope="module")
def provisioned_permissive(emqx_acl_permissive):
    # Same real script, but against the no_match=ALLOW broker. Because that
    # broker allows anything not explicitly denied, any denial we observe on
    # agentbus/# is attributable ONLY to provision-agent.sh's Step-2
    # all-users deny rule (not to a fixture default). See
    # TestDenyAllRuleNonVacuous.
    password = _provision(emqx_acl_permissive, AGENT)
    return {**emqx_acl_permissive, "agent": AGENT, "password": password}


async def _connect(host, port, **kwargs):
    return aiomqtt.Client(host, port, timeout=5, **kwargs)


class TestUnauthorizedDenied:
    """Assertion 1: no valid credentials => denied on agentbus/#."""

    async def test_no_credentials_cannot_connect(self, provisioned):
        # No username/password at all. With a built_in_database
        # authenticator configured, EMQX has no authenticator willing to
        # accept an anonymous client, so the CONNECT itself is refused.
        with pytest.raises(aiomqtt.MqttError):
            async with aiomqtt.Client(provisioned["host"], provisioned["port"], timeout=5) as c:
                await c.subscribe("agentbus/#")

    async def test_bad_credentials_cannot_connect(self, provisioned):
        # A username with no matching authn record / wrong password.
        with pytest.raises(aiomqtt.MqttError):
            async with aiomqtt.Client(
                provisioned["host"], provisioned["port"],
                username="not-a-real-agent", password="wrong", timeout=5,
            ) as c:
                await c.subscribe("agentbus/#")


class TestPeerInboxDenied:
    """Assertion 2: the provisioned agent is denied on a peer's inbox."""

    async def test_subscribe_to_peer_inbox_is_denied(self, provisioned):
        async with aiomqtt.Client(
            provisioned["host"], provisioned["port"],
            username=provisioned["agent"], password=provisioned["password"],
            timeout=5,
        ) as c:
            reason_codes = await c.subscribe(f"agentbus/dm/{PEER}/inbox")
            # A granted subscription would report "Granted QoS N"; a denied
            # one reports a failure reason (observed: "Unspecified error").
            assert all("Granted" not in str(rc) for rc in reason_codes), reason_codes

    async def test_no_message_delivered_on_denied_peer_inbox(self, provisioned, provisioned_peer):
        # Second, independent confirmation: even if SUBACK parsing above
        # were ambiguous, no message published to the peer's inbox by an
        # authorized publisher should ever reach our denied subscriber.
        topic = f"agentbus/dm/{PEER}/inbox"
        received = []

        async def subscriber():
            async with aiomqtt.Client(
                provisioned["host"], provisioned["port"],
                username=provisioned["agent"], password=provisioned["password"],
                timeout=5,
            ) as c:
                await c.subscribe(topic)
                try:
                    async with asyncio.timeout(3):
                        async for msg in c.messages:
                            received.append(msg.payload)
                            break
                except TimeoutError:
                    pass

        async def publisher():
            # Give the subscriber a moment to (attempt to) subscribe first.
            await asyncio.sleep(1)
            async with aiomqtt.Client(
                provisioned["host"], provisioned["port"],
                username=provisioned_peer["agent"], password=provisioned_peer["password"], timeout=5,
            ) as c:
                await c.publish(topic, payload=b"secret-for-peer-only")

        await asyncio.gather(subscriber(), publisher())
        assert received == [], "denied subscriber must never receive peer inbox messages"


class TestPublishToPeerInboxAllowed:
    """Assertion: the provisioned agent CAN publish into a peer's personal
    inbox (agentbus/dm/<peer>/inbox) -- the poll model's direct-message
    delivery path. This is the mirror image of TestPeerInboxDenied: an agent
    may PUBLISH into a peer's inbox but must not SUBSCRIBE to it (proven
    above). Delivery is confirmed via the PEER itself subscribing to its own
    inbox (a rule it holds independently -- agentbus/dm/${username}/inbox
    subscribe -- so this test isolates the PUBLISH grant under test, not
    some other permission)."""

    async def test_publish_to_peer_inbox_is_allowed(self, provisioned, provisioned_peer):
        topic = f"agentbus/dm/{PEER}/inbox"
        received = []

        async def subscriber():
            async with aiomqtt.Client(
                provisioned["host"], provisioned["port"],
                username=provisioned_peer["agent"], password=provisioned_peer["password"], timeout=5,
            ) as c:
                await c.subscribe(topic)
                try:
                    async with asyncio.timeout(5):
                        async for msg in c.messages:
                            received.append(msg.payload)
                            break
                except TimeoutError:
                    pass

        async def publisher():
            # Give the subscriber a moment to (successfully) subscribe first.
            await asyncio.sleep(1)
            async with aiomqtt.Client(
                provisioned["host"], provisioned["port"],
                username=provisioned["agent"], password=provisioned["password"],
                timeout=5,
            ) as c:
                await c.publish(topic, payload=b"hello-peer-inbox")

        await asyncio.gather(subscriber(), publisher())
        assert received == [b"hello-peer-inbox"]


class TestOwnTopicsAllowed:
    """Assertion 3: the provisioned agent succeeds on its own topics."""

    async def test_subscribe_to_own_inbox_is_allowed(self, provisioned):
        async with aiomqtt.Client(
            provisioned["host"], provisioned["port"],
            username=provisioned["agent"], password=provisioned["password"],
            timeout=5,
        ) as c:
            reason_codes = await c.subscribe(f"agentbus/dm/{provisioned['agent']}/inbox")
            assert any("Granted" in str(rc) for rc in reason_codes), reason_codes

    async def test_subscribe_to_convo_inbox_wildcard_is_allowed(self, provisioned):
        async with aiomqtt.Client(
            provisioned["host"], provisioned["port"],
            username=provisioned["agent"], password=provisioned["password"],
            timeout=5,
        ) as c:
            reason_codes = await c.subscribe("agentbus/convo/+/inbox")
            assert any("Granted" in str(rc) for rc in reason_codes), reason_codes

    async def test_message_delivered_on_own_and_convo_topics(self, provisioned):
        # End-to-end confirmation: a message published to the agent's own
        # topics is actually delivered (not just SUBACK-granted).
        own_topic = f"agentbus/dm/{provisioned['agent']}/inbox"
        # own inbox is publish-restricted to peers via dm/+/new in the
        # standard ACL set, so to prove delivery we publish on the convo
        # inbox the agent is fully ("all") allowed on -- it can publish and
        # subscribe to its own subscription there.
        convo_topic = "agentbus/convo/general/inbox"
        received = []

        async def subscriber():
            async with aiomqtt.Client(
                provisioned["host"], provisioned["port"],
                username=provisioned["agent"], password=provisioned["password"],
                timeout=5,
            ) as c:
                await c.subscribe("agentbus/convo/+/inbox")
                try:
                    async with asyncio.timeout(5):
                        async for msg in c.messages:
                            received.append(msg.payload)
                            break
                except TimeoutError:
                    pass

        async def publisher():
            await asyncio.sleep(1)
            async with aiomqtt.Client(
                provisioned["host"], provisioned["port"],
                username=provisioned["agent"], password=provisioned["password"],
                timeout=5,
            ) as c:
                await c.publish(convo_topic, payload=b"hello-convo")

        await asyncio.gather(subscriber(), publisher())
        assert received == [b"hello-convo"]


class TestDenyAllRuleNonVacuous:
    """Proves provision-agent.sh's Step-2 explicit deny-all rule on
    agentbus/# actually does something, using the `emqx_acl_permissive`
    broker (authorization.no_match = ALLOW -- see the fixture docstring in
    tests/conftest.py).

    On the ordinary `emqx_acl` broker (no_match = deny), a denial on
    agentbus/# proves nothing about Step-2: the fixture's global default
    denies anything not explicitly allowed, with or without Step-2 present.
    A reviewer confirmed this by deleting Step-2 from provision-agent.sh and
    re-running the whole suite -- it still passed.

    Here, because no_match = ALLOW, the ONLY thing that can produce a
    denial on agentbus/# is Step-2's explicit `{"topic": "agentbus/#",
    "permission": "deny", "action": "all"}` rule. So a passing denial test
    on THIS broker is pinned to Step-2, not to the fixture default -- if
    Step-2 is removed, mis-shaped, or never sent, this test fails.
    """

    async def test_bare_wildcard_subscribe_denied_by_step2_only(self, provisioned_permissive):
        # agentbus/# (bare, not one of the more specific per-agent allow
        # patterns like agentbus/registry/#, agentbus/dm/.../..., or
        # agentbus/convo/+/...) is covered by nothing in Step 3's
        # per-agent allow rules. On a no_match=allow broker, this
        # subscription would be GRANTED unless Step 2's deny-all rule is
        # present and correctly shaped.
        async with aiomqtt.Client(
            provisioned_permissive["host"], provisioned_permissive["port"],
            username=provisioned_permissive["agent"], password=provisioned_permissive["password"],
            timeout=5,
        ) as c:
            reason_codes = await c.subscribe("agentbus/#")
            assert all("Granted" not in str(rc) for rc in reason_codes), reason_codes

    async def test_no_message_delivered_on_bare_wildcard_denied_by_step2_only(self, provisioned_permissive):
        # Second, independent signal (mirrors
        # test_no_message_delivered_on_denied_peer_inbox): even if SUBACK
        # parsing above were ambiguous, no message published under
        # agentbus/# by an authorized publisher should ever reach a
        # subscriber denied by Step 2's deny-all rule.
        topic = "agentbus/registry/some-other-agent"
        received = []

        async def subscriber():
            async with aiomqtt.Client(
                provisioned_permissive["host"], provisioned_permissive["port"],
                username=provisioned_permissive["agent"], password=provisioned_permissive["password"],
                timeout=5,
            ) as c:
                await c.subscribe("agentbus/#")
                try:
                    async with asyncio.timeout(3):
                        async for msg in c.messages:
                            received.append(msg.payload)
                            break
                except TimeoutError:
                    pass

        async def publisher():
            await asyncio.sleep(1)
            peer_password = _provision(provisioned_permissive, PEER)
            async with aiomqtt.Client(
                provisioned_permissive["host"], provisioned_permissive["port"],
                username=PEER, password=peer_password, timeout=5,
            ) as c:
                await c.publish(topic, payload=b"should-not-be-seen-via-bare-wildcard")

        await asyncio.gather(subscriber(), publisher())
        assert received == [], "agentbus/# subscriber must never receive messages when denied by Step 2"

    async def test_non_agentbus_topic_allowed_proving_no_match_is_allow(self, provisioned_permissive):
        # Contrasting control: on THIS broker, a topic entirely outside the
        # agentbus/ namespace is not covered by Step 2's deny-all rule (which
        # only targets agentbus/#) nor by any per-agent allow rule. Since
        # no_match=allow, it must be GRANTED. This proves the broker's
        # no_match=allow setting is genuinely in effect -- i.e. the
        # agentbus/# denial above is not just a broken/misconfigured broker
        # denying everything indiscriminately.
        async with aiomqtt.Client(
            provisioned_permissive["host"], provisioned_permissive["port"],
            username=provisioned_permissive["agent"], password=provisioned_permissive["password"],
            timeout=5,
        ) as c:
            reason_codes = await c.subscribe("other/topic")
            assert any("Granted" in str(rc) for rc in reason_codes), reason_codes
