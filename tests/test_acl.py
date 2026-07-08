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

    async def test_no_message_delivered_on_denied_peer_inbox(self, provisioned):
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
            peer_password = _provision(provisioned, PEER)
            async with aiomqtt.Client(
                provisioned["host"], provisioned["port"],
                username=PEER, password=peer_password, timeout=5,
            ) as c:
                await c.publish(topic, payload=b"secret-for-peer-only")

        await asyncio.gather(subscriber(), publisher())
        assert received == [], "denied subscriber must never receive peer inbox messages"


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
