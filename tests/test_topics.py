from agentbus import topics as t


def test_topic_builders():
    assert t.registry("mini-hermes") == "agentbus/registry/mini-hermes"
    assert t.registry_wildcard() == "agentbus/registry/+"
    assert t.new_lane("mini-hermes") == "agentbus/dm/mini-hermes/new"
    assert t.dm_inbox("laptop-orch") == "agentbus/dm/laptop-orch/inbox"
    assert t.convo_inbox("c1") == "agentbus/convo/c1/inbox"
    assert t.convo_presence("c1") == "agentbus/convo/c1/presence"
    assert t.convo_ctl("c1") == "agentbus/convo/c1/ctl"
