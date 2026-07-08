ROOT = "agentbus"


def registry(agent_id: str) -> str:
    return f"{ROOT}/registry/{agent_id}"


def registry_wildcard() -> str:
    return f"{ROOT}/registry/+"


def new_lane(agent_id: str) -> str:
    return f"{ROOT}/dm/{agent_id}/new"


def dm_inbox(agent_id: str) -> str:
    return f"{ROOT}/dm/{agent_id}/inbox"


def convo_inbox(convo_id: str) -> str:
    return f"{ROOT}/convo/{convo_id}/inbox"


def convo_presence(convo_id: str) -> str:
    return f"{ROOT}/convo/{convo_id}/presence"


def convo_ctl(convo_id: str) -> str:
    return f"{ROOT}/convo/{convo_id}/ctl"
