from agentbus.env_file import load_env_file


def test_loads_keys_and_respects_existing(tmp_path):
    f = tmp_path / "agent.env"
    f.write_text(
        "# a comment\n"
        "\n"
        "AGENTBUS_BROKER=mqtts://h:8883\n"
        'AGENTBUS_ID="mini-hermes"\n'
        "export AGENTBUS_USERNAME='mini-hermes'\n"
        "AGENTBUS_PASSWORD=already-set-in-env\n"
    )
    environ = {"AGENTBUS_PASSWORD": "real-from-env"}
    applied = load_env_file(f, environ=environ)

    assert environ["AGENTBUS_BROKER"] == "mqtts://h:8883"
    assert environ["AGENTBUS_ID"] == "mini-hermes"  # quotes stripped
    assert environ["AGENTBUS_USERNAME"] == "mini-hermes"  # export + quotes
    # existing env var WINS (override=False) — file value ignored
    assert environ["AGENTBUS_PASSWORD"] == "real-from-env"
    assert "AGENTBUS_PASSWORD" not in applied


def test_missing_file_is_noop(tmp_path):
    environ = {}
    assert load_env_file(tmp_path / "nope.env", environ=environ) == {}
    assert environ == {}


def test_override_true_replaces(tmp_path):
    f = tmp_path / "agent.env"
    f.write_text("AGENTBUS_ID=from-file\n")
    environ = {"AGENTBUS_ID": "from-env"}
    load_env_file(f, override=True, environ=environ)
    assert environ["AGENTBUS_ID"] == "from-file"
