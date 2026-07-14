import pytest
from agentbus.dispatcher import _resolve_claude_bin


def test_explicit_bin_used(monkeypatch, tmp_path):
    fake = tmp_path / "claude.exe"
    fake.write_text("x")
    monkeypatch.setenv("AGENTBUS_CLAUDE_BIN", str(fake))
    assert _resolve_claude_bin() == str(fake)


def test_explicit_missing_raises(monkeypatch, tmp_path):
    monkeypatch.setenv("AGENTBUS_CLAUDE_BIN", str(tmp_path / "nope.exe"))
    with pytest.raises(RuntimeError):
        _resolve_claude_bin()


def test_falls_back_to_which(monkeypatch):
    monkeypatch.delenv("AGENTBUS_CLAUDE_BIN", raising=False)
    monkeypatch.setattr("agentbus.dispatcher.shutil.which", lambda n: "/usr/bin/claude")
    assert _resolve_claude_bin() == "/usr/bin/claude"


def test_not_found_raises(monkeypatch):
    monkeypatch.delenv("AGENTBUS_CLAUDE_BIN", raising=False)
    monkeypatch.setattr("agentbus.dispatcher.shutil.which", lambda n: None)
    with pytest.raises(RuntimeError):
        _resolve_claude_bin()
