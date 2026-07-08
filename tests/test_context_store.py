from agentbus.context_store import ContextStore


def test_append_load_render(tmp_path):
    cs = ContextStore(tmp_path)
    assert cs.exists("c1") is False
    cs.append("c1", "orchestrator", "do X")
    cs.append("c1", "worker", "did X, result R")
    assert cs.exists("c1") is True
    turns = cs.load("c1")
    assert [t["role"] for t in turns] == ["orchestrator", "worker"]
    text = cs.render("c1")
    assert "do X" in text and "result R" in text


def test_append_only_jsonl_format(tmp_path):
    """Verify that append() appends to a JSONL file, not rewriting."""
    cs = ContextStore(tmp_path)
    cs.append("c1", "orchestrator", "first")
    cs.append("c1", "orchestrator", "second")

    # Read raw file and verify it has exactly 2 non-empty lines
    jsonl_file = tmp_path / "c1.jsonl"
    assert jsonl_file.exists()
    lines = [line for line in jsonl_file.read_text().splitlines() if line.strip()]
    assert len(lines) == 2
