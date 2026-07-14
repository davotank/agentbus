from __future__ import annotations

from agentbus.installer.skills import SKILL_NAMES, install_skills


def _make_fake_source(tmp_path):
    src = tmp_path / "fake_skills"
    for name in SKILL_NAMES:
        skill_dir = src / name
        skill_dir.mkdir(parents=True)
        (skill_dir / "SKILL.md").write_text(f"---\nname: {name}\n---\n# {name}\n")
    return src


def test_install_skills_copies_both_skills(tmp_path):
    source = _make_fake_source(tmp_path)
    dest = tmp_path / "dest"

    installed = install_skills(dest=dest, source=source)

    assert sorted(installed) == sorted(SKILL_NAMES)
    for name in SKILL_NAMES:
        assert (dest / name / "SKILL.md").is_file()


def test_install_skills_dry_run_copies_nothing_but_returns_names(tmp_path):
    source = _make_fake_source(tmp_path)
    dest = tmp_path / "dest"

    installed = install_skills(dest=dest, source=source, dry_run=True)

    assert sorted(installed) == sorted(SKILL_NAMES)
    assert not dest.exists()


def test_install_skills_is_idempotent(tmp_path):
    source = _make_fake_source(tmp_path)
    dest = tmp_path / "dest"

    first = install_skills(dest=dest, source=source)
    second = install_skills(dest=dest, source=source)

    assert sorted(first) == sorted(second) == sorted(SKILL_NAMES)
    for name in SKILL_NAMES:
        assert (dest / name / "SKILL.md").is_file()


def test_default_source_resolves_to_repo_skills_dir(tmp_path):
    # No explicit source: should fall back to this repo's top-level skills/
    # directory (editable/dev-install layout) and find both skills.
    dest = tmp_path / "dest"

    installed = install_skills(dest=dest, dry_run=True)

    assert sorted(installed) == sorted(SKILL_NAMES)
