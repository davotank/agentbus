from __future__ import annotations

import importlib.resources
import pathlib
import shutil

SKILL_NAMES = ["agentbus-orchestrate", "agentbus-guardrail"]


def _resolve_source() -> pathlib.Path | None:
    """Find the directory containing the agentbus-* skill folders.

    Tries the bundled copy shipped inside the installed wheel first
    (`agentbus/_bundled_skills/`, see [tool.hatch.build.targets.wheel.force-include]
    in pyproject.toml), then falls back to the repo's top-level `skills/`
    directory for editable/dev installs. Returns None if neither is found.
    """
    try:
        bundled = importlib.resources.files("agentbus").joinpath("_bundled_skills")
        if bundled.is_dir():
            for name in SKILL_NAMES:
                if bundled.joinpath(name, "SKILL.md").is_file():
                    return pathlib.Path(str(bundled))
    except (ModuleNotFoundError, FileNotFoundError):
        pass

    # installer/skills.py -> installer -> agentbus -> src -> repo root
    repo_skills = pathlib.Path(__file__).resolve().parents[3] / "skills"
    if repo_skills.is_dir():
        for name in SKILL_NAMES:
            if (repo_skills / name / "SKILL.md").is_file():
                return repo_skills

    return None


def install_skills(
    dest: pathlib.Path,
    source: pathlib.Path | None = None,
    dry_run: bool = False,
) -> list[str]:
    """Install the agentbus skills into `dest` (e.g. ~/.claude/skills).

    Copies each skill directory whose `SKILL.md` exists under `source`
    (or the resolved default source) to `<dest>/<name>`, overwriting any
    existing target for idempotent re-installs. Returns the names of the
    skills that were (or, in dry-run mode, would be) installed.
    """
    src_dir = source if source is not None else _resolve_source()
    if src_dir is None:
        return []

    installed: list[str] = []
    for name in SKILL_NAMES:
        skill_md = src_dir / name / "SKILL.md"
        if not skill_md.is_file():
            continue
        if not dry_run:
            target = dest / name
            if target.exists():
                shutil.rmtree(target)
            dest.mkdir(parents=True, exist_ok=True)
            shutil.copytree(src_dir / name, target)
        installed.append(name)

    return installed
