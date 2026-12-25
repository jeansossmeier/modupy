"""The Agent Skill `modulith skill install` copies out of the package.

The skill is the ``modulith/skill`` directory: a ``SKILL.md`` and the reference
files it links to, in the format Claude Code, Codex and other coding agents
read. Each agent looks for a skill as a directory inside a skills directory, so
installing is copying that directory to ``<skills directory>/modupy``.
"""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Iterable, Iterator
from importlib.resources import as_file, files
from pathlib import Path
from typing import NamedTuple

from ._starter import all_or_nothing

# The directory the skill is installed as, and the `name` its SKILL.md declares.
NAME = "modupy"

# Files an earlier release shipped and this one does not. An update removes
# them; any other file it finds is the user's own, and stays.
_RETIRED: frozenset[str] = frozenset()


def _declared_name(skill_md: Path) -> str | None:
    """The ``name`` in a SKILL.md's front matter, or None when it has none to read."""
    try:
        lines = skill_md.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    if not lines or lines[0].strip() != "---":
        return None
    for line in lines[1:]:
        if line.strip() == "---":
            break
        key, _, value = line.partition(":")
        if key == "name":
            return value.strip().strip("'\"")
    return None


def _is_installed(target: Path) -> bool:
    """Whether ``target`` holds an earlier install of the skill.

    Raises ``FileExistsError`` for anything else at that path, a symlink
    included: only a real directory whose SKILL.md names this skill is ours to
    replace. It also raises when a file or a dangling symlink stands where a
    directory above a new install has to be.
    """
    if not target.is_symlink() and not target.exists():
        parent = target.parent
        while not parent.is_dir():
            if parent.is_symlink() or parent.exists():
                raise FileExistsError(f"{parent} is not a directory, so {target} cannot be written")
            parent = parent.parent
        return False
    skill_md = target / "SKILL.md"
    if (
        target.is_symlink()
        or not target.is_dir()
        or skill_md.is_symlink()
        or _declared_name(skill_md) != NAME
    ):
        raise FileExistsError(
            f"{target} exists and is not the {NAME} skill; move it away or pass another --dir"
        )
    return True


class Installed(NamedTuple):
    path: Path
    updated: bool
    kept: list[str]  # the user's own files in it, relative to ``path``


def _update(target: Path, shipped: dict[str, bytes]) -> list[str]:
    """Replace the install at ``target``, and return the files in it that are not ours.

    The new directory is complete, the user's files included, before it takes
    the place of the old one, so a failure leaves the old one as it was.
    """
    kept = sorted(
        path.relative_to(target).as_posix()
        for path in target.rglob("*")
        if path.is_symlink() or not path.is_dir()
    )
    kept = [rel for rel in kept if rel not in shipped and rel not in _RETIRED]
    with tempfile.TemporaryDirectory(prefix=f".{NAME}-", dir=target.parent) as scratch:
        new, old = Path(scratch, "new"), Path(scratch, "old")
        with all_or_nothing() as create:
            for rel, content in shipped.items():
                create(new / rel, content)
        for rel in kept:
            if (new / rel).exists():
                raise FileExistsError(
                    f"{target / rel} is not part of the {NAME} skill and is in its way; move it away"
                )
            (new / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(target / rel, new / rel, follow_symlinks=False)
        try:
            target.rename(old)
            new.rename(target)
        except BaseException:
            if old.exists() and not target.exists():
                old.rename(target)
            raise
    return kept


def install_skill(skills_dirs: Iterable[Path], source: Path | None = None) -> Iterator[Installed]:
    """Copy the skill into ``<skills_dir>/modupy`` for each skills directory.

    ``source`` defaults to the packaged skill. Yields each directory once it is
    written, and whether it replaced an earlier install: files that version
    shipped are replaced or removed, and the user's own stay. Every target is
    checked before the first write: one that is not ours raises
    ``FileExistsError`` and nothing is touched anywhere. A failed write raises
    ``OSError`` and leaves that directory as it was.
    """
    if source is None:
        with as_file(files("modulith") / "skill") as packaged:
            yield from install_skill(skills_dirs, packaged)
        return
    if _declared_name(source / "SKILL.md") != NAME:
        raise FileNotFoundError(f"no {NAME} skill at {source}; reinstall modupy")
    shipped = {
        path.relative_to(source).as_posix(): path.read_bytes()
        for path in sorted(source.rglob("*"))
        if path.is_file()
    }
    targets = [Path(skills_dir) / NAME for skills_dir in skills_dirs]
    for target in targets:
        _is_installed(target)
    for target in targets:
        # Checked again here: two skills directories can be one, through a symlink.
        if _is_installed(target):
            yield Installed(target, True, _update(target, shipped))
            continue
        with all_or_nothing() as create:
            for rel, content in shipped.items():
                create(target / rel, content)
        yield Installed(target, False, [])
