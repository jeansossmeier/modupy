"""Security tests for private broker state paths."""

from __future__ import annotations

import importlib
import os
import re
import stat
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from modulith import ConfigurationError
from modulith.adapters import _state_path
from modulith.adapters._state_path import resolve_state_directory, resolve_state_file


def test_default_state_directory_is_absolute_namespaced_and_private(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state_home = tmp_path / "xdg-state"
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))
    monkeypatch.setattr(
        Path,
        "home",
        classmethod(lambda cls: (_ for _ in ()).throw(AssertionError("home must not be read"))),
    )

    state_dir = resolve_state_directory("acme.orders")

    assert state_dir.parent == state_home / "modulith"
    assert state_dir.name.startswith("acme.orders-")
    assert len(state_dir.name.rsplit("-", 1)[1]) == 12
    assert state_dir.is_absolute()
    assert state_dir.is_dir()
    if os.name == "posix":
        assert stat.S_IMODE(state_dir.stat().st_mode) == 0o700


def test_default_namespace_distinguishes_same_named_project_roots(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state_home = tmp_path / "state-home"
    first_project = tmp_path / "first" / "service"
    second_project = tmp_path / "second" / "service"
    first_project.mkdir(parents=True)
    second_project.mkdir(parents=True)
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))

    monkeypatch.chdir(first_project)
    first = resolve_state_directory(None)
    monkeypatch.chdir(second_project)
    second = resolve_state_directory(None)

    assert first.name.startswith("service-")
    assert second.name.startswith("service-")
    assert first != second


def test_explicit_package_namespace_distinguishes_same_named_import_roots(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state_home = tmp_path / "state-home"
    first_root = tmp_path / "first"
    second_root = tmp_path / "second"
    for root in (first_root, second_root):
        package = root / "collision_pkg"
        package.mkdir(parents=True)
        (package / "__init__.py").write_text("", encoding="utf-8")
    original_path = list(sys.path)
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))

    monkeypatch.setattr(sys, "path", [str(first_root), *original_path])
    importlib.invalidate_caches()
    first = resolve_state_directory("collision_pkg")
    monkeypatch.setattr(sys, "path", [str(second_root), *original_path])
    importlib.invalidate_caches()
    second = resolve_state_directory("collision_pkg")

    assert first.name.startswith("collision_pkg-")
    assert second.name.startswith("collision_pkg-")
    assert first != second


def test_explicit_package_namespace_is_stable_across_process_hash_seeds(
    tmp_path: Path,
) -> None:
    import_root = tmp_path / "imports"
    package = import_root / "stable_pkg"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    script = "from modulith.adapters._state_path import _namespace; print(_namespace('stable_pkg'))"
    base_env = {**os.environ, "PYTHONPATH": str(import_root)}

    names = {
        subprocess.check_output(
            [sys.executable, "-c", script],
            cwd=tmp_path,
            env={**base_env, "PYTHONHASHSEED": seed},
            text=True,
        ).strip()
        for seed in ("1", "987654")
    }

    assert len(names) == 1
    assert re.fullmatch(r"stable_pkg-[0-9a-f]{12}", names.pop())


def test_dotted_package_namespace_does_not_import_parent_package(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import_root = tmp_path / "imports"
    package = import_root / "bootstrap_side_effect_pkg"
    child = package / "child"
    child.mkdir(parents=True)
    marker = tmp_path / "imported-parent"
    (package / "__init__.py").write_text(
        "from pathlib import Path\n"
        f"Path({str(marker)!r}).write_text('imported', encoding='utf-8')\n",
        encoding="utf-8",
    )
    (child / "__init__.py").write_text("", encoding="utf-8")
    monkeypatch.syspath_prepend(str(import_root))
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state-home"))
    importlib.invalidate_caches()

    resolve_state_directory("bootstrap_side_effect_pkg.child")

    assert not marker.exists()


@pytest.mark.skipif(os.name != "posix", reason="private directory modes are POSIX-only")
def test_existing_state_directory_must_already_be_private(tmp_path: Path) -> None:
    shared = tmp_path / "shared"
    shared.mkdir(mode=0o755)

    with pytest.raises(ConfigurationError, match="private permissions"):
        resolve_state_directory("acme.orders", state_dir=shared)

    assert stat.S_IMODE(shared.stat().st_mode) == 0o755


@pytest.mark.skipif(os.name != "posix", reason="private directory modes are POSIX-only")
def test_only_new_directories_are_chmodded(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    shared = tmp_path / "shared"
    shared.mkdir(mode=0o755)
    state_dir = shared / "new-parent" / "private-state"
    chmod_paths: list[Path] = []
    original_chmod = Path.chmod

    def record_chmod(path: Path, mode: int) -> None:
        chmod_paths.append(path)
        original_chmod(path, mode)

    monkeypatch.setattr(Path, "chmod", record_chmod)

    assert resolve_state_directory("acme.orders", state_dir=state_dir) == state_dir
    assert chmod_paths == [shared / "new-parent", state_dir]
    assert stat.S_IMODE(shared.stat().st_mode) == 0o755
    assert stat.S_IMODE((shared / "new-parent").stat().st_mode) == 0o700
    assert stat.S_IMODE(state_dir.stat().st_mode) == 0o700


def test_state_file_is_created_as_private_regular_file(tmp_path: Path) -> None:
    state_dir = tmp_path / "private-state"

    path = resolve_state_file(
        "acme.orders",
        filename="broker.db",
        state_dir=state_dir,
        label="broker database",
    )

    assert path == state_dir / "broker.db"
    assert path.is_file()
    if os.name == "posix":
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert stat.S_IMODE(state_dir.stat().st_mode) == 0o700


def test_existing_state_file_is_reopened_without_replacing_contents(tmp_path: Path) -> None:
    state_dir = tmp_path / "private-state"
    first = resolve_state_file("acme.orders", filename="broker.db", state_dir=state_dir)
    first.write_bytes(b"durable state")

    second = resolve_state_file("acme.orders", filename="broker.db", state_dir=state_dir)

    assert second == first
    assert second.read_bytes() == b"durable state"


def test_missing_state_file_can_be_resolved_without_creation(tmp_path: Path) -> None:
    path = resolve_state_file(
        "acme.orders",
        filename="broker.db",
        state_dir=tmp_path / "private-state",
        create=False,
    )

    assert not path.exists()


def test_relative_explicit_file_path_stays_inside_state_directory(tmp_path: Path) -> None:
    state_dir = tmp_path / "private-state"

    path = resolve_state_file(
        "acme.orders",
        filename="default.db",
        state_dir=state_dir,
        path="custom.db",
    )

    assert path == state_dir / "custom.db"


def test_absolute_explicit_file_path_is_used_directly(tmp_path: Path) -> None:
    absolute_path = tmp_path / "outside-state-dir" / "broker.db"

    path = resolve_state_file(
        "acme.orders",
        filename="default.db",
        state_dir=tmp_path / "private-state",
        path=absolute_path,
    )

    assert path == absolute_path
    assert path.is_file()


def test_relative_explicit_file_path_cannot_escape_state_directory(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="outside"):
        resolve_state_file(
            "acme.orders",
            filename="default.db",
            state_dir=tmp_path / "private-state",
            path="../outside.db",
        )


def test_state_file_rejects_a_final_symlink_without_touching_target(tmp_path: Path) -> None:
    state_dir = tmp_path / "private-state"
    state_dir.mkdir(mode=0o700)
    target = tmp_path / "target"
    target.write_text("unchanged", encoding="utf-8")
    (state_dir / "broker.db").symlink_to(target)

    with pytest.raises(ConfigurationError, match="symlink"):
        resolve_state_file(
            "acme.orders",
            filename="broker.db",
            state_dir=state_dir,
            label="broker database",
        )

    assert target.read_text(encoding="utf-8") == "unchanged"


@pytest.mark.skipif(
    not hasattr(os.stat(__file__), "st_nlink") or not hasattr(os, "link"),
    reason="filesystem does not expose reliable hard-link counts",
)
def test_state_file_rejects_hardlinks(tmp_path: Path) -> None:
    state_dir = tmp_path / "private-state"
    state_dir.mkdir(mode=0o700)
    original = tmp_path / "original"
    original.write_bytes(b"state")
    os.link(original, state_dir / "broker.db")

    with pytest.raises(ConfigurationError, match="hard link"):
        resolve_state_file(
            "acme.orders",
            filename="broker.db",
            state_dir=state_dir,
            label="broker database",
        )


@pytest.mark.skipif(
    not hasattr(os.stat(__file__), "st_nlink") or not hasattr(os, "link"),
    reason="filesystem does not expose reliable hard-link counts",
)
def test_state_file_waits_for_the_second_name_of_one_being_created(tmp_path: Path) -> None:
    """A worker creating the SHM hint file links it into place and then drops
    the temporary name; one starting in between must not refuse to start."""
    state_dir = tmp_path / "state"
    state_dir.mkdir(mode=0o700)
    temporary = state_dir / ".hints.tmp"
    temporary.write_bytes(b"ring")
    os.link(temporary, state_dir / "hints")

    creator = threading.Timer(0.1, temporary.unlink)
    creator.start()
    try:
        path = resolve_state_file("demo", filename="hints", state_dir=state_dir)
    finally:
        creator.join()

    assert path.read_bytes() == b"ring"


@pytest.mark.skipif(os.name != "posix", reason="FIFO creation is POSIX-only")
def test_state_file_rejects_nonregular_files(tmp_path: Path) -> None:
    state_dir = tmp_path / "private-state"
    state_dir.mkdir(mode=0o700)
    os.mkfifo(state_dir / "broker.db")

    with pytest.raises(ConfigurationError, match="regular file"):
        resolve_state_file(
            "acme.orders",
            filename="broker.db",
            state_dir=state_dir,
            label="broker database",
        )


def test_state_file_rejects_a_directory_at_the_final_path(tmp_path: Path) -> None:
    state_dir = tmp_path / "private-state"
    state_dir.mkdir(mode=0o700)
    (state_dir / "broker.db").mkdir()

    with pytest.raises(ConfigurationError, match="regular file"):
        resolve_state_file(
            "acme.orders",
            filename="broker.db",
            state_dir=state_dir,
            label="broker database",
        )


def test_directory_creation_failure_is_translated(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state_dir = tmp_path / "private-state"
    original_mkdir = Path.mkdir

    def deny_private_mkdir(
        path: Path,
        mode: int = 0o777,
        parents: bool = False,
        exist_ok: bool = False,
    ) -> None:
        if path == state_dir:
            raise PermissionError("permission denied")
        original_mkdir(path, mode=mode, parents=parents, exist_ok=exist_ok)

    monkeypatch.setattr(Path, "mkdir", deny_private_mkdir)

    with pytest.raises(ConfigurationError, match="could not create private broker state"):
        resolve_state_directory("acme.orders", state_dir=state_dir)


@pytest.mark.skipif(os.name != "posix", reason="private chmod is a POSIX contract")
def test_directory_permission_failure_is_translated(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state_dir = tmp_path / "private-state"
    original_chmod = Path.chmod

    def deny_private_chmod(path: Path, mode: int) -> None:
        if path == state_dir:
            raise PermissionError("permission denied")
        original_chmod(path, mode)

    monkeypatch.setattr(Path, "chmod", deny_private_chmod)

    with pytest.raises(ConfigurationError, match="could not set private permissions"):
        resolve_state_directory("acme.orders", state_dir=state_dir)


@pytest.mark.skipif(os.name != "posix", reason="descriptor-relative opens are POSIX-only")
@pytest.mark.parametrize("changed_kind", ["directory", "file"])
def test_state_file_rejects_path_races(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    changed_kind: str,
) -> None:
    state_dir = tmp_path / "private-state"
    original_fstat = os.fstat

    def changed_fstat(fd: int):
        info = original_fstat(fd)
        is_selected_kind = (changed_kind == "directory" and stat.S_ISDIR(info.st_mode)) or (
            changed_kind == "file" and stat.S_ISREG(info.st_mode)
        )
        if is_selected_kind:
            # A whole stat result: pytest's own capture reads st_size through os.fstat too.
            fields = list(info)
            fields[stat.ST_INO] = info.st_ino + 1
            return os.stat_result(fields)
        return info

    monkeypatch.setattr(os, "fstat", changed_fstat)

    with pytest.raises(ConfigurationError, match="changed while it was being checked"):
        resolve_state_file("acme.orders", filename="broker.db", state_dir=state_dir)


def test_state_file_open_failure_is_translated(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state_dir = tmp_path / "private-state"
    state_dir.mkdir(mode=0o700)
    original_open = os.open

    def deny_file_open(path, *args, **kwargs):
        if Path(path).name == "broker.db":
            raise PermissionError("permission denied")
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(os, "open", deny_file_open)

    with pytest.raises(ConfigurationError, match="could not secure broker state file"):
        resolve_state_file("acme.orders", filename="broker.db", state_dir=state_dir)


@pytest.mark.skipif(os.name != "posix", reason="private fchmod is a POSIX contract")
def test_state_file_permission_failure_is_translated(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state_dir = tmp_path / "private-state"
    state_dir.mkdir(mode=0o700)

    def deny_fchmod(fd: int, mode: int) -> None:
        raise PermissionError("permission denied")

    monkeypatch.setattr(os, "fchmod", deny_fchmod)

    with pytest.raises(ConfigurationError, match="could not secure broker state file"):
        resolve_state_file("acme.orders", filename="broker.db", state_dir=state_dir)


def test_empty_xdg_state_home_falls_back_to_local_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setenv("XDG_STATE_HOME", "")
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))

    state_dir = resolve_state_directory("acme")

    assert state_dir.parent == tmp_path / ".local" / "state" / "modulith"
    assert state_dir.name.startswith("acme-")


def test_macos_default_state_home_uses_application_support(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))

    assert _state_path._default_state_home() == tmp_path / "Library" / "Application Support"


def test_windows_default_state_home_prefers_local_app_data(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    local_app_data = tmp_path / "LocalAppData"
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setenv("LOCALAPPDATA", str(local_app_data))
    monkeypatch.setattr(
        Path,
        "home",
        classmethod(lambda cls: (_ for _ in ()).throw(AssertionError("home must not be read"))),
    )

    assert _state_path._default_state_home() == local_app_data


def test_windows_default_state_home_falls_back_below_user_home(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("LOCALAPPDATA", raising=False)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))

    assert _state_path._default_state_home() == tmp_path / "AppData" / "Local"


@pytest.mark.skipif(os.name != "posix", reason="POSIX ACLs")
def test_an_ancestor_another_user_may_write_through_an_acl_is_rejected(tmp_path: Path) -> None:
    """Its mode bits pass, but the ACL entry lets that user swap out the
    private directory below it."""
    ancestor = tmp_path / "acl"
    ancestor.mkdir()
    try:
        result = subprocess.run(
            ["setfacl", "-m", f"u:{os.getuid() + 1}:rwx", str(ancestor)],
            capture_output=True,
            text=True,
        )
    except FileNotFoundError:
        pytest.skip("setfacl is not installed")
    if result.returncode:
        pytest.skip(f"no POSIX ACL support here: {result.stderr.strip()}")

    with pytest.raises(
        ConfigurationError,
        match=rf"{re.escape(str(ancestor))} has an ACL entry.*remove the entry .*MODULITH_BROKER_STATE_DIR",
    ):
        resolve_state_directory("acme.orders", state_dir=ancestor / "state")

    assert not (ancestor / "state").exists()


def test_state_directory_rejects_regular_file_parent_with_configuration_error(
    tmp_path: Path,
) -> None:
    regular_file = tmp_path / "not-a-directory"
    regular_file.write_text("blocking parent", encoding="utf-8")

    with pytest.raises(
        ConfigurationError,
        match=r"parent component .* is not a directory",
    ):
        resolve_state_directory("acme.orders", state_dir=regular_file / "state")


# --- Directories above the state that root, or the project's owner, controls ---

_ME = os.geteuid() if hasattr(os, "geteuid") else 0
_OTHER, _THIRD = _ME + 1, _ME + 2
_posix_only = pytest.mark.skipif(os.name != "posix", reason="POSIX ownership")


def _report(monkeypatch: pytest.MonkeyPatch, stats: dict[Path, tuple[int, int | None]]) -> None:
    """Make ``Path.lstat`` report each path's (owner, permission bits).

    Another owner needs root to set up, so it is injected at the stat boundary
    for the paths under test; every other path keeps its real owner and mode.
    """
    real_lstat = Path.lstat

    def lstat(self: Path) -> os.stat_result:
        info = real_lstat(self)
        if self not in stats:
            return info
        owner, bits = stats[self]
        fields = list(info)
        fields[stat.ST_UID] = owner
        if bits is not None:
            fields[stat.ST_MODE] = stat.S_IFMT(info.st_mode) | bits
        return os.stat_result(fields)

    monkeypatch.setattr(Path, "lstat", lstat)


@_posix_only
def test_an_ancestor_of_the_owner_of_the_root_directory_is_accepted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Inside a user namespace root is not mapped, so its directories, ``/``
    first, show up under the overflow uid and no path could be accepted."""
    _report(monkeypatch, {Path("/"): (65534, None), tmp_path: (65534, 0o755)})

    state_dir = resolve_state_directory("acme.orders", state_dir=tmp_path / "state")

    assert state_dir.is_dir()


@_posix_only
@pytest.mark.parametrize("owner_of_root", [0, 65534])
def test_an_ancestor_of_another_user_is_refused_whoever_owns_the_root_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, owner_of_root: int
) -> None:
    _report(monkeypatch, {Path("/"): (owner_of_root, None), tmp_path: (_OTHER, 0o755)})

    with pytest.raises(ConfigurationError, match=rf"{tmp_path} is owned by uid {_OTHER}"):
        resolve_state_directory("acme.orders", state_dir=tmp_path / "state")

    assert not (tmp_path / "state").exists()


def _system_link(tmp_path: Path) -> tuple[Path, Path, Path]:
    """``system/home -> var/home``, the layout of an image-based Linux."""
    system = tmp_path / "system"
    target = system / "var" / "home"
    target.mkdir(parents=True)
    link = system / "home"
    link.symlink_to("var/home")
    return system, link, target


@_posix_only
def test_state_below_a_symlink_only_root_could_make_is_kept_behind_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    system, link, target = _system_link(tmp_path)
    _report(monkeypatch, {system: (0, 0o755), link: (0, None)})

    path = resolve_state_file("acme.orders", filename="broker.db", state_dir=link / "state")

    assert path == link / "state" / "broker.db"
    assert (target / "state" / "broker.db").is_file()
    assert stat.S_IMODE((target / "state").stat().st_mode) == 0o700


@_posix_only
@pytest.mark.parametrize(
    ("directory", "link_owner"),
    [
        pytest.param((0, 0o1777), _OTHER, id="another-users-link-in-tmp"),
        pytest.param((0, 0o1777), _ME, id="own-link-in-tmp"),
        pytest.param((0, 0o1777), 0, id="roots-link-in-tmp"),
        pytest.param((0, 0o775), 0, id="group-writable-directory"),
        pytest.param((0, 0o755), _OTHER, id="another-users-link-in-roots-directory"),
        pytest.param((_ME, 0o755), 0, id="roots-link-in-a-users-directory"),
    ],
)
def test_a_symlink_root_alone_did_not_place_is_refused(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    directory: tuple[int, int],
    link_owner: int,
) -> None:
    if _ME == 0:
        pytest.skip("every link here belongs to root")
    system, link, target = _system_link(tmp_path)
    _report(monkeypatch, {system: directory, link: (link_owner, None)})

    with pytest.raises(ConfigurationError, match=rf"traverses symlink {link}"):
        resolve_state_directory("acme.orders", state_dir=link / "state")

    assert not (target / "state").exists()


@_posix_only
@pytest.mark.parametrize(("owner", "bits"), [(_OTHER, 0o755), (0, 0o777), (0, 0o775)])
@pytest.mark.parametrize("where", ["above-the-link", "behind-the-link"])
def test_a_directory_on_either_side_of_roots_symlink_must_be_safe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, owner: int, bits: int, where: str
) -> None:
    system, link, target = _system_link(tmp_path)
    unsafe = tmp_path if where == "above-the-link" else target
    monkeypatch.setattr(os, "getegid", lambda: tmp_path.stat().st_gid + 1)
    _report(monkeypatch, {system: (0, 0o755), link: (0, None), unsafe: (owner, bits)})

    with pytest.raises(ConfigurationError, match=rf"ancestor directory {unsafe} is "):
        resolve_state_directory("acme.orders", state_dir=link / "state")

    assert not (target / "state").exists()


@_posix_only
def test_a_symlink_loop_above_the_state_is_a_configuration_error(tmp_path: Path) -> None:
    (tmp_path / "loop").symlink_to("loop")

    with pytest.raises(ConfigurationError, match="symbolic links"):
        resolve_state_directory("acme.orders", state_dir=tmp_path / "loop" / "state")


@pytest.fixture
def mounted_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The working directory, a project folder that ``_report`` gives an owner."""
    project = tmp_path / "project"
    project.mkdir()
    monkeypatch.chdir(project)
    monkeypatch.setattr(_state_path, "_warned_ancestors", set())
    return project


@_posix_only
def test_state_in_a_project_mounted_from_its_owner_warns_once_and_starts(
    mounted_project: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Root in a development container runs the project of the host's user: that
    user already controls the code, so refusing their directory protects nothing."""
    _report(monkeypatch, {mounted_project: (_OTHER, 0o755)})

    for _ in range(2):
        resolve_state_file("acme.orders", filename="broker.db", state_dir=".modulith")

    assert (mounted_project / ".modulith" / "broker.db").is_file()
    (record,) = caplog.records
    assert record.levelname == "WARNING"
    assert f"{mounted_project} is owned by uid {_OTHER}" in record.getMessage()


@_posix_only
@pytest.mark.parametrize(
    ("project", "above"),
    [
        pytest.param((_OTHER, 0o777), (_OTHER, 0o755), id="working-directory-anyone-may-write"),
        pytest.param((_OTHER, 0o1777), (_OTHER, 0o755), id="working-directory-like-tmp"),
        pytest.param((_OTHER, 0o775), (_OTHER, 0o755), id="working-directory-a-group-may-write"),
        pytest.param((0, 0o1777), (_OTHER, 0o755), id="tmp-itself"),
        pytest.param((_OTHER, 0o755), (_THIRD, 0o755), id="directory-of-a-third-user"),
        pytest.param((_OTHER, 0o755), (_OTHER, 0o777), id="directory-anyone-may-write"),
        pytest.param((_OTHER, 0o755), (_OTHER, 0o1777), id="directory-like-tmp"),
        pytest.param((_OTHER, 0o755), (_OTHER, 0o775), id="directory-a-group-may-write"),
    ],
)
def test_owning_the_working_directory_excuses_nobody_else(
    mounted_project: Path,
    monkeypatch: pytest.MonkeyPatch,
    project: tuple[int, int],
    above: tuple[int, int],
) -> None:
    elsewhere = mounted_project.parent / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.setattr(os, "getegid", lambda: elsewhere.stat().st_gid + 1)
    _report(monkeypatch, {mounted_project: project, elsewhere: above})

    with pytest.raises(ConfigurationError, match=rf"ancestor directory {elsewhere} is "):
        resolve_state_directory("acme.orders", state_dir=elsewhere / "state")

    assert not (elsewhere / "state").exists()


@_posix_only
def test_a_deleted_working_directory_excuses_nobody(
    mounted_project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    elsewhere = mounted_project.parent / "elsewhere"
    elsewhere.mkdir()
    _report(monkeypatch, {elsewhere: (_OTHER, 0o755)})
    mounted_project.rmdir()

    with pytest.raises(ConfigurationError, match=rf"{elsewhere} is owned by uid {_OTHER}"):
        resolve_state_directory("acme.orders", state_dir=elsewhere / "state")


@_posix_only
def test_empty_or_unresolvable_home_raises_configuration_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from modulith.adapters._state_path import default_state_directory

    monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    monkeypatch.setenv("HOME", "")
    with pytest.raises(ConfigurationError, match="HOME is empty"):
        default_state_directory("acme.orders")

    monkeypatch.delenv("HOME", raising=False)
    monkeypatch.setattr(
        Path, "home", classmethod(lambda cls: (_ for _ in ()).throw(RuntimeError("no home")))
    )
    with pytest.raises(ConfigurationError, match="cannot determine a home directory"):
        default_state_directory("acme.orders")


@_posix_only
def test_relative_xdg_state_home_is_ignored_per_spec(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from modulith.adapters._state_path import _default_state_home

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("XDG_STATE_HOME", "relative/state")
    assert _default_state_home() == tmp_path / ".local" / "state"


@_posix_only
def test_project_owner_accepts_user_private_group_0775(
    mounted_project: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Root in a container on an Ubuntu/Fedora umask-002 (uid==gid, 0775) mount
    accepts the project directory with a warning, matching pyproject.toml."""
    import logging
    from typing import Any

    import modulith.adapters._state_path as state_path

    state_path._warned_ancestors.clear()
    real_lstat = Path.lstat

    def fake_lstat(self: Path, *args: Any, **kwargs: Any) -> os.stat_result:
        res = real_lstat(self, *args, **kwargs)
        if self == mounted_project:
            return os.stat_result((stat.S_IFDIR | 0o775, *res[1:4], _OTHER, _OTHER, *res[6:]))
        if self == mounted_project / "state":
            return os.stat_result((res.st_mode, *res[1:4], 0, 0, *res[6:]))
        if self in mounted_project.parents:
            return os.stat_result((stat.S_IFDIR | 0o755, *res[1:4], 0, 0, *res[6:]))
        return res

    monkeypatch.setattr(Path, "lstat", fake_lstat)
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(os, "getegid", lambda: 0)

    with caplog.at_level(logging.WARNING, logger="modulith.adapters._state_path"):
        resolved = resolve_state_directory("acme.orders", state_dir=mounted_project / "state")
    assert resolved == mounted_project / "state"
    assert any(f"owned by uid {_OTHER}" in r.getMessage() for r in caplog.records), caplog.text
