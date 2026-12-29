"""Private, per-user filesystem paths for local broker state."""

from __future__ import annotations

import hashlib
import importlib.util
import logging
import os
import re
import stat
import struct
import sys
import time
from os import PathLike
from pathlib import Path

from ..config import ConfigurationError, _symlinks_followed

logger = logging.getLogger(__name__)

_SAFE_NAMESPACE = re.compile(r"[^A-Za-z0-9._-]+")
# Longest a worker creating the SHM hint file may leave it with two names
# (``_shm_ring`` links it into place, then drops the temporary name).
_SECOND_NAME_WINDOW_S = 2.0


def _absolute_unresolved(path: str | PathLike[str]) -> Path:
    return Path(os.path.abspath(os.path.expanduser(os.fspath(path))))


def _namespace(package: str | None) -> str:
    source = package or Path.cwd().name or "default"
    readable = _SAFE_NAMESPACE.sub("_", source).strip("._") or "default"
    origin = _canonical_package_origin(package)
    digest = hashlib.sha256(os.fsencode(origin)).hexdigest()[:12]
    return f"{readable}-{digest}"


def _canonical_package_origin(package: str | None) -> Path:
    """Return the resolved package location without importing application code.

    Symlinks are resolved, so a ``current -> releases/<ts>`` switch or a new
    venv yields a different location and therefore a different default store.
    """
    if package:
        root_package = package.partition(".")[0]
        try:
            # Looking up a dotted name imports its parent package. The top-level
            # package has the same project origin and can be located without
            # executing application code during broker bootstrap.
            spec = importlib.util.find_spec(root_package)
        except (AttributeError, ImportError, ModuleNotFoundError, ValueError):
            spec = None
        if spec is not None:
            locations = spec.submodule_search_locations
            if locations:
                return min(Path(location).resolve() for location in locations)
            if spec.origin and spec.origin not in {"built-in", "frozen"}:
                return Path(spec.origin).resolve()
    return Path.cwd().resolve()


def _home_directory() -> Path:
    if os.name == "posix" and os.environ.get("HOME") == "":
        raise ConfigurationError(
            "HOME is empty, so modupy cannot choose a broker state directory; "
            "set HOME, XDG_STATE_HOME, or MODULITH_BROKER_STATE_DIR."
        )
    try:
        return Path.home()
    except RuntimeError as exc:
        raise ConfigurationError(
            "cannot determine a home directory for the broker state directory; "
            "set HOME, XDG_STATE_HOME, or MODULITH_BROKER_STATE_DIR."
        ) from exc


def _default_state_home() -> Path:
    if sys.platform == "darwin":
        return _home_directory() / "Library" / "Application Support"
    if sys.platform.startswith("win"):
        local_app_data = os.environ.get("LOCALAPPDATA")
        return Path(local_app_data) if local_app_data else _home_directory() / "AppData" / "Local"
    xdg_state_home = os.environ.get("XDG_STATE_HOME", "")
    # XDG Base Directory Specification: relative XDG_* paths are invalid and ignored.
    if xdg_state_home and Path(xdg_state_home).is_absolute():
        return Path(xdg_state_home)
    return _home_directory() / ".local" / "state"


def _reject_linked_components(path: Path, label: str) -> None:
    for index, component in enumerate((path, *path.parents)):
        if component == component.parent:
            continue
        try:
            mode = component.lstat().st_mode
        except FileNotFoundError:
            continue
        except NotADirectoryError as exc:
            raise ConfigurationError(
                f"{label} path {path} has parent component {component.parent} "
                "which is not a directory; choose another path."
            ) from exc
        if stat.S_ISLNK(mode):
            raise ConfigurationError(
                f"{label} path {path} traverses symlink {component}; "
                "choose a real private directory instead."
            )
        if index > 0 and not stat.S_ISDIR(mode):
            raise ConfigurationError(
                f"{label} path {path} has parent component {component} "
                "which is not a directory; choose another path."
            )


# Write access for anyone but the owner. It covers a POSIX ACL entry too: the
# group bits show the most any entry may grant.
_SHARED = stat.S_IWGRP | stat.S_IWOTH


def _root_uids() -> set[int]:
    """The uids whose directories hold no risk: root, and whoever owns ``/`` and
    so controls every path anyway. In a user namespace that maps only the
    current user (a sandbox, ``unshare``) that is how the host's root shows up.

    shortcut: the kernel gives every unmapped user that one uid, so inside such
    a namespace another host user passes for root; tighten it if Linux ever
    tells them apart.
    """
    return {0, Path("/").lstat().st_uid}


def _follow_system_links(path: Path, label: str, move: str) -> Path:
    """``path`` with its symlinks resolved, which only root may have placed.

    Root's own layout, such as ``/home`` to ``/var/home`` or macOS's ``/tmp``,
    is as safe as a real directory: the link belongs to root, in a directory of
    root's that nobody else may write. Any other link is refused, since whoever
    can replace it chooses where the state goes. Windows refuses every link.
    """
    if os.name != "posix":
        return path
    try:
        links = _symlinks_followed(path)
    except OSError as exc:
        raise ConfigurationError(f"{label} path {path} cannot be resolved: {exc}") from exc
    for link in links:
        holder = link.parent.lstat()
        if holder.st_mode & _SHARED or not {link.lstat().st_uid, holder.st_uid} <= _root_uids():
            raise ConfigurationError(
                f"{label} path {path} traverses symlink {link}, which someone other than root "
                "could replace; choose a real private directory instead."
            )
        _reject_shared_writable_ancestors(tuple(link.parent.parents), label, move)
    return Path(os.path.realpath(path)) if links else path


def _reject_foreign_owner(path: Path, info: os.stat_result, label: str) -> None:
    if os.name != "posix" or info.st_uid == os.geteuid():
        return
    try:
        import pwd

        owner = f"{pwd.getpwuid(info.st_uid).pw_name} (uid {info.st_uid})"
    except (ImportError, KeyError):
        owner = f"uid {info.st_uid}"
    raise ConfigurationError(
        f"{label} path {path} is owned by {owner}, not by the current user "
        f"(uid {os.geteuid()}); use a path this user owns."
    )


# Linux's POSIX ACL extended attribute: a 4-byte header, then 8-byte
# little-endian entries of tag, permission bits and user or group id.
_ACL_USER, _ACL_GROUP_OBJ, _ACL_GROUP, _ACL_MASK, _ACL_WRITE = 0x02, 0x04, 0x08, 0x10, 0x02


def _posix_acl_entries(path: Path) -> list[tuple[int, int, int]] | None:
    """Parsed ``system.posix_acl_access`` entries on Linux, or None when absent."""
    if sys.platform != "linux":
        return None
    try:
        acl = os.getxattr(path, "system.posix_acl_access", follow_symlinks=False)
    except OSError:  # no ACL beyond the mode bits, or no ACL support
        return None
    return [struct.unpack_from("<HHI", acl, offset) for offset in range(4, len(acl) - 7, 8)]


def _group_mode_writes(
    info: os.stat_result, acl_entries: list[tuple[int, int, int]] | None
) -> bool:
    """Whether the owning group actually has write permission.

    On Linux, when an extended POSIX ACL adds ``ACL_MASK``, ``st_mode``'s
    ``S_IWGRP`` bit mirrors ``ACL_MASK`` rather than ``ACL_GROUP_OBJ``.
    An owner-only ACL (e.g. ``setfacl -m u:owner:rwx``) therefore raises
    ``S_IWGRP`` even when ``group::r-x`` grants no write access.
    """
    if not (info.st_mode & stat.S_IWGRP):
        return False
    if acl_entries is not None:
        mask = next((perm for tag, perm, _ in acl_entries if tag == _ACL_MASK), None)
        if mask is not None:
            group_obj = next((perm for tag, perm, _ in acl_entries if tag == _ACL_GROUP_OBJ), 0)
            return bool(group_obj & mask & _ACL_WRITE)
    return True


def _acl_lets_others_write(
    path: Path,
    *,
    uids: set[int] | None = None,
    gids: set[int] | None = None,
    entries: list[tuple[int, int, int]] | None = None,
) -> bool:
    """Whether a Linux POSIX ACL entry on ``path`` gives write access to a user
    outside ``uids`` (default: effective user and root) or a group outside
    ``gids`` (default: effective group).

    Other ACL systems (NFSv4, macOS) are not read.
    """
    if entries is None:
        entries = _posix_acl_entries(path)
    if entries is None:
        return False
    allowed_uids = {os.geteuid(), 0} if uids is None else uids
    allowed_gids = {os.getegid()} if gids is None else gids
    mask = next((perm for tag, perm, _ in entries if tag == _ACL_MASK), _ACL_WRITE)
    return any(
        perm & mask & _ACL_WRITE
        and (
            (tag == _ACL_USER and who not in allowed_uids)
            or (tag == _ACL_GROUP and who not in allowed_gids)
        )
        for tag, perm, who in entries
    )


# What moves the broker's state, for an error that asks to move it: the settings
# of an SHM broker built from configuration, unless the caller names its own.
_MOVE_STATE = (
    "move the state below a directory this user or root owns with "
    "[tool.modulith.broker_options].state_dir or MODULITH_BROKER_STATE_DIR "
    "(or the sqlite_path or url that names its file)"
)


def _reject_shared_writable_ancestors(
    directories: tuple[Path, ...], label: str, move: str = _MOVE_STATE
) -> None:
    """Reject an ancestor another user could use to replace the state directory.

    Anyone with write access to a directory can rename the private directory
    below it away and substitute their own, and a directory's owner can grant
    themselves that access, so one owned by anyone but the effective user or
    root (see ``_root_uids``) is always rejected. A sticky directory such as
    ``/tmp`` only lets owners rename their own entries, so it is accepted.
    Otherwise:

    - other-writable is always rejected;
    - group-writable is accepted only when the directory belongs to the
      effective user's own group. That is the umask 002 / user-private-group
      layout (Ubuntu, Fedora), where the group holds only the user (the same
      trade-off as OpenSSH ``StrictModes``). Any other group-writable
      directory is rejected;
    - a POSIX ACL entry giving another user or group write access is rejected.

    ``move`` names what moves the state, for the broker as it was built.
    """
    if os.name != "posix":
        return
    for directory in directories:
        try:
            info = directory.lstat()
        except FileNotFoundError:
            continue
        if info.st_uid != os.geteuid() and info.st_uid not in _root_uids():
            raise ConfigurationError(
                f"{label} ancestor directory {directory} is owned by uid {info.st_uid}, "
                f"neither the current user (uid {os.geteuid()}) nor root, so its owner "
                "could replace the private directory below it; have this user or root "
                f"own it, or {move}."
            )
        mode = info.st_mode
        if mode & stat.S_ISVTX:
            continue
        acl_entries = _posix_acl_entries(directory)
        own_group = info.st_gid == os.getegid()
        if mode & stat.S_IWOTH or (_group_mode_writes(info, acl_entries) and not own_group):
            raise ConfigurationError(
                f"{label} ancestor directory {directory} is writable by other users "
                f"(mode {stat.S_IMODE(mode):04o}, uid {info.st_uid}, gid {info.st_gid}) "
                "without the sticky bit, so they could replace the private directory "
                f"below it; remove their write access, or {move}."
            )
        if _acl_lets_others_write(directory, entries=acl_entries):
            raise ConfigurationError(
                f"{label} ancestor directory {directory} has an ACL entry giving other "
                "users write access, so they could replace the private directory below "
                f"it; remove the entry (getfacl {directory} lists it), or {move}."
            )


# Ancestors already warned about: one process checks the same path several times.
_warned_ancestors: set[Path] = set()


def _owner_only_writable(path: Path, info: os.stat_result) -> bool:
    """Whether ``path`` is writable only by its owner (including the UPG
    umask-002 layout where ``st_gid == st_uid``) and root."""
    if info.st_mode & stat.S_IWOTH:
        return False
    acl_entries = _posix_acl_entries(path)
    if _group_mode_writes(info, acl_entries) and info.st_gid != info.st_uid:
        return False
    return not _acl_lets_others_write(
        path,
        uids={info.st_uid, os.geteuid(), *_root_uids()},
        gids={info.st_uid, os.getegid()},
        entries=acl_entries,
    )


def _project_owner() -> int | None:
    """The other user, not root, who alone may write to the working directory
    and so already controls the code being run."""
    try:
        cwd_path = Path.cwd()
        cwd = cwd_path.lstat()
    except OSError:  # deleted, or not readable
        return None
    if cwd.st_uid in {os.geteuid(), *_root_uids()} or not _owner_only_writable(cwd_path, cwd):
        return None
    return cwd.st_uid


def _reject_unsafe_ancestors(directories: tuple[Path, ...], label: str, move: str) -> None:
    """``_reject_shared_writable_ancestors``, except that a directory of the
    ``_project_owner`` that nobody else may write only gets a warning: root in
    a development container, on a project mounted from the host, gains nothing
    from refusing it."""
    owner = _project_owner() if os.name == "posix" else None
    for directory in directories:
        try:
            info = directory.lstat()
        except FileNotFoundError:
            continue
        if info.st_uid != owner or not _owner_only_writable(directory, info):
            _reject_shared_writable_ancestors((directory,), label, move)
            continue
        if directory not in _warned_ancestors:
            _warned_ancestors.add(directory)
            logger.warning(
                "%s ancestor directory %s is owned by uid %d, neither the current user (uid %d) "
                "nor root, so its owner could replace the private directory below it. Accepted "
                "because uid %d also owns the working directory, and so controls the code being "
                "run; in production, %s.",
                label,
                directory,
                owner,
                os.geteuid(),
                owner,
                move,
            )


def _ensure_private_directory(path: Path, label: str, move: str = _MOVE_STATE) -> Path:
    """Create or check the private directory ``path``; return its real path."""
    path = _follow_system_links(path, label, move)
    _reject_linked_components(path, label)
    missing: list[Path] = []
    component = path
    while True:
        try:
            info = component.lstat()
        except FileNotFoundError:
            missing.append(component)
            component = component.parent
            continue
        except NotADirectoryError as exc:
            raise ConfigurationError(
                f"{label} path {path} has a parent component which is not a directory; "
                "choose another path."
            ) from exc
        if not stat.S_ISDIR(info.st_mode):
            raise ConfigurationError(f"{label} directory {component} is not a directory.")
        break

    _reject_unsafe_ancestors(
        (component, *component.parents) if missing else tuple(component.parents), label, move
    )
    created: list[Path] = []
    for component in reversed(missing):
        try:
            component.mkdir(mode=0o700)
        except FileExistsError:
            # Another process won the creation race. It is now an existing
            # directory and must pass the same private-mode validation below.
            continue
        except OSError as exc:
            raise ConfigurationError(
                f"could not create private {label} directory {component}: {exc}"
            ) from exc
        created.append(component)
        if os.name == "posix":
            try:
                component.chmod(0o700)
            except OSError as exc:
                raise ConfigurationError(
                    "could not set private permissions (0700) on "
                    f"{label} directory {component}: {exc}"
                ) from exc

    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise ConfigurationError(f"{label} directory {path} is not a directory.")
    _reject_foreign_owner(path, info, label)
    if os.name == "posix" and path not in created and stat.S_IMODE(info.st_mode) & 0o077:
        raise ConfigurationError(
            f"{label} directory {path} must already have private permissions (0700); "
            "refusing to change an existing directory."
        )
    _reject_linked_components(path, label)
    return path


def default_state_directory(package: str | None) -> Path:
    """Return the default state directory for ``package`` without creating it.

    The name digests the package's resolved install location, so the same
    code installed at another path defaults to a different, empty directory.
    """
    return _absolute_unresolved(_default_state_home() / "modulith" / _namespace(package))


def resolve_state_directory(
    package: str | None,
    *,
    state_dir: str | PathLike[str] | None = None,
    move: str = _MOVE_STATE,
) -> Path:
    """Return an absolute package-namespaced state directory and secure it;
    a refusal names ``move`` as what moves it."""
    path = (
        _absolute_unresolved(state_dir)
        if state_dir is not None
        else default_state_directory(package)
    )
    _ensure_private_directory(path, "broker state", move)
    return path


def _validate_regular_file(path: Path, info: os.stat_result, label: str) -> None:
    deadline = time.monotonic() + _SECOND_NAME_WINDOW_S
    while (
        stat.S_ISREG(info.st_mode)
        and getattr(info, "st_nlink", 1) == 2
        and time.monotonic() < deadline
    ):
        time.sleep(0.005)
        info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise ConfigurationError(
            f"{label} path {path} is not a regular file; remove it or choose another path."
        )
    _reject_foreign_owner(path, info, label)
    if getattr(info, "st_nlink", 1) != 1:
        raise ConfigurationError(
            f"{label} path {path} has {info.st_nlink} hard links; use a file with exactly one link."
        )


def _open_state_file(path: Path, *, create: bool, label: str) -> None:
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    cloexec = getattr(os, "O_CLOEXEC", 0)
    flags = os.O_RDONLY | nofollow | cloexec
    directory_fd = -1
    fd = -1
    use_directory_fd = os.name == "posix"
    try:
        target: str | Path = path
        if use_directory_fd:
            directory_fd = os.open(
                path.parent,
                os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | nofollow | cloexec,
            )
            opened_parent = os.fstat(directory_fd)
            current_parent = path.parent.lstat()
            if (opened_parent.st_dev, opened_parent.st_ino) != (
                current_parent.st_dev,
                current_parent.st_ino,
            ):
                raise ConfigurationError(
                    f"{label} directory {path.parent} changed while it was being checked."
                )
            target = path.name

        open_kwargs = {"dir_fd": directory_fd} if use_directory_fd else {}
        if create:
            try:
                fd = os.open(
                    target,
                    flags | os.O_CREAT | os.O_EXCL,
                    0o600,
                    **open_kwargs,
                )
            except FileExistsError:
                fd = os.open(target, flags, **open_kwargs)
        else:
            try:
                fd = os.open(target, flags, **open_kwargs)
            except FileNotFoundError:
                return

        opened = os.fstat(fd)
        current = (
            os.stat(path.name, dir_fd=directory_fd, follow_symlinks=False)
            if use_directory_fd
            else path.lstat()
        )
        if (opened.st_dev, opened.st_ino) != (current.st_dev, current.st_ino):
            raise ConfigurationError(f"{label} path {path} changed while it was being checked.")
        _validate_regular_file(path, opened, label)
        if os.name == "posix":
            os.fchmod(fd, 0o600)
    except OSError as exc:
        raise ConfigurationError(f"could not secure {label} path {path}: {exc}") from exc
    finally:
        if fd >= 0:
            os.close(fd)
        if directory_fd >= 0:
            os.close(directory_fd)


def resolve_state_file(
    package: str | None,
    *,
    filename: str,
    state_dir: str | PathLike[str] | None = None,
    path: str | PathLike[str] | None = None,
    create: bool = True,
    label: str = "broker state file",
    move: str = _MOVE_STATE,
) -> Path:
    """Resolve and securely create or validate one private broker state file;
    a refusal of a directory above it names ``move`` as what moves it."""
    directory = resolve_state_directory(package, state_dir=state_dir, move=move)
    if path is None:
        result = directory / filename
    else:
        candidate = Path(os.path.expanduser(os.fspath(path)))
        if candidate.is_absolute():
            result = _absolute_unresolved(candidate)
        else:
            result = _absolute_unresolved(directory / candidate)
            if os.path.commonpath((directory, result)) != str(directory):
                raise ConfigurationError(
                    f"{label} relative path {path!r} points outside {directory}."
                )
    real = _ensure_private_directory(result.parent, label, move) / result.name
    _reject_linked_components(real, label)
    try:
        existing = real.lstat()
    except FileNotFoundError:
        existing = None
    if existing is not None:
        _validate_regular_file(real, existing, label)
    try:
        _open_state_file(real, create=create, label=label)
    except OSError as exc:
        raise ConfigurationError(f"could not open {label} path {real}: {exc}") from exc
    _reject_linked_components(real, label)
    if real.exists():
        _validate_regular_file(real, real.lstat(), label)
    return result
