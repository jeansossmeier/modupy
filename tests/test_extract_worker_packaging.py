"""Check the standalone worker's build, deployment settings and rollback."""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
import sys
import tomllib
from email import message_from_bytes
from pathlib import Path
from zipfile import ZipFile

import pytest
from build import ProjectBuilder
from packaging.requirements import Requirement
from typer.testing import CliRunner

from modulith import __version__, extract
from modulith.cli import app

runner = CliRunner()


def _wheel(project: Path) -> Path:
    return Path(ProjectBuilder(str(project)).build("wheel", str(project / "dist")))


def _requirements(wheel: Path) -> list[Requirement]:
    with ZipFile(wheel) as archive:
        (name,) = (n for n in archive.namelist() if n.endswith(".dist-info/METADATA"))
        metadata = message_from_bytes(archive.read(name))
    return [Requirement(str(line)) for line in metadata.get_all("Requires-Dist", [])]


def test_worker_wheel_preserves_extras_for_the_image_and_other_interpreters(
    make_fake_app, tmp_path
):
    make_fake_app({"mail": "import sqlalchemy\n"})
    (tmp_path / "pyproject.toml").write_text(
        """\
[project]
requires-python = ">=3.11"
dependencies = [
    "modupy[cli,fastapi]",
    'modupy[database]; python_version < "3.12"',
    'sqlalchemy; python_version >= "3.12"',
]
[tool.modulith]
package = "fakeapp"
"""
    )
    output = tmp_path / "worker"
    result = runner.invoke(app, ["extract", "mail", "--output", str(output)])
    assert result.exit_code == 0, result.output
    assert (output / "Dockerfile").read_text().startswith("FROM python:3.11-slim\n")
    requirements = _requirements(_wheel(output))
    for version in ("3.11", "3.12", "3.13"):
        active = [
            req
            for req in requirements
            if not req.marker or req.marker.evaluate({"python_version": version})
        ]
        modupy = [req for req in active if req.name == "modupy"]
        assert all(str(req.specifier) == f"=={__version__}" for req in modupy)
        extras = {extra for req in modupy for extra in req.extras}
        assert extras == (
            {"cli", "fastapi", "database"} if version == "3.11" else {"cli", "fastapi"}
        )
        assert any(req.name == "sqlalchemy" for req in active) == (version != "3.11")


@pytest.mark.parametrize("flags", [[], ["--force"]])
def test_inferred_broker_survives_url_redaction_in_the_image_and_template(
    flags, make_fake_app, tmp_path
):
    make_fake_app({"mail": ""})
    url = "postgresql+asyncpg://db/production_orders"
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\ntopology = "processes"\n'
        'production = true\noutbox = "memory"\n'
        f'[tool.modulith.broker_options]\nurl = "{url}"\n'
    )
    output = tmp_path / "worker"
    result = runner.invoke(app, ["extract", "mail", "--output", str(output), *flags])
    assert result.exit_code == 0, result.output
    assert all(url not in path.read_text() for path in output.rglob("*") if path.is_file())
    config = tomllib.loads((output / "pyproject.toml").read_text())["tool"]["modulith"]
    assert config["broker"] == "database"
    image = {
        k: v for k, v in os.environ.items() if not k.startswith("MODULITH_") and k != "REDIS_URL"
    }
    for line in (output / "Dockerfile").read_text().splitlines():
        if line.startswith("ENV "):
            key, value = line[4:].split("=", 1)
            image[key] = value
    command = [
        sys.executable,
        "-c",
        "from modulith._worker import create_app\n"
        "from modulith.runtime import _runtime\n"
        "create_app()\n"
        "print(_runtime.config.broker, _runtime.config.production)",
    ]
    for env in (image, extract._worker_environment(output)):
        missing = subprocess.run(
            command, cwd=output, env=env, capture_output=True, text=True, timeout=60
        )
        assert missing.returncode != 0
        assert "MODULITH_BROKER_URL" in missing.stderr
    configured = subprocess.run(
        command,
        cwd=output,
        env={**image, "MODULITH_BROKER_URL": url},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert configured.returncode == 0, configured.stderr
    assert configured.stdout.strip() == "database True"


def test_direct_wheel_build_keeps_the_source_hatch_opt_in(make_fake_app, tmp_path):
    library = tmp_path / "library"
    (library / "mail_utils").mkdir(parents=True)
    (library / "mail_utils/__init__.py").write_text("")
    (library / "pyproject.toml").write_text(
        '[build-system]\nrequires = ["hatchling>=1.27"]\nbuild-backend = "hatchling.build"\n'
        '[project]\nname = "mail-utils"\nversion = "1.0"\n'
    )
    url = _wheel(library).as_uri()
    make_fake_app({"mail": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[build-system]\nrequires = ["hatchling>=1.27"]\nbuild-backend = "hatchling.build"\n'
        '[project]\nname = "fakeapp"\nversion = "1.0"\n'
        f'dependencies = ["mail-utils @ {url}"]\n'
        "[tool.hatch.metadata]\nallow-direct-references = true\n"
        '[tool.modulith]\npackage = "fakeapp"\n'
    )
    assert [req.url for req in _requirements(_wheel(tmp_path))] == [url]
    output = tmp_path / "worker"
    result = runner.invoke(app, ["extract", "mail", "--output", str(output)])
    assert result.exit_code == 0, result.output
    assert [req.url for req in _requirements(_wheel(output)) if req.name == "mail-utils"] == [url]
    assert "Local wheels are not copied" in (output / "README.md").read_text()


@pytest.mark.parametrize(
    "setting", ["", "allow-direct-references = false", 'allow-direct-references = "true"']
)
def test_direct_requirement_without_explicit_opt_in_refuses_publication(
    setting, make_fake_app, tmp_path
):
    make_fake_app({"mail": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[project]\ndependencies = ["mail-utils @ file:///mail_utils-1.0-py3-none-any.whl"]\n'
        f'[tool.hatch.metadata]\n{setting}\n[tool.modulith]\npackage = "fakeapp"\n'
    )
    output = tmp_path / "worker"
    result = runner.invoke(app, ["extract", "mail", "--output", str(output), "--force"])
    assert result.exit_code == 1
    assert "allow-direct-references" in result.stderr
    assert not output.exists()


@pytest.mark.parametrize(("package", "module"), [("fakeapp", "cobrança"), ("𠮷屋", "𠮷野家")])
def test_worker_unicode_identifiers_survive_toml_wheel_and_docker_examples(
    package, module, make_fake_app, tmp_path
):
    make_fake_app({module: "READY = True\n"}, package_name=package)
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\npackage = "{package}"\nsubscription_source = "config"\n'
        f'[tool.modulith.subscriptions]\n"{module}" = ["database:mail"]\n',
        encoding="utf-8",
    )
    output = tmp_path / "worker"
    result = runner.invoke(app, ["extract", module, "--output", str(output)])
    assert result.exit_code == 0, result.output
    config = tomllib.loads((output / "pyproject.toml").read_text(encoding="utf-8"))["tool"][
        "modulith"
    ]
    assert config["package"] == package
    assert config["subscriptions"] == {module: ["database:mail"]}
    readme = (output / "README.md").read_text(encoding="utf-8")
    (image,) = re.findall(r"^docker build -t ([a-z0-9]+(?:-[a-z0-9]+)*) \.$", readme, re.M)
    assert f"docker run --env-file .env -p 8000:8000 {image}\n" in readme
    assert f"MODULITH_MODULE={module} MODULITH_APP_PACKAGE={package}" in readme
    unpacked = tmp_path / "installed"
    with ZipFile(_wheel(output)) as archive:
        archive.extractall(unpacked)
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            f"import sys; sys.path.insert(0, '.'); import {package}.{module} as mod; assert mod.READY",
        ],
        cwd=unpacked,
        check=True,
        timeout=60,
    )


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory modes")
@pytest.mark.parametrize("late_import", [False, True])
def test_read_only_source_rolls_back_only_private_copies(late_import, make_fake_app, tmp_path):
    shared = tmp_path / "shared"
    output = shared / "nested" / "worker"
    other = shared / "other"
    make_fake_app(
        {
            "mail": "import sys\nfrom pathlib import Path\n"
            "if sys.argv[:1] == ['-c']:\n"
            f"    Path({str(other)!r}).write_text('keep')\n"
            "    raise RuntimeError('late import failure')\n"
        }
    )
    project = "" if late_import else '[project]\nrequires-python = "==3.13.999"\n'
    (tmp_path / "pyproject.toml").write_text(project + '[tool.modulith]\npackage = "fakeapp"\n')
    source = tmp_path / "fakeapp/mail"
    original = stat.S_IMODE(source.stat().st_mode)
    source.chmod(0o555)
    try:
        result = runner.invoke(app, ["extract", "mail", "--output", str(output)])
        assert result.exit_code == 1, result.output
        assert (
            "late import failure" if late_import else "no supported Python image"
        ) in result.stderr
        assert stat.S_IMODE(source.stat().st_mode) == 0o555
        assert (source / "__init__.py").exists()
        if late_import:
            assert list(shared.iterdir()) == [other]
            assert other.read_text() == "keep"
        else:
            assert not shared.exists()
    finally:
        source.chmod(original)


def test_cleanup_error_reports_both_failures(make_fake_app, monkeypatch, tmp_path):
    make_fake_app({"mail": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nrequires-python = "==3.13.999"\n[tool.modulith]\npackage = "fakeapp"\n'
    )

    def fail_cleanup(path: Path) -> None:
        raise PermissionError(f"cannot remove {path}")

    monkeypatch.setattr(shutil, "rmtree", fail_cleanup)
    result = runner.invoke(app, ["extract", "mail", "--output", str(tmp_path / "worker")])
    assert result.exit_code == 1, result.output
    assert "no supported Python image" in result.stderr
    assert "cleanup failed" in result.stderr and "cannot remove" in result.stderr
