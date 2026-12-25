"""An ``@pytest.mark.modulith_isolated`` test runs as its neighbours do: with the
options the project gives pytest, and at the terminal when one debugs it."""

import os
import re
import select
import signal
import subprocess
import sys
import time
from pathlib import Path
from textwrap import dedent

import pytest

pytest_plugins = "pytester"


@pytest.fixture
def project(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)
    pytester.makepyfile(
        options_plugin="""
        import pytest


        def pytest_addoption(parser):
            parser.addoption("--target-env", default="dev")


        @pytest.fixture
        def target(request):
            return request.config.getoption("--target-env")
        """,
        test_isolated="""
        import pytest


        @pytest.mark.modulith_isolated
        async def test_isolated(target):
            assert target == "ci"
        """,
    )
    return pytester.path


_OPTIONS = "--asyncio-mode=auto --target-env=ci -p options_plugin"


def _configure(project: Path, addopts: str, *lines: str) -> None:
    text = "\n".join(["[pytest]", "pythonpath = .", f"addopts = {addopts}", *lines])
    (project / "pytest.ini").write_text(text + "\n", encoding="utf-8")


def _run(pytester: pytest.Pytester, *args: str) -> pytest.RunResult:
    return pytester.runpytest_subprocess(*args, timeout=100)


def test_the_options_of_the_ini_file_apply(pytester: pytest.Pytester, project: Path) -> None:
    _configure(project, _OPTIONS)

    _run(pytester).assert_outcomes(passed=1)


@pytest.mark.parametrize(
    "option",
    ["--ff", "--lf --lfnf all", "--junitxml=report.xml", "--log-file=run.log", "--strict-config"],
)
@pytest.mark.parametrize("place", ["ini", "environment"])
def test_options_that_only_the_whole_run_can_have_do_not_break_it(
    pytester: pytest.Pytester,
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    option: str,
    place: str,
) -> None:
    _configure(project, f"{_OPTIONS} {option if place == 'ini' else ''}", "cache_dir = .cache")
    if place == "environment":
        monkeypatch.setenv("PYTEST_ADDOPTS", option)

    _run(pytester).assert_outcomes(passed=1)


def test_a_configuration_file_named_from_another_directory_applies(
    pytester: pytest.Pytester, project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _configure(project, _OPTIONS)
    (project / "pytest.ini").rename(project / "ci.ini")
    monkeypatch.setenv("PYTHONPATH", str(project))
    elsewhere = pytester.mkdir("elsewhere")
    os.chdir(elsewhere)

    _run(pytester, "-c", "../ci.ini", "../test_isolated.py").assert_outcomes(passed=1)


@pytest.mark.parametrize("given", ["-n1", "-n1 --dist=loadfile"])
def test_it_runs_in_a_worker_of_xdist(pytester: pytest.Pytester, project: Path, given: str) -> None:
    pytest.importorskip("xdist")
    _configure(project, f"{_OPTIONS} {given}")

    _run(pytester).assert_outcomes(passed=1)


def test_without_capture_its_output_and_its_failure_are_shown(
    pytester: pytest.Pytester, project: Path
) -> None:
    _configure(project, "-s --junitxml=report.xml")
    (project / "test_isolated.py").write_text(
        dedent("""
        import pytest


        @pytest.mark.modulith_isolated
        def test_isolated():
            print("the total is", 1 + 1)
            assert 1 + 1 == 3
        """)
    )

    result = _run(pytester)

    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*the total is 2"])
    assert "assert (1 + 1) == 3" in (project / "report.xml").read_text()


def test_a_breakpoint_behind_captured_output_fails_at_once(
    pytester: pytest.Pytester, project: Path
) -> None:
    """``--capture=sys`` leaves the terminal open for input, for a prompt nobody sees."""
    _configure(project, "--capture=sys")
    (project / "test_isolated.py").write_text(
        dedent("""
        import pytest


        @pytest.mark.modulith_isolated
        def test_isolated():
            breakpoint()
        """)
    )
    kept_open, _ = os.pipe()

    result = subprocess.run(
        [sys.executable, "-m", "pytest"],
        cwd=project,
        stdin=kept_open,
        capture_output=True,
        text=True,
        timeout=100,
    )

    assert result.returncode == 1
    assert "PDB set_trace" in result.stdout


@pytest.mark.skipif(sys.platform == "win32", reason="needs a pseudo-terminal")
@pytest.mark.parametrize(
    ("args", "statement"),
    [(["-s"], "breakpoint()"), (["--pdb"], "assert answer == 7"), (["--trace"], "pass")],
    ids=["breakpoint", "pdb", "trace"],
)
def test_the_debugger_prompts_at_the_terminal(
    pytester: pytest.Pytester, project: Path, args: list[str], statement: str
) -> None:
    import pty

    # Shorter than the session: whoever debugs has no time limit.
    _configure(project, "", "modulith_isolated_timeout = 3")
    (project / "test_isolated.py").write_text(
        dedent(f"""
        import pytest


        @pytest.mark.modulith_isolated
        def test_isolated(answer=42):
            {statement}
        """)
    )
    terminal, theirs = pty.openpty()
    process = subprocess.Popen(
        [sys.executable, "-m", "pytest", *args],
        cwd=project,
        stdin=theirs,
        stdout=theirs,
        stderr=theirs,
        start_new_session=True,
    )
    os.close(theirs)
    screen = ""

    def read_until(pattern: str) -> None:
        nonlocal screen
        deadline = time.monotonic() + 90
        while not re.search(pattern, screen):
            assert time.monotonic() < deadline, f"no {pattern!r} in:\n{screen}"
            if select.select([terminal], [], [], 0.2)[0]:
                screen += os.read(terminal, 65536).decode(errors="replace")

    try:
        read_until(r"\(Pdb\) ")
        time.sleep(4)
        screen = ""
        os.write(terminal, b"p answer * 1000\n")
        read_until(r"42000\r\n")
        os.write(terminal, b"c\n")
        read_until(r"1 (passed|failed) in")
    finally:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        os.close(terminal)
