"""PyPI publishing guards: the published-package list and the check that an
existing version on the index is never left with different contents."""

import hashlib
import importlib.util
import io
import json
import re
import urllib.error
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "check_pypi_artifacts", _REPO_ROOT / "scripts" / "check_pypi_artifacts.py"
)
check = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(check)


def test_cli_published_set_matches_publish_script():
    from kindling_cli.cli import _PYPI_PUBLISHED_DISTRIBUTIONS

    script = (_REPO_ROOT / "scripts" / "select_pypi_dists.sh").read_text()
    block = re.search(r"PUBLISHED=\((.*?)\)", script, re.S).group(1)
    names = {name.replace("_", "-") for name in block.split()}
    assert names == set(_PYPI_PUBLISHED_DISTRIBUTIONS)


def test_bootstrap_script_covers_the_published_set():
    """The one-time bootstrap prints a trusted-publisher form per published
    project; a project missing there would never get its publisher."""
    from kindling_cli.cli import _PYPI_PUBLISHED_DISTRIBUTIONS

    script = (_REPO_ROOT / "scripts" / "pypi_bootstrap.sh").read_text()
    block = re.search(r"PROJECTS=\((.*?)\)", script, re.S).group(1)
    assert set(block.split()) == set(_PYPI_PUBLISHED_DISTRIBUTIONS)


def _fake_index(monkeypatch, files_by_project):
    def fake_urlopen(url, timeout):
        for (name, version), files in files_by_project.items():
            if url.endswith(f"/pypi/{name}/{version}/json"):
                body = {
                    "urls": [
                        {"filename": fname, "digests": {"sha256": digest}}
                        for fname, digest in files.items()
                    ]
                }
                return io.BytesIO(json.dumps(body).encode())
        raise urllib.error.HTTPError(url, 404, "Not Found", None, None)

    monkeypatch.setattr(check.urllib.request, "urlopen", fake_urlopen)


def test_identical_existing_files_and_new_versions_pass(monkeypatch, tmp_path):
    wheel = tmp_path / "spark_kindling_ext_sdp-0.3.4-py3-none-any.whl"
    wheel.write_bytes(b"same")
    (tmp_path / "spark_kindling-0.14.0.tar.gz").write_bytes(b"new")
    _fake_index(
        monkeypatch,
        {("spark-kindling-ext-sdp", "0.3.4"): {wheel.name: hashlib.sha256(b"same").hexdigest()}},
    )

    assert check.find_mismatches(tmp_path, "https://pypi.org") == []


def test_changed_file_under_existing_version_is_reported(monkeypatch, tmp_path):
    wheel = tmp_path / "spark_kindling_ext_sdp-0.3.4-py3-none-any.whl"
    wheel.write_bytes(b"changed code")
    _fake_index(
        monkeypatch,
        {("spark-kindling-ext-sdp", "0.3.4"): {wheel.name: hashlib.sha256(b"old").hexdigest()}},
    )

    [problem] = check.find_mismatches(tmp_path, "https://pypi.org")
    assert "spark-kindling-ext-sdp 0.3.4 changed without a version bump" in problem


def test_unofficial_name_is_never_pinned_from_pypi(monkeypatch, tmp_path):
    """A GitHub-only package name someone else claimed on PyPI must not be
    installed from PyPI, even with --source pypi."""
    from kindling_cli import cli as cli_module

    (tmp_path / "pyproject.toml").write_text(
        "[project]\nname = 'demo'\nversion = '0.1.0'\ndependencies = []\n", encoding="utf-8"
    )
    commands = []
    monkeypatch.setattr(cli_module, "_published_on_pypi", lambda dist, version: True)
    monkeypatch.setattr(cli_module, "_run_checked", lambda cmd, cwd=None: commands.append(cmd))
    url = "https://example.com/spark_kindling_ext_adx-0.1.0-py3-none-any.whl"

    for source in ("auto", "pypi"):
        commands.clear()
        pinned = cli_module._uv_pin_kindling(
            tmp_path,
            {"distribution": "spark-kindling-ext-adx", "version": "0.1.0", "url": url},
            source=source,
        )
        assert pinned == "github"
        assert commands == [["uv", "add", url]]


# --- sdists must be pax tar archives ---------------------------------------

_build_spec = importlib.util.spec_from_file_location(
    "build_script", _REPO_ROOT / "scripts" / "build.py"
)
build_script = importlib.util.module_from_spec(_build_spec)
_build_spec.loader.exec_module(build_script)


def _sdist(path: Path, tar_format) -> Path:
    """A .tar.gz with a long member name, which needs an extended header in
    pax (typeflag x) and GNU (typeflag L) formats alike."""
    import tarfile

    long_name = "pkg-1.0/" + "/".join(["deeply_nested_directory"] * 6) + "/module.py"
    with tarfile.open(path, "w:gz", format=tar_format) as archive:
        for name, payload in (("pkg-1.0/PKG-INFO", b"Name: pkg\n"), (long_name, b"x = 1\n")):
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            archive.addfile(info, io.BytesIO(payload))
    return path


def test_non_pax_sdists_flags_only_gnu_archives(tmp_path):
    import tarfile

    _sdist(tmp_path / "pax-1.0.tar.gz", tarfile.PAX_FORMAT)
    _sdist(tmp_path / "gnu-1.0.tar.gz", tarfile.GNU_FORMAT)
    (tmp_path / "pkg-1.0-py3-none-any.whl").write_bytes(b"not a tar")

    assert build_script.non_pax_sdists(tmp_path) == ["gnu-1.0.tar.gz"]


def test_plain_ustar_sdist_counts_as_pax(tmp_path):
    """A ustar archive without extended headers is a valid pax archive."""
    import tarfile

    path = tmp_path / "ustar-1.0.tar.gz"
    with tarfile.open(path, "w:gz", format=tarfile.USTAR_FORMAT) as archive:
        info = tarfile.TarInfo("ustar-1.0/PKG-INFO")
        info.size = 0
        archive.addfile(info, io.BytesIO(b""))

    assert build_script.non_pax_sdists(tmp_path) == []


def test_every_built_package_pins_a_pax_writing_uv_build():
    """uv_build below 0.14 writes GNU tar headers into the sdist; PyPI will
    reject those. build.py fails on them, this catches the pin sooner."""
    try:
        import tomllib
    except ModuleNotFoundError:  # Python 3.10
        import tomli as tomllib

    package_dirs = [Path(".")] + list(build_script.DESIGN_TIME_PACKAGE_DIRS)
    for package_dir in package_dirs:
        pyproject = _REPO_ROOT / package_dir / "pyproject.toml"
        requires = tomllib.loads(pyproject.read_text())["build-system"]["requires"]
        assert requires == ["uv_build>=0.14,<0.15"], pyproject


def test_generated_projects_pin_a_pax_writing_uv_build():
    """Projects that `kindling repo init`/`package init` scaffold, or that the
    Poetry migration script writes, should build pax sdists too."""
    sources = [
        "packages/kindling_cli/kindling_cli/templates/pyproject.toml.j2",
        "scripts/migrate_domain_project_to_uv.py",
        "tests/local-project/pyproject.toml",
    ]
    for source in sources:
        pins = re.findall(r"uv_build[<>=!~][^\"']*", (_REPO_ROOT / source).read_text())
        assert pins == ["uv_build>=0.14,<0.15"], source
