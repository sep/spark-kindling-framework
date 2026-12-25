#!/usr/bin/env python3
"""
Build Kindling wheels.

Produces one runtime wheel (spark-kindling) that contains every
``platform_*.py`` module and declares platform-specific deps under extras
(see ``[project.optional-dependencies]`` in the root pyproject.toml). Also builds the
design-time wheels: spark-kindling-cli, spark-kindling-sdk, and
kindling extension wheels — all produced with a single ``uv build`` per
package dir. Each build writes a source distribution and a wheel built from
it, so the wheel attached to the GitHub release is the one PyPI receives.

Replaces the pre-rename three-wheel-per-platform build; users now install
``spark-kindling[synapse]`` / ``[databricks]`` / ``[fabric]`` rather than
picking between three separate distributions.
"""

import gzip
import re
import shutil
import subprocess
import sys
from datetime import datetime
from os import environ
from pathlib import Path

DIST_DIR = Path("dist")
DESIGN_TIME_PACKAGE_DIRS = [
    Path("packages/kindling_sdk"),
    Path("packages/kindling_cli"),
    Path("packages/extensions/kindling_ext_adx"),
    Path("packages/extensions/kindling_ext_cosmos"),
    Path("packages/extensions/kindling_ext_databricks"),
    Path("packages/extensions/kindling_ext_databricks_autoloader"),
    Path("packages/extensions/kindling_ext_otel_azure"),
    Path("packages/extensions/kindling_ext_sdp"),
    Path("packages/extensions/kindling_ext_temporal"),
    Path("packages/extensions/kindling_ext_visualization"),
]

PLATFORM_FILES_TO_REMOVE = {
    "synapse": [
        "kindling/platform_databricks.py",
        "kindling/platform_fabric.py",
        "kindling/platform_standalone.py",
    ],
    "databricks": [
        "kindling/platform_synapse.py",
        "kindling/platform_fabric.py",
        "kindling/platform_standalone.py",
    ],
    "fabric": [
        "kindling/platform_synapse.py",
        "kindling/platform_databricks.py",
        "kindling/platform_standalone.py",
    ],
}


# Every tar header of a pax (POSIX.1-2001) archive carries the POSIX ustar
# magic; GNU tar writes "ustar  \0" instead. PyPI will require pax sdists, and
# uv_build writes them from 0.14 (the build-system pin), GNU headers before.
_POSIX_TAR_MAGIC = b"ustar\x0000"
_TAR_BLOCK = 512


def tar_header_magics(archive: Path) -> set[bytes]:
    """The magic field (bytes 257-264) of every header in a .tar.gz archive."""
    with gzip.open(archive) as stream:
        data = stream.read()
    magics: set[bytes] = set()
    offset = 0
    while offset + _TAR_BLOCK <= len(data):
        header = data[offset : offset + _TAR_BLOCK]
        if header == bytes(_TAR_BLOCK):
            break
        magics.add(header[257:265])
        size = int(header[124:136].split(b"\0")[0].strip() or b"0", 8)
        offset += _TAR_BLOCK + -(-size // _TAR_BLOCK) * _TAR_BLOCK
    return magics


def non_pax_sdists(dist_dir: Path) -> list[str]:
    """Names of the sdists in dist_dir that are not pax-format archives."""
    return [
        sdist.name
        for sdist in sorted(dist_dir.glob("*.tar.gz"))
        if tar_header_magics(sdist) != {_POSIX_TAR_MAGIC}
    ]


def get_version_from_pyproject() -> str:
    pyproject_path = Path("pyproject.toml")
    if not pyproject_path.exists():
        raise FileNotFoundError("pyproject.toml not found")
    content = pyproject_path.read_text()
    match = re.search(r'^version = "([^"]+)"', content, re.MULTILINE)
    if not match:
        raise ValueError("Could not find version in pyproject.toml")
    return match.group(1)


def ensure_uv_installed() -> None:
    environ.setdefault("UV_CACHE_DIR", "/tmp/uv-cache")
    Path(environ["UV_CACHE_DIR"]).mkdir(parents=True, exist_ok=True)
    try:
        subprocess.run(["uv", "--version"], capture_output=True, check=True)
    except (subprocess.CalledProcessError, FileNotFoundError):
        print("❌ Error: uv not found")
        print("Install it: pip install uv")
        sys.exit(1)


def build_runtime_wheel() -> tuple[str, int]:
    print("\n📦 Building spark-kindling runtime wheel...")
    result = subprocess.run(
        ["uv", "build", "--out-dir", str(DIST_DIR)], capture_output=True, text=True
    )
    if result.returncode != 0:
        raise RuntimeError(f"Error building runtime wheel:\n{result.stderr}")
    source_wheels = sorted(Path("dist").glob("spark_kindling-*.whl"))
    if not source_wheels:
        raise FileNotFoundError("No spark_kindling wheel produced in dist/")
    wheel_path = source_wheels[-1]
    size_kb = wheel_path.stat().st_size // 1024
    print(f"   ✅ Built: {wheel_path.name} ({size_kb}K)")
    return wheel_path.name, size_kb


def build_design_time_wheel(package_dir: Path) -> tuple[str, int]:
    package_name = package_dir.name
    print(f"\n📦 Building {package_name} wheel...")
    if not (package_dir / "pyproject.toml").exists():
        raise FileNotFoundError(f"Missing pyproject.toml in {package_dir}")
    package_dist = package_dir / "dist"
    if package_dist.exists():
        shutil.rmtree(package_dist)
    result = subprocess.run(
        ["uv", "build", "--out-dir", "dist"],
        cwd=package_dir,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Error building {package_name} wheel:\n{result.stderr}")
    wheels = sorted(package_dist.glob("*.whl"))
    if not wheels:
        raise FileNotFoundError(f"No wheel generated for {package_name}")
    source_wheel = wheels[0]
    output_path = DIST_DIR / source_wheel.name
    shutil.copy2(source_wheel, output_path)
    for sdist in package_dist.glob("*.tar.gz"):
        shutil.copy2(sdist, DIST_DIR / sdist.name)
    size_kb = output_path.stat().st_size // 1024
    print(f"   ✅ Built: {source_wheel.name} ({size_kb}K)")
    return source_wheel.name, size_kb


def main():
    print("🔥 Building Kindling wheels...")
    print(f"📅 Build time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    ensure_uv_installed()
    print("\n🧹 Cleaning previous builds...")
    if DIST_DIR.exists():
        shutil.rmtree(DIST_DIR)
    DIST_DIR.mkdir()

    results: list[tuple[str, str, int, bool]] = []

    try:
        wheel_name, size_kb = build_runtime_wheel()
        results.append(("spark-kindling", wheel_name, size_kb, True))
    except Exception as e:
        print(f"   ❌ Failed: {e}")
        results.append(("spark-kindling", "", 0, False))

    for package_dir in DESIGN_TIME_PACKAGE_DIRS:
        try:
            wheel_name, size_kb = build_design_time_wheel(package_dir)
            results.append((package_dir.name, wheel_name, size_kb, True))
        except Exception as e:
            print(f"   ❌ Failed: {e}")
            results.append((package_dir.name, "", 0, False))

    print("\n🎉 Build complete.")
    print(f"📍 Output directory: {DIST_DIR}")
    print("\n📦 Built packages:")
    for file_path in sorted(DIST_DIR.glob("*.whl")):
        size = file_path.stat().st_size // 1024
        print(f"   {file_path.name} ({size}K)")

    print("\n📊 Build summary:")
    for name, _wheel_name, size_kb, success in results:
        print(
            f"   {'✅' if success else '❌'} {name}: {size_kb}K"
            if success
            else f"   ❌ {name}: FAILED"
        )

    if not all(r[3] for r in results):
        print("\n❌ Some builds failed")
        sys.exit(1)

    non_pax = non_pax_sdists(DIST_DIR)
    if non_pax:
        print("\n❌ Source distributions not in pax tar format (PyPI will reject them):")
        for name in non_pax:
            print(f"   {name}")
        print('   Pin requires = ["uv_build>=0.14,<0.15"] in each package\'s [build-system].')
        sys.exit(1)

    print("\n💡 Install examples:")
    print("   pip install 'spark-kindling[synapse]'")
    print("   pip install 'spark-kindling[databricks]'")
    print("   pip install 'spark-kindling[fabric]'")
    print("   pip install 'spark-kindling[standalone]'  # local dev / CI")
    print("   pip install spark-kindling-cli")
    print("   pip install spark-kindling-sdk")
    print("   pip install spark-kindling-ext-visualization")
    print("\n📤 Next step:")
    print("   poe deploy       # Deploy to Azure Storage (testing)")
    print("   poe deploy --release latest  # Deploy from GitHub release (production)")


if __name__ == "__main__":
    main()
