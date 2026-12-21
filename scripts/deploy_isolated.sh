#!/bin/bash
# scripts/deploy_isolated.sh
#
# Build this checkout's wheels and deploy them, with the bootstrap script, to
# an isolated artifact-store path, the way CI does with its per-run
# AZURE_BASE_PATH. The shared root packages/ folder is not kept current, so
# system tests that install extensions need this.
#
# Prints only the base path on stdout (build and deploy output goes to
# stderr), so callers can capture it:
#
#   export AZURE_BASE_PATH="$(bash scripts/deploy_isolated.sh)"
#
# The path is dev/<short sha>, plus -dirty-<UTC timestamp> when the working
# tree has uncommitted changes. Override it by setting AZURE_BASE_PATH first.

set -euo pipefail

if [ -z "${AZURE_BASE_PATH:-}" ]; then
    sha="$(git rev-parse --short HEAD)"
    if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
        sha="${sha}-dirty-$(date -u +%Y%m%dT%H%M%SZ)"
    fi
    AZURE_BASE_PATH="dev/${sha}"
fi
export AZURE_BASE_PATH

{
    echo "📦 Building wheels for AZURE_BASE_PATH=${AZURE_BASE_PATH}"
    bash scripts/build_platform_wheels.sh
    python scripts/deploy.py
} >&2

echo "${AZURE_BASE_PATH}"
