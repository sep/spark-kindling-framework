# CI/CD Pipeline Setup Guide

This document describes how CI/CD works in the current repository state.

## Current Workflow Triggers

The main workflow is `.github/workflows/ci.yml`.

It runs on:

- push to `main` and `develop`
- pull requests targeting `main`
- release tags (`v*`)
- manual `workflow_dispatch`

## What Runs When

### On Push / Pull Request

These lanes run as part of normal CI:

- build CI container image (`.github/Dockerfile.ci` installs uv 0.12.20 and
  runs `uv sync --frozen --no-install-project` into `/workspace/.venv`, with
  `UV_PROJECT_ENVIRONMENT=/workspace/.venv` and `UV_NO_SYNC=1` set so later
  `uv run` calls reuse that environment)
- unit tests / quality lanes
- integration tests
- KDA packaging tests
- Spark 4 tests (`poe test-spark4`, classic and Spark Connect legs) when the
  change is classified as runtime (anything other than CLI/SDK/docs-only);
  they run in an isolated `.venv-spark4` (see
  [Testing: Spark 4 Lane](testing.md#spark-4-lane))
- summary reporting

### On Release Tags

Release tags are classified from the files changed since the previous version
tag. CI uses that classification to choose the slowest required validation lane:

- runtime releases build wheels, stage candidate artifacts, run Synapse/Fabric/Databricks system tests, then publish the release
- CLI releases build and publish wheels after unit, integration, quality, and security gates, but skip cloud system tests
- SDK releases build and publish wheels after unit, integration, quality, and security gates, but skip cloud system tests
- docs/proposal-only tags publish release notes without wheel assets

Workflow, build-script, runtime package, build-config, and system-test changes
are treated as runtime releases. Unknown paths also take the runtime path.

That means pushes to `main` do **not** automatically run full system tests in
current CI. System tests are reserved for runtime release tags and
`workflow_dispatch`.

### On Manual Dispatch

Manual `workflow_dispatch` always takes the runtime path so it can be used for
ad hoc end-to-end validation without cutting a release.

## Authentication Model

The workflow uses Azure service-principal authentication, not storage-account keys.

Shared Azure auth secrets used by deploy/system-test lanes:

- `AZURE_TENANT_ID`
- `AZURE_CLIENT_ID`
- `AZURE_CLIENT_SECRET`

Shared storage variables:

- `AZURE_STORAGE_ACCOUNT`
- `AZURE_CONTAINER`

Additional platform secrets used by system tests:

- `FABRIC_WORKSPACE_ID`
- `FABRIC_LAKEHOUSE_ID`
- `SYNAPSE_WORKSPACE_NAME`
- `SYNAPSE_SPARK_POOL_NAME`
- `DATABRICKS_HOST`
- `DATABRICKS_CLUSTER_ID`
- platform Key Vault / test resource secrets already referenced in the workflow

### Where the secrets live

The system-test, deploy and Databricks jobs run in the `testing` GitHub
environment. Its secrets (`AZURE_*`, `DATABRICKS_*`, `FABRIC_*`,
`SYNAPSE_*` and the `CONFIG__*` overrides) take precedence over the
repository secrets of the same name. Updating only the repository secret
changes nothing for those jobs. Set both:

```bash
gh secret set AZURE_CLIENT_SECRET            # repository level
gh secret set AZURE_CLIENT_SECRET --env testing
```

### Service-principal secret rotation

The service principal has a single client secret, `kindling-ci`, which
expires on 2027-12-21. When it expires or is removed, every deploy and
system-test lane fails with `AADSTS7000215: Invalid client secret`. A
pull-request run doesn't show this, because pull requests skip the cloud
lanes. To rotate it, an owner of the app registration runs:

```bash
az ad app credential reset --id <AZURE_CLIENT_ID> --append \
  --display-name kindling-ci --years 1 --query password -o tsv
```

Store the output in both secret levels above and in your local `.env`, and
never print it. Then dispatch `databricks-system-tests.yml` to confirm the
new secret works.

### Databricks CI cluster

`DATABRICKS_CLUSTER_ID` names an all-purpose cluster, `kindling-ci-uc`:
Databricks Runtime 17.3 LTS, standard (shared) access mode, two workers,
120-minute auto-termination. The cluster must be **pinned**. Databricks
permanently deletes an unpinned all-purpose cluster 30 days after it
terminates. System tests run only on runtime release tags and manual
dispatch, so a quiet month is enough to lose the cluster. The CI service
principal needs `CAN_RESTART` on it so the preflight can start it. When
recreating it, update `DATABRICKS_CLUSTER_ID` at both secret levels.

## Artifact Flow

The repo now builds and deploys a combined runtime wheel:

- `spark_kindling-<version>-py3-none-any.whl`
- `spark_kindling_cli-<version>-py3-none-any.whl`
- `spark_kindling_sdk-<version>-py3-none-any.whl`

For runtime release/manual system-test runs, CI:

1. builds wheel artifacts
2. downloads them into `dist/`
3. deploys them to Azure storage with `poe deploy`
4. passes the resolved `AZURE_BASE_PATH` into system tests
5. attaches wheels to the GitHub release only after all platform lanes succeed

For CLI- or SDK-only release tags, CI still builds and smoke-tests the wheel
artifacts, then attaches them after unit, integration, quality, and security
gates pass.

## Local Parity Commands

The repo tasks that map most closely to CI are:

```bash
uv sync
poe test-unit
poe test-integration
poe test-system --platform synapse
poe build
poe deploy
```

## Manual System Test Dispatch

`workflow_dispatch` supports targeted system-test runs and worker overrides.
The workflow exposes inputs for:

- platform selection
- xdist worker count override
- poll interval override
- stdout stream max wait override
- completion timeout override

That is the supported path for ad hoc end-to-end validation without cutting a release.
