# Locked App Releases

**Status:** Proposal
**Created:** 2027-01-02
**Related:** `runtime_manifest.md` (the run records that would name the
release), `databricks_bundle_deployment.md` (`kindling bundle build`, which
already stages wheels and a manifest for Lakeflow), issue #333 (Databricks
serverless jobs), issue #247 (durable run records), `kindling_core_runner_split.md`,
`scripts/check_extension_runtime_packages.py` and
`packages/kindling/supported_runtimes.py` (the runtime package matrix).

## Problem

An app deployed to Synapse, Fabric or Databricks does not run a fixed set of
packages. The set is put together at run time, from whatever the environment
holds at that moment:

- **One shared wheel folder per environment.** `kindling runtime deploy`
  uploads Kindling and the chosen extensions to `{root}/packages/`, and
  `kindling package deploy` uploads domain packages to the same folder.
  `kindling app deploy` uploads only the app's files, to `data-apps/<app>/`.
- **Kindling's version comes from config.** Bootstrap installs the
  `spark_kindling` wheel at `kindling_version`, which defaults to `latest`.
- **Domain wheels resolve to the highest version present.** Each entry in an
  app's `lake-reqs.txt` resolves to the best matching wheel in the shared
  folder (`DataAppManager._find_best_wheel`, `data_apps.py:1273`), so deploying
  a new version of a shared package changes what every app using it installs
  on its next run.
- **Third-party packages come from PyPI during the run.** The app's
  `requirements.txt` is installed with `pip install` when the app starts
  (`_install_pypi_dependencies`, `data_apps.py:1160`), unpinned unless the
  file pins them.

This has four consequences:

1. **Apps are not isolated from each other.** One environment effectively runs
   one Kindling version, and a domain package deployed for one app reaches all
   of them.
2. **Nothing can be reproduced or promoted.** No artifact records "the set that
   passed staging", so production can't be given exactly that set, and there
   is nothing to roll back to. The workspace `uv.lock` pins everything, but only
   on the developer's machine.
3. **Runs depend on the network and can drift.** Each run resolves again, so
   two runs of the same deployment can install different versions, and a run
   fails when PyPI is unreachable. Synapse workspaces with data exfiltration
   protection (DEP) can't install from public repositories at all
   ([Synapse pool packages][synapse-pool]).
4. **Conflicts surface late.** A requirement that conflicts with the runtime's
   own packages is found during the run. The bootstrap then keeps the runtime's
   key packages where it can, and replaces them, with a warning, where it
   can't.

The one path that already ships a fixed set is the Lakeflow bundle:
`kindling bundle build` stages the wheels and writes a `manifest.json`. This
proposal brings the same idea to regular app deploys on all three platforms.

## Goals

- An app runs a set of packages fixed at build time: Kindling, its extensions,
  the domain packages and their third-party dependencies, at exact versions,
  checked by hash.
- Two apps, or two versions of one app, can run different Kindling versions in
  the same environment.
- The set that passed in one environment can be promoted to the next unchanged,
  and rolled back.
- A run installs without reaching PyPI.
- Conflicts with the target runtime are reported when the release is built.

## Non-goals

- Replacing the current deploy path. `lake-reqs.txt`, `runtime deploy` and the
  shared `packages/` folder keep working; releases are opt-in.
- Managing the platform runtime itself (Spark, Delta, the JVM). PySpark and
  Delta always come from the runtime.
- Lakeflow. `kindling bundle build` already covers it; the two should share
  code where they can, but this proposal does not change bundles.

## Proposal

### The release

A release is an immutable folder that holds everything one app needs beyond
the platform runtime:

```
{root}/releases/<app>/<release-id>/
  manifest.json        # app, app version, git SHA, target runtime, every
                       # package with version and SHA-256, build time
  requirements.lock    # exact pins with --hash entries, in install order
  wheels/              # every wheel the lock names: spark_kindling,
                       # extensions, domain packages, third-party dependencies
  app/                 # the app's files, as `app deploy` uploads them today
{root}/releases/<app>/current.json   # {"release_id": "..."}: the live release
```

`{root}` is the environment's artifacts root, the same `--dest` that
`runtime deploy` writes to.

The release ID is a short SHA-256 over the lock, the wheels and the app files,
so the same inputs always give the same ID and a changed input always gives a
new one. This is the same format as a `.kda` archive carrying its wheels: the
release can be written as a `.kda` with a new `kda_version`, and unpacked into
the folder above on deploy, so there is still one app artifact type.

A release targets one runtime from `kindling.supported_runtimes`
(`dbr17.3`, `fabric2.0` or `synapse3.5`), because they ship different Python
versions (3.12, 3.13 and 3.11), and compiled wheels differ by Python version.

### Building a release

`kindling release build <app> --runtime <name>`:

1. Resolves the app's dependencies from the workspace: the packages the app
   imports (workspace members), `kindling.extensions`, and the app's
   `requirements.txt`. `spark-kindling` comes from the version the repo root
   pins. Wheels named in `lake-reqs.txt` that aren't workspace members are
   fetched from the environment's `packages/` folder at build time.
2. Resolves the whole set for the target runtime: its Python version, with the
   runtime's key packages pinned at the versions it ships. This is the same
   resolution `scripts/check_extension_runtime_packages.py` already does for
   extensions (`uv pip compile` with the runtime pins from
   `supported_runtimes.py`). PySpark and Delta are excluded.
3. Builds wheels for the workspace packages (`uv build`) and downloads the
   pinned third-party wheels for the target platform (Linux x86_64, the
   runtime's Python).
4. Writes the lock with hashes, the manifest and the app files.

A resolution that would have to replace one of the runtime's key packages
fails the build and names the package, the version the runtime ships and the
requirement that conflicts. Today that conflict is found during a run.

### Installing a release

Given a release ID, bootstrap installs the release and nothing else:

```
pip install --no-index --find-links <release>/wheels \
  --require-hashes --no-deps -r <release>/requirements.lock
```

No `latest` lookup, no shared `packages/` folder and no PyPI. Before
installing, bootstrap compares the runtime's key package versions with the
ones the release was resolved against, and warns (or fails, see *Open
questions*) on a mismatch, since runtimes such as Fabric 2.0 update in place.

The runtime manifest (`system.runs`) already records installed versions; it
gains the release ID, so every run and every provenance-stamped row can be
traced back to the exact release.

### Deploy, promote, roll back

| Command | Effect |
| --- | --- |
| `kindling release build <app> --runtime <name>` | Build a release locally, under `dist/releases/`. |
| `kindling release deploy <app> [--release <id>] [--activate]` | Upload a release to the environment's artifacts root; `--activate` makes it live. |
| `kindling release promote <app> --release <id> --from <root> --to <root>` | Copy a release between environments by ID, then activate it in the target. |
| `kindling release activate <app> <id>` / `release rollback <app>` | Move the `current` pointer; rollback returns to the previous release. |
| `kindling release list <app>` | Releases in the environment, with the live one marked. |
| `kindling release diff <app> <id-a> <id-b>` | Packages added, removed and changed between two releases. |

`app run` and `runner register` gain `--release <id|current>`. A job registered
with `current` resolves the pointer when each run starts, so promoting or
rolling back takes effect without re-registering the job. A release ID pins it.

### Platform integration

Installing from the release folder during bootstrap works on all three
platforms, and is the default. Kindling already installs extension wheels
this way on each of them. Each platform also has its own mechanism, with
different trade-offs:

**Databricks.**

- *Classic job compute:* attach the release's wheels as task `libraries`
  (`/Volumes/...` paths), so the cluster installs them before the driver
  starts. A new job cluster per run, which is already the default when no
  cluster ID is set, keeps runs from sharing an environment. On a shared
  existing cluster, libraries are cluster-wide, so the bootstrap install stays
  the default there.
- *Serverless jobs:* the job's `environments` spec takes dependencies in any
  format valid in a requirements file, including `-r` paths and wheels in Unity
  Catalog volumes, and each task references one by `environment_key`
  ([Databricks serverless environment][dbx-serverless]). A release maps onto
  one environment directly. This is what issue #333 needs to support
  serverless for `app run` and `runner register`. The documentation warns
  against installing PySpark on serverless; the release never includes it.

**Fabric.**

- *Default:* the bootstrap install from the release folder.
- *Option:* a Fabric Environment item accepts custom `.whl` libraries and is
  attached to a Spark job definition through `environmentArtifactId`, which
  `FabricAPI.create_job` already sets from `environment_id`
  ([Fabric library management][fabric-libs]). Publishing a release into an
  Environment suits frequently run apps. Environments publish in either a
  quick or a full mode, with different startup costs; which one fits, and
  whether to use one Environment per app or per release, is an open question.

**Synapse.**

- *Default:* the bootstrap install from the release folder. Pool-level
  packages apply to every notebook and job on the pool, so they don't isolate
  apps ([Synapse pool packages][synapse-pool]). Session-scoped packages are
  per session but are meant for notebooks, and inline `%pip` is disabled in
  pipeline runs ([Synapse session packages][synapse-session]). Kindling's
  bootstrap installs with a `pip` subprocess instead, which works in the Livy
  batches it submits today.
- DEP-enabled workspaces can't install from public repositories, so an offline
  install from the release folder is the only way to run third-party
  dependencies there without pool-level packages.

### Strict isolation with `spark.archives` (Synapse only, spike first)

Spark 3.1 and later can ship a packed Python environment with a job:
`spark.archives` unpacks an archive in each executor's working directory, and
`spark.pyspark.python` points the Python workers at the interpreter inside it
([PySpark package management][spark-packaging]). Every Python worker then runs
the release's environment instead of the cluster's, with nothing installed on
the pool.

It is only an option for Synapse:

- It must be set when the session starts. That rules out notebooks and
  existing clusters, and leaves batch submissions that Kindling builds: the
  Spark job definition payload already carries `archives` and `conf`
  (`platform_synapse.py:602`), and the ad hoc Livy batch carries `conf`
  (`platform_synapse.py:484`).
- Databricks manages Python itself and points to libraries and environments
  instead.
- Fabric Spark job definitions don't accept Spark configuration
  (`platform_fabric.py:650`); it would have to come from an Environment.

It also has costs:

- **The archive must match the cluster.** venv-pack links to the base
  interpreter rather than including it, so every node needs the same Python at
  the same path; conda-pack includes the interpreter, at the cost of size.
- **It must leave PySpark and Delta out**, since they have to match the
  runtime's JVM jars. What's left is often hundreds of MB, downloaded by every
  executor at startup.
- **It loses the platform's own Python packages.** Kindling uses
  `notebookutils`/`mssparkutils` on Synapse for storage and secrets. They live
  in the base environment, and a fully isolated interpreter can't import them
  unless they are packed too.

The last point decides it. Build this mode only if a spike shows that
`notebookutils` works from a packed environment on Synapse 3.5; otherwise drop
it, because the bootstrap install already gives reproducibility and isolation
between apps.

## Compatibility

Releases are opt-in. An app deployed with `kindling app deploy` and run without
`--release` behaves exactly as today. An environment can hold both kinds of
app: a release never reads the shared `packages/` folder, and the shared
folder never sees a release's wheels.

## Phases

1. **Build and install.** `release build` (with the build-time runtime check)
   and `release deploy`; bootstrap installs a release by ID; `app run
   --release <id>`; the release ID in `system.runs`.
2. **Promote and roll back.** The `current` pointer, `release activate`,
   `promote`, `rollback`, `list` and `diff`; `runner register --release`.
3. **Databricks native.** Task `libraries` for job clusters and the
   `environments` spec for serverless jobs (issue #333).
4. **Fabric Environments** (optional), after deciding the open questions.
5. **Synapse `spark.archives`** (optional), only if the spike succeeds.

## Open questions

- **Runtime drift.** When the runtime's key packages no longer match the ones
  a release was resolved against, should bootstrap warn and continue, or fail?
  Fabric and Databricks both update runtimes in place.
- **Multi-runtime apps.** One release per runtime keeps resolution simple. Is
  there an app that must run the same release on two platforms, which would
  need a release with one lock per runtime?
- **Retention.** How many releases per app to keep in an environment, and
  whether `release cleanup` removes only ones no registered job pins.
- **Fabric Environments.** One Environment per app, updated per release, or one
  per release? Quick or full publishing mode?
- **The `kindling_version` setting.** With a release, the Kindling version
  comes from the lock. Should a `kindling_version` that disagrees be an error?

## Unverified

- That a `pip` subprocess in the bootstrap works in a Synapse Spark job
  definition triggered by a Synapse Pipeline, as it does in the Livy batches
  Kindling submits. The Synapse documentation disables inline `%pip` in
  pipeline runs but says nothing about a subprocess.
- That `notebookutils`/`mssparkutils` can be imported from a packed
  environment on Synapse 3.5 (the `spark.archives` spike).
- The install time of a Fabric Environment in each publishing mode, with a
  release's worth of wheels.

[dbx-serverless]: https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/dependencies
[fabric-libs]: https://learn.microsoft.com/en-us/fabric/data-engineering/environment-manage-library
[synapse-pool]: https://learn.microsoft.com/en-us/azure/synapse-analytics/spark/apache-spark-manage-pool-packages
[synapse-session]: https://learn.microsoft.com/en-us/azure/synapse-analytics/spark/apache-spark-manage-session-packages
[spark-packaging]: https://spark.apache.org/docs/4.0.0/api/python/tutorial/python_packaging.html
