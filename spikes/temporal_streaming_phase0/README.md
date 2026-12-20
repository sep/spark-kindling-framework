# Temporal streaming driver: Phase 0 spike (not for merge)

The local half of Phase 0 of
[temporal_streaming_driver.md](../../docs/proposals/temporal_streaming_driver.md)
(#397). `spike.py` runs one packed query (a `rate-micro-batch` tick source and
a Delta source) whose `foreachBatch` callback runs the chain computation and
merges events and episodes. Results are recorded on #397.

```bash
# classic Spark 3.5 (repo .venv)
PYTHONPATH=.:packages:packages/extensions/kindling_ext_temporal \
    .venv/bin/python spikes/temporal_streaming_phase0/spike.py --mode classic

# Spark 4 Connect (poe spark4-runtime builds .venv-spark4)
PATH="$PWD/.venv-spark4/bin:$PATH" PYSPARK_PYTHON="$PWD/.venv-spark4/bin/python" \
PYTHONPATH=.:packages:packages/extensions/kindling_ext_temporal \
    .venv-spark4/bin/python spikes/temporal_streaming_phase0/spike.py --mode connect
```

The platform half (Databricks classic and Connect-based compute, Fabric
Runtime 2.0, Synapse) still needs a run.
