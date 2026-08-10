# Deploying via Databricks Asset Bundle

`databricks.yml` + `resources/medallion.pipeline.yml` package
`lakeflow/` (bronze, silver, gold) as a single Lakeflow pipeline resource with
`dev`/`prod` targets. Every dataset in `lakeflow/*.py` already fully-qualifies
its own `catalog.schema.table` (bronze/silver/gold are three schemas under one
catalog), so there's no single default schema to set on the pipeline resource
itself — instead the catalog, landing volume path, and silver upsert strategy
are all threaded through as pipeline parameters (the resource's
`configuration:` block), read back in `lakeflow/*.py` via `spark.conf.get(...)`,
the same mechanism `silver.upsert_strategy` already used before this bundle
existed (see [layout.md](layout.md) for what that strategy
selects between). `databricks.yml`'s `variables:` block sets the per-target
values — notably `catalog`, which defaults to `spark_catalog` (the
local-only stand-in used throughout the README) but is overridden to a real
Unity Catalog catalog name for `dev`/`prod`.

`resources/landing.volume.yml` declares the Auto Loader's source as a
managed UC Volume, `catalog.landing.raw_events`, rather than a raw `s3://`
path — see "[Seeding the landing volume with sample
data](#seeding-the-landing-volume-with-sample-data)" below for how sample
files actually get in there.

The full contributor loop:

```
uv run pytest tests/ integration/        # local tests — the classic/ track
databricks bundle validate --strict -t dev     # config/schema check, no workspace calls beyond auth
databricks bundle deploy -t dev
databricks bundle run -t dev medallion --validate-only   # dry run: compiles the pipeline graph, writes nothing
databricks bundle run -t dev medallion                   # the real thing
```

`bundle validate` only checks `databricks.yml`/`resources/*.yml` — it can't
catch bugs in `lakeflow/*.py` itself, since those files aren't importable
locally (see [layout.md](layout.md)). `bundle run
--validate-only` is the actual dry run: it deploys and executes the pipeline
graph for real (imports, `@dp.table`/`create_auto_cdc_flow`/sink definitions
all run) without processing or writing any data. It's how the two bugs above
(`ModuleNotFoundError: No module named 'classic'` from a wrong `root_path`,
and the SEG/`ForEachBatch Sink` incompatibility) actually got caught — neither
was visible to `bundle validate` or to local `pytest`.

`bundle validate`/`deploy`/`run` need a real workspace: either
`databricks configure --profile dev` (matching the `workspace.profile: dev` in
`databricks.yml`) or `DATABRICKS_HOST`/`DATABRICKS_TOKEN` env vars. This repo
doesn't ship a workspace of its own, and CI (`.github/workflows/test.yml`)
only runs `uv run pytest tests/` — it has no workspace credentials configured,
so bundle validation isn't wired into CI, the same reasoning as gating Phase 5
(real-compute integration tests) behind a manual/credentialed trigger rather
than every PR. Run `databricks bundle validate --strict -t dev` locally (or
`-t prod`) before deploying.

## Seeding the landing volume with sample data

`databricks bundle deploy` creates the Volume (`resources/landing.volume.yml`)
but doesn't put anything in it — Auto Loader has nothing to pick up until you
land a file. `seed/landing_batch_1.json` and `seed/landing_batch_2.json` are
the same seed-row shape `integration/play_test.py` uses locally, split into
two batches specifically so you can prove the deployed pipeline behaves
incrementally, not just once — see "[Testing incremental (multi-batch)
streaming behaviour](testing.md#testing-incremental-multi-batch-streaming-behaviour)"
for why that distinction matters.

This is a manual step, not part of `bundle deploy`/`run` — same reasoning as
`bundle validate` not being wired into CI: it needs a real workspace, and
there's no seed data that's meaningful to commit as anything other than
throwaway fixtures.

`seed/seed_landing.sh <file> [-t target]` lands one file at a time and is
idempotent — it resolves `landing_path`/the workspace profile straight from
`databricks bundle validate`'s output rather than hardcoding them, so it
stays correct if `databricks.yml`'s variables or target overrides change, and
reruns with the same file overwrite the same destination path instead of
piling up duplicate copies.

```
seed/seed_landing.sh seed/landing_batch_1.json
databricks bundle run -t dev medallion

# land the second batch, then rerun — only the new event should show up in
# silver/gold, proving the checkpoint is actually incremental.
seed/seed_landing.sh seed/landing_batch_2.json
databricks bundle run -t dev medallion
```
