# CLAUDE.md

Orientation for AI agents working in this repo. It covers this repo's own
conventions only — how layers/tests/tracks are structured and how to extend
them consistently. It does not cover Databricks/Lakeflow platform knowledge
in general; that's out of scope here regardless of what else might be
available in a wider workspace.

For anything beyond orientation, read the docs, don't guess:
- [docs/get-started.md](docs/get-started.md) — env setup, running tests
- [docs/layout.md](docs/layout.md) — classic vs. Lakeflow tracks, migrating a
  brownfield pipeline to Lakeflow, merge vs. managed CDC, batch vs. streaming
  gold
- [docs/testing.md](docs/testing.md) — testing philosophy, incremental
  streaming behaviour, known gaps, keeping streaming tests fast
- [docs/deployment.md](docs/deployment.md) — Databricks Asset Bundle deploy
  loop, seeding the landing volume

## Layer structure

Bronze → silver → gold, each with two parallel implementations kept in sync
by construction — see [docs/layout.md](docs/layout.md) for why:

- `classic/<layer>/*.py` — hand-rolled `foreachBatch`/`trigger(availableNow)`.
  Every layer follows the same shape:
  - a `@dataclass` **`<Layer>Context`** holding source/destination
    `catalog`/`schema`/`table` names and any `checkpoint`/`schema` (Auto
    Loader schema-location) paths — no hardcoded paths inside the
    transformation logic itself, everything flows through this.
  - a **`Transformations`** class (plus `MetastoreOps` where DDL is needed,
    e.g. `classic/silver/play.py`) of `@staticmethod`s: pure, unit-testable
    functions (`prefix_user_id`, `aggregate_minutes_viewed_by_user`, ...)
    plus thin orchestration methods (`PropagateData`, `RefreshGold`) that
    wire those pure functions into a `readStream`/`writeStream`/`foreachBatch`
    call using the `Context`.
- `lakeflow/<layer>.py` — the same flow as Lakeflow Declarative Pipelines
  (`@dp.table` / `@dp.materialized_view` / `dp.create_auto_cdc_flow`).
  These import `Transformations`/`MetastoreOps` **directly from
  `classic/`** rather than reimplementing them — see [docs/layout.md
  "What this implies for upgrading a brownfield pipeline to
  Lakeflow"](docs/layout.md#what-this-implies-for-upgrading-a-brownfield-pipeline-to-lakeflow).
  Not locally importable or covered by `pytest` (`pyspark.pipelines` needs
  pyspark 4.1+, this project pins 4.0.0) — validated only via `databricks
  bundle validate`/`run`, see [docs/deployment.md](docs/deployment.md).

`tests/<layer>/*_test.py` mirrors `classic/<layer>/` file-for-file (e.g.
`classic/silver/play.py` ↔ `tests/silver/play_test.py`). `integration/`
mirrors the whole `classic/` flow end-to-end in one test module. `lakeflow/`
has no mirrored test directory, for the reason above.

Every directory under `classic/`, `tests/`, and `integration/` has an
`__init__.py` — that's what makes them packages for both importing and
[pytest test-scope isolation](https://docs.pytest.org/en/7.1.x/how-to/fixtures.html).
A new layer needs one too.

## Module-scoped-fixture rule

Every `*_context`/checkpoint-bearing fixture in `tests/<layer>/` is
`scope="module"`, with the checkpoint path reused across every test function
in that file — deliberately, so later tests in the module resume the same
streaming query instead of starting fresh. This is what makes tests like
`test_stream_load_picks_up_new_batch_only` able to prove incremental
behaviour at all: land more data after an earlier test already ran the
query, rerun it, assert only the new rows show up. Full rationale in
[docs/testing.md](docs/testing.md#testing-incremental-multi-batch-streaming-behaviour)
— don't skip it when adding a streaming layer; a single end-to-end test
can't catch a broken checkpoint.

`spark` itself is `scope="session"` (`tests/conftest.py` /
`integration/conftest.py`) — one shared local `SparkSession` for the whole
run. Don't add a second `spark` fixture; extend the existing one if a new
layer needs different session config.

## Adding a new layer

1. `classic/<layer>/__init__.py` (empty) + `classic/<layer>/<name>.py` with
   a `<Layer>Context` dataclass and a `Transformations` class, following the
   shape above. Reuse an existing layer's file as the template — the
   `Context` fields and the `Transformations`/orchestration split should
   look the same regardless of layer.
2. `tests/<layer>/__init__.py` (empty) + `tests/<layer>/<name>_test.py`:
   - unit-test every pure `Transformations` method directly against a
     static `spark.createDataFrame(...)`, no streaming query involved, same
     as `StreamingAggregation.windowed_minutes_viewed`'s test in
     `tests/gold/streaming_play_test.py`.
   - if the layer is streaming, module-scoped `*_context`/checkpoint
     fixtures (see above) plus at least one "second batch" test proving the
     checkpoint makes reads incremental, not just a single
     `trigger(availableNow=True)` run.
3. If the layer belongs in the end-to-end flow, wire it into
   `integration/play_test.py` alongside bronze/silver/gold.
4. Optionally mirror it in `lakeflow/<layer>.py`, importing
   `Transformations`/`MetastoreOps` from `classic/<layer>/<name>.py`
   unmodified rather than reimplementing — see [docs/layout.md](docs/layout.md).
   `resources/medallion.pipeline.yml`'s `libraries.glob` already covers all
   of `lakeflow/**`, so a new file there needs no bundle-resource change
   unless it introduces a new pipeline `configuration` parameter (then also
   add it to `databricks.yml`'s `variables:` block, per how `landing_path`/
   `silver_upsert_strategy` are wired).
5. Run `uv run pytest tests/ integration/` before anything else — nothing
   under `lakeflow/` is locally testable, so it's not a substitute for step 2.
