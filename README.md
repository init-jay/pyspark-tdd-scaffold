# pyspark-tdd-scaffold
example project demonstrating test driven pyspark structured streaming development with local testing capability

we are using [deltalake medallion architecture](https://databricks.com/it/glossary/medallion-architecture) in this example, but the considerations and benefits apply more generally

### Landing Mechanism

this codebase assumes files arrive in a landing layer (s3 bucket), i.e. push based ingestion.

optionally we can modify this into a pull based ingestion design by changing the bronze layer logic to pull data (e.g. from a kafka topic)

## Dev Environment setup

This repo has no devcontainer of its own. It's developed as a sibling checkout
bind-mounted into the [`brickpit`](https://github.com/init-jay/brickpit)
devcontainer, which provides the Linux runtime (JDK for the local Spark JVM,
`uv`, etc.) and runs this repo's test suite from there.

To get set up:

1. Clone this repo as a sibling of `brickpit` on the host, e.g.
   `~/code/brickpit` and `~/code/pyspark-tdd-scaffold`.
2. Open `brickpit.code-workspace` from the `brickpit` checkout in VS Code and
   start its devcontainer — this repo appears bind-mounted alongside it.

`brickpit`'s devcontainer `postCreateCommand` runs `uv sync --extra dev` in
this repo automatically, so `uv run pytest tests/` works immediately once the
container is up.

## Project Layout

each sub directory contains an `__init__.py`, which configures them as packages to facilitate importing and [test scope isolation](https://docs.pytest.org/en/7.1.x/how-to/fixtures.html)

`classic` contains the pre-Lakeflow `foreachBatch`/`trigger(availableNow)` processing code
`lakeflow` contains the same pipeline expressed as Lakeflow Declarative Pipelines — see "Two ways to run this pipeline" below
`tests` contains the tests

```
.
├── classic
│   ├── bronze
│   │   └── *.py
│   ├── silver
│   │   └── *.py
│   └── gold
│       ├── batch_play.py
│       └── streaming_play.py
├── lakeflow
│   ├── bronze.py
│   ├── silver.py
│   └── gold.py
├── databricks.yml
├── resources
│   ├── medallion.pipeline.yml
│   └── landing.volume.yml
├── seed
│   ├── seed_landing.sh
│   ├── landing_batch_1.json
│   └── landing_batch_2.json
├── tests
│   ├── bronze
│   │   └── *_test.py    
│   ├── silver 
│   │   └── *_test.py
│   ├── gold 
│   │   ├── batch_play_test.py
│   │   └── streaming_play_test.py
└── integration    

```

`classic/gold/` has two implementations of the same aggregation — see
"Two ways to implement gold: batch vs. streaming" below.

`databricks.yml` / `resources/medallion.pipeline.yml` deploy
`lakeflow/` as a pipeline — see "Deploying via Databricks Asset Bundle" below.
`seed/` has sample data for the landing volume the deployed pipeline reads
from — see "Seeding the landing volume with sample data".
## Considerations

### Unit Testing

*code should be modularised so that new functionality can be validated by `unit tests` in isolation*

- easy for someone unfamiliar with project/repo to start contributing indepedently
- easy to verify test cases against specification
- pytest `fixture` scopes should be set to `module`
  
### Integration Testing

*repo should be logically laid out so that pipeline can be validated end-to-end by `integration tests`*

- easy for reviewers to rule out any regression in functionality
- pytest `fixture` scopes should be set to `module`

### Testing incremental (multi-batch) streaming behaviour

A streaming query that's only ever exercised with a single
`trigger(availableNow=True)` run is, from the test's point of view,
indistinguishable from a batch job — nothing in a single-batch test can catch
a bug where the checkpoint isn't advancing correctly, or where a rerun
reprocesses data it's already seen.

Every `*_context` fixture in `tests/bronze/`, `tests/silver/`, and
`tests/gold/` is `scope="module"`, and each context's `checkpoint` path is a
single directory reused by every test function in that module. That's
deliberate: it means the second (and third, ...) test in a module that calls
`AutoLoad.WriteData` / `Transformations.PropagateData` is genuinely resuming
the same streaming query where the previous test left off, not starting
fresh. That's what lets tests like `test_stream_load_picks_up_new_batch_only`
(bronze) and `test_dupes_do_not_propagate` /
`test_new_events_propagate_on_next_batch` (silver) actually prove incremental
behaviour: land more source data *after* an earlier test has already run the
query once, rerun it, and assert only the new data shows up — nothing from
the earlier batch gets reprocessed or duplicated.

If you add a new streaming layer, give it at least one test shaped like
this, not just a single end-to-end run.

### Known gap: the AutoLoader read path is untested

`AutoLoad.ReadSource` in `classic/bronze/play.py` (the `cloudFiles`
Autoloader read) is never exercised by any test in this repo, unit or
integration. `cloudFiles` only runs on Databricks Runtime, so every bronze
test builds its own `spark.readStream.schema(...).format("json")` source
instead and calls `AutoLoad.WriteData` directly — see the docstring on
`ReadSource` and the `infer_schema` fixture in `tests/bronze/play_test.py`.
This is a real, currently-unclosed gap, not an oversight to route around
locally: schema inference, `cloudFiles.schemaEvolutionMode`, and
`_rescued_data` handling all only mean something against a real Autoloader
source. Closing it needs real compute (Databricks Connect against a
workspace), which is tracked as its own phase in `plan.md` (Phase 5) rather
than faked locally. "Seeding the landing volume with sample data" below lets
you exercise `lakeflow/bronze.py`'s equivalent `cloudFiles` read manually
against a real deployed pipeline — useful for a sanity check, but that's a
one-off manual run, not the automated coverage Phase 5 is for.

## Two ways to run this pipeline

- **Classic** (`classic/`) — hand-rolled `foreachBatch` + `trigger(availableNow=True)`,
  explicit checkpoint/schema-location plumbing via the `*Context` dataclasses,
  a hand-rolled `DeltaTable.merge` for the silver upsert. Full control. This
  is what's implemented and tested end-to-end today, and it's *the*
  pre-Lakeflow way of building this kind of pipeline — the pattern most
  existing (brownfield) Databricks pipelines are still written in.
- **Lakeflow Declarative Pipelines** (`lakeflow/`, formerly DLT) — the same
  bronze → silver → gold flow expressed as `@dp.table` / `@dp.materialized_view`
  datasets. Managed orchestration, automatic checkpoint/schema-location
  handling, and built-in data-quality expectations (`@dp.expect_or_drop`)
  instead of reimplementing them. The silver upsert itself is further
  config-selectable within this track — see below.

Both wrap the *same* pure transform functions —
`Transformations.prefix_user_id`, `Transformations.aggregate_minutes_viewed_by_user`,
etc. — so the unit tests in `tests/` cover the actual logic identically
regardless of which track runs it in production. Nothing under `lakeflow/`
has its own test suite: `pyspark.pipelines` isn't part of the `pyspark==4.0.0`
pinned for this project (it ships with the Databricks Runtime pipeline
execution context; OSS PySpark only gained it in 4.1+), so those files aren't
importable locally at all. They're validated by `databricks bundle validate`
and by deploying and running an actual pipeline update, not by `pytest` — see
"Deploying via Databricks Asset Bundle" below.

### What this implies for upgrading a brownfield pipeline to Lakeflow

`lakeflow/bronze.py`, `silver.py`, and `gold.py` don't reimplement any
transformation logic — they `import` it straight from `classic/`
(`Transformations.prefix_user_id`, `Transformations.merge_into_target`,
`Transformations.aggregate_minutes_viewed_by_user`, `MetastoreOps`, all
unmodified) and only replace the orchestration around it: `writeStream.foreachBatch`
becomes `@dp.table`/`@dp.foreach_batch_sink`, a hand-rolled `DeltaTable.merge`
becomes an optional `dp.create_auto_cdc_flow`, explicit checkpoint/schema-location
plumbing goes away entirely. That split is deliberate, and it's also the
realistic shape of migrating an existing brownfield pipeline written the
"classic" way: the transformation layer — the actual business logic, and
usually the part with the most test coverage and the most institutional
knowledge baked into it — carries over essentially as-is, because none of it
was ever coupled to `foreachBatch`/checkpoints/triggers in the first place.
The migration work concentrates almost entirely in the orchestration/glue
layer, which is exactly the boundary `classic/`'s own `Transformations`/
`*Context` split was already drawing before Lakeflow entered the picture. A
pipeline that *hasn't* kept transforms and orchestration cleanly separated is
where a Lakeflow migration gets expensive — untangling that split first is
effectively what this repo already did by construction.

### When to still reach for a hand-rolled merge vs. the managed CDC flow

`Transformations.merge_into_target`'s `DeltaTable.merge` (classic) and
`dp.create_auto_cdc_flow` (Lakeflow) both implement the same "upsert by
`event_id`, latest `event_time` wins" logic here, but they're not
interchangeable in general:

- Default to `create_auto_cdc_flow` for new work — SCD Type 1/2 handling,
  delete/truncate semantics, and out-of-order sequencing are all built in and
  don't need reimplementing.
- Reach for a hand-rolled `merge` when the upsert condition isn't a simple
  key match — e.g. it also needs to join against other tables, apply
  different logic per matched row via `whenMatchedUpdate(condition=..., set=...)`,
  or chain multiple `whenMatched`/`whenNotMatched` clauses with different
  conditions. `create_auto_cdc_flow` covers the common CDC shape, not
  arbitrary merge logic.

`lakeflow/silver.py` demonstrates both from the *same* source file, selected
via the `silver.upsert_strategy` pipeline parameter (`spark.conf.get(...)`,
set through the deployment bundle's `configuration`, not a value you'd edit
in the file):

- **`auto_cdc`** (default) — `dp.create_auto_cdc_flow`, with the pipeline
  creating and owning `spark_catalog.silver.player` as a managed streaming
  table. Matches the "default to `create_auto_cdc_flow` for new work"
  guidance above, and it's the only one of the two confirmed to actually run
  — see below.
- **`merge`** (opt-in) — the same `DeltaTable.merge` as the classic track,
  run through a `@dp.foreach_batch_sink` instead of a hand-rolled
  `writeStream.foreachBatch`. Exists specifically to show a Lakeflow
  pipeline isn't all-or-nothing on managed CDC, even though
  `create_auto_cdc_flow` is the better default for new work per the guidance
  above — doubly so now that it's also the one confirmed to work everywhere.
  Because a `ForEachBatch Sink` merges into a table the pipeline doesn't
  own, the target must already exist — e.g. via
  `MetastoreOps.create_delta_table`, reused unmodified from the classic
  track.

**`merge` failed outright against a real Databricks Free Edition workspace**
— confirmed via `databricks bundle run -t dev medallion --validate-only`:
`[SINKS_NOT_SUPPORTED_IN_SEG] ... Supported pipeline sinks are Delta,
jdbcStreaming, Kafka, and postgresql`, rejecting the `ForEachBatch Sink`.
`auto_cdc` validated cleanly right after against the same workspace/target as
a control, since it doesn't use a sink at all.

That error name points at serverless egress control (SEG) — but [Databricks'
own docs](https://docs.databricks.com/aws/en/security/network/serverless-network-security/network-policies)
gate SEG to the Enterprise tier, and this is a Free Edition workspace, so SEG
itself shouldn't be a licensed, toggleable feature here. Likely explanation:
Free Edition's serverless compute has its own built-in network-egress
restriction (a free, shared tier has obvious reasons to limit arbitrary
egress) that reuses SEG's validation path/error code internally, rather than
Free Edition actually having the paid SEG feature turned on — but that's an
inference, not something confirmed via the CLI (no exposed
settings/network-connectivity-config surfaced it either way).

[Databricks' "Use sinks in pipelines" docs](https://docs.databricks.com/aws/en/ldp/ldp-sinks)
reconcile the *why*, independent of the tier question: "Serverless egress
control supports only Kafka and Delta Lake sink connectors" — a
`ForEachBatch Sink` running arbitrary Python (our `Transformations.merge_into_target`
call) is neither, so it's excluded from that allowlist categorically, not
because of anything specific to our merge logic. [Databricks' ForEachBatch
sink docs](https://docs.databricks.com/aws/en/ldp/for-each-batch) confirm our
usage pattern itself is correct per the API's own contract — "designed for
streaming queries, such as `append_flow`" and explicitly "not intended for
batch-only pipelines or for `AutoCDC` semantics," which is exactly how
`lakeflow/silver.py` uses it — but say nothing about SEG, tiers, or
serverless-vs-classic compute, so they don't resolve the Free-Edition
question either way. They do add one relevant caveat worth flagging: a
ForEachBatch Sink's pipeline "does not track what data is written," so full
refreshes/cleanup of `silver_merge_sink`'s output is on you, not the
pipeline — consistent with the target table already being unowned by the
pipeline (see the `merge` bullet above).

What's not in question, from any of this, is the reproduced behavior:
`merge` doesn't run on this workspace — which is why `auto_cdc`, not
`merge`, is `silver_upsert_strategy`'s default (`databricks.yml`). If you
want to try `merge` anyway — a different workspace may not hit this at all —
set `silver_upsert_strategy: merge` for that target, or set `serverless:
false` on the pipeline resource to use classic compute instead (untested in
this repo).

## Deploying via Databricks Asset Bundle

`databricks.yml` + `resources/medallion.pipeline.yml` package
`lakeflow/` (bronze, silver, gold) as a single Lakeflow pipeline resource with
`dev`/`prod` targets. Every dataset in `lakeflow/*.py` already fully-qualifies
its own `catalog.schema.table` (bronze/silver/gold are three schemas under one
catalog), so there's no single default schema to set on the pipeline resource
itself — instead the catalog, landing volume path, and silver upsert strategy
are all threaded through as pipeline parameters (the resource's
`configuration:` block), read back in `lakeflow/*.py` via `spark.conf.get(...)`,
the same mechanism `silver.upsert_strategy` already used before this bundle
existed. `databricks.yml`'s `variables:` block sets the per-target values —
notably `catalog`, which defaults to `spark_catalog` (the local-only stand-in
used throughout this README) but is overridden to a real Unity Catalog
catalog name for `dev`/`prod`.

`resources/landing.volume.yml` declares the Auto Loader's source as a
managed UC Volume, `catalog.landing.raw_events`, rather than a raw `s3://`
path — see "Seeding the landing volume with sample data" below for how sample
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
locally (see "Two ways to run this pipeline" above). `bundle run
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

### Seeding the landing volume with sample data

`databricks bundle deploy` creates the Volume (`resources/landing.volume.yml`)
but doesn't put anything in it — Auto Loader has nothing to pick up until you
land a file. `seed/landing_batch_1.json` and `seed/landing_batch_2.json` are
the same seed-row shape `integration/play_test.py` uses locally, split into
two batches specifically so you can prove the deployed pipeline behaves
incrementally, not just once — see "Testing incremental (multi-batch)
streaming behaviour" above for why that distinction matters.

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

## Two ways to implement gold: batch vs. streaming

Independently of the classic-vs-Lakeflow split above, `classic/gold/` has
two implementations of "minutes viewed per user," picked based on the shape
of the answer you actually need:

- **`batch_play.py`** (`GoldContext` / `Transformations.RefreshGold`) — a
  full recompute over silver's whole history on every run: all-time totals
  per user, no notion of time windows. Simple, and correct by construction
  since it always reads everything — but it reprocesses the entire silver
  table every time, and it can't answer "how many minutes did this user
  watch *this hour*."
- **`streaming_play.py`** (`GoldStreamingContext` / `StreamingAggregation`)
  — an incrementally-updated, watermarked tumbling-window aggregation:
  totals per user *per hour*, kept continuously up to date via
  `trigger(availableNow=True)` against a checkpoint, with late-arriving
  events (within the watermark) correctly folded into the window they
  belong to. Only lands in `lakeflow/` for the batch case
  (`lakeflow/gold.py`) — there's no Lakeflow-native windowed/watermarked
  gold pipeline yet.

Reach for the batch aggregation when you just need "the current total" and
recomputing it is cheap enough to do every run. Reach for the windowed
streaming aggregation as soon as the question has a time dimension ("per
hour", "per day", trending over a window) or the source table is large
enough that a full recompute every run is wasteful — see "Keeping local gold
streaming-aggregation tests fast" below for what that incrementality costs
you in state-store bookkeeping, even locally.

## Package management

```
uv sync --extra dev
```

## Reference dataset

loosely basing off of the iFlix dataset here (just referencing the data shape)

https://www.kaggle.com/datasets/aungpyaeap/movie-streaming-datasets-iflix


## Run Tests

Run a single test
```
uv run pytest tests/bronze/play_test.py
```

Run all the tests
```
uv run pytest tests/
```

When these tests run, they will create a bunch of files under `./spark-warehouse` directory, the files are cleaned up after tests completion but you can modify the tests so that the artifacts remain if you are curious about the workings of the delta log and relevant parquet files.

### Keeping local gold streaming-aggregation tests fast

`tests/gold/streaming_play_test.py`'s end-to-end tests out of the box took 45-65s
each, versus 1-8s for every other test in the suite. It wasn't about the size
of the data (each test inserts one or two rows) or the watermark delay
(watermarks compare against *event-time* values in the data, not wall-clock
time, so a 2-hour vs. a 2-minute watermark costs the same either way).

The real cost: `StreamingAggregation.windowed_minutes_viewed`
(`classic/gold/streaming_play.py`) is a *stateful* aggregation
(`groupBy(F.window(...), ...)` with a watermark), unlike every other query in
this repo, which is a plain append-write or merge with no shuffle or state at
all. A stateful aggregation needs Spark to plan a shuffle and stand up a state
store provider — one per shuffle partition — on every
`.start()`/`.awaitTermination()` call. `spark.sql.shuffle.partitions`
defaults to 200, so each of those five `.start()` calls was bootstrapping 200
state store instances for a couple of rows of data.

The speed up, applied in `tests/conftest.py` and `integration/conftest.py`:
lower `spark.sql.shuffle.partitions` to `2` on the test `spark` session. That
took the same four tests down to 4-9s each — in line with the rest of the
suite. Run `uv run pytest tests/ integration/ --durations=10` any time you
want to check the current breakdown. This setting only applies to the local
test `SparkSession`; it has no effect on the pipeline code itself, which
never sets it.