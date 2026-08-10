# Testing

See the [README](../README.md) for how to run the test suite. This covers
the testing philosophy behind this repo's layout, and some notes on
performance and known gaps.

## Unit Testing

*code should be modularised so that new functionality can be validated by `unit tests` in isolation*

- easy for someone unfamiliar with project/repo to start contributing indepedently
- easy to verify test cases against specification
- pytest `fixture` scopes should be set to `module`

## Integration Testing

*repo should be logically laid out so that pipeline can be validated end-to-end by `integration tests`*

- easy for reviewers to rule out any regression in functionality
- pytest `fixture` scopes should be set to `module`

## Testing incremental (multi-batch) streaming behaviour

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

## Known gap: the AutoLoader read path is untested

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
than faked locally. "[Seeding the landing volume with sample
data](deployment.md#seeding-the-landing-volume-with-sample-data)" lets you
exercise `lakeflow/bronze.py`'s equivalent `cloudFiles` read manually against
a real deployed pipeline — useful for a sanity check, but that's a one-off
manual run, not the automated coverage Phase 5 is for.

## Keeping local gold streaming-aggregation tests fast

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
