# Layout

See the [README](../README.md) for the project layout. This covers the
design decisions behind the two pipeline tracks and the two gold
implementations.

## Two ways to run this pipeline

These are two distinct deployment paths, not just two coding styles:

- **Classic** (`classic/`) — hand-rolled `foreachBatch` + `trigger(availableNow=True)`,
  explicit checkpoint/schema-location plumbing via the `*Context` dataclasses,
  a hand-rolled `DeltaTable.merge` for the silver upsert. Full control. This
  is *the* pre-Lakeflow way of building this kind of pipeline — the pattern
  most existing (brownfield) Databricks pipelines are still written in, and
  in production it deploys as a Databricks Job made of **notebook (or wheel)
  tasks** on a schedule/trigger. It's implemented and tested end-to-end
  locally via `pytest` today, but that Jobs/notebook-task deployment itself
  is *not demonstrated in this repo* — there's no bundle job resource for
  `classic/`, only for `lakeflow/` (see [deployment.md](deployment.md)).
- **Lakeflow Declarative Pipelines** (`lakeflow/`, formerly DLT) — the same
  bronze → silver → gold flow expressed as `@dp.table` / `@dp.materialized_view`
  datasets. Managed orchestration, automatic checkpoint/schema-location
  handling, and built-in data-quality expectations (`@dp.expect_or_drop`)
  instead of reimplementing them. Deploys as a Lakeflow pipeline resource via
  Databricks Asset Bundle — this path *is* demonstrated end-to-end in this
  repo (see [deployment.md](deployment.md)). The silver upsert itself is
  further config-selectable within this track — see below.

Both wrap the *same* pure transform functions —
`Transformations.prefix_user_id`, `Transformations.aggregate_minutes_viewed_by_user`,
etc. — so the unit tests in `tests/` cover the actual logic identically
regardless of which track runs it in production. Nothing under `lakeflow/`
has its own test suite: `pyspark.pipelines` isn't part of the `pyspark==4.0.0`
pinned for this project (it ships with the Databricks Runtime pipeline
execution context; OSS PySpark only gained it in 4.1+), so those files aren't
importable locally at all. They're validated by `databricks bundle validate`
and by deploying and running an actual pipeline update, not by `pytest` — see
[deployment.md](deployment.md).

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
enough that a full recompute every run is wasteful — see "[Keeping local
gold streaming-aggregation tests
fast](testing.md#keeping-local-gold-streaming-aggregation-tests-fast)" for
what that incrementality costs you in state-store bookkeeping, even locally.
