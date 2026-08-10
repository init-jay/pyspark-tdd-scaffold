from pyspark import pipelines as dp
from delta import DeltaTable
from deltalake.silver.play import Transformations

# Which upsert implementation runs the silver merge, set via a pipeline
# parameter (the deployment bundle's `configuration`, not a value you'd edit
# here) — e.g. `silver.upsert_strategy: merge`. Defaults to "auto_cdc": the
# managed CDC flow, and also the only one of the two that's actually been
# confirmed to run — `merge`'s `@dp.foreach_batch_sink` failed outright
# (`[SINKS_NOT_SUPPORTED_IN_SEG]`) against a real Databricks Free Edition
# workspace, while `auto_cdc` validated cleanly there. `merge` is kept as the
# opt-in alternative specifically to show a Lakeflow pipeline isn't
# all-or-nothing on managed CDC, and may well work fine on a workspace
# without that restriction. See README "Two ways to run this pipeline" /
# "When to still reach for a hand-rolled merge vs. the managed CDC flow" for
# the full writeup, including why that error showed up on a tier where SEG
# itself isn't supposed to be licensed.
UPSERT_STRATEGY = spark.conf.get("silver.upsert_strategy", "auto_cdc")

# Same per-environment catalog override as lakeflow/bronze.py — see its
# comment and resources/medallion.pipeline.yml.
CATALOG = spark.conf.get("pipeline.catalog", "spark_catalog")


@dp.temporary_view(name="prefixed_player_events")
def prefixed_player_events():
    """
    same Transformations.prefix_user_id pure function tested in
    tests/silver/play_test.py::test_user_prefix and ::test_seconds_conversion
    — reused unmodified by both upsert strategies below.
    """
    return spark.readStream.table(f"{CATALOG}.bronze.player").transform(Transformations.prefix_user_id)


if UPSERT_STRATEGY == "merge":
    # opt-in: the same DeltaTable.merge as the classic track, run from a
    # Lakeflow ForEachBatch Sink instead of a hand-rolled
    # writeStream.foreachBatch. Unlike the auto_cdc branch, this table is
    # NOT created/owned by this pipeline — a ForEachBatch Sink MERGEs into an
    # existing table outside the pipeline's managed dataset lifecycle, so it
    # must already exist (e.g. via MetastoreOps.create_delta_table, reused
    # from deltalake/silver/play.py, or created on batch_id == 0 below).
    # Relevant doc: https://docs.databricks.com/aws/en/ldp/for-each-batch —
    # and see the UPSERT_STRATEGY comment above for why this isn't the
    # default: it failed against a real Free Edition workspace.
    @dp.foreach_batch_sink(name="silver_merge_sink")
    def silver_merge_sink(batch_df, batch_id):
        targetTable = DeltaTable.forName(batch_df.sparkSession, f"{CATALOG}.silver.player")
        Transformations.merge_into_target(targetTable, batch_df)

    @dp.append_flow(target="silver_merge_sink")
    def silver_merge_flow():
        return spark.readStream.table("prefixed_player_events")
else:
    # default: Lakeflow-managed CDC flow — SCD Type 1/2, delete/truncate,
    # and out-of-order sequencing all built in. The pipeline owns and
    # creates this streaming table.
    dp.create_streaming_table(name=f"{CATALOG}.silver.player")

    dp.create_auto_cdc_flow(
        target=f"{CATALOG}.silver.player",
        source="prefixed_player_events",
        keys=["event_id"],
        sequence_by="event_time",
        stored_as_scd_type=1,
    )
