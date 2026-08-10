from pyspark import pipelines as dp
from deltalake.gold.batch_play import Transformations

# Reuses the same pure aggregation covered by
# tests/gold/batch_play_test.py::test_aggregate_minutes_viewed_by_user.
#
# This only mirrors the batch gold implementation (deltalake/gold/batch_play.py)
# — there's no Lakeflow counterpart to the windowed streaming aggregation in
# deltalake/gold/streaming_play.py yet. See README "Two ways to implement
# gold: batch vs. streaming".

# Same per-environment catalog override as lakeflow/bronze.py — see its
# comment and resources/medallion_pipeline.pipeline.yml.
CATALOG = spark.conf.get("pipeline.catalog", "spark_catalog")


@dp.materialized_view(name=f"{CATALOG}.gold.user_minutes_viewed")
def user_minutes_viewed():
    """
    same full-recompute-over-silver semantics as GoldContext.RefreshGold
    (deltalake/gold/batch_play.py) — a batch aggregation over the whole
    table's history is exactly what a materialized view is for, so this
    reads as an MV rather than a streaming table.
    """
    return spark.read.table(f"{CATALOG}.silver.player").transform(Transformations.aggregate_minutes_viewed_by_user)
