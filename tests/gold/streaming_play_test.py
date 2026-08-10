from deltalake.gold.streaming_play import GoldStreamingContext, MetastoreOps, StreamingAggregation
import pytest
import pyspark.sql.functions as F
from chispa.dataframe_comparer import assert_df_equality
from datetime import datetime


def test_windowed_minutes_viewed(spark):
    """
    the windowing/aggregation logic is a pure function, so — same as
    gold/batch_play.py's aggregate_minutes_viewed_by_user — it's tested
    directly against a static DataFrame with no streaming query involved at
    all.
    """
    df = spark.createDataFrame(
        [("iflix_764504178919", 28, datetime(2026, 1, 1, 8, 15, 0))
        ,("iflix_764504178919", 5, datetime(2026, 1, 1, 8, 50, 0))
        ,("iflix_489626272003", 7, datetime(2026, 1, 1, 9, 10, 0))]
        ,["user_id", "minutes_viewed", "event_time"]
    )

    actual = StreamingAggregation.windowed_minutes_viewed(df, "1 hour")

    expected = spark.createDataFrame(
        [(datetime(2026, 1, 1, 8, 0, 0), datetime(2026, 1, 1, 9, 0, 0), "iflix_764504178919", 33)
        ,(datetime(2026, 1, 1, 9, 0, 0), datetime(2026, 1, 1, 10, 0, 0), "iflix_489626272003", 7)]
        ,["window_start", "window_end", "user_id", "total_minutes_viewed"]
    )

    assert_df_equality(actual, expected, ignore_row_order=True, ignore_nullable=True)


@pytest.fixture(scope="module")
def gold_streaming_context(tmp_path_factory):
    _tmp_dir = tmp_path_factory.mktemp('gold_streaming')
    return GoldStreamingContext(destination_s3_bucket=f'{_tmp_dir}/data'
                                ,checkpoint=f'{_tmp_dir}/checkpoint')


@pytest.fixture(scope="module", autouse=True)
def setup_gold_streaming_source(spark, gold_streaming_context: GoldStreamingContext):
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {gold_streaming_context.source_catalog}.{gold_streaming_context.source_schema}')
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {gold_streaming_context.destination_catalog}.{gold_streaming_context.destination_schema}')

    spark.sql(f"""CREATE TABLE IF NOT EXISTS {gold_streaming_context.source_catalog}.{gold_streaming_context.source_schema}.{gold_streaming_context.source_table}
                    (
                     user_id STRING
                    ,minutes_viewed INT
                    ,event_time TIMESTAMP
                    ,event_id STRING
                    )
                    USING DELTA
               """)

    MetastoreOps.create_delta_table(spark, gold_streaming_context)

    yield

    spark.sql(f'DROP TABLE IF EXISTS {gold_streaming_context.destination_catalog}.{gold_streaming_context.destination_schema}.{gold_streaming_context.destination_table}')
    spark.sql(f'DROP TABLE IF EXISTS {gold_streaming_context.source_catalog}.{gold_streaming_context.source_schema}.{gold_streaming_context.source_table}')
    spark.sql(f'DROP SCHEMA IF EXISTS {gold_streaming_context.destination_catalog}.{gold_streaming_context.destination_schema}')
    spark.sql(f'DROP SCHEMA IF EXISTS {gold_streaming_context.source_catalog}.{gold_streaming_context.source_schema}')


def test_first_batch_aggregates_by_window(spark, gold_streaming_context: GoldStreamingContext):
    spark.sql(f"""INSERT INTO {gold_streaming_context.source_catalog}.{gold_streaming_context.source_schema}.{gold_streaming_context.source_table}
                VALUES
                ("iflix_764504178919", 28, TIMESTAMP'2026-01-01 08:15:00', "e1")
                ,("iflix_489626272003", 7, TIMESTAMP'2026-01-01 08:45:00', "e2")
            """)

    StreamingAggregation.WriteWindowedAggregate(spark, gold_streaming_context)

    actual = spark.sql(f"""select window_start, window_end, user_id, total_minutes_viewed
                            from {gold_streaming_context.destination_catalog}.{gold_streaming_context.destination_schema}.{gold_streaming_context.destination_table}""")
    expected = spark.createDataFrame(
        [(datetime(2026, 1, 1, 8, 0, 0), datetime(2026, 1, 1, 9, 0, 0), "iflix_764504178919", 28)
        ,(datetime(2026, 1, 1, 8, 0, 0), datetime(2026, 1, 1, 9, 0, 0), "iflix_489626272003", 7)]
        ,actual.schema
    )

    assert_df_equality(actual, expected, ignore_row_order=True, ignore_nullable=True)


def test_second_batch_in_same_window_accumulates(spark, gold_streaming_context: GoldStreamingContext):
    """
    a second event lands for the same hour-long window as the previous batch.
    because the aggregation runs on the streaming plan (not recomputed from
    scratch inside foreachBatch), Spark's checkpointed state store keeps the
    running per-window total across runs — this asserts the row was updated
    to the new accumulated total (28 + 5 = 33), not overwritten with just
    this batch's contribution.
    """
    spark.sql(f"""INSERT INTO {gold_streaming_context.source_catalog}.{gold_streaming_context.source_schema}.{gold_streaming_context.source_table}
                VALUES ("iflix_764504178919", 5, TIMESTAMP'2026-01-01 08:50:00', "e3")
            """)

    StreamingAggregation.WriteWindowedAggregate(spark, gold_streaming_context)

    actual = spark.sql(f"""select total_minutes_viewed
                            from {gold_streaming_context.destination_catalog}.{gold_streaming_context.destination_schema}.{gold_streaming_context.destination_table}
                            where user_id = 'iflix_764504178919' and window_start = TIMESTAMP'2026-01-01 08:00:00'""")

    assert actual.count() == 1
    assert actual.first()[0] == 33


def test_new_window_is_appended(spark, gold_streaming_context: GoldStreamingContext):
    spark.sql(f"""INSERT INTO {gold_streaming_context.source_catalog}.{gold_streaming_context.source_schema}.{gold_streaming_context.source_table}
                VALUES ("iflix_489626272003", 10, TIMESTAMP'2026-01-01 10:05:00', "e4")
            """)

    StreamingAggregation.WriteWindowedAggregate(spark, gold_streaming_context)

    actual = spark.sql(f"""select * from {gold_streaming_context.destination_catalog}.{gold_streaming_context.destination_schema}.{gold_streaming_context.destination_table}""")

    assert actual.count() == 3


def test_event_past_watermark_is_dropped(spark, gold_streaming_context: GoldStreamingContext):
    """
    the whole point of a watermark: once it has advanced past a window's end,
    Spark discards that window's state, so an event that arrives afterwards
    for the same window is dropped rather than reopening/re-aggregating it.
    An event at 12:00 advances the watermark to 12:00 - 2h = 10:00, which is
    past the 08:00-09:00 window's end — so the following 08:xx event is lost.
    """
    spark.sql(f"""INSERT INTO {gold_streaming_context.source_catalog}.{gold_streaming_context.source_schema}.{gold_streaming_context.source_table}
                VALUES ("iflix_489626272003", 3, TIMESTAMP'2026-01-01 12:00:00', "e5")
            """)
    StreamingAggregation.WriteWindowedAggregate(spark, gold_streaming_context)

    before = spark.sql(f"""select total_minutes_viewed
                            from {gold_streaming_context.destination_catalog}.{gold_streaming_context.destination_schema}.{gold_streaming_context.destination_table}
                            where user_id = 'iflix_764504178919' and window_start = TIMESTAMP'2026-01-01 08:00:00'""").first()[0]

    spark.sql(f"""INSERT INTO {gold_streaming_context.source_catalog}.{gold_streaming_context.source_schema}.{gold_streaming_context.source_table}
                VALUES ("iflix_764504178919", 100, TIMESTAMP'2026-01-01 08:58:00', "e6")
            """)
    StreamingAggregation.WriteWindowedAggregate(spark, gold_streaming_context)

    after = spark.sql(f"""select total_minutes_viewed
                           from {gold_streaming_context.destination_catalog}.{gold_streaming_context.destination_schema}.{gold_streaming_context.destination_table}
                           where user_id = 'iflix_764504178919' and window_start = TIMESTAMP'2026-01-01 08:00:00'""").first()[0]

    assert after == before
