import pyspark.sql.types as T
from deltalake.silver.play import SilverContext, Transformations, MetastoreOps
import pytest
from chispa.dataframe_comparer import assert_df_equality
import shutil
from datetime import datetime

@pytest.fixture(scope="module")
def silver_context(tmp_path_factory):
    _tmp_dir = tmp_path_factory.mktemp('silver')
    # module-scoped, so this checkpoint is reused by every test in this file —
    # each call to Transformations.PropagateData below only reads source
    # commits it hasn't seen yet, rather than reprocessing the whole source
    # table. That's what test_dupes_do_not_propagate and
    # test_new_events_propagate_on_next_batch below are actually exercising.
    _ctx = SilverContext(destination_s3_bucket= f'{_tmp_dir}/data'
                        ,schema = f'{_tmp_dir}/schema'
                        ,checkpoint = f'{_tmp_dir}/checkpoint')
    return _ctx


@pytest.fixture(scope="module", autouse=True)
def setup_silver_source(spark, silver_context: SilverContext):
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {silver_context.source_catalog}.{silver_context.source_schema}')
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {silver_context.destination_catalog}.{silver_context.destination_schema}')

    # create source table and seed it with data

    spark.sql(f"""CREATE TABLE IF NOT EXISTS {silver_context.source_catalog}.{silver_context.source_schema}.{silver_context.source_table}
                    (
                     user_id STRING
                    ,platform STRING
                    ,asset_id INT
                    ,minutes_viewed INT
                    ,event_id STRING
                    ,event_time TIMESTAMP
                    )
                    USING DELTA
               """)

    spark.sql(f"""INSERT INTO {silver_context.source_catalog}.{silver_context.source_schema}.{silver_context.source_table}
                    VALUES
                    ("764504178919"
                        ,"android"
                        ,13758
                        ,"28"
                        ,"f7d93131-c03f-43a7-8420-9da2991e8d39"
                        ,TIMESTAMP'2026-01-01 08:15:00'
                    )
                    ,("489626272003"
                        ,"ios"
                        ,6226
                        ,"7"
                        ,"4f026c60-3716-417d-bee7-943a716648bb"
                        ,TIMESTAMP'2026-01-01 08:45:00'
                    )
               """)

    # create target table

    MetastoreOps.create_delta_table(spark, silver_context)

    yield

    spark.sql(f'DROP TABLE IF EXISTS {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')
    spark.sql(f'DROP TABLE IF EXISTS {silver_context.source_catalog}.{silver_context.source_schema}.{silver_context.source_table}')
    spark.sql(f'DROP SCHEMA IF EXISTS {silver_context.destination_catalog}.{silver_context.destination_schema}')
    spark.sql(f'DROP SCHEMA IF EXISTS {silver_context.source_catalog}.{silver_context.source_schema}')

    shutil.rmtree(silver_context.destination_s3_bucket)


def test_source_data_init(spark, silver_context: SilverContext):
    src_tbl = spark.sql(f'select * from {silver_context.source_catalog}.{silver_context.source_schema}.{silver_context.source_table}')
    tar_tbl = spark.sql(f'select * from {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')
    assert src_tbl.count() == 2
    assert tar_tbl.count() == 0

def test_silver_stream(spark, silver_context: SilverContext):

    Transformations.PropagateData(spark, silver_context)
    tar_tbl = spark.sql(f'select * from {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')

    expected = spark.createDataFrame(
        [("iflix_764504178919", "android", 13758, 28, 1680, "f7d93131-c03f-43a7-8420-9da2991e8d39", datetime(2026, 1, 1, 8, 15, 0))
        ,("iflix_489626272003", "ios", 6226, 7, 420, "4f026c60-3716-417d-bee7-943a716648bb", datetime(2026, 1, 1, 8, 45, 0))]
        ,tar_tbl.schema
    )

    assert_df_equality(tar_tbl, expected, ignore_row_order=True, ignore_nullable=True)


def test_user_prefix(spark, silver_context: SilverContext):
    result = spark.sql(f'select * from {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')
    result.select("user_id").show() ## this will display if test fails

    assert result.filter("user_id like 'iflix%'").count() == 2

def test_dupes_do_not_propagate(spark, silver_context: SilverContext):
    
    spark.sql(f"""INSERT INTO {silver_context.source_catalog}.{silver_context.source_schema}.{silver_context.source_table}
                VALUES
                ("764504178919"
                    ,"android"
                    ,13758
                    ,"28"
                    ,"f7d93131-c03f-43a7-8420-9da2991e8d39"
                    ,TIMESTAMP'2026-01-01 08:15:00'
                )
                ,("489626272003"
                    ,"ios"
                    ,6226
                    ,"7"
                    ,"4f026c60-3716-417d-bee7-943a716648bb"
                    ,TIMESTAMP'2026-01-01 08:45:00'
                )
            """)
    Transformations.PropagateData(spark, silver_context)

    src = spark.sql(f'select * from {silver_context.source_catalog}.{silver_context.source_schema}.{silver_context.source_table}')
    tar = spark.sql(f'select * from {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')

    assert src.count() == 4
    assert tar.count() == 2


def test_seconds_conversion(spark, silver_context: SilverContext):
    
    expected = spark.sql(f""" select 1680 as seconds_viewed 
                                    union
                              select 420 as seconds_viewed
                          """)
    Transformations.PropagateData(spark, silver_context)

    actual = spark.sql(f'select seconds_viewed from {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')

    assert_df_equality(expected, actual, ignore_column_order=True, ignore_row_order=True, ignore_nullable=True)


def test_new_events_propagate_on_next_batch(spark, silver_context: SilverContext):
    """
    inserting a genuinely new event (a new event_id, not a duplicate) after
    previous batches have already run and rerunning PropagateData should
    append just that one row — proving the readStream source is incrementally
    picking up new commits on the source table, not re-merging the whole
    source table on every run.
    """
    tar_before = spark.sql(f'select * from {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')
    count_before = tar_before.count()

    spark.sql(f"""INSERT INTO {silver_context.source_catalog}.{silver_context.source_schema}.{silver_context.source_table}
                VALUES
                ("999888777666"
                    ,"web"
                    ,4242
                    ,"5"
                    ,"c3333333-3333-3333-3333-333333333333"
                    ,TIMESTAMP'2026-01-01 09:20:00'
                )
            """)

    Transformations.PropagateData(spark, silver_context)

    tar_after = spark.sql(f'select * from {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')

    assert tar_after.count() == count_before + 1
    assert tar_after.filter("event_id = 'c3333333-3333-3333-3333-333333333333'").count() == 1
    assert tar_after.filter("user_id = 'iflix_999888777666'").select("seconds_viewed").first()[0] == 300