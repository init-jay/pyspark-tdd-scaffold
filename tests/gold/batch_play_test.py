from deltalake.gold.batch_play import GoldContext, Transformations
import pytest
from chispa.dataframe_comparer import assert_df_equality

@pytest.fixture(scope="module")
def gold_context(tmp_path_factory):
    _tmp_dir = tmp_path_factory.mktemp('gold')
    return GoldContext(destination_s3_bucket=f'{_tmp_dir}/data')

@pytest.fixture(scope="module", autouse=True)
def setup_gold_source(spark, gold_context: GoldContext):
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {gold_context.source_catalog}.{gold_context.source_schema}')
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {gold_context.destination_catalog}.{gold_context.destination_schema}')

    spark.sql(f"""CREATE TABLE IF NOT EXISTS {gold_context.source_catalog}.{gold_context.source_schema}.{gold_context.source_table}
                    (
                     user_id STRING
                    ,platform STRING
                    ,asset_id INT
                    ,minutes_viewed INT
                    ,seconds_viewed INT
                    ,event_id STRING
                    )
                    USING DELTA
               """)

    spark.sql(f"""INSERT INTO {gold_context.source_catalog}.{gold_context.source_schema}.{gold_context.source_table}
                    VALUES
                    ("iflix_764504178919", "android", 13758, 28, 1680, "f7d93131-c03f-43a7-8420-9da2991e8d39")
                    ,("iflix_764504178919", "ios", 9001, 12, 720, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
                    ,("iflix_489626272003", "ios", 6226, 7, 420, "4f026c60-3716-417d-bee7-943a716648bb")
               """)

    yield

    spark.sql(f'DROP TABLE IF EXISTS {gold_context.destination_catalog}.{gold_context.destination_schema}.{gold_context.destination_table}')
    spark.sql(f'DROP TABLE IF EXISTS {gold_context.source_catalog}.{gold_context.source_schema}.{gold_context.source_table}')
    spark.sql(f'DROP SCHEMA IF EXISTS {gold_context.destination_catalog}.{gold_context.destination_schema}')
    spark.sql(f'DROP SCHEMA IF EXISTS {gold_context.source_catalog}.{gold_context.source_schema}')


def test_aggregate_minutes_viewed_by_user(spark, gold_context: GoldContext):
    source = spark.sql(f'select * from {gold_context.source_catalog}.{gold_context.source_schema}.{gold_context.source_table}')
    actual = Transformations.aggregate_minutes_viewed_by_user(source)

    expected = spark.createDataFrame(
        [("iflix_764504178919", 40)
        ,("iflix_489626272003", 7)]
        ,["user_id", "total_minutes_viewed"]
    )

    assert_df_equality(actual, expected, ignore_row_order=True, ignore_nullable=True)


def test_refresh_gold(spark, gold_context: GoldContext):
    Transformations.RefreshGold(spark, gold_context)

    actual = spark.sql(f'select * from {gold_context.destination_catalog}.{gold_context.destination_schema}.{gold_context.destination_table}')

    expected = spark.createDataFrame(
        [("iflix_764504178919", 40)
        ,("iflix_489626272003", 7)]
        ,actual.schema
    )

    assert_df_equality(actual, expected, ignore_row_order=True, ignore_nullable=True)
