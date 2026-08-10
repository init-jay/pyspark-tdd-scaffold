from deltalake.bronze.play import BronzeContext, AutoLoad
from deltalake.silver.play import SilverContext, Transformations, MetastoreOps
from deltalake.gold.batch_play import GoldContext, Transformations as GoldTransformations
import pytest
import json
from chispa.dataframe_comparer import assert_df_equality
from datetime import datetime

@pytest.fixture(scope="module")
def seed_rows():
    return [{"user_id": "764504178919"
                ,"platform": "android"
                ,"asset_id": 13758
                ,"minutes_viewed": "28"
                ,"event_id": "f7d93131-c03f-43a7-8420-9da2991e8d39"
                ,"event_time": "2026-01-01 08:15:00"
                },
             {"user_id": "489626272003"
                ,"platform": "ios"
                ,"asset_id": 6226
                ,"minutes_viewed": "7"
                ,"event_id": "4f026c60-3716-417d-bee7-943a716648bb"
                ,"event_time": "2026-01-01 08:45:00"
                }]

@pytest.fixture(scope="module")
def mock_source_data(tmp_path_factory, seed_rows):
    _tmp_dir = tmp_path_factory.mktemp('landing')

    _file = f'{_tmp_dir}/testdata.json'
    with open(_file, 'w') as f:
        f.write('\n'.join([json.dumps(_) for _ in seed_rows]))
    return f'{_tmp_dir}'

@pytest.fixture(scope="module")
def bronze_context(tmp_path_factory, mock_source_data):
    _tmp_dir = tmp_path_factory.mktemp('bronze')
    _ctx = BronzeContext(destination_s3_bucket= f'{_tmp_dir}/data'
                        ,source_s3_bucket= mock_source_data
                        ,schema = f'{_tmp_dir}/schema'
                        ,checkpoint = f'{_tmp_dir}/checkpoint')
    return _ctx

@pytest.fixture(scope="module")
def silver_context(tmp_path_factory):
    _tmp_dir = tmp_path_factory.mktemp('silver')
    _ctx = SilverContext(destination_s3_bucket= f'{_tmp_dir}/data'
                        ,schema = f'{_tmp_dir}/schema'
                        ,checkpoint = f'{_tmp_dir}/checkpoint')
    return _ctx

@pytest.fixture(scope="module")
def gold_context(tmp_path_factory):
    _tmp_dir = tmp_path_factory.mktemp('gold')
    return GoldContext(destination_s3_bucket=f'{_tmp_dir}/data')


@pytest.fixture(scope="module", autouse=True)
def setup_db(spark, bronze_context: BronzeContext, silver_context: SilverContext, gold_context: GoldContext):
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {bronze_context.destination_catalog}.{bronze_context.destination_schema}')
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {silver_context.destination_catalog}.{silver_context.destination_schema}')
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {gold_context.destination_catalog}.{gold_context.destination_schema}')

    MetastoreOps.create_delta_table(spark, silver_context)

    yield

    spark.sql(f'DROP TABLE IF EXISTS {bronze_context.destination_catalog}.{bronze_context.destination_schema}.{bronze_context.destination_table}')
    spark.sql(f'DROP TABLE IF EXISTS {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')
    spark.sql(f'DROP TABLE IF EXISTS {gold_context.destination_catalog}.{gold_context.destination_schema}.{gold_context.destination_table}')
    spark.sql(f'DROP SCHEMA IF EXISTS {bronze_context.destination_catalog}.{bronze_context.destination_schema}')
    spark.sql(f'DROP SCHEMA IF EXISTS {silver_context.destination_catalog}.{silver_context.destination_schema}')
    spark.sql(f'DROP SCHEMA IF EXISTS {gold_context.destination_catalog}.{gold_context.destination_schema}')

@pytest.fixture(scope="module")
def infer_bronze_schema(spark, bronze_context: BronzeContext):
    """
    without autoloader, we cannot use `readStream` without definine a schema, so this is a hack to automatically generate the schema
    """
    return (spark.read
          .format("json")
          .load(f'{bronze_context.source_s3_bucket}/testdata.json')
          .schema
          )

def test_destionation_is_clean(spark, silver_context: SilverContext):
    _ = spark.sql(f'select * from {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')

    assert _.count() == 0

def test_pipeline_run(spark, bronze_context: BronzeContext, infer_bronze_schema, silver_context: SilverContext, gold_context: GoldContext):
    _src_stream = (spark.readStream
                        .schema(infer_bronze_schema)
                        .format("json")
                        .load(bronze_context.source_s3_bucket)
                    )
    AutoLoad.WriteData(_src_stream, bronze_context)

    Transformations.PropagateData(spark, silver_context)

    silver_output = spark.sql(f'select * from {silver_context.destination_catalog}.{silver_context.destination_schema}.{silver_context.destination_table}')
    expected_silver = spark.createDataFrame(
        [("iflix_764504178919", "android", 13758, 28, 1680, "f7d93131-c03f-43a7-8420-9da2991e8d39", datetime(2026, 1, 1, 8, 15, 0))
        ,("iflix_489626272003", "ios", 6226, 7, 420, "4f026c60-3716-417d-bee7-943a716648bb", datetime(2026, 1, 1, 8, 45, 0))]
        ,silver_output.schema
    )
    assert_df_equality(silver_output, expected_silver, ignore_row_order=True, ignore_nullable=True)

    GoldTransformations.RefreshGold(spark, gold_context)

    gold_output = spark.sql(f'select * from {gold_context.destination_catalog}.{gold_context.destination_schema}.{gold_context.destination_table}')
    expected_gold = spark.createDataFrame(
        [("iflix_764504178919", 28)
        ,("iflix_489626272003", 7)]
        ,gold_output.schema
    )
    assert_df_equality(gold_output, expected_gold, ignore_row_order=True, ignore_nullable=True)
