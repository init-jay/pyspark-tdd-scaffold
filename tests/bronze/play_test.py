import pyspark.sql.types as T
from deltalake.bronze.play import BronzeContext, AutoLoad
import pytest
import json
from chispa.dataframe_comparer import assert_df_equality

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
def second_batch_rows():
    return [{"user_id": "111222333444"
                ,"platform": "android"
                ,"asset_id": 9042
                ,"minutes_viewed": "15"
                ,"event_id": "b2222222-2222-2222-2222-222222222222"
                ,"event_time": "2026-01-01 09:10:00"
                }]

@pytest.fixture(scope="module")
def bronze_context(tmp_path_factory, mock_source_data):
    _tmp_dir = tmp_path_factory.mktemp('bronze')
    # module-scoped, so this checkpoint is reused by every test in this file —
    # that's what lets test_stream_load_picks_up_new_batch_only prove the read
    # is genuinely incremental (only unprocessed files get read) rather than
    # each test re-ingesting the whole landing directory from scratch.
    _ctx = BronzeContext(destination_s3_bucket= f'{_tmp_dir}/data'
                        ,source_s3_bucket= mock_source_data
                        ,schema = f'{_tmp_dir}/schema'
                        ,checkpoint = f'{_tmp_dir}/checkpoint')
    return _ctx


@pytest.fixture(scope="module", autouse=True)
def setup_bronze_db(spark, bronze_context: BronzeContext):
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {bronze_context.destination_catalog}.{bronze_context.destination_schema}')

    yield

    spark.sql(f'DROP TABLE IF EXISTS {bronze_context.destination_catalog}.{bronze_context.destination_schema}.{bronze_context.destination_table}')
    spark.sql(f'DROP SCHEMA IF EXISTS {bronze_context.destination_catalog}.{bronze_context.destination_schema}')

@pytest.fixture(scope="module")
def infer_schema(spark, bronze_context: BronzeContext):
    """
    without autoloader, we cannot use `readStream` without definine a schema, so this is a hack to automatically generate the schema
    """
    return (spark.read
          .format("json")
          .load(f'{bronze_context.source_s3_bucket}/testdata.json')
          .schema
          )


def test_stream_load(spark, bronze_context: BronzeContext, infer_schema, seed_rows):
    _src_stream = (spark.readStream
                        .schema(infer_schema)
                        .format("json")
                        .load(bronze_context.source_s3_bucket)
                    )
    AutoLoad.WriteData(_src_stream, bronze_context)

    bronze_output = spark.sql(f'select * from {bronze_context.destination_catalog}.{bronze_context.destination_schema}.{bronze_context.destination_table}')
    expected = spark.createDataFrame(seed_rows, schema=infer_schema)

    assert_df_equality(bronze_output, expected, ignore_row_order=True, ignore_nullable=True)


def test_stream_load_picks_up_new_batch_only(spark, bronze_context: BronzeContext, infer_schema, seed_rows, second_batch_rows):
    """
    landing a second file *after* the query has already run once (in
    test_stream_load, above) and rerunning `trigger(availableNow=True)` should
    only ingest that new file. This proves the checkpoint actually makes the
    read incremental — without it, this rerun would reprocess testdata.json
    too and duplicate every row already in the table.
    """
    _new_file = f'{bronze_context.source_s3_bucket}/testdata2.json'
    with open(_new_file, 'w') as f:
        f.write('\n'.join([json.dumps(_) for _ in second_batch_rows]))

    _src_stream = (spark.readStream
                        .schema(infer_schema)
                        .format("json")
                        .load(bronze_context.source_s3_bucket)
                    )
    AutoLoad.WriteData(_src_stream, bronze_context)

    bronze_output = spark.sql(f'select * from {bronze_context.destination_catalog}.{bronze_context.destination_schema}.{bronze_context.destination_table}')
    expected = spark.createDataFrame(seed_rows + second_batch_rows, schema=infer_schema)

    assert_df_equality(bronze_output, expected, ignore_row_order=True, ignore_nullable=True)
