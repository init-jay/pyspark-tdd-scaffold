from pyspark import pipelines as dp

# Mirrors BronzeContext.source_s3_bucket (deltalake/bronze/play.py). A
# Lakeflow pipeline has no dataclass context to inject config through —
# per-environment overrides come from pipeline parameters set in the
# deployment bundle (Phase 4), not from Python here.
SOURCE_S3_BUCKET = "s3://somelanding-bucket"


@dp.table(name="spark_catalog.bronze.player")
@dp.expect_or_drop("valid_event_id", "event_id IS NOT NULL")
def player():
    """
    same Auto Loader shape as AutoLoad.ReadSource (deltalake/bronze/play.py),
    minus `cloudFiles.schemaLocation` — the pipeline manages the schema
    location and checkpoint itself, so setting it here would be redundant.
    """
    return (spark.readStream.format("cloudFiles")
                 .option("cloudFiles.format", "json")
                 .option("cloudFiles.inferColumnTypes", "true")
                 .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
                 .load(SOURCE_S3_BUCKET))
