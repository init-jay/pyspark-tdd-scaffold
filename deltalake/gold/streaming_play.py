from dataclasses import dataclass
import pyspark.sql.functions as F
from delta import DeltaTable

@dataclass
class GoldStreamingContext:
    """
    unlike GoldContext (deltalake/gold/batch_play.py), which recomputes the
    whole aggregate from a batch read of silver every run, this pipeline
    keeps a windowed aggregate continuously up to date via a watermarked
    streaming read: each `trigger(availableNow=True)` run only has to
    account for the events it hasn't seen yet, and late-arriving events
    within the watermark correctly update the window they belong to instead
    of requiring a full recompute. See README "Two ways to implement gold:
    batch vs. streaming" for the tradeoff, and "Testing incremental
    (multi-batch) streaming behaviour" for why the checkpoint is reused
    across test runs.
    """

    # See BronzeContext (deltalake/bronze/play.py) for why "spark_catalog" is
    # the local default for the catalog fields.
    source_catalog: str = "spark_catalog"
    source_schema: str = "silver"
    source_table: str = "player"

    destination_catalog: str = "spark_catalog"
    destination_schema: str = "gold"
    destination_table: str = "hourly_minutes_viewed"
    destination_s3_bucket: str = f"s3://very-secure-gold-bucket/hourly_minutes_viewed/data"
    checkpoint: str = f"s3://very-secure-gold-bucket/hourly_minutes_viewed/checkpoint"

    # tumbling window size for the aggregation, and how long we'll keep
    # per-window state around waiting for late-arriving events before Spark
    # is allowed to discard it.
    window_duration: str = "1 hour"
    watermark_delay: str = "2 hours"

    def __post_init__(self):
        print(self)


class MetastoreOps:

    @staticmethod
    def create_delta_table(_spark, ctx: GoldStreamingContext):
        # total_minutes_viewed is BIGINT, not INT, because `F.sum` over an
        # INT column widens to LongType — matching that here avoids an
        # implicit-narrowing cast in the merge below.
        _spark.sql(f"""CREATE TABLE IF NOT EXISTS {ctx.destination_catalog}.{ctx.destination_schema}.{ctx.destination_table}
                            (
                             window_start TIMESTAMP
                            ,window_end TIMESTAMP
                            ,user_id STRING
                            ,total_minutes_viewed BIGINT
                            )
                            USING DELTA
                            LOCATION '{ctx.destination_s3_bucket}'
                    """)


class StreamingAggregation:

    @staticmethod
    def windowed_minutes_viewed(df, window_duration):
        return (df.groupBy(F.window('event_time', window_duration), 'user_id')
                  .agg(F.sum('minutes_viewed').alias('total_minutes_viewed'))
                  .select(F.col('window.start').alias('window_start')
                         ,F.col('window.end').alias('window_end')
                         ,'user_id'
                         ,'total_minutes_viewed')
                )

    @staticmethod
    def ReadSource(_spark, ctx: GoldStreamingContext):
        return (_spark.readStream
                .format('delta')
                .table(f'{ctx.source_catalog}.{ctx.source_schema}.{ctx.source_table}')
                .withWatermark('event_time', ctx.watermark_delay)
                )

    @staticmethod
    def merge_into_target(targetTable: DeltaTable, _mdf):
        """
        `outputMode('update')` upstream means `_mdf` only contains the
        window+user_id groups that changed in this batch, and each row is
        already Spark's up-to-date accumulated total for that window (see
        upsert_window) — so overwriting the matched target row with the
        source row is correct here, not a partial-value bug.

        Kept separate from upsert_window's table lookup, same as
        Transformations.merge_into_target (deltalake/silver/play.py): this
        is the seam where you'd grow more complex merge logic — e.g. only
        overwriting a window's total if the new value is larger, or
        rejecting corrections outside some tolerance — without touching how
        the target table is found or how the windowed batch is produced.
        """
        (targetTable.alias('target')
                        .merge(
                             source = _mdf.alias('source')
                            ,condition = 'target.window_start = source.window_start AND target.user_id = source.user_id'
                                )
                        .whenMatchedUpdateAll()
                        .whenNotMatchedInsertAll()
                        .execute())

    @staticmethod
    def upsert_window(_spark, _mdf, _batch_id, ctx: GoldStreamingContext):
        targetTable = DeltaTable.forPath(_spark, ctx.destination_s3_bucket)

        StreamingAggregation.merge_into_target(targetTable, _mdf)

    @staticmethod
    def WriteWindowedAggregate(_spark, ctx: GoldStreamingContext):
        _source_stream = StreamingAggregation.ReadSource(_spark, ctx)
        _aggregated_stream = _source_stream.transform(lambda df: StreamingAggregation.windowed_minutes_viewed(df, ctx.window_duration))

        _write = (_aggregated_stream.writeStream
                               .outputMode('update')
                               .option('checkpointLocation', ctx.checkpoint)
                               .foreachBatch(lambda mdf, batch_id: StreamingAggregation.upsert_window(_spark, mdf, batch_id, ctx))
                )

        _query = _write.trigger(availableNow=True).start()
        _query.awaitTermination()


if __name__ == '__main__':
    run_context = GoldStreamingContext()

    MetastoreOps.create_delta_table(spark, run_context)
    StreamingAggregation.WriteWindowedAggregate(spark, run_context)
