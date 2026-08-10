from dataclasses import dataclass
import pyspark.sql.functions as F

# Gold has two implementations of the same "minutes viewed per user"
# aggregation, picked based on the shape of the answer you need — see README
# "Two ways to implement gold: batch vs. streaming":
#   - this file: a full recompute over silver's whole history, all-time
#     totals per user, run on demand.
#   - deltalake/gold/streaming_play.py: an incrementally-updated, watermarked
#     tumbling-window aggregation (totals per user per hour), kept
#     continuously up to date via `trigger(availableNow=True)`.

@dataclass
class GoldContext:

    # See BronzeContext (deltalake/bronze/play.py) for why "spark_catalog" is
    # the local default for the catalog fields.
    source_catalog: str = "spark_catalog"
    source_schema: str = "silver"
    source_table: str = "player"

    destination_catalog: str = "spark_catalog"
    destination_schema: str = "gold"
    destination_table: str = "user_minutes_viewed"
    destination_s3_bucket: str = f"s3://very-secure-gold-bucket/user_minutes_viewed/data"

    def __post_init__(self):
        print(self)

class Transformations:

    @staticmethod
    def aggregate_minutes_viewed_by_user(df):
        return (df.groupBy('user_id')
                  .agg(F.sum('minutes_viewed').alias('total_minutes_viewed'))
                )

    @staticmethod
    def ReadSource(_spark, ctx: GoldContext):
        return _spark.table(f'{ctx.source_catalog}.{ctx.source_schema}.{ctx.source_table}')

    @staticmethod
    def RefreshGold(_spark, ctx: GoldContext):
        """
        gold is a full recompute over silver rather than a stream — the
        aggregation needs the whole history to stay correct, so there's no
        incremental state to checkpoint here.
        """
        _source = Transformations.ReadSource(_spark, ctx)
        _agg = _source.transform(Transformations.aggregate_minutes_viewed_by_user)

        (_agg.write
             .format('delta')
             .mode('overwrite')
             .option('path', ctx.destination_s3_bucket)
             .option('overwriteSchema', 'true')
             .saveAsTable(f'{ctx.destination_catalog}.{ctx.destination_schema}.{ctx.destination_table}')
        )


if __name__ == '__main__':
    run_context = GoldContext()

    Transformations.RefreshGold(spark, run_context)
