from dataclasses import dataclass
import pyspark.sql.functions as F
from delta import DeltaTable
    
@dataclass
class SilverContext:
    
    # See BronzeContext for why "spark_catalog" is the local default for the
    # catalog fields.
    source_catalog: str = "spark_catalog"
    source_schema: str = "bronze"
    source_table: str = "player"

    destination_catalog: str = "spark_catalog"
    destination_schema: str = "silver"
    destination_table: str = "player"
    destination_s3_bucket : str = f"s3://very-secure-silver-bucket/player/data"
    checkpoint: str = f"s3://very-secure-silver-bucket/player/checkpoint"
    schema: str = f"s3://very-secure-silver-bucket/player/schema"
    
    def __post_init__(self):
        print(self)

class MetastoreOps:
    """
    in silver, we should start defining schemas explictly
    """

    def create_delta_table(_spark, ctx: SilverContext):
        _spark.sql(f"""CREATE TABLE IF NOT EXISTS {ctx.destination_catalog}.{ctx.destination_schema}.{ctx.destination_table}
                            (
                             user_id STRING
                            ,platform STRING
                            ,asset_id INT
                            ,minutes_viewed INT
                            ,seconds_viewed INT
                            ,event_id STRING
                            ,event_time TIMESTAMP
                            )
                            USING DELTA
                            LOCATIOn '{ctx.destination_s3_bucket}'
                    """)


class Transformations:

    @staticmethod
    def prefix_user_id(df):
        return (df.withColumn('user_id', F.concat(F.lit('iflix_'), F.col('user_id')))
                  .withColumn('seconds_viewed', F.col('minutes_viewed') * 60)
                )  

    @staticmethod
    def merge_into_target(targetTable: DeltaTable, _mdf):
        """
        https://docs.delta.io/latest/delta-update.html#upsert-into-a-table-using-merge

        merging here ensures that we do not get duplicated events. Kept as
        its own function, separate from delta_upsert's table-lookup/prefix
        plumbing, for two reasons:

        1. it's the seam where you'd grow this into real merge logic —
           additional `whenMatched`/`whenNotMatched` clauses, a conditional
           `whenMatchedUpdate(condition=..., set=...)`, or a join against
           another table — without touching how the target table is found
           or how the source batch is prepared. See README "When to still
           reach for a hand-rolled merge vs. the managed CDC flow" for what
           `create_auto_cdc_flow` can't express, which is exactly the kind
           of logic that belongs here instead.
        2. it lets lakeflow/silver.py's "merge" upsert strategy reuse this
           exact MERGE against a DeltaTable looked up by name instead of by
           path.
        """
        (targetTable.alias('target')
                        .merge(
                             source = _mdf.alias('source')
                            ,condition = 'target.event_id = source.event_id'
                                )
                        .whenMatchedUpdateAll()
                        .whenNotMatchedInsertAll()
                        .execute())

    @staticmethod
    def delta_upsert(_spark, _mdf, _batch_id, ctx: SilverContext):
        targetTable = DeltaTable.forPath(_spark, ctx.destination_s3_bucket)

        _mdf = _mdf.transform(Transformations.prefix_user_id)

        Transformations.merge_into_target(targetTable, _mdf)
    
    @staticmethod
    def ReadSource(_spark, ctx: SilverContext):
        return (_spark.readStream
                .format('delta')
                .table(f'{ctx.source_catalog}.{ctx.source_schema}.{ctx.source_table}')
                ) 
    
    @staticmethod          
    def PropagateData(_spark, ctx: SilverContext):

        _source_stream = Transformations.ReadSource(_spark, ctx)
        _write = (_source_stream.writeStream
                               .option('checkpointLocation', ctx.checkpoint)
                               .foreachBatch(lambda mdf, batch_id: Transformations.delta_upsert(_spark, mdf, batch_id, ctx))
                )

        _query = _write.trigger(availableNow=True).start()
        _query.awaitTermination()
        


if __name__ == '__main__':
    run_context = SilverContext()
    
    Transformations.PropagateData(spark, run_context)