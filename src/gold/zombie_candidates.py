from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(name='zombie_candidates_gold')
def zombie_candidates_gold():
    return (spark.read.table('asset_health_gold').filter("health_status='ZOMBIE_CANDIDATE'")
            .withColumn('candidate_id',F.sha2(F.to_json(F.struct('asset_id','zombie_category')),256)))
