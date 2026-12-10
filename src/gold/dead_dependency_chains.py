"""One chain summary and one membership row per candidate asset."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(name="dead_dependency_chain_members_gold")
def dead_dependency_chain_members_gold():
    candidates = spark.read.table("zombie_candidates_gold").filter("chain_asset_count > 1")
    costs = spark.read.table("asset_cost_impact_gold").select("asset_id", "estimated_monthly_savings", "cost_currency")
    return (candidates.select("chain_id", "asset_id", "asset_type", "root_asset_ids", "dependency_depth",
                              "chain_asset_count", "has_cycle", "proposed_action_order")
            .join(costs, "asset_id", "left"))


@dp.materialized_view(name="dead_dependency_chains_gold")
def dead_dependency_chains_gold():
    members = spark.read.table("dead_dependency_chain_members_gold")
    summary = members.groupBy("chain_id", "root_asset_ids", "has_cycle").agg(
        F.countDistinct("asset_id").alias("chain_asset_count"),
        F.max("dependency_depth").alias("maximum_dependency_depth"),
        F.sum("estimated_monthly_savings").alias("known_savings"),
        F.count("estimated_monthly_savings").alias("priced_members"),
        F.countDistinct(F.when(F.col("estimated_monthly_savings").isNotNull(), F.col("cost_currency"))).alias("currencies"),
        F.min(F.when(F.col("estimated_monthly_savings").isNotNull(), F.col("cost_currency"))).alias("currency"),
    )
    return (summary.withColumn("chain_status", F.when(F.col("has_cycle"), "REVIEW_CYCLE").otherwise("DEAD_CHAIN_CANDIDATE"))
            .withColumn("estimated_monthly_savings", F.when((F.col("currencies") == 1) & ~F.col("has_cycle"), F.col("known_savings")))
            .withColumn("cost_currency", F.when(F.col("currencies") == 1, F.col("currency")))
            .withColumn("savings_coverage", F.when(F.col("has_cycle"), "REVIEW_REQUIRED")
                        .when(F.col("currencies") > 1, "MIXED_CURRENCY")
                        .when(F.col("priced_members") == 0, "UNAVAILABLE")
                        .when(F.col("priced_members") < F.col("chain_asset_count"), "PARTIAL")
                        .otherwise("COMPLETE"))
            .drop("known_savings", "priced_members", "currencies", "currency"))
