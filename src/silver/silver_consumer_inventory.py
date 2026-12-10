from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_consumer_inventory",
    comment="Databricks consumers observed in query history."
)
def silver_consumer_inventory():

    queries = spark.read.table("bronze_query_history")

    sources = [
        ("DASHBOARD", "dashboard_id"),
        ("DASHBOARD", "legacy_dashboard_id"),
        ("NOTEBOOK", "notebook_id"),
        ("GENIE", "genie_space_id"),
        ("SQL_QUERY", "sql_query_id"),
        ("ALERT", "alert_id")
    ]

    consumers = (
        queries
        .withColumn(
            "consumer",
            F.explode(
                F.array(*[
                    F.struct(
                        F.lit(asset_type).alias("asset_type"),
                        F.get_json_object(F.to_json(F.col("query_source")), "$." + field)
                            .alias("resource_id")
                    )
                    for asset_type, field in sources
                ])
            )
        )
        .select(
            "account_id",
            "workspace_id",
            "consumer.asset_type",
            "consumer.resource_id",
            "start_time"
        )
        .filter(
            F.col("resource_id").isNotNull()
            & F.col("workspace_id").isNotNull()
        )
        .groupBy(
            "account_id",
            "workspace_id",
            "asset_type",
            "resource_id"
        )
        .agg(
            F.min("start_time").alias("first_observed_at"),
            F.max("start_time").alias("last_observed_at")
        )
    )

    return (
        consumers

        .withColumn(
            "asset_id",
            F.concat_ws(
                ":",
                "asset_type",
                "workspace_id",
                "resource_id"
            )
        )

        .withColumn(
            "asset_name",
            F.concat_ws(
                ":",
                "asset_type",
                "resource_id"
            )
        )

        .withColumn("asset_group", F.lit("CONSUMER"))

        .withColumn(
            "owner",
            F.lit(None).cast("string")
        )

        .withColumn(
            "created_at",
            F.lit(None).cast("timestamp")
        )

        .withColumn("is_protected", F.lit(None).cast("boolean"))

        .withColumn(
            "inventory_status",
            F.lit("OBSERVED_ONLY")
        )


    )