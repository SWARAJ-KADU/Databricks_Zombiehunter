"""Silver: type-specific Unity Catalog identity and unified inventory."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(name="silver_uc_asset_inventory")
def silver_uc_asset_inventory():
    inventory = spark.read.table("bronze_table_inventory").select(
        F.col("TABLE_CATALOG").alias("catalog_name"),
        F.col("TABLE_SCHEMA").alias("schema_name"),
        F.col("TABLE_NAME").alias("asset_name"),
        F.upper(F.regexp_replace(F.trim("TABLE_TYPE"), " ", "_")).alias("asset_type"),
        F.col("TABLE_OWNER").alias("owner"),
        F.col("CREATED").alias("created_at"),
        F.col("LAST_ALTERED").alias("last_altered_at"),
    )
    prefix = (F.when(F.col("asset_type").isin("MANAGED", "EXTERNAL", "BASE_TABLE", "FOREIGN", "MANAGED_SHALLOW_CLONE", "EXTERNAL_SHALLOW_CLONE"), "TABLE")
              .when(F.col("asset_type").isin("VIEW", "MATERIALIZED_VIEW", "STREAMING_TABLE", "METRIC_VIEW"), F.col("asset_type"))
              .otherwise("UNKNOWN_RELATION"))
    inventory = (inventory
                 .withColumn("asset_full_name", F.concat_ws(".", "catalog_name", "schema_name", "asset_name"))
                 .withColumn("asset_id", F.concat_ws(":", prefix, "asset_full_name")))
    tags = spark.read.table("bronze_table_tags").filter(
        (F.lower(F.trim("TAG_NAME")).isin(
            "zombiehunter_protect", "zombiehunter.protect"
        )) &
        F.lower(F.trim("TAG_VALUE")).isin("true", "yes", "1")
    ).select(
        F.col("CATALOG_NAME").alias("catalog_name"),
        F.col("SCHEMA_NAME").alias("schema_name"),
        F.col("TABLE_NAME").alias("asset_name"),
    ).distinct().withColumn("is_protected", F.lit(True))
    return (inventory.join(tags, ["catalog_name", "schema_name", "asset_name"], "left")
            .fillna(False, subset=["is_protected"])
            .withColumn("asset_group", F.lit("UC_RELATION"))
            .withColumn("inventory_status", F.lit("CURRENT")))


@dp.materialized_view(name="silver_asset_lineage")
def silver_asset_lineage():
    lineage = spark.read.table("bronze_table_lineage")
    lookup = spark.read.table("silver_uc_asset_inventory").select("asset_full_name", "asset_id")
    # Resolve actual relation type from inventory, not the lineage source_type.
    for side in ("source", "target"):
        names = lookup.select(F.col("asset_full_name").alias("lookup_name"), F.col("asset_id").alias("lookup_id"))
        lineage = (lineage.join(names, F.col(side + "_table_full_name") == F.col("lookup_name"), "left")
                   .withColumn(side + "_asset_id", F.coalesce("lookup_id", F.concat(F.lit("UNKNOWN_RELATION:"), F.col(side + "_table_full_name"))))
                   .withColumn(side + "_node_id", F.coalesce(F.col(side + "_asset_id"), F.concat(F.lit("PATH:"), F.col(side + "_path"))))
                   .drop("lookup_name", "lookup_id"))
    return lineage.filter("source_node_id IS NOT NULL OR target_node_id IS NOT NULL")


@dp.materialized_view(name="silver_asset_inventory")
def silver_asset_inventory():
    inventory = spark.read.table("silver_uc_asset_inventory")
    for name in ("silver_job_inventory", "silver_pipeline_inventory", "silver_consumer_inventory"):
        inventory = inventory.unionByName(spark.read.table(name), allowMissingColumns=True)
    return inventory.withColumn("inventory_updated_at", F.current_timestamp())
