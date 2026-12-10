"""Current job and pipeline metadata (SCD2)."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F, Window
from src.common import config


def workload(source, kind, key):
    window = Window.partitionBy("account_id", "workspace_id", key).orderBy(
        F.col("change_time").desc_nulls_last(), F.col("delete_time").desc_nulls_last())
    data = (spark.read.table(source).withColumn("_rn", F.row_number().over(window))
            .filter("_rn = 1 AND delete_time IS NULL")
            .filter(F.col("workspace_id").isNotNull() & F.col(key).isNotNull()))
    tags = F.coalesce(F.col("tags"), F.create_map().cast("map<string,string>"))
    protected = F.exists(F.map_entries(tags), lambda entry:
        (F.lower(F.trim(entry.key)).isin("zombiehunter_protect", "zombiehunter.protect")) &
        F.lower(F.trim(entry.value)).isin("true", "yes", "1"))
    internal = F.exists(F.map_entries(tags), lambda entry:
        (F.lower(F.trim(entry.key)) == "zombiehunter.internal") & (F.lower(F.trim(entry.value)) == "true"))
    data = data.filter(~F.coalesce(internal, F.lit(False)))
    cols = [F.concat_ws(":", F.lit(kind), "workspace_id", F.col(key)).alias("asset_id"),
            F.col("name").alias("asset_name"), F.lit(kind).alias("asset_type"),
            F.lit("WORKLOAD").alias("asset_group"), "account_id", "workspace_id",
            F.col(key).cast("string").alias("resource_id"),
            F.lit(None).cast("string").alias("owner"),  # Creator is not necessarily the owner.
            F.col("create_time").alias("created_at"), F.col("change_time").alias("last_altered_at"),
            F.coalesce(protected, F.lit(False)).alias("is_protected"),
            F.lit("CURRENT").alias("inventory_status")]
    if kind == "JOB":
        cols += ["paused", "trigger_type"]
    data = data.select(*cols)
    excluded = config(spark)["internal_node_ids"]
    return data.filter(~F.col("asset_id").isin(*excluded)) if excluded else data


@dp.materialized_view(name="silver_job_inventory")
def silver_job_inventory():
    return workload("bronze_jobs", "JOB", "job_id")


@dp.materialized_view(name="silver_pipeline_inventory")
def silver_pipeline_inventory():
    return workload("bronze_pipelines", "PIPELINE", "pipeline_id")
