# Databricks notebook source
for name, default in [
    ("catalog_name", "ecommerce"),
    ("storage_account_name", ""),
    ("container_name", ""),
    ("returns_path", "order_returns"),
    ("shipments_path", "order_shipments"),
]:
    dbutils.widgets.text(name, default)

# COMMAND ----------

params = {name: dbutils.widgets.get(name).strip() for name in (
    "catalog_name", "storage_account_name", "container_name",
    "returns_path", "shipments_path"
)}
if not all(params.values()):
    raise ValueError("Fill in all notebook parameters before running.")

root = (
    f"abfss://{params['container_name']}@"
    f"{params['storage_account_name']}.dfs.core.windows.net"
)

def ingest_monthly(dataset, relative_path):
    state = f"{root}/checkpoint/bronze/monthly/{dataset}"
    table = f"{params['catalog_name']}.bronze.brz_{dataset}"
    source = f"{root}/{relative_path.strip('/')}"

    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.schemaLocation", f"{state}/schema")
        .option("pathGlobFilter", "*.csv")
        .load(source)
        .writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{state}/stream")
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()

ingest_monthly("order_returns", params["returns_path"])
ingest_monthly("order_shipments", params["shipments_path"])

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'returns' AS dataset, COUNT(*) AS row_count
# MAGIC FROM ecommerce.bronze.brz_order_returns
# MAGIC UNION ALL
# MAGIC SELECT 'shipments', COUNT(*)
# MAGIC FROM ecommerce.bronze.brz_order_shipments;