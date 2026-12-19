# Databricks notebook source
from pyspark.sql.types import StringType, IntegerType, DateType, BooleanType
import pyspark.sql.functions as F
from delta.tables import DeltaTable

# COMMAND ----------

dbutils.widgets.text("catalog_name", "<catalog-name>", "Catalog Name")
dbutils.widgets.text("storage_account_name",  "<storage-account-name>", "Storage Account Name")
dbutils.widgets.text("container_name", "<container-name>", "Container Name")

# COMMAND ----------

catalog_name = dbutils.widgets.get("catalog_name")
storage_account_name = dbutils.widgets.get("storage_account_name")
container_name = dbutils.widgets.get("container_name")

# COMMAND ----------

df = spark.readStream \
    .format("delta") \
    .table(f"{catalog_name}.bronze.brz_order_items")

# COMMAND ----------

df = df.dropDuplicates(["order_id", "item_seq"])

df = df.withColumn(
    "quantity", 
    F.when(F.col("quantity") == "Two", 2).otherwise(F.col("quantity")).cast("int")
)

df = df.withColumn(
    "unit_price", 
    F.regexp_replace("unit_price", "[$]", "").cast("double")
)

df = df.withColumn(
    "discount_pct",
    F.regexp_replace("discount_pct", "%", "").cast("double")
)

df = df.withColumn(
    "coupon_code", F.lower(F.trim(F.col("coupon_code")))
)

df = df.withColumn(
    "channel",
    F.when(F.col("channel") == 'app', "Mobile")
    .when(F.col("channel") == "web", "Website")
    .otherwise(F.col("channel"))
)

df = df.withColumn(
    "processed_time",
    F.current_timestamp()
)


# COMMAND ----------

silver_checkpoint_path = f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/checkpoint/silver/fact_order_items/"
print(silver_checkpoint_path)

# COMMAND ----------

def upsert_to_silver(microBatchDF, batchId):
    table_name = f"{catalog_name}.silver.slv_order_items"
    if not spark.catalog.tableExists(table_name):
        print("creating new table")
        microBatchDF.write.format("delta").mode("overwrite").saveAsTable(table_name)
        spark.sql(
            f"ALTER TABLE {table_name} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
    else:
        deltaTable = DeltaTable.forName(spark, table_name)
        deltaTable.alias("silver_table").merge(
            microBatchDF.alias("batch_table"),
            "silver_table.order_id = batch_table.order_id AND silver_table.item_seq = batch_table.item_seq",
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

df.writeStream.trigger(availableNow=True).foreachBatch(
    upsert_to_silver
).format("delta").option("checkpointLocation", silver_checkpoint_path).option(
    "mergeSchema", "true"
).outputMode(
    "update"
).start().awaitTermination()