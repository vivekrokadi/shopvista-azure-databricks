# Databricks notebook source
dbutils.widgets.text("storage_account_name", "")
dbutils.widgets.text("container_name", "")

# COMMAND ----------

container = dbutils.widgets.get("container_name").strip()
account = dbutils.widgets.get("storage_account_name").strip()
if not container or not account:
    raise ValueError("Fill in the two storage parameters first.")
root = f"abfss://{container}@{account}.dfs.core.windows.net"

spark.sql("""
CREATE TABLE IF NOT EXISTS ecommerce.silver.slv_order_returns (
  order_id STRING, order_dt DATE, return_ts TIMESTAMP,
  reason STRING, processed_time TIMESTAMP
) USING DELTA
""")
spark.sql("""
CREATE TABLE IF NOT EXISTS ecommerce.silver.slv_order_shipments (
  shipment_id STRING, order_id STRING, order_dt DATE,
  carrier STRING, processed_time TIMESTAMP
) USING DELTA
""")

def merge_returns(batch, batch_id):
    batch.createOrReplaceTempView("returns_microbatch")
    batch.sparkSession.sql("""
      MERGE INTO ecommerce.silver.slv_order_returns t
      USING (
        SELECT order_id, order_dt, return_ts, min(reason) AS reason,
               current_timestamp() AS processed_time
        FROM returns_microbatch
        WHERE order_id IS NOT NULL AND order_dt IS NOT NULL
          AND return_ts IS NOT NULL
        GROUP BY order_id, order_dt, return_ts
      ) s
      ON t.order_id = s.order_id AND t.order_dt = s.order_dt
        AND t.return_ts = s.return_ts
      WHEN NOT MATCHED THEN INSERT *
    """)

def merge_shipments(batch, batch_id):
    batch.createOrReplaceTempView("shipments_microbatch")
    batch.sparkSession.sql("""
      MERGE INTO ecommerce.silver.slv_order_shipments t
      USING (
        SELECT shipment_id, order_id, order_dt, carrier,
               current_timestamp() AS processed_time
        FROM (
          SELECT *, row_number() OVER (
            PARTITION BY shipment_id ORDER BY order_dt DESC, order_id, carrier
          ) AS rn
          FROM shipments_microbatch
          WHERE shipment_id IS NOT NULL AND order_dt IS NOT NULL
        )
        WHERE rn = 1
      ) s
      ON t.shipment_id = s.shipment_id
      WHEN NOT MATCHED THEN INSERT *
    """)

def run_silver(name, expressions, handler):
    (spark.readStream.table(f"ecommerce.bronze.brz_{name}")
        .selectExpr(*expressions)
        .writeStream.foreachBatch(handler)
        .option("checkpointLocation", f"{root}/checkpoint/silver/monthly/{name}")
        .trigger(availableNow=True)
        .start()
        .awaitTermination())

run_silver("order_returns", [
    "nullif(trim(order_id), '') AS order_id",
    "try_cast(order_dt AS DATE) AS order_dt",
    "try_cast(return_ts AS TIMESTAMP) AS return_ts",
    "upper(trim(reason)) AS reason",
], merge_returns)

run_silver("order_shipments", [
    "nullif(trim(shipment_id), '') AS shipment_id",
    "nullif(trim(order_id), '') AS order_id",
    "try_cast(order_dt AS DATE) AS order_dt",
    "upper(trim(carrier)) AS carrier",
], merge_shipments)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'returns' AS dataset, COUNT(*) AS silver_rows
# MAGIC FROM ecommerce.silver.slv_order_returns
# MAGIC UNION ALL
# MAGIC SELECT 'shipments', COUNT(*)
# MAGIC FROM ecommerce.silver.slv_order_shipments;