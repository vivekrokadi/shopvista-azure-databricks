# Databricks notebook source
dbutils.widgets.text("storage_account_name", "")
dbutils.widgets.text("container_name", "")

# COMMAND ----------

container = dbutils.widgets.get("container_name").strip()
account = dbutils.widgets.get("storage_account_name").strip()
if not container or not account:
    raise ValueError("Fill in both storage parameters.")
root = f"abfss://{container}@{account}.dfs.core.windows.net"

spark.sql("""
CREATE TABLE IF NOT EXISTS ecommerce.gold.gld_order_returns (
  order_id STRING, order_dt DATE, return_ts TIMESTAMP, reason STRING,
  processed_time TIMESTAMP, date_id INT, return_days INT,
  within_policy INT, is_late_return INT
) USING DELTA
""")
spark.sql("""
CREATE TABLE IF NOT EXISTS ecommerce.gold.gld_order_shipments (
  shipment_id STRING, order_id STRING, order_dt DATE, carrier STRING,
  processed_time TIMESTAMP, carrier_group STRING, is_weekend_shipment BOOLEAN
) USING DELTA
""")

def write_returns(batch, batch_id):
    batch.createOrReplaceTempView("gold_returns_batch")
    batch.sparkSession.sql("""
      MERGE INTO ecommerce.gold.gld_order_returns t
      USING (
        SELECT *, CASE WHEN return_days <= 15 THEN 1 ELSE 0 END AS within_policy,
                  CASE WHEN return_days > 15 THEN 1 ELSE 0 END AS is_late_return
        FROM (
          SELECT order_id, order_dt, return_ts, reason, processed_time,
                 CAST(date_format(order_dt, 'yyyyMMdd') AS INT) AS date_id,
                 datediff(CAST(return_ts AS DATE), order_dt) AS return_days
          FROM gold_returns_batch
        ) r
      ) s
      ON t.order_id = s.order_id AND t.order_dt = s.order_dt
        AND t.return_ts = s.return_ts
      WHEN NOT MATCHED THEN INSERT *
    """)

def write_shipments(batch, batch_id):
    batch.createOrReplaceTempView("gold_shipments_batch")
    batch.sparkSession.sql("""
      MERGE INTO ecommerce.gold.gld_order_shipments t
      USING (
        SELECT shipment_id, order_id, order_dt, carrier, processed_time,
               CASE WHEN carrier IN (
                 'ECOMEXPRESS', 'DELHIVERY', 'XPRESSBEES', 'BLUEDART'
               ) THEN 'Domestic' ELSE 'International' END AS carrier_group,
               dayofweek(order_dt) IN (1, 7) AS is_weekend_shipment
        FROM gold_shipments_batch
      ) s
      ON t.shipment_id = s.shipment_id
      WHEN NOT MATCHED THEN INSERT *
    """)

def run_gold(name, handler):
    (spark.readStream.table(f"ecommerce.silver.slv_{name}")
        .writeStream.foreachBatch(handler)
        .option("checkpointLocation", f"{root}/checkpoint/gold/monthly/{name}")
        .trigger(availableNow=True)
        .start()
        .awaitTermination())

run_gold("order_returns", write_returns)
run_gold("order_shipments", write_shipments)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'returns' AS dataset, COUNT(*) AS row_count,
# MAGIC        COUNT_IF(NOT (date_id <=> CAST(date_format(order_dt, 'yyyyMMdd') AS INT))
# MAGIC                 OR NOT (return_days <=> datediff(CAST(return_ts AS DATE), order_dt))
# MAGIC                 OR NOT (within_policy <=> IF(return_days <= 15, 1, 0))
# MAGIC                 OR NOT (is_late_return <=> IF(return_days > 15, 1, 0))) AS rule_mismatches,
# MAGIC        COUNT_IF(return_days < 0) AS negative_return_days
# MAGIC FROM ecommerce.gold.gld_order_returns
# MAGIC UNION ALL
# MAGIC SELECT 'shipments', COUNT(*),
# MAGIC        COUNT_IF(NOT (is_weekend_shipment <=> (dayofweek(order_dt) IN (1, 7)))
# MAGIC                 OR NOT (carrier_group <=> IF(carrier IN ('ECOMEXPRESS', 'DELHIVERY', 'XPRESSBEES', 'BLUEDART'), 'Domestic', 'International'))),
# MAGIC        CAST(NULL AS BIGINT)
# MAGIC FROM ecommerce.gold.gld_order_shipments;