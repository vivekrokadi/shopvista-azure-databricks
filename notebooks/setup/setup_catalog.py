# Databricks notebook source
# MAGIC %sql 
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS ecommerce
# MAGIC MANAGED LOCATION '<location-path>'
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC use catalog ecommerce

# COMMAND ----------

# MAGIC %sql
# MAGIC create schema if not exists ecommerce.bronze;
# MAGIC create schema if not exists ecommerce.silver;
# MAGIC create schema if not exists ecommerce.gold;