# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC use catalog ecommerce;
# MAGIC
# MAGIC create schema if not exists raw;
# MAGIC
# MAGIC create external volume if not exists raw.raw_landing
# MAGIC   location '<location-path>'
# MAGIC   COMMENT 'landing zone for raw data';