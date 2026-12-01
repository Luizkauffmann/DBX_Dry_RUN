# Databricks notebook source
# MAGIC %md
# MAGIC # RiskBricks — 00 Setup
# MAGIC Creates the catalog/schema and a volume for app exports. Run once.

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "riskbricks_demo")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT 'RiskBricks payment-fraud decisioning demo (synthetic data)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.app_exports")
print(f"Ready: {catalog}.{schema}")
