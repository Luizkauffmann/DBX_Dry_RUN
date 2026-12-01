# Databricks notebook source
# MAGIC %md
# MAGIC # RiskBricks — 05 Dev → Prod with no recoding
# MAGIC Production often has different physical names (here an Oracle-style schema: `TXN_AUTH.TXN_AMT`, `CARD_TKN`...).
# MAGIC Instead of rewriting the variables, we map logical sources to production tables through views,
# MAGIC then run the **same** `build_feature_sql` and compare results row by row.

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "riskbricks_demo")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
import sys, os
sys.path.append(os.path.abspath("../src"))
from riskbricks.features import build_feature_sql
S = f"{catalog}.{schema}"

# 1) simulate a production table with different names (as it would land from Oracle via Lakeflow Connect)
spark.sql(f"""CREATE OR REPLACE TABLE {S}.prod_txn_auth AS SELECT
  txn_id AS AUTH_ID, card_token AS CARD_TKN, customer_id AS CUST_NO, txn_ts AS AUTH_TS, amount_usd AS TXN_AMT,
  mcc AS MCC_CD, merchant_category AS MCC_DESC, merchant_id AS MERCH_ID, merchant_state AS MERCH_ST,
  CASE channel WHEN 'CNP' THEN 'E' ELSE 'P' END AS POS_IND, device_id AS DEV_ID, terminal_id AS TERM_ID,
  auth_response AS RESP_CD, ingest_ts AS LOAD_TS, kafka_partition AS PART_NO
FROM {S}.card_authorizations""")

# 2) the mapping (the app generates this with Genie; a data steward approves it)
spark.sql(f"""CREATE OR REPLACE VIEW {S}.map_card_authorizations AS SELECT
  AUTH_ID AS txn_id, CARD_TKN AS card_token, CUST_NO AS customer_id, AUTH_TS AS txn_ts, TXN_AMT AS amount_usd,
  MCC_CD AS mcc, MCC_DESC AS merchant_category, MERCH_ID AS merchant_id, MERCH_ST AS merchant_state,
  CASE POS_IND WHEN 'E' THEN 'CNP' ELSE 'CP' END AS channel, DEV_ID AS device_id, TERM_ID AS terminal_id,
  RESP_CD AS auth_response, LOAD_TS AS ingest_ts, PART_NO AS kafka_partition
FROM {S}.prod_txn_auth""")

# COMMAND ----------
dev = {t: f"{S}.{t}" for t in ["card_authorizations", "pos_terminal_events", "customer_profile", "digital_device_sessions", "account_change_events"]}
prod = {**dev, "card_authorizations": f"{S}.map_card_authorizations"}
a = spark.sql(build_feature_sql(dev)).drop("txn_ts")
b = spark.sql(build_feature_sql(prod)).drop("txn_ts")
diff = a.exceptAll(b).count()
print(f"Rows that differ between dev and prod feature computation: {diff}")   # expect 0
