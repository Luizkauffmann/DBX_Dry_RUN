# Databricks notebook source
# MAGIC %md
# MAGIC # RiskBricks — 01 Simulate the ingested sources
# MAGIC In a real deployment these six tables are landed by Lakeflow: Kafka streams (authorizations, POS, digital sessions),
# MAGIC Lakeflow Connect CDC from Oracle (customer profile, account changes) and a batch feed from case management.
# MAGIC Here we generate them synthetically and tag each table with how it would arrive.

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "riskbricks_demo")
dbutils.widgets.text("n_customers", "6000")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

import sys, os
sys.path.append(os.path.abspath("../src"))
from riskbricks.generator import generate

data = generate(n_customers=int(dbutils.widgets.get("n_customers")))

# COMMAND ----------
META = {
    "card_authorizations":     ("STREAMING", "Kafka topic card_authorizations -> Lakeflow Declarative Pipeline", "Authorization requests from the issuer switch, one row per auth"),
    "pos_terminal_events":     ("STREAMING", "Kafka topic pos_terminal_events -> Lakeflow Declarative Pipeline", "Acquirer/terminal data for card-present auths: entry mode, PIN, terminal"),
    "customer_profile":        ("CDC",       "Oracle CUST_MASTER -> Lakeflow Connect (CDC)", "Customer and card profile, current snapshot"),
    "digital_device_sessions": ("STREAMING", "Digital banking events -> Kafka -> Lakeflow", "Logins, device registrations, failed logins, IP country"),
    "account_change_events":   ("CDC",       "Oracle ACCT_CHANGE_LOG -> Lakeflow Connect (CDC)", "Address, phone, email, password and card reissue changes"),
    "fraud_confirmed_cases":   ("BATCH",     "Case management + network chargebacks, daily batch", "Confirmed fraud and friendly fraud; arrives days to weeks after the transaction"),
}
for name, pdf in data.items():
    full = f"{catalog}.{schema}.{name}"
    (spark.createDataFrame(pdf).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(full))
    mode, path, desc = META[name]
    spark.sql(f"COMMENT ON TABLE {full} IS '{desc}. Ingestion: {path}'")
    spark.sql(f"ALTER TABLE {full} SET TAGS ('ingestion_mode' = '{mode}', 'domain' = 'payment_fraud', 'data' = 'synthetic')")
    print(f"{full:60s} {len(pdf):>10,d} rows  [{mode}]")

# COMMAND ----------
# PCI-style: the card token is the only card identifier; mask it for non-fraud-ops users
spark.sql(f"""CREATE OR REPLACE FUNCTION {catalog}.{schema}.mask_token(tok STRING) RETURNS STRING
RETURN CASE WHEN is_account_group_member('fraud_ops') THEN tok ELSE concat('tok_****', right(tok, 4)) END""")
spark.sql(f"ALTER TABLE {catalog}.{schema}.card_authorizations ALTER COLUMN card_token SET MASK {catalog}.{schema}.mask_token")
