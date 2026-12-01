# Databricks notebook source
# MAGIC %md
# MAGIC # RiskBricks — 02 Feature store (variables created in plain English)
# MAGIC The app's Variable Builder turns a sentence into a governed variable definition. Each definition is stored in
# MAGIC `variable_registry` (who, when, prompt, SQL, sources) and computed point-in-time into `fs_txn_features`.
# MAGIC Same SQL for training and production; only the source mapping changes (see notebook 05).

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "riskbricks_demo")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
import sys, os, json
sys.path.append(os.path.abspath("../src"))
from riskbricks.features import build_feature_sql, NL_VARIABLES

src = {t: f"{catalog}.{schema}.{t}" for t in
       ["card_authorizations", "pos_terminal_events", "customer_profile", "digital_device_sessions", "account_change_events"]}

# COMMAND ----------
# Variable registry: the shared, versioned logic (the "semantic layer" production reads)
import pandas as pd
reg = pd.DataFrame([{**v, "sources": ",".join(v["sources"]), "owner": "risk_ds_team", "status": "APPROVED", "version": 1}
                    for v in NL_VARIABLES])
spark.createDataFrame(reg).write.mode("overwrite").saveAsTable(f"{catalog}.{schema}.variable_registry")
display(spark.table(f"{catalog}.{schema}.variable_registry"))

# COMMAND ----------
fs = spark.sql(build_feature_sql(src))
fs.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.fs_txn_features")
spark.sql(f"ALTER TABLE {catalog}.{schema}.fs_txn_features ALTER COLUMN txn_id SET NOT NULL")
spark.sql(f"ALTER TABLE {catalog}.{schema}.fs_txn_features ALTER COLUMN txn_ts SET NOT NULL")
try:
    spark.sql(f"""ALTER TABLE {catalog}.{schema}.fs_txn_features
                  ADD CONSTRAINT fs_txn_features_pk PRIMARY KEY (txn_id, txn_ts TIMESERIES)""")
except Exception as e:
    print("Primary key already present or not supported here:", str(e)[:120])
# A Unity Catalog table with a primary key is a feature table: usable by FeatureEngineeringClient,
# point-in-time lookups for training and an online store (Lakebase) for serving.
print(spark.table(f"{catalog}.{schema}.fs_txn_features").count(), "feature rows")

# COMMAND ----------
# MAGIC %md ### Optional: publish the card-level real-time variables to the online store (Lakebase)
# MAGIC ```python
# MAGIC from databricks.feature_engineering import FeatureEngineeringClient
# MAGIC fe = FeatureEngineeringClient()
# MAGIC # fe.publish_table(source_table_name=f"{catalog}.{schema}.fs_txn_features", online_table_name=..., online_store=...)
# MAGIC ```
# MAGIC Depending on your workspace version this is an online table / synced table into a Lakebase database instance.
