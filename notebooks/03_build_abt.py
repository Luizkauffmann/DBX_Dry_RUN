# Databricks notebook source
# MAGIC %md
# MAGIC # RiskBricks — 03 Build the analytical base table (ABT)
# MAGIC The app's ABT Builder passes these widgets: population filters, observation window, performance window, OOT split.

# COMMAND ----------
for k, v in {"catalog": "workspace", "schema": "riskbricks_demo", "networks": "Mastercard", "channels": "CNP,CP",
             "obs_start": "2026-06-01", "obs_end": "2026-10-31", "oot_start": "2026-09-01",
             "perf_days": "60", "data_cutoff": "2026-12-01", "abt_name": "abt_payment_fraud_mc_60d"}.items():
    dbutils.widgets.text(k, v)
w = {k: dbutils.widgets.get(k) for k in ["catalog", "schema", "networks", "channels", "obs_start", "obs_end",
                                         "oot_start", "perf_days", "data_cutoff", "abt_name"]}
import sys, os, json, datetime
sys.path.append(os.path.abspath("../src"))
from riskbricks.features import ABT_SQL

q = lambda s: ",".join(f"'{x.strip()}'" for x in s.split(","))
sql = ABT_SQL.format(perf_days=w["perf_days"], oot_start=w["oot_start"], obs_start=w["obs_start"], obs_end=w["obs_end"],
                     data_cutoff=w["data_cutoff"], networks=q(w["networks"]), channels=q(w["channels"]),
                     feature_table=f"{w['catalog']}.{w['schema']}.fs_txn_features",
                     cases=f"{w['catalog']}.{w['schema']}.fraud_confirmed_cases")
print(sql)
abt = spark.sql(sql)
full = f"{w['catalog']}.{w['schema']}.{w['abt_name']}"
abt.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(full)

# COMMAND ----------
summary = spark.sql(f"""SELECT channel, sample, COUNT(*) AS rows, SUM(target_fraud) AS fraud, ROUND(AVG(target_fraud)*100, 3) AS fraud_rate_pct
                        FROM {full} GROUP BY ALL ORDER BY ALL""")
display(summary)
# log the run so the app (and model validation) can see exactly how the ABT was defined
run = spark.createDataFrame([{**w, "sql": sql, "run_ts": datetime.datetime.utcnow().isoformat()}])
run.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{w['catalog']}.{w['schema']}.abt_runs")
