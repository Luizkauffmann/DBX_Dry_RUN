# Databricks notebook source
# MAGIC %md
# MAGIC # RiskBricks — 04 Screening, optimal binning and scorecards (Model A = CNP, Model B = CP)
# MAGIC Uses `optbinning` for the human-in-the-loop binning the app exposes. Writes the scorecard points table,
# MAGIC the strategy table and the JSON bundle the web app reads, and logs both scorecards to MLflow / Unity Catalog.

# COMMAND ----------
# MAGIC %pip install optbinning
# COMMAND ----------
dbutils.library.restartPython()
# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "riskbricks_demo")
dbutils.widgets.text("abt_name", "abt_payment_fraud_mc_60d")
catalog, schema, abt_name = (dbutils.widgets.get(k) for k in ["catalog", "schema", "abt_name"])
import sys, os, json
sys.path.append(os.path.abspath("../src"))
from riskbricks.modeling import run

abt = spark.table(f"{catalog}.{schema}.{abt_name}").toPandas()
bundle = run(abt)

# COMMAND ----------
import pandas as pd
for k, m in bundle["models"].items():
    spark.createDataFrame(pd.DataFrame(m["scorecard"]["points"]).assign(model=k)) \
         .write.mode("overwrite" if k == "A" else "append").saveAsTable(f"{catalog}.{schema}.scorecard_points")
    spark.createDataFrame(pd.DataFrame(m["strategy"]).assign(model=k)) \
         .write.mode("overwrite" if k == "A" else "append").saveAsTable(f"{catalog}.{schema}.strategy_oot_table")
path = f"/Volumes/{catalog}/{schema}/app_exports/demo.json"
with open(path, "w") as f:
    json.dump(bundle, f, default=str)
print("bundle ->", path)

# COMMAND ----------
# Log each scorecard as an MLflow pyfunc in Unity Catalog so it can be served behind Model Serving
import mlflow, mlflow.pyfunc
mlflow.set_registry_uri("databricks-uc")

class Scorecard(mlflow.pyfunc.PythonModel):
    def __init__(self, card): self.card = card
    def predict(self, context, df):
        from riskbricks.scoring import score_frame   # same function the app's API test uses
        return score_frame(df, self.card)

for k, m in bundle["models"].items():
    with mlflow.start_run(run_name=f"scorecard_{k}"):
        mlflow.log_metrics({f"oot_{x}": v for x, v in m["performance"]["oot"].items()})
        mlflow.pyfunc.log_model("model", python_model=Scorecard(m["scorecard"]), code_paths=["../src/riskbricks"],
                                registered_model_name=f"{catalog}.{schema}.fraud_scorecard_{k.lower()}",
                                input_example=abt[m["selected"]].head(3))
