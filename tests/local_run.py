"""Run generator -> feature SQL -> ABT locally with PySpark; writes parquet + summary JSON for the app."""
import sys, os, json, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from riskbricks.generator import generate
from riskbricks.features import build_feature_sql, ABT_SQL
from pyspark.sql import SparkSession
OUT = sys.argv[1] if len(sys.argv) > 1 else "/home/claude/work/out"
os.makedirs(OUT, exist_ok=True)
spark = (SparkSession.builder.master("local[4]").config("spark.driver.memory", "6g")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "16").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
t = time.time()
data = generate()
for k, v in data.items():
    p = f"{OUT}/src_{k}.parquet"; v.to_parquet(p, index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    spark.read.parquet(p).createOrReplaceTempView(k)
    print(k, len(v))
src = {k: k for k in data}
fs = spark.sql(build_feature_sql(src)).cache()
fs.createOrReplaceTempView("fs_txn_features")
print("features", fs.count(), f"{time.time()-t:.0f}s")
abt = spark.sql(ABT_SQL.format(perf_days=60, oot_start="2026-09-01", feature_table="fs_txn_features",
      cases="fraud_confirmed_cases", obs_start="2026-06-01", obs_end="2026-10-31",
      networks="'Mastercard'", channels="'CNP','CP'", data_cutoff="2026-12-01"))
pdf = abt.toPandas()
pdf.to_parquet(f"{OUT}/abt.parquet")
fs.toPandas().to_parquet(f"{OUT}/features.parquet")
print("abt", len(pdf), "event rate", pdf.target_fraud.mean(), pdf.groupby(["channel","sample"]).target_fraud.agg(["count","sum"]))
print(f"{time.time()-t:.0f}s")
