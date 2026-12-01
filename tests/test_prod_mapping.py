"""Local check of notebook 05: the same feature SQL through an Oracle-named mapping view gives identical rows."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from riskbricks.features import build_feature_sql
from pyspark.sql import SparkSession
OUT = sys.argv[1]
spark = SparkSession.builder.master("local[4]").config("spark.driver.memory", "6g").config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "16").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
for t in ["card_authorizations", "pos_terminal_events", "customer_profile", "digital_device_sessions", "account_change_events"]:
    spark.read.parquet(f"{OUT}/src_{t}.parquet").createOrReplaceTempView(t)
spark.sql("""CREATE OR REPLACE TEMP VIEW prod_txn_auth AS SELECT txn_id AS AUTH_ID, card_token AS CARD_TKN, customer_id AS CUST_NO,
  txn_ts AS AUTH_TS, amount_usd AS TXN_AMT, mcc AS MCC_CD, merchant_category AS MCC_DESC, merchant_id AS MERCH_ID, merchant_state AS MERCH_ST,
  CASE channel WHEN 'CNP' THEN 'E' ELSE 'P' END AS POS_IND, device_id AS DEV_ID, terminal_id AS TERM_ID, auth_response AS RESP_CD,
  ingest_ts AS LOAD_TS, kafka_partition AS PART_NO FROM card_authorizations""")
spark.sql("""CREATE OR REPLACE TEMP VIEW map_card_authorizations AS SELECT AUTH_ID AS txn_id, CARD_TKN AS card_token, CUST_NO AS customer_id,
  AUTH_TS AS txn_ts, TXN_AMT AS amount_usd, MCC_CD AS mcc, MCC_DESC AS merchant_category, MERCH_ID AS merchant_id, MERCH_ST AS merchant_state,
  CASE POS_IND WHEN 'E' THEN 'CNP' ELSE 'CP' END AS channel, DEV_ID AS device_id, TERM_ID AS terminal_id, RESP_CD AS auth_response,
  LOAD_TS AS ingest_ts, PART_NO AS kafka_partition FROM prod_txn_auth""")
dev = {t: t for t in ["card_authorizations", "pos_terminal_events", "customer_profile", "digital_device_sessions", "account_change_events"]}
prod = {**dev, "card_authorizations": "map_card_authorizations"}
a = spark.sql(build_feature_sql(dev)).drop("txn_ts"); b = spark.sql(build_feature_sql(prod)).drop("txn_ts")
print("dev rows", a.count(), "| differing rows:", a.exceptAll(b).count() + b.exceptAll(a).count())
