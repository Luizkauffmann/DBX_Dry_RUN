"""
Feature store logic for RiskBricks: one definition used for training (batch, point-in-time) and production.

Every variable is computed "as of" the authorization timestamp, using only events that happened before it.
The four NL_VARIABLES are the ones the data scientist creates in plain English in the app; the rest are the
existing variable library.

`build_feature_sql(src)` returns Spark SQL. `src` maps logical source names to physical table names, which is
how the same logic runs against dev tables, prod tables or a differently named production schema.
"""

NL_VARIABLES = [
    {
        "name": "cnt_cnp_small_10m",
        "prompt": "Number of card-not-present transactions under $5 on this card in the last 10 minutes",
        "pattern": "Card testing",
        "sources": ["card_authorizations"],
        "sql": """SUM(CASE WHEN channel = 'CNP' AND amount_usd < 5 THEN 1 ELSE 0 END) OVER (
    PARTITION BY card_token ORDER BY ts_sec
    RANGE BETWEEN 600 PRECEDING AND CURRENT ROW)""",
    },
    {
        "name": "days_since_contact_change",
        "prompt": "Days since the last phone or email change on the account, at the time of the transaction",
        "pattern": "Account takeover",
        "sources": ["card_authorizations", "account_change_events"],
        "sql": """(ts_sec - MAX(CASE WHEN change_type IN ('phone','email') THEN ts_sec END) OVER (
    PARTITION BY customer_id ORDER BY ts_sec, ev_order
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) / 86400.0""",
    },
    {
        "name": "is_new_device_30d",
        "prompt": "Is this transaction from a device first registered in the last 30 days?",
        "pattern": "Account takeover / card testing",
        "sources": ["card_authorizations", "digital_device_sessions"],
        "sql": """CASE WHEN device_id IS NULL THEN 0
     WHEN (ts_sec - device_registered_sec) < 30 * 86400 THEN 1 ELSE 0 END""",
    },
    {
        "name": "amt_ratio_mcc_90d",
        "prompt": "Transaction amount compared with this card's average at the same merchant category over the last 90 days",
        "pattern": "Spend spike",
        "sources": ["card_authorizations"],
        "sql": """amount_usd / NULLIF(AVG(amount_usd) OVER (
    PARTITION BY card_token, mcc ORDER BY ts_sec
    RANGE BETWEEN 7776000 PRECEDING AND 1 PRECEDING), 0)""",
    },
]


def build_feature_sql(src: dict) -> str:
    """src keys: card_authorizations, pos_terminal_events, customer_profile, digital_device_sessions,
    account_change_events"""
    nl = {v["name"]: v["sql"] for v in NL_VARIABLES}
    return f"""
WITH devreg AS (
  SELECT customer_id, device_id, MIN(event_ts) AS device_registered_ts, MAX(CAST(is_emulator AS INT)) AS device_emulator
  FROM {src['digital_device_sessions']} WHERE event_type = 'device_registered'
  GROUP BY customer_id, device_id
),
auth AS (
  SELECT a.*, UNIX_TIMESTAMP(a.txn_ts) AS ts_sec,
         UNIX_TIMESTAMP(d.device_registered_ts) AS device_registered_sec, d.device_emulator,
         p.entry_mode, p.pin_verified, p.terminal_state, p.terminal_type,
         c.home_state, c.tenure_months, c.credit_limit, c.product, c.card_network
  FROM {src['card_authorizations']} a
  LEFT JOIN {src['pos_terminal_events']} p ON a.txn_id = p.txn_id
  LEFT JOIN {src['customer_profile']} c ON a.card_token = c.card_token
  LEFT JOIN devreg d ON a.customer_id = d.customer_id AND a.device_id = d.device_id
),
-- one event stream per customer: authorizations, account changes and digital sessions, so that
-- "as of" logic is a window, not a range join
ev AS (
  SELECT customer_id, ts_sec, 2 AS ev_order, txn_id, NULL AS change_type, NULL AS event_type, NULL AS ip_country FROM auth
  UNION ALL
  SELECT customer_id, UNIX_TIMESTAMP(change_ts), 1, NULL, change_type, NULL, NULL FROM {src['account_change_events']}
  UNION ALL
  SELECT customer_id, UNIX_TIMESTAMP(event_ts), 1, NULL, NULL, event_type, ip_country FROM {src['digital_device_sessions']}
),
cust_asof AS (
  SELECT * FROM (
    SELECT txn_id,
      {nl['days_since_contact_change']} AS days_since_contact_change,
      SUM(CASE WHEN change_type IS NOT NULL THEN 1 ELSE 0 END) OVER (PARTITION BY customer_id ORDER BY ts_sec
          RANGE BETWEEN 604800 PRECEDING AND CURRENT ROW) AS cnt_acct_changes_7d,
      SUM(CASE WHEN event_type = 'failed_login' THEN 1 ELSE 0 END) OVER (PARTITION BY customer_id ORDER BY ts_sec
          RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW) AS cnt_failed_logins_24h,
      MAX(CASE WHEN ip_country IS NOT NULL AND ip_country <> 'US' THEN 1 ELSE 0 END) OVER (PARTITION BY customer_id ORDER BY ts_sec
          RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW) AS foreign_ip_session_24h
    FROM ev
  ) WHERE txn_id IS NOT NULL
),
card_win AS (
  SELECT txn_id,
    {nl['cnt_cnp_small_10m']} AS cnt_cnp_small_10m,
    {nl['amt_ratio_mcc_90d']} AS amt_ratio_mcc_90d,
    {nl['is_new_device_30d']} AS is_new_device_30d,
    COUNT(*) OVER (PARTITION BY card_token ORDER BY ts_sec RANGE BETWEEN 3600 PRECEDING AND CURRENT ROW) AS cnt_txn_1h,
    SUM(amount_usd) OVER (PARTITION BY card_token ORDER BY ts_sec RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW) AS sum_amt_24h,
    SIZE(COLLECT_SET(merchant_id) OVER (PARTITION BY card_token ORDER BY ts_sec RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW)) AS cnt_merchants_24h,
    SUM(CASE WHEN auth_response = 'DECLINED' THEN 1 ELSE 0 END) OVER (PARTITION BY card_token ORDER BY ts_sec
        RANGE BETWEEN 86400 PRECEDING AND 1 PRECEDING) AS cnt_declines_24h,
    SUM(amount_usd) OVER (PARTITION BY card_token ORDER BY ts_sec RANGE BETWEEN 2592000 PRECEDING AND CURRENT ROW) AS sum_amt_30d,
    (amount_usd - AVG(amount_usd) OVER w90) / NULLIF(STDDEV(amount_usd) OVER w90, 0) AS amt_zscore_90d,
    CASE WHEN device_id IS NULL THEN NULL ELSE (ts_sec - device_registered_sec) / 86400.0 END AS device_age_days
  FROM auth
  WINDOW w90 AS (PARTITION BY card_token ORDER BY ts_sec RANGE BETWEEN 7776000 PRECEDING AND 1 PRECEDING)
)
SELECT a.txn_id, a.card_token, a.customer_id, a.txn_ts, a.channel, a.product, a.card_network, a.mcc, a.amount_usd,
  w.cnt_cnp_small_10m, c.days_since_contact_change, w.is_new_device_30d, w.amt_ratio_mcc_90d,
  w.cnt_txn_1h, w.sum_amt_24h, w.cnt_merchants_24h, w.cnt_declines_24h, w.amt_zscore_90d, w.device_age_days,
  ROUND(w.sum_amt_30d / NULLIF(a.credit_limit, 0), 4) AS utilization_30d,
  c.cnt_acct_changes_7d, c.cnt_failed_logins_24h, c.foreign_ip_session_24h,
  COALESCE(a.device_emulator, 0) AS device_emulator,
  CASE WHEN a.entry_mode IN ('magstripe','manual_key') THEN 1 WHEN a.entry_mode IS NULL THEN NULL ELSE 0 END AS is_magstripe_or_keyed,
  CASE WHEN a.channel = 'CP' THEN CAST(a.pin_verified AS INT) END AS pin_verified,
  CASE WHEN a.channel = 'CP' THEN CAST(a.terminal_state <> a.home_state AS INT) END AS terminal_out_of_state,
  HOUR(a.txn_ts) AS hour_of_day,
  a.tenure_months, a.credit_limit
FROM auth a
JOIN card_win w ON a.txn_id = w.txn_id
JOIN cust_asof c ON a.txn_id = c.txn_id
"""


ABT_SQL = """
-- Analytical base table: target population + performance window + feature store
SELECT f.*,
  CASE WHEN k.case_status = 'CONFIRMED_FRAUD'
        AND k.confirmed_ts <= f.txn_ts + INTERVAL {perf_days} DAYS THEN 1 ELSE 0 END AS target_fraud,
  k.fraud_type AS target_fraud_type,
  CASE WHEN f.txn_ts < '{oot_start}' THEN 'train' ELSE 'oot' END AS sample
FROM {feature_table} f
LEFT JOIN {cases} k ON f.txn_id = k.txn_id
WHERE f.txn_ts >= '{obs_start}' AND f.txn_ts < '{obs_end}'
  AND f.card_network IN ({networks})
  AND f.channel IN ({channels})
  AND COALESCE(k.case_status, '') <> 'FRIENDLY_FRAUD'          -- exclusion: disputed / friendly fraud
  AND f.txn_ts <= TIMESTAMP '{data_cutoff}' - INTERVAL {perf_days} DAYS  -- only mature performance
"""
