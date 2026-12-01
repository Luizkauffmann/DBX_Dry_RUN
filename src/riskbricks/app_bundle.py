"""Add data-source metadata, previews and NL-variable profiles to the app bundle (demo.json)."""
import sys, json, glob, os
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from riskbricks.features import NL_VARIABLES

out_dir, bundle_path = sys.argv[1], sys.argv[2]
b = json.load(open(bundle_path))
MODE = {"card_authorizations": "STREAMING", "pos_terminal_events": "STREAMING", "customer_profile": "CDC",
        "digital_device_sessions": "STREAMING", "account_change_events": "CDC", "fraud_confirmed_cases": "BATCH"}
src = {}
for name in MODE:
    df = pd.read_parquet(f"{out_dir}/src_{name}.parquet")
    ts = [c for c in df.columns if c.endswith("_ts") or c == "txn_ts"]
    src[name] = {"rows": int(len(df)), "mode": MODE[name], "columns": [{"name": c, "type": str(df[c].dtype).replace("object", "string").replace("datetime64[ns]", "timestamp")} for c in df.columns],
                 "preview": json.loads(df.head(6).to_json(orient="records", date_format="iso")),
                 "time_col": ts[0] if ts else None,
                 "min_ts": str(df[ts[0]].min())[:19] if ts else None, "max_ts": str(df[ts[0]].max())[:19] if ts else None}
b["sources"] = src
fs = pd.read_parquet(f"{out_dir}/features.parquet")
abt = pd.read_parquet(f"{out_dir}/abt.parquet")
for c in abt.columns:
    if abt[c].dtype == object and c not in ("txn_id", "card_token", "customer_id", "channel", "product", "card_network", "mcc", "target_fraud_type", "sample"):
        abt[c] = pd.to_numeric(abt[c], errors="coerce").astype(float)
prof = {}
for v in NL_VARIABLES:
    n = v["name"]
    x = pd.to_numeric(abt[n], errors="coerce")
    EDGES = {"cnt_cnp_small_10m": [-1, 0, 1, 2, 4, 1e9], "days_since_contact_change": [-1, 1, 3, 7, 30, 90, 1e9],
             "is_new_device_30d": [-1, 0, 1], "amt_ratio_mcc_90d": [-1, 0.5, 1, 2, 3, 5, 1e9]}
    q = pd.cut(x, EDGES[n], labels=False)
    g = abt.assign(b=q, x=x).groupby("b").agg(lo=("x", "min"), hi=("x", "max"), n=("x", "size"), fr=("target_fraud", "mean")).reset_index()
    miss = x.isna()
    prof[n] = {"buckets": [{"lo": None if pd.isna(r.lo) else round(float(r.lo), 3), "hi": None if pd.isna(r.hi) else round(float(r.hi), 3), "n": int(r.n), "fraud_rate": round(float(r.fr), 5)} for r in g.itertuples()],
               "missing_pct": round(float(miss.mean()), 4), "missing_fraud_rate": round(float(abt.target_fraud[miss].mean()), 5) if miss.any() else None,
               "sample": json.loads(abt.loc[abt[n].notna(), ["txn_id", "txn_ts", "channel", "amount_usd", n, "target_fraud"]].sort_values(n, ascending=False).head(5).to_json(orient="records", date_format="iso"))}
b["nl_variables"] = [{k: v[k] for k in ["name", "prompt", "pattern", "sources", "sql"]} for v in NL_VARIABLES]
b["nl_profiles"] = prof
b["feature_store"] = {"rows": int(len(fs)), "columns": [c for c in fs.columns]}
# sample records for the API tester
samp = {}
for k, ch in [("A", "CNP"), ("B", "CP")]:
    o = abt[(abt.channel == ch) & (abt["sample"] == "oot")]
    pick = pd.concat([o[o.target_fraud == 1].sort_values("amount_usd", ascending=False).head(2), o[o.target_fraud == 0].sample(2, random_state=1)])
    cols = ["txn_id", "channel"] + b["models"][k]["selected"]
    samp[k] = json.loads(pick[cols + ["target_fraud", "target_fraud_type"]].to_json(orient="records"))
b["samples"] = samp
json.dump(b, open(bundle_path, "w"))
print("bundle size", os.path.getsize(bundle_path) // 1024, "KB")

# ABT options: how the performance window changes the target (for the ABT Builder tab)
cases = pd.read_parquet(f"{out_dir}/src_fraud_confirmed_cases.parquet")
f2 = fs[["txn_id", "txn_ts", "channel", "card_network", "product"]].merge(cases[["txn_id", "confirmed_ts", "case_status"]], on="txn_id", how="left")
f2["txn_ts"] = pd.to_datetime(f2.txn_ts); f2["confirmed_ts"] = pd.to_datetime(f2.confirmed_ts)
cut = pd.Timestamp("2026-12-01")
opts = []
for net in [["Mastercard"], ["Visa"], ["Mastercard", "Visa"]]:
    for ch in [["CNP"], ["CP"], ["CNP", "CP"]]:
        for pdays in [30, 60, 90]:
            m = f2.card_network.isin(net) & f2.channel.isin(ch) & (f2.case_status.fillna("") != "FRIENDLY_FRAUD") \
                & (f2.txn_ts <= cut - pd.Timedelta(days=pdays))
            d = f2[m]
            y = (d.case_status == "CONFIRMED_FRAUD") & (d.confirmed_ts <= d.txn_ts + pd.Timedelta(days=pdays))
            allf = (d.case_status == "CONFIRMED_FRAUD")
            bym = d.assign(y=y, mth=d.txn_ts.dt.strftime("%Y-%m")).groupby("mth").y.agg(["count", "sum"]).reset_index()
            opts.append({"networks": net, "channels": ch, "perf_days": pdays, "rows": int(len(d)), "events": int(y.sum()),
                         "labels_captured": round(float(y.sum() / max(allf.sum(), 1)), 4),
                         "train_rows": int((d.txn_ts < "2026-09-01").sum()), "oot_rows": int((d.txn_ts >= "2026-09-01").sum()),
                         "by_month": bym.rename(columns={"mth": "m"}).to_dict("records")})
b["abt_options"] = opts
json.dump(b, open(bundle_path, "w"))
print("abt options", len(opts))
