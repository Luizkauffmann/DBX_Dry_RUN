"""
Variable screening, optimal binning (optbinning), scorecard fit and strategy tables for the two fraud models:
  Model A  card-not-present (CNP)
  Model B  card-present (CP)
Writes one JSON bundle the web app reads (app/static/data/demo.json). In Databricks this runs as notebook 04
on the ABT table; locally it runs on the parquet written by tests/local_run.py.
"""
from __future__ import annotations
import json, sys, math
import numpy as np
import pandas as pd
from optbinning import OptimalBinning
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score, roc_curve

PDO, BASE, BASE_ODDS = 20, 500, 1 / 100     # 500 points = 1:100 fraud odds; +20 points doubles the odds
FACTOR = PDO / math.log(2)

MODELS = {
    "A": dict(name="Model A — Card-not-present", channel="CNP", vars=[
        "cnt_cnp_small_10m", "days_since_contact_change", "is_new_device_30d", "amt_ratio_mcc_90d", "amount_usd",
        "cnt_txn_1h", "sum_amt_24h", "cnt_merchants_24h", "cnt_declines_24h", "amt_zscore_90d", "device_age_days",
        "utilization_30d", "cnt_acct_changes_7d", "cnt_failed_logins_24h", "foreign_ip_session_24h", "device_emulator",
        "hour_of_day", "tenure_months", "credit_limit", "mcc"]),
    "B": dict(name="Model B — Card-present", channel="CP", vars=[
        "is_magstripe_or_keyed", "pin_verified", "terminal_out_of_state", "amount_usd", "amt_ratio_mcc_90d",
        "cnt_txn_1h", "sum_amt_24h", "cnt_merchants_24h", "cnt_declines_24h", "amt_zscore_90d", "utilization_30d",
        "hour_of_day", "tenure_months", "credit_limit", "mcc", "cnt_failed_logins_24h"]),
}
CATEGORICAL = {"mcc"}
MAX_VARS = 8


def strength(iv):
    return ("Not predictive" if iv < .02 else "Weak" if iv < .1 else "Medium" if iv < .3 else "Strong" if iv < .5 else "Very strong")


def gini_of(x, y):
    try:
        return abs(2 * roc_auc_score(y, x) - 1)
    except ValueError:
        return 0.0


def fine_bins(x, y, is_cat):
    """Pre-bins the UI uses to recompute WOE/IV when the user drags cut-points."""
    df = pd.DataFrame({"x": x, "y": y})
    if is_cat:
        g = df.groupby(df.x.astype(str)).y.agg(["count", "sum"]).reset_index()
        return {"type": "categorical", "cats": g.x.tolist(), "n": g["count"].astype(int).tolist(), "e": g["sum"].astype(int).tolist(),
                "miss_n": 0, "miss_e": 0}
    miss = df.x.isna()
    xs = df.x[~miss]
    qs = np.unique(np.nanquantile(xs, np.linspace(0, 1, 41)[1:-1]))
    edges = qs.tolist()
    idx = np.searchsorted(qs, xs.values, side="right")
    g = pd.DataFrame({"b": idx, "y": df.y[~miss].values}).groupby("b").y.agg(["count", "sum"]).reindex(range(len(qs) + 1), fill_value=0)
    return {"type": "numerical", "edges": [round(e, 4) for e in edges], "n": g["count"].astype(int).tolist(),
            "e": g["sum"].astype(int).tolist(), "miss_n": int(miss.sum()), "miss_e": int(df.y[miss].sum())}


def bin_table(ob):
    bt = ob.binning_table.build()
    rows = []
    for lab, r in bt.iterrows():
        if lab == "Totals" or (isinstance(r["Bin"], str) and r["Bin"] == "Special"):
            continue
        rows.append({"label": str(r["Bin"]) if not isinstance(r["Bin"], (list, np.ndarray)) else ", ".join(map(str, r["Bin"])),
                     "count": int(r["Count"]), "events": int(r["Event"]), "nonevents": int(r["Non-event"]),
                     "event_rate": round(float(r["Event rate"]), 5), "woe": round(float(r["WoE"]), 4), "iv": round(float(r["IV"]), 5)})
    return rows


def run(abt: pd.DataFrame) -> dict:
    out = {"models": {}, "abt": {}}
    abt = abt.copy()
    for c in {v for m in MODELS.values() for v in m["vars"]} - CATEGORICAL:
        abt[c] = pd.to_numeric(abt[c], errors="coerce").astype(float)
    for key, cfg in MODELS.items():
        d = abt[abt.channel == cfg["channel"]].copy()
        tr, oot = d[d["sample"] == "train"], d[d["sample"] == "oot"]
        y = tr.target_fraud.values
        screening, binners = [], {}
        for v in cfg["vars"]:
            is_cat = v in CATEGORICAL
            x = tr[v].astype(str).values if is_cat else tr[v].astype(float).values
            ob = OptimalBinning(name=v, dtype="categorical" if is_cat else "numerical", solver="cp", max_n_bins=5,
                                min_bin_size=0.004, min_prebin_size=0.002, monotonic_trend=None if is_cat else "auto_asc_desc")
            ob.fit(x, y)
            iv = float(ob.binning_table.build().loc["Totals", "IV"])
            w = ob.transform(x, metric="woe")
            g = gini_of(-w, y)
            uniq = int(pd.Series(x).nunique())
            flags = []
            if iv > 0.5: flags.append("very strong")
            screening.append({"name": v, "type": "C" if is_cat or uniq <= 8 else "N", "iv": round(iv, 4), "gini": round(g, 4),
                              "missing": round(float(pd.isna(tr[v]).mean()), 4), "unique": uniq, "strength": strength(iv), "flags": flags})
            binners[v] = ob
        screening.sort(key=lambda r: -r["iv"])
        # choose up to MAX_VARS by IV, skipping highly correlated WOE
        chosen, W = [], {}
        for r in screening:
            v = r["name"]
            if r["iv"] < 0.02: continue
            xv = tr[v].astype(str).values if v in CATEGORICAL else tr[v].astype(float).values
            w = binners[v].transform(xv, metric="woe")
            if any(abs(np.corrcoef(w, W[c])[0, 1]) > 0.75 for c in chosen):
                continue
            chosen.append(v); W[v] = w
            if len(chosen) == MAX_VARS: break
        Xtr = np.column_stack([W[v] for v in chosen])
        lr = LogisticRegression(C=1.0, max_iter=2000).fit(-Xtr, y)   # WOE = ln(good/bad); negate -> fraud direction
        coef = lr.coef_[0]; b0 = lr.intercept_[0]

        def woe_matrix(df):
            return np.column_stack([binners[v].transform(df[v].astype(str).values if v in CATEGORICAL else df[v].astype(float).values,
                                                         metric="woe") for v in chosen])
        def score(df):
            logit = b0 + (-woe_matrix(df)) @ coef
            return BASE + FACTOR * (logit - math.log(BASE_ODDS))
        s_tr, s_oot = score(tr), score(oot)

        def perf(s, yy):
            auc = roc_auc_score(yy, s); fpr, tpr, _ = roc_curve(yy, s)
            return {"auc": round(auc, 4), "gini": round(2 * auc - 1, 4), "ks": round(float(np.max(tpr - fpr)), 4)}

        # scorecard points per bin (intercept spread evenly across variables)
        n = len(chosen); card = []
        for v, c in zip(chosen, coef):
            for row in bin_table(binners[v]):
                if row["label"] == "Missing" and row["count"] == 0:
                    continue
                pts = FACTOR * (-row["woe"] * c + (b0 - math.log(BASE_ODDS)) / n) + BASE / n
                card.append({"variable": v, "bin": row["label"], "woe": row["woe"], "coef": round(float(c), 4), "points": round(pts)})

        # strategy table on OOT: score bands
        bands = list(range(380, 801, 20))
        oo = oot.assign(score=s_oot)
        tbl = []
        for lo in bands:
            m = oo.score >= lo
            tbl.append({"cutoff": lo, "alerts": int(m.sum()), "alert_rate": round(float(m.mean()), 5),
                        "fraud_caught": int(oo.target_fraud[m].sum()), "detection": round(float(oo.target_fraud[m].sum() / max(oo.target_fraud.sum(), 1)), 4),
                        "fraud_usd_caught": round(float(oo.amount_usd[m & (oo.target_fraud == 1)].sum()), 0),
                        "false_pos_ratio": round(float((m & (oo.target_fraud == 0)).sum() / max((m & (oo.target_fraud == 1)).sum(), 1)), 1)})
        hist = np.histogram(s_oot, bins=np.arange(300, 861, 20))
        hist_f = np.histogram(s_oot[oot.target_fraud.values == 1], bins=np.arange(300, 861, 20))
        spec = {}
        for v, c in zip(chosen, coef):
            rows = bin_table(binners[v])
            pts = lambda w: round(FACTOR * (-w * c + (b0 - math.log(BASE_ODDS)) / n) + BASE / n)
            regular = [r for r in rows if r["label"] != "Missing"]
            miss = [r for r in rows if r["label"] == "Missing"]
            spec[v] = {"type": "categorical" if v in CATEGORICAL else "numerical",
                       "splits": None if v in CATEGORICAL else [float(x) for x in binners[v].splits],
                       "cats": [list(map(str, x)) for x in binners[v].splits] if v in CATEGORICAL else None,
                       "labels": [r["label"] for r in regular], "woe": [r["woe"] for r in regular],
                       "points": [pts(r["woe"]) for r in regular], "missing_points": pts(miss[0]["woe"]) if miss else pts(0.0)}
        out["models"][key] = {
            "spec": spec,
            "name": cfg["name"], "channel": cfg["channel"], "screening": screening, "selected": chosen,
            "binning": {v: {"optimal": bin_table(binners[v]), "fine": fine_bins(tr[v] if v not in CATEGORICAL else tr[v].astype(str), tr.target_fraud, v in CATEGORICAL),
                            "splits": [round(float(s), 4) for s in binners[v].splits] if v not in CATEGORICAL else None}
                        for v in [r["name"] for r in screening]},
            "scorecard": {"pdo": PDO, "base": BASE, "base_odds": "1:100", "intercept": round(float(b0), 4), "points": card},
            "performance": {"train": perf(s_tr, y), "oot": perf(s_oot, oot.target_fraud.values),
                            "n_train": int(len(tr)), "events_train": int(y.sum()), "n_oot": int(len(oot)), "events_oot": int(oot.target_fraud.sum())},
            "strategy": tbl, "hist": {"edges": hist[1].tolist(), "all": hist[0].tolist(), "fraud": hist_f[0].tolist()},
        }
        print(key, chosen, out["models"][key]["performance"])
    out["abt"] = {
        "rows": int(len(abt)), "events": int(abt.target_fraud.sum()), "event_rate": round(float(abt.target_fraud.mean()), 5),
        "by_channel_sample": abt.groupby(["channel", "sample"]).target_fraud.agg(["count", "sum"]).reset_index().to_dict("records"),
        "by_type": abt[abt.target_fraud == 1].target_fraud_type.value_counts().to_dict(),
        "by_month": abt.assign(m=pd.to_datetime(abt.txn_ts).dt.strftime("%Y-%m")).groupby("m").target_fraud.agg(["count", "sum"]).reset_index().to_dict("records"),
    }
    return out


if __name__ == "__main__":
    abt = pd.read_parquet(sys.argv[1])
    res = run(abt)
    json.dump(res, open(sys.argv[2], "w"), default=lambda o: o.item() if hasattr(o, "item") else str(o))
    print("written", sys.argv[2])
