"""
Synthetic payment-fraud data for the RiskBricks demo.

Six sources, shaped like what a card issuer actually has after ingestion:
  card_authorizations      streaming (Kafka -> Lakeflow)       one row per authorization
  pos_terminal_events      streaming (acquirer/terminal feed)  one row per card-present authorization
  customer_profile         CDC from Oracle (Lakeflow Connect)  one row per customer (current snapshot)
  digital_device_sessions  streaming (digital banking events)  logins, device registrations, failed logins
  account_change_events    CDC from Oracle (core banking)      address / phone / email / password / reissue
  fraud_confirmed_cases    batch (case management + chargebacks) the label, arrives days to weeks later

Fraud patterns injected (all synthetic):
  card_testing    bursts of small card-not-present (CNP) authorizations, then a large one
  account_takeover contact change + new device, then high-value CNP spend
  counterfeit     magstripe / no-PIN card-present spend away from home
Look-alike legitimate behaviour (new devices, contact changes, travel) keeps the problem honest,
and some fraud is never reported, some reports are friendly fraud.

Pure numpy/pandas so it runs on the driver in Databricks or on a laptop.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

START = pd.Timestamp("2026-06-01")
DAYS = 150
STATES = ["NC", "NY", "TX", "FL", "CA", "GA", "IL", "PA", "OH", "VA", "WA", "AZ"]
MCC = {  # mcc: (name, lognormal mu, sigma, cnp_share)
    "5411": ("Grocery", 3.6, 0.6, 0.10),
    "5812": ("Restaurants", 3.3, 0.5, 0.15),
    "5541": ("Fuel", 3.7, 0.3, 0.02),
    "5311": ("Department stores", 4.2, 0.7, 0.40),
    "5999": ("Misc retail", 3.4, 0.9, 0.60),
    "5732": ("Electronics", 5.2, 0.8, 0.55),
    "4121": ("Rideshare", 3.0, 0.5, 0.95),
    "5815": ("Digital goods", 2.4, 0.9, 1.00),
    "5912": ("Pharmacy", 3.2, 0.6, 0.10),
    "4814": ("Telecom", 4.1, 0.4, 0.85),
}
MCC_W = np.array([0.20, 0.17, 0.10, 0.08, 0.08, 0.04, 0.08, 0.10, 0.07, 0.08])


def _ts(rng, n, start=START, days=DAYS):
    """Random timestamps with a realistic hour-of-day shape."""
    day = rng.integers(0, days, n)
    hour_p = np.array([1, .6, .4, .3, .3, .5, 1.5, 3, 4, 5, 5.5, 6, 6.5, 6, 5.5, 5.5, 6, 6.5, 6.5, 6, 5, 4, 3, 2])
    hour = rng.choice(24, n, p=hour_p / hour_p.sum())
    sec = rng.integers(0, 3600, n)
    return start + pd.to_timedelta(day, "D") + pd.to_timedelta(hour, "h") + pd.to_timedelta(sec, "s")


def generate(n_customers: int = 6000, seed: int = 42) -> dict[str, pd.DataFrame]:
    rng = np.random.default_rng(seed)
    end = START + pd.Timedelta(days=DAYS)

    # ---------------- customer_profile (CDC from Oracle) ----------------
    cid = np.array([f"C{100000 + i}" for i in range(n_customers)])
    card = np.array([f"tok_{rng.integers(10**11, 10**12)}" for _ in range(n_customers)])
    product = rng.choice(["Mastercard Credit", "Mastercard Debit", "Visa Credit"], n_customers, p=[.5, .3, .2])
    tenure = rng.gamma(2.0, 30, n_customers).astype(int) + 1
    limit = np.where(product == "Mastercard Debit", 0,
                     np.round(rng.lognormal(8.6, 0.6, n_customers), -2)).astype(int)
    home = rng.choice(STATES, n_customers)
    customers = pd.DataFrame({
        "customer_id": cid, "card_token": card, "product": product,
        "card_network": np.where(product.str.startswith("Mastercard") if hasattr(product, "str") else
                                 np.char.startswith(product.astype(str), "Mastercard"), "Mastercard", "Visa"),
        "account_open_date": (START - pd.to_timedelta(tenure * 30, "D")).date,
        "tenure_months": tenure, "credit_limit": limit, "home_state": home,
        "age_band": rng.choice(["18-25", "26-35", "36-50", "51-65", "65+"], n_customers, p=[.12, .25, .32, .21, .10]),
        "digital_enrolled": rng.random(n_customers) < 0.82,
        "_cdc_op": "UPSERT", "_source_system": "ORACLE_CORE.CUST_MASTER",
    })
    customers["_commit_ts"] = START - pd.to_timedelta(rng.integers(0, 400, n_customers), "D")
    cust_idx = {c: i for i, c in enumerate(cid)}

    # ---------------- merchants / terminals (reference) ----------------
    n_merch = 2500
    m_mcc = rng.choice(list(MCC), n_merch, p=MCC_W / MCC_W.sum())
    m_state = rng.choice(STATES, n_merch)
    merchants = pd.DataFrame({"merchant_id": [f"M{50000 + i}" for i in range(n_merch)], "mcc": m_mcc, "merchant_state": m_state})
    merchants["terminal_id"] = [f"T{70000 + i}" for i in range(n_merch)]
    by_mcc = {m: merchants.index[merchants.mcc == m].to_numpy() for m in MCC}

    # ---------------- devices + sessions ----------------
    n_dev = rng.choice([1, 2, 3], n_customers, p=[.55, .35, .10])
    dev_rows = []
    for i in range(n_customers):
        for d in range(n_dev[i]):
            dev_rows.append((cid[i], f"D{i:05d}{d}", START - pd.Timedelta(days=int(rng.integers(30, 900)))))
    devices = pd.DataFrame(dev_rows, columns=["customer_id", "device_id", "registered_ts"])
    cust_devices = devices.groupby("customer_id")["device_id"].apply(list).to_dict()

    # legit new devices during the period (look-alike noise)
    legit_new = rng.choice(n_customers, int(n_customers * 0.06), replace=False)
    new_dev = pd.DataFrame({
        "customer_id": cid[legit_new],
        "device_id": [f"N{i:05d}L" for i in legit_new],
        "registered_ts": _ts(rng, len(legit_new)),
    })

    # ---------------- legit authorizations ----------------
    rate = rng.gamma(2.0, 0.3, n_customers)            # txns per day
    cnp_pref = rng.beta(2, 4, n_customers)
    n_tx = rng.poisson(rate * DAYS)
    owner = np.repeat(np.arange(n_customers), n_tx)
    n = len(owner)
    mcc = rng.choice(list(MCC), n, p=MCC_W / MCC_W.sum())
    mu = np.array([MCC[m][1] for m in mcc]); sg = np.array([MCC[m][2] for m in mcc])
    amount = np.round(rng.lognormal(mu, sg), 2)
    cnp_share = np.array([MCC[m][3] for m in mcc])
    is_cnp = rng.random(n) < np.clip(cnp_share * (0.5 + cnp_pref[owner]), 0, 1)
    merch_i = np.array([rng.choice(by_mcc[m]) for m in mcc])
    # card-present mostly at home-state merchants; resample state via terminal choice
    travel = rng.random(n) < 0.04
    tx = pd.DataFrame({
        "customer_id": cid[owner], "card_token": card[owner], "txn_ts": _ts(rng, n),
        "amount_usd": amount, "mcc": mcc, "merchant_id": merchants.merchant_id.values[merch_i],
        "channel": np.where(is_cnp, "CNP", "CP"),
        "merchant_state": np.where(is_cnp, merchants.merchant_state.values[merch_i],
                                   np.where(travel, merchants.merchant_state.values[merch_i], home[owner])),
        "terminal_id": np.where(is_cnp, None, merchants.terminal_id.values[merch_i]),
        "fraud_type": None,
    })
    # device for CNP: one of the customer's devices
    dev_pick = [cust_devices[c][rng.integers(len(cust_devices[c]))] for c in tx.customer_id.values]
    tx["device_id"] = np.where(is_cnp, dev_pick, None)
    # legit customers with a new device use it after registration
    nd = new_dev.set_index("customer_id")
    m = tx.customer_id.isin(nd.index) & (tx.channel == "CNP")
    after = m & (tx.txn_ts.values > nd.reindex(tx.customer_id).registered_ts.values)
    use_new = after & (rng.random(len(tx)) < 0.7)
    tx.loc[use_new, "device_id"] = nd.reindex(tx.loc[use_new, "customer_id"]).device_id.values
    entry = np.where(is_cnp, None, rng.choice(["chip", "contactless", "magstripe", "manual_key"], n, p=[.55, .40, .045, .005]))
    tx["entry_mode"] = entry
    tx["pin_verified"] = np.where(is_cnp, None, rng.random(n) < 0.35)

    # ---------------- account changes (legit) ----------------
    n_chg = int(n_customers * 0.10)
    chg = pd.DataFrame({
        "customer_id": cid[rng.choice(n_customers, n_chg)],
        "change_ts": _ts(rng, n_chg),
        "change_type": rng.choice(["address", "phone", "email", "password_reset", "card_reissue"], n_chg, p=[.30, .15, .15, .30, .10]),
        "change_channel": rng.choice(["mobile", "web", "call_center", "branch"], n_chg, p=[.4, .3, .2, .1]),
    })

    # ---------------- fraud injection ----------------
    fraud_tx, fraud_chg, fraud_dev = [], [], []
    victims = rng.permutation(n_customers)
    k_test, k_ato, k_cf = 70, 90, 170
    # card testing
    for i in victims[:k_test]:
        t0 = START + pd.Timedelta(days=float(rng.uniform(3, DAYS - 2)))
        d = f"X{i:05d}T"
        fraud_dev.append((cid[i], d, t0 - pd.Timedelta(minutes=5)))
        burst = int(rng.integers(4, 14))
        for j in range(burst):
            fraud_tx.append(dict(customer_id=cid[i], card_token=card[i], txn_ts=t0 + pd.Timedelta(seconds=int(j * rng.integers(15, 70))),
                                 amount_usd=round(float(rng.uniform(0.5, 4.99)), 2), mcc="5815",
                                 merchant_id=merchants.merchant_id.values[rng.choice(by_mcc["5815"])],
                                 channel="CNP", merchant_state=rng.choice(STATES), terminal_id=None,
                                 device_id=d, entry_mode=None, pin_verified=None, fraud_type="card_testing"))
        if rng.random() < 0.7:  # cash-out
            fraud_tx.append(dict(customer_id=cid[i], card_token=card[i], txn_ts=t0 + pd.Timedelta(hours=float(rng.uniform(1, 30))),
                                 amount_usd=round(float(rng.lognormal(5.4, 0.8)), 2), mcc="5732",
                                 merchant_id=merchants.merchant_id.values[rng.choice(by_mcc["5732"])],
                                 channel="CNP", merchant_state=rng.choice(STATES), terminal_id=None,
                                 device_id=d, entry_mode=None, pin_verified=None, fraud_type="card_testing"))
    # account takeover
    for i in victims[k_test:k_test + k_ato]:
        t0 = START + pd.Timedelta(days=float(rng.uniform(3, DAYS - 4)))
        fraud_chg.append(dict(customer_id=cid[i], change_ts=t0, change_type=rng.choice(["email", "phone"]), change_channel=rng.choice(["web", "call_center"])))
        if rng.random() < 0.6:
            fraud_chg.append(dict(customer_id=cid[i], change_ts=t0 + pd.Timedelta(minutes=int(rng.integers(5, 90))), change_type="password_reset", change_channel="web"))
        d = f"X{i:05d}A"
        fraud_dev.append((cid[i], d, t0 + pd.Timedelta(hours=float(rng.uniform(0.2, 20)))))
        for j in range(int(rng.integers(2, 6))):
            fraud_tx.append(dict(customer_id=cid[i], card_token=card[i],
                                 txn_ts=t0 + pd.Timedelta(hours=float(rng.uniform(21, 80))),
                                 amount_usd=round(float(rng.lognormal(4.9, 0.9)), 2),
                                 mcc=rng.choice(["5732", "5311", "4814"]),
                                 merchant_id=merchants.merchant_id.values[rng.choice(by_mcc["5732"])],
                                 channel="CNP", merchant_state=rng.choice(STATES), terminal_id=None,
                                 device_id=d, entry_mode=None, pin_verified=None, fraud_type="account_takeover"))
    # counterfeit card-present
    for i in victims[k_test + k_ato:k_test + k_ato + k_cf]:
        t0 = START + pd.Timedelta(days=float(rng.uniform(3, DAYS - 3)))
        far = rng.choice([s for s in STATES if s != home[i]])
        for j in range(int(rng.integers(2, 7))):
            mi = rng.choice(by_mcc[rng.choice(["5732", "5311", "5541", "5999"])])
            fraud_tx.append(dict(customer_id=cid[i], card_token=card[i],
                                 txn_ts=t0 + pd.Timedelta(hours=float(rng.uniform(0, 36))),
                                 amount_usd=round(float(rng.lognormal(4.5, 0.9)), 2), mcc=merchants.mcc.values[mi],
                                 merchant_id=merchants.merchant_id.values[mi], channel="CP", merchant_state=far,
                                 terminal_id=merchants.terminal_id.values[mi], device_id=None,
                                 entry_mode=rng.choice(["magstripe", "manual_key", "chip"], p=[.75, .10, .15]),
                                 pin_verified=bool(rng.random() < 0.05), fraud_type="counterfeit"))

    # low-and-slow fraud that looks like normal spend (caps how good any model can be)
    for i in victims[k_test + k_ato + k_cf:k_test + k_ato + k_cf + 160]:
        t0 = START + pd.Timedelta(days=float(rng.uniform(3, DAYS - 6)))
        for j in range(int(rng.integers(1, 4))):
            m_ = rng.choice(list(MCC), p=MCC_W / MCC_W.sum()); mi = rng.choice(by_mcc[m_])
            cnp = rng.random() < 0.6
            fraud_tx.append(dict(customer_id=cid[i], card_token=card[i], txn_ts=t0 + pd.Timedelta(days=float(rng.uniform(0, 5))),
                                 amount_usd=round(float(rng.lognormal(MCC[m_][1] + 0.3, MCC[m_][2])), 2), mcc=m_,
                                 merchant_id=merchants.merchant_id.values[mi], channel="CNP" if cnp else "CP",
                                 merchant_state=home[i] if not cnp else merchants.merchant_state.values[mi],
                                 terminal_id=None if cnp else merchants.terminal_id.values[mi],
                                 device_id=cust_devices[cid[i]][0] if cnp else None,
                                 entry_mode=None if cnp else rng.choice(["chip", "contactless", "magstripe"], p=[.5, .3, .2]),
                                 pin_verified=None if cnp else bool(rng.random() < 0.3), fraud_type="low_and_slow"))
    # legit look-alikes: app-store bursts of small CNP purchases, and big-ticket legit electronics
    for i in rng.choice(n_customers, 260, replace=False):
        t0 = START + pd.Timedelta(days=float(rng.uniform(1, DAYS - 1)))
        for j in range(int(rng.integers(3, 7))):
            fraud_tx.append(dict(customer_id=cid[i], card_token=card[i], txn_ts=t0 + pd.Timedelta(seconds=int(j * rng.integers(20, 120))),
                                 amount_usd=round(float(rng.uniform(0.99, 4.99)), 2), mcc="5815",
                                 merchant_id=merchants.merchant_id.values[rng.choice(by_mcc["5815"])], channel="CNP",
                                 merchant_state="CA", terminal_id=None, device_id=cust_devices[cid[i]][0],
                                 entry_mode=None, pin_verified=None, fraud_type=None))
    for i in rng.choice(n_customers, 900, replace=False):
        cnp = rng.random() < 0.5; mi = rng.choice(by_mcc["5732"])
        fraud_tx.append(dict(customer_id=cid[i], card_token=card[i], txn_ts=START + pd.Timedelta(days=float(rng.uniform(0, DAYS))),
                             amount_usd=round(float(rng.lognormal(6.2, 0.5)), 2), mcc="5732", merchant_id=merchants.merchant_id.values[mi],
                             channel="CNP" if cnp else "CP", merchant_state=merchants.merchant_state.values[mi],
                             terminal_id=None if cnp else merchants.terminal_id.values[mi], device_id=cust_devices[cid[i]][0] if cnp else None,
                             entry_mode=None if cnp else "chip", pin_verified=None if cnp else True, fraud_type=None))

    tx = pd.concat([tx, pd.DataFrame(fraud_tx)], ignore_index=True)
    tx = tx[(tx.txn_ts >= START) & (tx.txn_ts < end)].sort_values("txn_ts").reset_index(drop=True)
    tx["txn_id"] = [f"A{10**9 + i}" for i in range(len(tx))]
    # legacy rules decline some fraud and some legit
    p_decl = np.where(tx.fraud_type.notna(), 0.30, 0.025)
    tx["auth_response"] = np.where(rng.random(len(tx)) < p_decl, "DECLINED", "APPROVED")
    tx["merchant_category"] = tx.mcc.map({k: v[0] for k, v in MCC.items()})
    tx["ingest_ts"] = tx.txn_ts + pd.to_timedelta(rng.integers(80, 1500, len(tx)), "ms")
    tx["kafka_partition"] = tx.card_token.map(hash).abs() % 6

    devices_all = pd.concat([devices, new_dev, pd.DataFrame(fraud_dev, columns=["customer_id", "device_id", "registered_ts"])], ignore_index=True)
    chg = pd.concat([chg, pd.DataFrame(fraud_chg)], ignore_index=True)
    chg = chg[(chg.change_ts >= START) & (chg.change_ts < end)].sort_values("change_ts").reset_index(drop=True)
    chg["change_id"] = [f"CHG{700000 + i}" for i in range(len(chg))]
    chg["_source_system"] = "ORACLE_CORE.ACCT_CHANGE_LOG"

    # ---------------- digital sessions ----------------
    s_rate = rng.gamma(2, 0.15, n_customers) * customers.digital_enrolled.values
    s_n = rng.poisson(s_rate * DAYS)
    s_owner = np.repeat(np.arange(n_customers), s_n)
    s_dev = [cust_devices[cid[o]][rng.integers(len(cust_devices[cid[o]]))] for o in s_owner]
    sessions = pd.DataFrame({"customer_id": cid[s_owner], "device_id": s_dev, "event_ts": _ts(rng, len(s_owner)), "event_type": "login"})
    reg = devices_all[devices_all.registered_ts < end].copy()  # full registration history (pre-period devices too)
    reg = reg.rename(columns={"registered_ts": "event_ts"}).assign(event_type="device_registered")
    fail_idx = rng.choice(len(sessions), int(len(sessions) * 0.03), replace=False)
    fails = sessions.iloc[fail_idx].assign(event_type="failed_login")
    ato_fails = reg[reg.device_id.str.endswith("A")].assign(event_type="failed_login",
                                                             event_ts=lambda d: d.event_ts - pd.Timedelta(minutes=3))
    sessions = pd.concat([sessions, reg, fails, ato_fails], ignore_index=True).sort_values("event_ts").reset_index(drop=True)
    foreign = sessions.device_id.str.startswith("X") & (rng.random(len(sessions)) < 0.5)
    sessions["ip_country"] = np.where(foreign, rng.choice(["RO", "NG", "BR", "VN", "RU"], len(sessions)),
                                      np.where(rng.random(len(sessions)) < 0.02, "CA", "US"))
    sessions["is_emulator"] = sessions.device_id.str.startswith("X") & (rng.random(len(sessions)) < 0.3)
    sessions["session_id"] = [f"S{10**8 + i}" for i in range(len(sessions))]

    # ---------------- pos_terminal_events ----------------
    cp = tx[tx.channel == "CP"]
    pos = pd.DataFrame({
        "txn_id": cp.txn_id, "terminal_id": cp.terminal_id, "merchant_id": cp.merchant_id,
        "event_ts": cp.txn_ts - pd.to_timedelta(rng.integers(200, 3000, len(cp)), "ms"),
        "entry_mode": cp.entry_mode, "pin_verified": cp.pin_verified.astype(bool),
        "terminal_state": cp.merchant_state, "terminal_type": rng.choice(["countertop", "mPOS", "unattended"], len(cp), p=[.7, .2, .1]),
        "cardholder_present": True,
    })

    # ---------------- fraud_confirmed_cases (labels, late) ----------------
    f = tx[tx.fraud_type.notna()]
    reported = rng.random(len(f)) < 0.92                       # some fraud never reported
    f = f[reported]
    report_lag = rng.gamma(1.5, 6, len(f))                    # days
    confirm_lag = report_lag + rng.gamma(2.0, 9, len(f))
    cases = pd.DataFrame({
        "txn_id": f.txn_id.values, "card_token": f.card_token.values, "customer_id": f.customer_id.values,
        "reported_ts": f.txn_ts.values + pd.to_timedelta(report_lag, "D"),
        "confirmed_ts": f.txn_ts.values + pd.to_timedelta(confirm_lag, "D"),
        "fraud_type": f.fraud_type.values,
        "report_source": rng.choice(["customer_claim", "chargeback", "analyst_review"], len(f), p=[.5, .35, .15]),
        "case_status": "CONFIRMED_FRAUD",
    })
    legit = tx[tx.fraud_type.isna() & (tx.amount_usd > 40)]
    ff = legit.sample(frac=0.0012, random_state=seed)
    lag = rng.gamma(2, 12, len(ff))
    cases = pd.concat([cases, pd.DataFrame({
        "txn_id": ff.txn_id.values, "card_token": ff.card_token.values, "customer_id": ff.customer_id.values,
        "reported_ts": ff.txn_ts.values + pd.to_timedelta(lag, "D"),
        "confirmed_ts": ff.txn_ts.values + pd.to_timedelta(lag + 10, "D"),
        "fraud_type": "friendly_fraud", "report_source": "chargeback", "case_status": "FRIENDLY_FRAUD",
    })], ignore_index=True)
    cases["case_id"] = [f"CASE{900000 + i}" for i in range(len(cases))]
    cases["_source_system"] = "CASE_MGMT + NETWORK_CHARGEBACKS"

    auth_cols = ["txn_id", "card_token", "customer_id", "txn_ts", "amount_usd", "mcc", "merchant_category", "merchant_id",
                 "merchant_state", "channel", "device_id", "terminal_id", "auth_response", "ingest_ts", "kafka_partition"]
    return {
        "card_authorizations": tx[auth_cols],
        "pos_terminal_events": pos.reset_index(drop=True),
        "customer_profile": customers,
        "digital_device_sessions": sessions[["session_id", "customer_id", "device_id", "event_ts", "event_type", "ip_country", "is_emulator"]],
        "account_change_events": chg[["change_id", "customer_id", "change_ts", "change_type", "change_channel", "_source_system"]],
        "fraud_confirmed_cases": cases,
    }


if __name__ == "__main__":
    import time
    t = time.time()
    d = generate()
    for k, v in d.items():
        print(f"{k:26s} {len(v):>9,d} rows")
    print("fraud txns:", d["card_authorizations"].txn_id.isin(d["fraud_confirmed_cases"].query("case_status=='CONFIRMED_FRAUD'").txn_id).sum(),
          f"{time.time() - t:.1f}s")
