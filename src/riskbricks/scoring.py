"""Score a record with a RiskBricks scorecard spec. Same logic as the web app's API test (app/static/app.js)."""
import bisect, math
import pandas as pd


def points_for(var_spec, value):
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return var_spec["missing_points"]
    if var_spec["type"] == "categorical":
        for i, cats in enumerate(var_spec["cats"]):
            if str(value) in cats:
                return var_spec["points"][i]
        return var_spec["missing_points"]
    return var_spec["points"][bisect.bisect_right(var_spec["splits"], float(value))]


def score_record(rec: dict, spec: dict) -> dict:
    parts = {v: points_for(s, rec.get(v)) for v, s in spec.items()}
    return {"score": int(sum(parts.values())), "points": parts}


def score_frame(df: pd.DataFrame, card: dict) -> pd.Series:
    spec = card["spec"] if "spec" in card else card
    return df.apply(lambda r: score_record(r.to_dict(), spec)["score"], axis=1)
