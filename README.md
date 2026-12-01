# RiskBricks — Fraud Decisioning Studio on Databricks

A demo by **Solution Bricks** (Databricks partner). Risk data scientists go from raw ingested data to a deployed
fraud decision API in one governed flow, and **the code that runs in production is the code they wrote in development**.

All data is synthetic.

| Step | In the app | On Databricks |
|---|---|---|
| 1. Data Sources | Pick ingested tables; Genie profiles grain, keys, entities, ingestion mode | 6 Unity Catalog tables: 3 streaming (Kafka → Lakeflow), 2 CDC (Oracle → Lakeflow Connect), 1 batch label feed |
| 2. Variable Builder | Describe a variable in plain English; get point-in-time SQL, profile, add to library | `variable_registry` + `fs_txn_features` (primary-keyed feature table) |
| 3. ABT Builder | Population, target, 30/60/90-day performance window, exclusions, run | `abt_payment_fraud_*` Delta table + `abt_runs` audit log |
| 4. Feature Engineering | IV/Gini screening, interactive optimal binning (drag cut-points), expose logic as SQL / Python / UC function | `optbinning` on the ABT |
| 5. Scorecard | Points table, train vs out-of-time, register | MLflow pyfunc in Unity Catalog, `@champion` alias |
| 6. Strategy & Deploy | CNP → Model A, CP → Model B, decline / step-up cut-offs with backtest; dev→prod mapping with impact analysis; test the API | Model Serving endpoint, Lakebase online features, batch precompute |

## Run the app

- **Quick look:** open `docs/index.html` (one self-contained file). Enable GitHub Pages on `/docs` to get a URL.
- **Locally:** `cd app/static && python -m http.server 8000` then open http://localhost:8000
- **As a Databricks App:** create an app from the `app/` folder (`app.yaml` runs FastAPI + uvicorn). `MOCK_MODE=true` serves the bundled results; set it to `false` to read the bundle written by notebook 04 from the Unity Catalog volume.

## Build the data on Databricks

Import this repo as a Git folder and run, with widgets `catalog` / `schema` (default `workspace.riskbricks_demo`):

1. `notebooks/00_setup.py` — schema + volume
2. `notebooks/01_generate_sources.py` — six source tables with ingestion tags and a PCI column mask
3. `notebooks/02_feature_store.py` — variable registry + point-in-time feature table (547k authorizations)
4. `notebooks/03_build_abt.py` — the ABT (same widgets as the app's ABT Builder)
5. `notebooks/04_binning_scorecard.py` — screening, optbinning, scorecards A/B, strategy table, app bundle, MLflow/UC registration
6. `notebooks/05_production_mapping.py` — run the same feature SQL against an Oracle-named production schema through a mapping view; expect **0** differing rows

## Run everything locally (no Databricks)

```bash
pip install pyspark==3.5.3 pyarrow optbinning scikit-learn pandas
python tests/local_run.py /tmp/rb_out                       # generator → feature SQL (Spark) → ABT
python src/riskbricks/modeling.py /tmp/rb_out/abt.parquet app/static/data/demo.json
python src/riskbricks/app_bundle.py /tmp/rb_out app/static/data/demo.json
python scripts/build_standalone.py                          # refresh docs/index.html
```

Local results (synthetic): 546,535 authorizations, 360,097 in the Mastercard 60-day ABT, 0.31% fraud.
Model A (card-not-present) out-of-time Gini ≈ 0.82; Model B (card-present) ≈ 0.87.
Data includes look-alike legitimate behaviour and "low and slow" fraud, so models are good but not perfect.

## Layout

```
src/riskbricks/   generator.py · features.py (one feature definition for dev and prod) · modeling.py · scoring.py · app_bundle.py
notebooks/        00–05 Databricks notebooks
app/              Databricks App: main.py (FastAPI), app.yaml, static/ front end
docs/index.html   self-contained build of the front end
deck/             presentation outline and curveball Q&A
```
