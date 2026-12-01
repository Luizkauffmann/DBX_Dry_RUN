"""
RiskBricks — Databricks App entry point.
Serves the static front end and a small API. MOCK_MODE=true (default) serves the precomputed bundle;
MOCK_MODE=false reads the bundle from the Unity Catalog volume written by notebook 04 and can run SQL on a warehouse.
"""
import json, os, pathlib
from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

ROOT = pathlib.Path(__file__).parent / "static"
MOCK = os.getenv("MOCK_MODE", "true").lower() == "true"
CATALOG, SCHEMA = os.getenv("RB_CATALOG", "workspace"), os.getenv("RB_SCHEMA", "riskbricks_demo")
app = FastAPI(title="RiskBricks")


def _bundle():
    if MOCK:
        return json.loads((ROOT / "data" / "demo.json").read_text())
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    resp = w.files.download(f"/Volumes/{CATALOG}/{SCHEMA}/app_exports/demo.json")
    return json.loads(resp.contents.read())


@app.get("/api/health")
def health():
    return {"ok": True, "mock_mode": MOCK, "schema": f"{CATALOG}.{SCHEMA}"}


@app.get("/data/demo.json")
def data():
    return JSONResponse(_bundle())


@app.post("/api/sql")
def run_sql(body: dict):
    """Run a read-only statement on the app's SQL warehouse (used when MOCK_MODE=false)."""
    if MOCK:
        return {"mock": True, "rows": []}
    from databricks import sql
    from databricks.sdk.core import Config
    cfg = Config()
    with sql.connect(server_hostname=cfg.host, http_path=f"/sql/1.0/warehouses/{os.environ['DATABRICKS_WAREHOUSE_ID']}",
                     credentials_provider=lambda: cfg.authenticate) as c, c.cursor() as cur:
        cur.execute(body["statement"])
        cols = [d[0] for d in cur.description]
        return {"columns": cols, "rows": [list(r) for r in cur.fetchmany(1000)]}


app.mount("/", StaticFiles(directory=ROOT, html=True), name="static")
