from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
from typing import Optional
import os

from .database import init_db, get_conn, DB_PATH
from .scheduler import JobBrokerEngine

app = FastAPI(
    title="Northwind Job Broker API",
    description="Tenant-isolated GPU cluster scheduler, auto-scaler, and cost attribution service.",
    version="1.0.0",
)

init_db(DB_PATH)
engine = JobBrokerEngine(DB_PATH)

class JobSubmitRequest(BaseModel):
    team: str = Field(..., example="vision")
    gpus: int = Field(..., example=2)
    estimated_minutes: float = Field(..., gt=0, example=45.0)
    priority: str = Field("normal", example="normal")
    idempotency_key: Optional[str] = Field(None, example="vision-run-2026-001")
    actual_minutes: Optional[float] = Field(None, description="Optional simulated runtime")

@app.post("/api/jobs", status_code=201)
def submit_job(req: JobSubmitRequest):
    try:
        return engine.submit_job(
            team=req.team,
            gpus=req.gpus,
            estimated_minutes=req.estimated_minutes,
            priority=req.priority,
            idempotency_key=req.idempotency_key,
            actual_minutes=req.actual_minutes,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.get("/api/jobs/{job_id}")
def get_job(job_id: str):
    with get_conn(DB_PATH) as conn:
        row = conn.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Job not found")
        return dict(row)

@app.post("/api/jobs/{job_id}/cancel")
def cancel_job(job_id: str):
    try:
        return engine.cancel_job(job_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Job not found")

@app.post("/api/jobs/{job_id}/complete")
def complete_job(job_id: str, status: str = Query("succeeded")):
    try:
        return engine.complete_job(job_id, status=status)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.get("/api/state")
def get_cluster_state():
    with get_conn(DB_PATH) as conn:
        sim_time = engine.get_sim_time(conn)
        jobs = [dict(r) for r in conn.execute("SELECT * FROM jobs ORDER BY submitted_at DESC LIMIT 200").fetchall()]
        nodes = [dict(r) for r in conn.execute("SELECT * FROM nodes ORDER BY launched_at DESC").fetchall()]
        return {"sim_time_seconds": sim_time, "jobs": jobs, "nodes": nodes}

@app.get("/api/costs")
def get_cost_report(
    start_time: float = Query(0.0),
    end_time: float = Query(1e12),
):
    with get_conn(DB_PATH) as conn:
        rows = conn.execute(
            """SELECT team,
                      ROUND(SUM(gpu_hours), 3) as gpu_hours,
                      ROUND(SUM(CASE WHEN category='compute' THEN cost ELSE 0 END), 2) as compute_cost,
                      ROUND(SUM(CASE WHEN category!='compute' THEN cost ELSE 0 END), 2) as overhead_cost,
                      ROUND(SUM(cost), 2) as total_cost
               FROM cost_ledger
               WHERE timestamp BETWEEN ? AND ?
               GROUP BY team
               ORDER BY total_cost DESC""",
            (start_time, end_time)
        ).fetchall()
        return {"window": [start_time, end_time], "teams": [dict(r) for r in rows]}

@app.post("/api/sim/advance")
def advance_clock(seconds: float = Query(60.0, gt=0)):
    engine.advance_time(seconds)
    with get_conn(DB_PATH) as conn:
        return {"sim_time_seconds": engine.get_sim_time(conn)}

@app.get("/", response_class=HTMLResponse)
def serve_frontend():
    frontend_path = os.path.join(os.path.dirname(__file__), "../frontend/index.html")
    with open(frontend_path, "r", encoding="utf-8") as f:
        return f.read()
