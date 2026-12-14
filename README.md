# Northwind Job Broker

Tenant-isolated GPU cluster scheduler, auto-scaler, and cost attribution service with an Angular 17 control plane.

## Project Structure
- `backend/database.py` — SQLite WAL persistence (restart-safe state & billing ledger)
- `backend/provider.py` — Fake cloud provider (burst failures, 4–8m boot, 3% stuck launch, 2m spot reclaim, 10m billing floor)
- `backend/scheduler.py` — Fair-share queue, same-team bin packing, high-priority preemption, and idle reaper
- `backend/main.py` — FastAPI REST endpoints & static Angular UI server
- `backend/replay.py` — Trace replay tool (`01a_trace.csv`) comparing Balanced vs. Aggressive On-Demand policies
- `frontend/index.html` — Angular 17 SPA for cluster nodes, queue control, and team cost attribution

## Setup & Run (macOS / VS Code)
1. `python3 -m venv venv && source venv/bin/activate`
2. `pip install -r requirements.txt`
3. `uvicorn backend.main:app --reload --port 8000`
4. Open `http://127.0.0.1:8000` for the web UI or `http://127.0.0.1:8000/docs` for Swagger API docs.
5. Replay trace: `python -m backend.replay 01a_trace.csv`
