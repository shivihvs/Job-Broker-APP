import csv
import os
import sys
from datetime import datetime, timezone
from .database import init_db, get_conn
from .scheduler import JobBrokerEngine

def parse_utc(ts_str: str) -> float:
    dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()

def percentile(data: list[float], pct: float) -> float:
    if not data:
        return 0.0
    s = sorted(data)
    k = (len(s) - 1) * (pct / 100.0)
    f = int(k)
    c = min(f + 1, len(s) - 1)
    return s[f] + (s[c] - s[f]) * (k - f)

def run_replay(csv_path: str, policy: str, db_file: str):
    if os.path.exists(db_file):
        os.remove(db_file)
    init_db(db_file)
    engine = JobBrokerEngine(db_path=db_file, seed=42, policy=policy)

    events = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for idx, row in enumerate(reader):
            sub_ts = parse_utc(row.get("submitted_at") or row.get("timestamp"))
            events.append({
                "id": row.get("job_id") or f"trace-{idx}",
                "submitted_at": sub_ts,
                "team": row["team"],
                "gpus": int(row["gpus"]),
                "estimated_minutes": float(row["estimated_minutes"]),
                "actual_minutes": float(row["actual_minutes"]),
                "priority": row.get("priority", "normal").lower(),
                "final_status": (row.get("outcome") or row.get("status") or "succeeded").lower(),
            })

    events.sort(key=lambda e: e["submitted_at"])
    t0 = events[0]["submitted_at"]
    rejected = 0

    for ev in events:
        target_t = ev["submitted_at"] - t0
        with get_conn(db_file) as conn:
            cur_t = engine.get_sim_time(conn)
        if target_t > cur_t:
            engine.advance_time(target_t - cur_t, step_seconds=30.0)

        try:
            engine.submit_job(
                team=ev["team"],
                gpus=ev["gpus"],
                estimated_minutes=ev["estimated_minutes"],
                priority=ev["priority"],
                idempotency_key=ev["id"],
                actual_minutes=ev["actual_minutes"],
                final_status=ev["final_status"],
                submitted_at=target_t,
            )
        except ValueError as e:
            rejected += 1
            print(f"[Rejected {ev['id']}] team={ev['team']} gpus={ev['gpus']}: {e}")

    for _ in range(720):
        with get_conn(db_file) as conn:
            active = conn.execute(
                "SELECT COUNT(*) as c FROM jobs WHERE status IN ('queued', 'running')"
            ).fetchone()["c"]
            alive = conn.execute(
                "SELECT COUNT(*) as c FROM nodes WHERE state IN ('booting', 'ready')"
            ).fetchone()["c"]
        if active == 0 and alive == 0:
            break
        engine.advance_time(60.0, step_seconds=30.0)

    with get_conn(db_file) as conn:
        jobs = conn.execute("SELECT * FROM jobs").fetchall()
        costs = conn.execute(
            "SELECT team, SUM(gpu_hours) as gh, SUM(cost) as total FROM cost_ledger GROUP BY team"
        ).fetchall()

    waits_by_team: dict[str, list[float]] = {}
    for j in jobs:
        if j["started_at"] is not None:
            w_min = max(0.0, (j["started_at"] - j["submitted_at"]) / 60.0)
            waits_by_team.setdefault(j["team"], []).append(w_min)

    total_cost = sum(r["total"] for r in costs)
    print(f"\n=== Policy: {policy.upper()} | Rejected: {rejected} | Total Week Cost: ${total_cost:,.2f} ===")
    print(f"{'Team':<15} {'Jobs':<6} {'p50 Wait (m)':<14} {'p90 Wait (m)':<14} {'p99 Wait (m)':<14} {'Cost ($)':<10}")
    cost_map = {r["team"]: r["total"] for r in costs}
    for team, wlist in sorted(waits_by_team.items()):
        print(
            f"{team:<15} {len(wlist):<6} "
            f"{percentile(wlist, 50):<14.2f} "
            f"{percentile(wlist, 90):<14.2f} "
            f"{percentile(wlist, 99):<14.2f} "
            f"${cost_map.get(team, 0.0):<10.2f}"
        )

if __name__ == "__main__":
    csv_file = sys.argv[1] if len(sys.argv) > 1 else "01a_trace.csv"
    run_replay(csv_file, "balanced", "replay_balanced.db")
    run_replay(csv_file, "aggressive_ondemand", "replay_ondemand.db")
