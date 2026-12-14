import uuid
from typing import Optional
from .database import get_conn, DB_PATH
from .provider import FakeCloudProvider, NODE_CATALOG, MAX_ALIVE_NODES

PRIORITY_WEIGHT = {"high": 3, "normal": 2, "low": 1}

class JobBrokerEngine:
    def __init__(self, db_path: str = DB_PATH, seed: int = 42, policy: str = "balanced"):
        self.db_path = db_path
        self.provider = FakeCloudProvider(seed=seed)
        self.policy = policy

    def get_sim_time(self, conn) -> float:
        row = conn.execute("SELECT value FROM system_state WHERE key='sim_time'").fetchone()
        return float(row["value"])

    def set_sim_time(self, conn, t: float):
        conn.execute("UPDATE system_state SET value=? WHERE key='sim_time'", (str(t),))

    def submit_job(
        self,
        team: str,
        gpus: int,
        estimated_minutes: float,
        priority: str = "normal",
        idempotency_key: Optional[str] = None,
        actual_minutes: Optional[float] = None,
        final_status: str = "succeeded",
        submitted_at: Optional[float] = None,
    ) -> dict:
        if gpus not in (1, 2, 4, 8):
            raise ValueError("GPUs must be 1, 2, 4, or 8")
        if priority not in PRIORITY_WEIGHT:
            raise ValueError("Priority must be low, normal, or high")

        with get_conn(self.db_path) as conn:
            if idempotency_key:
                existing = conn.execute(
                    "SELECT * FROM jobs WHERE idempotency_key=?", (idempotency_key,)
                ).fetchone()
                if existing:
                    return dict(existing)

            now = submitted_at if submitted_at is not None else self.get_sim_time(conn)
            job_id = f"job-{uuid.uuid4().hex[:8]}"
            conn.execute(
                """INSERT INTO jobs (
                    job_id, idempotency_key, team, gpus, estimated_minutes,
                    actual_minutes, final_status, priority, status, submitted_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?)""",
                (job_id, idempotency_key, team, gpus, estimated_minutes,
                 actual_minutes, final_status, priority, now)
            )
            self.reconcile(conn, now)
            row = conn.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            return dict(row)

    def cancel_job(self, job_id: str) -> dict:
        with get_conn(self.db_path) as conn:
            now = self.get_sim_time(conn)
            job = conn.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            if not job:
                raise KeyError("Job not found")
            if job["status"] in ("succeeded", "failed", "cancelled"):
                return dict(job)

            run_sec = job["run_seconds"]
            if job["status"] == "running" and job["started_at"] is not None:
                run_sec += max(0.0, now - job["started_at"])
                self._record_job_compute_cost(conn, job, run_sec, now)

            conn.execute(
                """UPDATE jobs SET status='cancelled', finished_at=?, run_seconds=?, node_id=NULL
                   WHERE job_id=?""",
                (now, run_sec, job_id)
            )
            if job["node_id"]:
                conn.execute("UPDATE nodes SET last_busy_at=? WHERE node_id=?", (now, job["node_id"]))
            self.reconcile(conn, now)
            return dict(conn.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone())

    def complete_job(self, job_id: str, status: str = "succeeded") -> dict:
        with get_conn(self.db_path) as conn:
            now = self.get_sim_time(conn)
            job = conn.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            if not job or job["status"] != "running":
                raise ValueError("Job is not running")
            run_sec = job["run_seconds"] + max(0.0, now - job["started_at"])
            self._record_job_compute_cost(conn, job, run_sec, now)
            conn.execute(
                """UPDATE jobs SET status=?, finished_at=?, run_seconds=?, node_id=NULL
                   WHERE job_id=?""",
                (status, now, run_sec, job_id)
            )
            conn.execute("UPDATE nodes SET last_busy_at=? WHERE node_id=?", (now, job["node_id"]))
            self.reconcile(conn, now)
            return dict(conn.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone())

    def advance_time(self, delta_seconds: float, step_seconds: float = 15.0):
        with get_conn(self.db_path) as conn:
            target = self.get_sim_time(conn) + delta_seconds
            while True:
                now = self.get_sim_time(conn)
                if now >= target:
                    break
                nxt = min(target, now + step_seconds)
                self.set_sim_time(conn, nxt)
                self.reconcile(conn, nxt)

    def reconcile(self, conn, now: float):
        booting = conn.execute("SELECT * FROM nodes WHERE state='booting'").fetchall()
        for n in booting:
            if n["ready_at"] is None and (now - n["launched_at"]) >= 900.0:
                billed, cost = self.provider.calculate_final_cost(n["launched_at"], now, n["hourly_rate"])
                conn.execute(
                    "UPDATE nodes SET state='failed', terminated_at=?, billed_seconds=?, total_cost=? WHERE node_id=?",
                    (now, billed, cost, n["node_id"])
                )
                self._attribute_overhead(conn, n["node_id"], n["assigned_team"], "boot_overhead", cost, now)
            elif n["ready_at"] is not None and now >= n["ready_at"]:
                conn.execute(
                    "UPDATE nodes SET state='ready', last_busy_at=? WHERE node_id=?",
                    (now, n["node_id"])
                )

        ready_int = conn.execute(
            "SELECT * FROM nodes WHERE state='ready' AND interruptible=1 AND reclaim_at IS NOT NULL"
        ).fetchall()
        for n in ready_int:
            if now >= (n["reclaim_at"] - 120.0):
                running = conn.execute(
                    "SELECT * FROM jobs WHERE node_id=? AND status='running'", (n["node_id"],)
                ).fetchall()
                for j in running:
                    elapsed = max(0.0, now - j["started_at"])
                    self._record_job_compute_cost(conn, j, elapsed, now)
                    conn.execute(
                        """UPDATE jobs SET status='queued', node_id=NULL, started_at=NULL,
                           run_seconds=run_seconds+?, preemptions=preemptions+1 WHERE job_id=?""",
                        (elapsed, j["job_id"])
                    )
            if now >= n["reclaim_at"]:
                self._terminate_node(conn, n, now)

        running_jobs = conn.execute("SELECT * FROM jobs WHERE status='running'").fetchall()
        for j in running_jobs:
            if j["actual_minutes"] is not None:
                total_needed = j["actual_minutes"] * 60.0
                elapsed = j["run_seconds"] + max(0.0, now - j["started_at"])
                if elapsed >= total_needed:
                    end_status = j["final_status"] or "succeeded"
                    self._record_job_compute_cost(conn, j, max(0.0, now - j["started_at"]), now)
                    conn.execute(
                        """UPDATE jobs SET status=?, finished_at=?, run_seconds=?, node_id=NULL
                           WHERE job_id=?""",
                        (end_status, now, total_needed, j["job_id"])
                    )
                    conn.execute("UPDATE nodes SET last_busy_at=? WHERE node_id=?", (now, j["node_id"]))

        self._schedule_queue(conn, now)

        idle_limit = 900.0 if self.policy == "aggressive_ondemand" else float(
            conn.execute("SELECT value FROM system_state WHERE key='idle_timeout_sec'").fetchone()["value"]
        )
        ready_nodes = conn.execute("SELECT * FROM nodes WHERE state='ready'").fetchall()
        for n in ready_nodes:
            active_count = conn.execute(
                "SELECT COUNT(*) as c FROM jobs WHERE node_id=? AND status='running'", (n["node_id"],)
            ).fetchone()["c"]
            if active_count == 0:
                idle_sec = now - (n["last_busy_at"] or n["ready_at"])
                alive_sec = now - n["launched_at"]
                if idle_sec >= idle_limit and alive_sec >= 540.0:
                    self._terminate_node(conn, n, now)

    def _schedule_queue(self, conn, now: float):
        queued = conn.execute("SELECT * FROM jobs WHERE status='queued'").fetchall()
        if not queued:
            return

        cutoff = now - 86400.0
        usage_rows = conn.execute(
            "SELECT team, COALESCE(SUM(gpu_hours), 0) as gh FROM cost_ledger WHERE timestamp >= ? GROUP BY team",
            (cutoff,)
        ).fetchall()
        team_usage = {r["team"]: r["gh"] for r in usage_rows}

        def sort_key(j):
            prio = PRIORITY_WEIGHT[j["priority"]]
            wait_min = max(0.1, (now - j["submitted_at"]) / 60.0)
            if self.policy == "aggressive_ondemand":
                return (-prio, j["submitted_at"])
            fair_score = wait_min / (1.0 + team_usage.get(j["team"], 0.0))
            return (-prio, -fair_score, j["submitted_at"])

        ordered_jobs = sorted(queued, key=sort_key)

        for job in ordered_jobs:
            want_int = 1 if (job["priority"] == "low" and self.policy == "balanced") else 0
            placed = self._try_place_on_existing_node(conn, job, want_int, now)

            if not placed and job["priority"] == "high":
                placed = self._try_preempt_same_team(conn, job, now)

            if not placed:
                self._try_launch_for_job(conn, job, want_int, now)

    def _free_gpus(self, conn, node_id: str, total_gpus: int) -> int:
        used = conn.execute(
            "SELECT COALESCE(SUM(gpus), 0) as u FROM jobs WHERE node_id=? AND status='running'", (node_id,)
        ).fetchone()["u"]
        return total_gpus - used

    def _try_place_on_existing_node(self, conn, job, want_int: int, now: float) -> bool:
        candidates = conn.execute(
            """SELECT * FROM nodes WHERE state='ready' AND interruptible=?
               AND (assigned_team=? OR assigned_team IS NULL)
               ORDER BY total_gpus ASC""",
            (want_int, job["team"])
        ).fetchall()

        for n in candidates:
            if self._free_gpus(conn, n["node_id"], n["total_gpus"]) >= job["gpus"]:
                conn.execute(
                    "UPDATE nodes SET assigned_team=?, last_busy_at=? WHERE node_id=?",
                    (job["team"], now, n["node_id"])
                )
                conn.execute(
                    "UPDATE jobs SET status='running', node_id=?, started_at=? WHERE job_id=?",
                    (n["node_id"], now, job["job_id"])
                )
                return True
        return False

    def _try_preempt_same_team(self, conn, high_job, now: float) -> bool:
        nodes = conn.execute(
            "SELECT * FROM nodes WHERE state='ready' AND assigned_team=? AND total_gpus >= ?",
            (high_job["team"], high_job["gpus"])
        ).fetchall()
        for n in nodes:
            low_jobs = conn.execute(
                "SELECT * FROM jobs WHERE node_id=? AND status='running' AND priority='low'",
                (n["node_id"],)
            ).fetchall()
            free = self._free_gpus(conn, n["node_id"], n["total_gpus"])
            reclaimable = sum(j["gpus"] for j in low_jobs)
            if free + reclaimable >= high_job["gpus"]:
                for lj in low_jobs:
                    elapsed = max(0.0, now - lj["started_at"])
                    self._record_job_compute_cost(conn, lj, elapsed, now)
                    conn.execute(
                        """UPDATE jobs SET status='queued', node_id=NULL, started_at=NULL,
                           run_seconds=run_seconds+?, preemptions=preemptions+1 WHERE job_id=?""",
                        (elapsed, lj["job_id"])
                    )
                    free += lj["gpus"]
                    if free >= high_job["gpus"]:
                        break
                conn.execute(
                    "UPDATE jobs SET status='running', node_id=?, started_at=? WHERE job_id=?",
                    (n["node_id"], now, high_job["job_id"])
                )
                return True
        return False

    def _try_launch_for_job(self, conn, job, want_int: int, now: float):
        booting_team = conn.execute(
            "SELECT * FROM nodes WHERE state='booting' AND assigned_team=? AND interruptible=?",
            (job["team"], want_int)
        ).fetchall()
        for bn in booting_team:
            queued_on_team = conn.execute(
                "SELECT COALESCE(SUM(gpus), 0) as q FROM jobs WHERE team=? AND status='queued'",
                (job["team"],)
            ).fetchone()["q"]
            if bn["total_gpus"] >= queued_on_team:
                return

        alive = conn.execute(
            "SELECT COUNT(*) as c FROM nodes WHERE state IN ('booting', 'ready')"
        ).fetchone()["c"]
        if alive >= MAX_ALIVE_NODES:
            return

        size_order = [t for t, (g, _) in NODE_CATALOG.items() if g >= job["gpus"]]
        for ntype in size_order:
            try:
                spec = self.provider.launch_node(ntype, bool(want_int), now, alive)
                conn.execute(
                    """INSERT INTO nodes (
                        node_id, node_type, total_gpus, hourly_rate, interruptible,
                        state, assigned_team, launched_at, ready_at, reclaim_at, last_busy_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        spec["node_id"], spec["node_type"], spec["total_gpus"],
                        spec["hourly_rate"], spec["interruptible"], spec["state"],
                        job["team"], spec["launched_at"], spec["ready_at"],
                        spec["reclaim_at"], spec["last_busy_at"]
                    )
                )
                break
            except Exception:
                continue

    def _record_job_compute_cost(self, conn, job, run_delta_sec: float, now: float):
        if run_delta_sec <= 0 or not job["node_id"]:
            return
        node = conn.execute("SELECT * FROM nodes WHERE node_id=?", (job["node_id"],)).fetchone()
        if not node:
            return
        gpu_hours = job["gpus"] * (run_delta_sec / 3600.0)
        cost = (job["gpus"] / node["total_gpus"]) * node["hourly_rate"] * (run_delta_sec / 3600.0)
        conn.execute(
            """INSERT INTO cost_ledger (timestamp, node_id, team, category, gpu_hours, cost)
               VALUES (?, ?, ?, 'compute', ?, ?)""",
            (now, node["node_id"], job["team"], gpu_hours, cost)
        )

    def _terminate_node(self, conn, node, now: float):
        billed, total_cost = self.provider.calculate_final_cost(
            node["launched_at"], now, node["hourly_rate"]
        )
        conn.execute(
            """UPDATE nodes SET state='terminated', terminated_at=?, billed_seconds=?, total_cost=?
               WHERE node_id=?""",
            (now, billed, total_cost, node["node_id"])
        )
        direct_cost = conn.execute(
            "SELECT COALESCE(SUM(cost), 0) as c FROM cost_ledger WHERE node_id=? AND category='compute'",
            (node["node_id"],)
        ).fetchone()["c"]
        residual = max(0.0, total_cost - direct_cost)
        if residual > 0:
            self._attribute_overhead(conn, node["node_id"], node["assigned_team"], "idle_overhead", residual, now)

    def _attribute_overhead(self, conn, node_id: str, team: Optional[str], category: str, cost: float, now: float):
        if team:
            conn.execute(
                """INSERT INTO cost_ledger (timestamp, node_id, team, category, gpu_hours, cost)
                   VALUES (?, ?, ?, ?, 0.0, ?)""",
                (now, node_id, team, category, cost)
            )
