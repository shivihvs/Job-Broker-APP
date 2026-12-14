import random
import uuid
from typing import Dict, Tuple

NODE_CATALOG: Dict[str, Tuple[int, float]] = {
    "gpu-s": (1, 1.00),
    "gpu-m": (4, 4.50),
    "gpu-l": (8, 8.50),
}

MAX_ALIVE_NODES = 10
MIN_BILLING_SECONDS = 600.0
INTERRUPTIBLE_DISCOUNT = 0.35

class CapacityUnavailable(Exception):
    pass

class FakeCloudProvider:
    def __init__(self, seed: int = 42):
        self.rng = random.Random(seed)
        self.burst_until: Dict[str, float] = {}

    def launch_node(self, node_type: str, interruptible: bool, sim_time: float, alive_count: int) -> dict:
        if node_type not in NODE_CATALOG:
            raise ValueError(f"Unknown node type: {node_type}")
        if alive_count >= MAX_ALIVE_NODES:
            raise CapacityUnavailable("Account limit of 10 alive nodes reached")

        if sim_time < self.burst_until.get(node_type, 0.0):
            raise CapacityUnavailable(f"No capacity available for {node_type} (active drought)")
        if self.rng.random() < 0.06:
            drought_sec = self.rng.uniform(600, 1800)
            self.burst_until[node_type] = sim_time + drought_sec
            raise CapacityUnavailable(f"CapacityUnavailable burst started for {node_type}")

        gpus, base_rate = NODE_CATALOG[node_type]
        rate = base_rate * (INTERRUPTIBLE_DISCOUNT if interruptible else 1.0)
        node_id = f"node-{uuid.uuid4().hex[:8]}"

        never_ready = self.rng.random() < 0.03
        ready_at = None if never_ready else sim_time + self.rng.uniform(240.0, 480.0)

        reclaim_at = None
        if interruptible and not never_ready:
            ttf = self.rng.expovariate(0.05 / 3600.0)
            reclaim_at = ready_at + ttf

        return {
            "node_id": node_id,
            "node_type": node_type,
            "total_gpus": gpus,
            "hourly_rate": round(rate, 4),
            "interruptible": int(interruptible),
            "state": "booting",
            "launched_at": sim_time,
            "ready_at": ready_at,
            "reclaim_at": reclaim_at,
            "last_busy_at": sim_time,
        }

    @staticmethod
    def calculate_final_cost(launched_at: float, ended_at: float, hourly_rate: float) -> tuple[float, float]:
        raw_duration = max(0.0, ended_at - launched_at)
        billed_seconds = max(MIN_BILLING_SECONDS, raw_duration)
        cost = (billed_seconds / 3600.0) * hourly_rate
        return billed_seconds, cost
