"""Synthetic monitoring worlds.

Each world is two hours of 15 second scrapes for a small platform: three HTTP
services with request counters and latency histograms, a node pool, Kafka
consumer groups, Kubernetes memory usage and limits, a batch orchestrator and
a Postgres fleet. Magnitudes are randomised per world so that two different
queries rarely produce the same numbers by coincidence.

``adversarial=True`` switches on the situations that separate a query that is
correct in general from one that happens to agree on a quiet afternoon:
counter resets (pod and node restarts), a pod that appears mid window, a
Kafka partition that goes stale for longer than the lookback, CPU limits that
share the metric name with memory limits, and fleets where nothing is down.
"""
from __future__ import annotations

import numpy as np

from .evaluator import TSDB, Series

BASE = 1_766_000_000.0  # fixed epoch so time() is realistic and reproducible
STEP = 15.0
DURATION = 7200.0
EVAL_OFFSETS = (4200.0, 4800.0, 5400.0, 6000.0, 6600.0, 7200.0)

SERVICES = {
    "checkout": ["/api/cart", "/api/pay"],
    "search": ["/api/query", "/api/suggest"],
    "ingest": ["/v1/events", "/v1/batch"],
}
STATUSES = ["200", "404", "500", "503"]
LE = ["0.05", "0.1", "0.25", "0.5", "1", "2.5", "+Inf"]
NODES = ["node-a", "node-b", "node-c"]
CPU_MODES = ["idle", "user", "system", "iowait"]
DAGS = {"daily_billing": ["extract", "load"], "hourly_events": ["extract", "dedupe", "load"],
        "nightly_audit": ["scan", "report"]}
PG = ["pg-primary:9187", "pg-replica:9187"]
DATNAMES = ["orders", "analytics"]
PG_STATES = ["active", "idle", "idle in transaction"]


def eval_times():
    return [BASE + o for o in EVAL_OFFSETS]


def make_world(seed: int, adversarial: bool = False) -> TSDB:
    rng = np.random.default_rng(seed)
    t = BASE + np.arange(0.0, DURATION + STEP, STEP)
    n = len(t)
    series = []

    def add(labels, values, mask=None):
        ts, vs = t, np.asarray(values, dtype=float)
        if mask is not None:
            ts, vs = ts[mask], vs[mask]
        series.append(Series(labels, ts, vs))

    def counter(increments, reset_at=None):
        c = np.cumsum(increments)
        if reset_at is not None:
            c = c.copy()
            c[reset_at:] = c[reset_at:] - c[reset_at - 1]
        return c

    # ---------------- HTTP services ---------------------------------------
    for svc, routes in SERVICES.items():
        n_pods = 2
        pods = [f"{svc}-{chr(97 + i)}{rng.integers(10, 99)}" for i in range(n_pods + 1)]
        err_share = rng.uniform(0.002, 0.06)
        nf_share = rng.uniform(0.01, 0.08)
        mu = {"checkout": rng.uniform(-2.3, -1.6), "search": rng.uniform(-3.0, -2.2),
              "ingest": rng.uniform(-1.6, -0.8)}[svc]
        for pi, pod in enumerate(pods):
            late = pi == n_pods  # third pod only exists in adversarial worlds
            if late and not adversarial:
                continue
            start_idx = int(rng.integers(n // 3, n // 2)) if late else 0
            alive = np.arange(n) >= start_idx
            reset_at = int(rng.integers(n // 4, 3 * n // 4)) if (adversarial and pi == 0) else None
            pod_scale = rng.uniform(0.5, 1.6)
            total_obs = np.zeros(n)
            for route in routes:
                base_rate = rng.lognormal(2.0, 0.6) * pod_scale
                wave = 1 + 0.3 * np.sin(np.linspace(0, rng.uniform(2, 6), n) + rng.uniform(0, 6))
                shares = {"200": 1 - err_share - nf_share, "404": nf_share,
                          "500": err_share * 0.6, "503": err_share * 0.4}
                for st in STATUSES:
                    lam = base_rate * wave * shares[st] * STEP
                    # burst of 5xx in one world segment
                    if st in ("500", "503"):
                        burst = np.zeros(n)
                        b0 = int(rng.integers(0, n - 40))
                        burst[b0:b0 + 40] = rng.uniform(2, 8)
                        lam = lam * (1 + burst)
                    inc = rng.poisson(lam) * alive
                    total_obs += inc
                    add({"__name__": "http_requests_total", "service": svc, "route": route,
                         "status": st, "pod": pod, "job": "api"},
                        counter(inc, reset_at), alive)
            # latency histogram per pod
            obs = total_obs.astype(int)
            cum = np.zeros((n, len(LE)))
            ssum = np.zeros(n)
            edges = [float(x) for x in LE[:-1]]
            for i in range(n):
                if obs[i] == 0:
                    continue
                lat = rng.lognormal(mu, 0.7, size=min(obs[i], 400))
                scale = obs[i] / len(lat)
                counts = np.array([np.sum(lat <= e) for e in edges] + [len(lat)]) * scale
                cum[i] = np.round(counts)
                ssum[i] = lat.sum() * scale
            for j, le in enumerate(LE):
                add({"__name__": "http_request_duration_seconds_bucket", "service": svc, "pod": pod,
                     "le": le, "job": "api"}, counter(cum[:, j], reset_at), alive)
            add({"__name__": "http_request_duration_seconds_sum", "service": svc, "pod": pod, "job": "api"},
                counter(ssum, reset_at), alive)
            add({"__name__": "http_request_duration_seconds_count", "service": svc, "pod": pod, "job": "api"},
                counter(cum[:, -1], reset_at), alive)

    # ---------------- nodes -----------------------------------------------
    for ni, node in enumerate(NODES):
        reset_at = int(rng.integers(n // 4, 3 * n // 4)) if (adversarial and ni == 1) else None
        for cpu in ("0", "1"):
            busy = rng.uniform(0.1, 0.8)
            iow = rng.uniform(0.0, 0.6) * busy
            frac = {"user": (busy - iow) * 0.7, "system": (busy - iow) * 0.3, "iowait": iow,
                    "idle": 1 - busy}
            # per-scrape jitter, renormalised so that the four modes of one CPU
            # account for exactly STEP seconds, as they do on a real kernel
            w = np.stack([frac[m] * np.clip(1 + rng.normal(0, 0.05, n), 0.5, 1.5) for m in CPU_MODES])
            w = w / w.sum(axis=0, keepdims=True)
            for mi, mode in enumerate(CPU_MODES):
                add({"__name__": "node_cpu_seconds_total", "instance": node, "cpu": cpu, "mode": mode,
                     "job": "node"}, counter(w[mi] * STEP, reset_at))

    # ---------------- Kafka -----------------------------------------------
    groups = {"etl-loader": ["events", "audit"], "metrics-sink": ["events"]}
    for group, topics in groups.items():
        for topic in topics:
            for p in range(4):
                level = rng.lognormal(6.0, 1.2)
                walk = np.abs(level + np.cumsum(rng.normal(0, level * 0.03, n)))
                mask = None
                if adversarial and group == "etl-loader" and topic == "events" and p == 3:
                    mask = np.ones(n, bool)
                    g0 = int(rng.integers(n // 2, n - 80))
                    mask[g0:g0 + 50] = False  # 12.5 minutes without samples
                add({"__name__": "kafka_consumergroup_lag", "group": group, "topic": topic,
                     "partition": str(p), "job": "kafka-exporter"}, np.round(walk), mask)

    # ---------------- Kubernetes memory -------------------------------------
    for ns, pods in {"airflow": ["scheduler-0", "worker-0", "worker-1"], "ingest": ["consumer-0", "consumer-1"]}.items():
        for pod in pods:
            for container in ("main", "sidecar"):
                limit = float(rng.choice([256, 512, 1024, 2048])) * 2 ** 20
                if container == "sidecar":
                    limit = 128 * 2 ** 20
                usage_frac = rng.uniform(0.3, 1.0) if container == "main" else rng.uniform(0.5, 1.0)
                usage = limit * np.clip(usage_frac + np.cumsum(rng.normal(0, 0.004, n)), 0.05, 1.0)
                add({"__name__": "container_memory_working_set_bytes", "namespace": ns, "pod": pod,
                     "container": container, "job": "cadvisor"}, np.round(usage))
                add({"__name__": "kube_pod_container_resource_limits", "namespace": ns, "pod": pod,
                     "container": container, "resource": "memory", "unit": "byte",
                     "job": "kube-state-metrics"}, np.full(n, limit))
                if adversarial or rng.random() < 0.5:
                    add({"__name__": "kube_pod_container_resource_limits", "namespace": ns, "pod": pod,
                         "container": container, "resource": "cpu", "unit": "core",
                         "job": "kube-state-metrics"}, np.full(n, float(rng.choice([0.5, 1, 2]))))

    # ---------------- orchestrator ----------------------------------------
    for dag, tasks in DAGS.items():
        for task in tasks:
            inc = (rng.random(n) < rng.uniform(0.002, 0.02)).astype(float)
            add({"__name__": "pipeline_task_failures_total", "dag": dag, "task": task, "job": "orchestrator"},
                counter(inc))
        period = {"daily_billing": rng.uniform(2400, 9000), "hourly_events": rng.uniform(900, 3000),
                  "nightly_audit": rng.uniform(3000, 12000)}[dag]
        first = BASE - rng.uniform(0, period)
        last = np.floor((t - first) / period) * period + first
        add({"__name__": "pipeline_dag_last_success_timestamp_seconds", "dag": dag, "job": "orchestrator"}, last)

    # ---------------- Postgres --------------------------------------------
    for inst in PG:
        max_conn = float(rng.choice([100, 200, 400]))
        add({"__name__": "pg_settings_max_connections", "instance": inst, "job": "postgres"}, np.full(n, max_conn))
        for db in DATNAMES:
            for st in PG_STATES:
                base = max_conn * rng.uniform(0.01, 0.2)
                add({"__name__": "pg_stat_activity_count", "instance": inst, "datname": db, "state": st,
                     "job": "postgres"}, np.round(np.abs(base + rng.normal(0, base * 0.2 + 0.5, n))))

    # ---------------- up ----------------------------------------------------
    targets = {"api": [f"api-{i}:8080" for i in range(4)], "node": [f"{x}:9100" for x in NODES],
               "postgres": PG, "kafka-exporter": ["kafka-exporter:9308"]}
    nothing_down = adversarial and rng.random() < 0.5
    for job, insts in targets.items():
        for inst in insts:
            up = np.ones(n)
            if not nothing_down and rng.random() < 0.3:
                d0 = int(rng.integers(n // 2, n - 20))
                up[d0:d0 + int(rng.integers(20, 200))] = 0
            add({"__name__": "up", "job": job, "instance": inst}, up)

    return TSDB(series)


def world_suite(seeds_benign, seeds_adversarial):
    worlds = [(f"benign-{s}", make_world(s, False)) for s in seeds_benign]
    worlds += [(f"adversarial-{s}", make_world(s, True)) for s in seeds_adversarial]
    return worlds
