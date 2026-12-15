"""Daily study defaults and compilation. Files override data, never execute arbitrary code."""
from dataclasses import asdict, dataclass, fields
import random

from benchmarks.starrocks import stack

ID = "user-daily-strategy"
STRATEGIES = ("query_time", "flink_daily", "sync_rollup", "async_mv")


@dataclass(frozen=True)
class FlinkPlan:
    hourly_topic: str = stack.DELTA
    daily_topic: str | None = None
    parallelism: int = 1

    def args(self):
        args = ["--output-topic", self.hourly_topic, "--parallelism", str(self.parallelism)]
        if self.daily_topic:
            args += ["--daily-output-topic", self.daily_topic]
        return args


@dataclass(frozen=True)
class Experiment:
    strategies: tuple[str, ...] = STRATEGIES
    blocks: int = 4
    cpus: int = 4
    memory_gib: int = 8
    buckets: int = 4
    refresh_s: int = 30
    parallelism: int = 1
    flush_s: int = 10
    checkpoint_s: int = 5
    batch_s: int = 5
    seed: int = 366
    companies: int = 2
    organizations_per_company: int = 3
    users_per_organization: int = 10
    distribution: str = "uniform"
    feature_density: float = 0.2
    meters: tuple[str, ...] = ("api_requests", "storage_byte_seconds", "egress_bytes")
    partitions: int = 3
    rate_eps: int = 1000
    warmup_s: int = 60
    ingest_s: int = 120
    measure_s: int = 180
    drain_timeout_s: int = 180
    sample_s: int = 5
    qps: int = 5
    clients: int = 1
    projection: str = "narrow"

    def __post_init__(self):
        for field in fields(self):
            key, default = field.name, field.default
            value = getattr(self, key)
            if type(default) is int and (type(value) is not int or value < 1):
                raise ValueError(f"{key} must be a positive integer")
            if isinstance(default, tuple):
                if (not isinstance(value, (list, tuple)) or not value or
                        any(v not in default for v in value) or len(set(value)) != len(value)):
                    raise ValueError(f"invalid {key}, choose distinct values from {default}")
                object.__setattr__(self, key, tuple(value))
        if "query_time" not in self.strategies or len(self.strategies) < 2:
            raise ValueError("compare query_time with at least one additional strategy")
        if self.distribution not in ("uniform", "hot") or self.projection not in ("narrow", "full"):
            raise ValueError("invalid distribution or projection")
        if type(self.feature_density) not in (int, float) or not 0 <= self.feature_density <= 1:
            raise ValueError("feature_density must be in [0, 1]")
        if self.memory_gib < 4 or self.parallelism > 2 or self.rate_eps < 2:
            raise ValueError("need >=4 GiB, 1–2 task slots and >=2 events/s")
        if self.seed > 2**63-1 or self.checkpoint_s > 300 or not 5 <= self.batch_s <= 60:
            raise ValueError("invalid seed, checkpoint or batch interval")
        if min(self.ingest_s, self.measure_s) < 2*self.sample_s:
            raise ValueError("allow at least two sampling intervals per measured phase")
        if self.clients > self.qps * self.measure_s:
            raise ValueError("more clients than query slots")

    def resolve(self, blocks=None):
        from benchmarks.starrocks import daily_sql
        from benchmarks.starrocks.runner.schedule import schedule
        if blocks is not None and blocks < 1:
            raise ValueError("blocks must be positive")
        settings = asdict(self)
        def subset(keys):
            return {k: settings[k] for k in keys.split()}
        source = subset("seed companies organizations_per_company users_per_organization "
                        "distribution feature_density partitions rate_eps")
        source.update(meters=list(self.meters), epoch_utc="2026-01-01T00:00:00Z",
                      history_days=30, mode="live", probe_every=self.rate_eps)
        timing = subset("warmup_s ingest_s measure_s drain_timeout_s sample_s")
        events = (self.warmup_s + self.ingest_s + self.measure_s) * self.rate_eps
        common = dict(environment="local", path="flink", layout="usage_user_hourly",
                      resources=subset("cpus memory_gib"), input=source, timing=timing, events=events,
                      workload=dict(id="user_daily_30d", schedule="fixed_rate", cache="warm",
                                    **subset("projection qps clients")),
                      **subset("buckets refresh_s flush_s checkpoint_s batch_s"))
        configs, sql, ddl = {}, {}, {}
        for strategy in self.strategies:
            flink = FlinkPlan(daily_topic=stack.DAILY if strategy == "flink_daily" else None,
                              parallelism=self.parallelism)
            cfg = common | dict(daily_strategy=strategy, flink=asdict(flink))
            configs[strategy] = cfg
            sql[strategy] = ";\n\n".join(daily_sql.statement("preview", cfg, m) for m in self.meters)
            ddl[strategy] = daily_sql.definitions("preview", cfg)
        trials = list(schedule(configs, "query_time", blocks or self.blocks))
        return dict(version=1, id=ID, question="Where should we compute 30 days of daily user usage?",
                    factor="daily_strategy", baseline="query_time", metric="query_p95_ms",
                    interpretation="Compare mixed reads only with matching data, scans and visibility evidence.",
                    configs=configs, trials=trials, trial_count=len(trials), sql=sql, ddl=ddl,
                    overrides={} if blocks is None else {"blocks": blocks},
                    estimated_bytes=len(trials)*(events*8192 + 64*1024**2))


def define(overrides):
    try:
        return Experiment(**overrides)
    except TypeError as error:
        raise ValueError(f"invalid daily settings: {error}") from error


def trace(config):
    from benchmarks.starrocks.measurement import parameters
    rng = random.Random(config["input"]["seed"])
    qps = config["workload"]["qps"]
    for i in range(config["timing"]["measure_s"] * qps):
        yield dict(sequence=i, offset_ns=i*1_000_000_000//qps,
                   params=parameters(config, rng if i % 4 else None))
