"""Optional live gauges. Trial evidence is recorded independently of Grafana."""

import json
import math
import time
from http.client import HTTPException
from urllib.request import Request, urlopen

GAUGES = ("lag_offsets", "producer_eps", "query_ms", "probe_ms")


def emit(state, values: dict) -> bool:
    """Send a single snapshot outside timed operations, with no per-query labels."""
    if not state.get("telemetry"):
        return False
    timestamp = str(time.time_ns())
    metrics = []
    for name in GAUGES:
        value = values.get(name)
        if type(value) in (int, float) and math.isfinite(value):
            point = {"timeUnixNano": timestamp, "asDouble": float(value)}
            metrics.append({"name": name, "gauge": {"dataPoints": [point]}})
    if not metrics:
        return False
    data = {"resourceMetrics": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "usage-runner"}}]},
        "scopeMetrics": [{"scope": {"name": "usage"}, "metrics": metrics}],
    }]}
    request = Request(
        f"http://127.0.0.1:{state['ports']['otlp']}/v1/metrics",
        data=json.dumps(data).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=0.5) as response:
            body = json.loads(response.read() or b"{}")
            return not int(body.get("partialSuccess", {}).get("rejectedDataPoints", 0))
    except (OSError, HTTPException, ValueError):
        return False
