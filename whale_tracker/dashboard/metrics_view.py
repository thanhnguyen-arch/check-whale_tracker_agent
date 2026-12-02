"""Turn the app's Prometheus /metrics text into the numbers the System Health tab shows. No Streamlit in here."""
import math
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

import httpx
from prometheus_client.parser import text_string_to_metric_families


class MetricsUnavailable(Exception):
    """/metrics could not be read (app not running, wrong URL, wrong token)."""


@dataclass(frozen=True)
class Sample:
    name: str
    labels: Tuple[Tuple[str, str], ...]
    value: float

    def label(self, key: str) -> Optional[str]:
        return dict(self.labels).get(key)


def fetch_text(url: str, token: str = "", timeout: float = 3.0) -> str:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        response = httpx.get(url, headers=headers, timeout=timeout)
    except httpx.HTTPError as e:
        raise MetricsUnavailable(f"cannot reach {url}: {type(e).__name__}") from None
    if response.status_code == 401:
        raise MetricsUnavailable("the app rejected the token: set METRICS_TOKEN to the same value as the app's")
    if response.status_code != 200:
        raise MetricsUnavailable(f"{url} answered HTTP {response.status_code}")
    return response.text


def parse_metrics(text: str) -> List[Sample]:
    return [Sample(s.name, tuple(sorted(s.labels.items())), float(s.value))
            for family in text_string_to_metric_families(text) for s in family.samples]


def select(samples: List[Sample], name: str, **labels: str) -> List[Sample]:
    return [s for s in samples if s.name == name and all(s.label(k) == v for k, v in labels.items())]


def total(samples: List[Sample], name: str, **labels: str) -> float:
    return sum(s.value for s in select(samples, name, **labels))


def histogram_quantile(q: float, buckets: List[Tuple[float, float]]) -> Optional[float]:
    """Prometheus' histogram_quantile: linear interpolation inside the bucket that holds the q-th observation."""
    buckets = sorted(buckets)
    if not buckets or buckets[-1][1] <= 0:
        return None
    rank = q * buckets[-1][1]
    previous_bound, previous_count = 0.0, 0.0
    for bound, count in buckets:
        if count >= rank:
            if math.isinf(bound):
                return previous_bound            # beyond the last finite bucket: report that bucket's upper edge
            if count == previous_count:
                return bound
            return previous_bound + (bound - previous_bound) * (rank - previous_count) / (count - previous_count)
        previous_bound, previous_count = bound, count
    return None


def histogram_stats(samples: List[Sample], name: str, **labels: str) -> Optional[Dict[str, float]]:
    """count / mean / p50 / p95 of one histogram, summed over every series that matches `labels`."""
    count = total(samples, f"{name}_count", **labels)
    if count <= 0:
        return None
    per_bound: Dict[float, float] = {}
    for s in select(samples, f"{name}_bucket", **labels):
        bound = float(s.label("le").replace("+Inf", "inf"))
        per_bound[bound] = per_bound.get(bound, 0.0) + s.value
    buckets = list(per_bound.items())
    return {"count": count, "mean": total(samples, f"{name}_sum", **labels) / count,
            "p50": histogram_quantile(0.5, buckets), "p95": histogram_quantile(0.95, buckets)}


def histograms_by(samples: List[Sample], name: str, label: str) -> Dict[str, Dict[str, float]]:
    values = sorted({s.label(label) for s in select(samples, f"{name}_count") if s.label(label)})
    return {v: stats for v in values if (stats := histogram_stats(samples, name, **{label: v}))}


def queue_summary(samples: List[Sample]) -> Dict[str, float]:
    one = lambda name: total(samples, name)
    return {
        "pending": total(samples, "whale_raw_events_status", status="pending"),
        "processing": total(samples, "whale_raw_events_status", status="processing"),
        "error": total(samples, "whale_raw_events_status", status="error"),
        "oldest_pending_age": one("whale_raw_events_oldest_pending_age_seconds"),
        "signals_held": one("whale_signals_held"),
        "db_up": one("whale_db_up"),
        "add_jobs_inflight": one("whale_wallet_add_jobs_inflight"),
    }


def health_verdict(queue: Dict[str, float]) -> Tuple[str, str]:
    """('ok'|'warn'|'down', reason) from the queue numbers."""
    if not queue["db_up"]:
        return "down", "the app cannot reach its database"
    if queue["error"] > 0:
        return "warn", f"{int(queue['error'])} event(s) in error state"
    if queue["oldest_pending_age"] > 120:
        return "warn", f"the oldest pending event has waited {queue['oldest_pending_age']:.0f}s (worker behind or stopped?)"
    return "ok", "queue is draining normally"
