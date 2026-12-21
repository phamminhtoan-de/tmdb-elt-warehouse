import random


def compute_backoff_delay(attempt, base_delay=1.0, max_delay=15.0, jitter=True):
    delay = min(float(max_delay), float(base_delay) * (2 ** attempt))
    if jitter:
        return random.uniform(delay * 0.5, delay)
    return delay


def parse_retry_config(retry_config):
    cfg = retry_config or {}
    return (
        int(cfg.get("max_retries", 3)),
        float(cfg.get("base_delay_seconds", 1.0)),
        float(cfg.get("max_delay_seconds", 15.0)),
        bool(cfg.get("jitter", True)),
    )
