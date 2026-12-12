"""Dependency-free stream logic used by the PyFlink job and tests."""

from datetime import datetime, timezone


def watermark_for_max_timestamp(max_event_time_ms, allowed_lateness_ms):
    return max_event_time_ms - allowed_lateness_ms


def classify_payment(event_time_ms, watermark_ms, duplicate=False, allowed_lateness_ms=30_000):
    del allowed_lateness_ms
    if event_time_ms < watermark_ms:
        return "late_after_watermark"
    if duplicate:
        return "duplicate_event"
    return "process"


def is_late(event_time_ms, watermark_ms):
    return event_time_ms < watermark_ms


def dynamic_session_gap_ms(device):
    return 30 * 60 * 1000 if device in ("ios", "android") else 15 * 60 * 1000


def aggregate_tumbling_window(region, values, window_start_ms, window_end_ms):
    if not values:
        raise ValueError("A tumbling window must contain at least one transaction")
    total = sum(float(value["amount"]) for value in values)
    return {
        "window_start": datetime.fromtimestamp(window_start_ms / 1000, timezone.utc).isoformat(),
        "window_end": datetime.fromtimestamp(window_end_ms / 1000, timezone.utc).isoformat(),
        "region": region,
        "transaction_count": len(values),
        "total_amount": round(total, 2),
        "avg_amount": round(total / len(values), 2),
    }


def aggregate_sliding_window(account_id, values, window_start_ms, window_end_ms):
    if not values:
        raise ValueError("A sliding window must contain at least one transaction")
    total = sum(float(value["amount"]) for value in values)
    return {
        "account_id": account_id,
        "window_start": datetime.fromtimestamp(window_start_ms / 1000, timezone.utc).isoformat(),
        "window_end": datetime.fromtimestamp(window_end_ms / 1000, timezone.utc).isoformat(),
        "window_count": len(values),
        "window_average": round(total / len(values), 2),
    }
