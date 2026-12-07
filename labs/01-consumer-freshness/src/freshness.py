import math

def calculate_freshness(now_ms, record_timestamp_ms, lag):
    if lag == 0:
        return 0

    if record_timestamp_ms < 0:
            return None

    if lag > 0:
        freshness = max(
                now_ms - record_timestamp_ms, 0
            )
        return freshness

print(calculate_freshness(10000, 7000, 5))
print(calculate_freshness(10000, 7000, 0))
print(calculate_freshness(10000, 12000, 5))
print(calculate_freshness(10000, -1, 5))