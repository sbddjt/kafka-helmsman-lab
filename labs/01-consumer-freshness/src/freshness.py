def calculate_freshness(now_ms, record_timestamp_ms, lag):
    if lag < 0:
        raise ValueError("Consumer lag is invalid.")

    if lag == 0:
        return 0

    if record_timestamp_ms < 0:
        raise ValueError("Record timestamp is invalid.")

    return max(now_ms - record_timestamp_ms, 0)


if __name__ == "__main__":
    print(calculate_freshness(10000, 7000, 5))
    print(calculate_freshness(10000, 7000, 0))
    print(calculate_freshness(10000, 12000, 5))

    try:
        print(calculate_freshness(10000, -1, 5))
    except ValueError as e:
        print(e)