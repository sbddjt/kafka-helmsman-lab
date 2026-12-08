from confluent_kafka import (
    Consumer,
    TopicPartition,
    OFFSET_INVALID,
    KafkaException
)
import time
from freshness import calculate_freshness

config = {
    "bootstrap.servers": "localhost:19092",
    "group.id": "freshness-retention-lab-group",
    "enable.auto.commit": False,
}

consumer = Consumer(config)

try:
    # 1. 조회 대상 파티션 지정
    partition = TopicPartition("freshness-retention-lab", 0)

    # 2. Offset 정보 조회
    committed_offset = consumer.committed([partition])[0].offset
    low_offset, high_offset = consumer.get_watermark_offsets(partition)

    # 3. Offset 유효성 검사
    if committed_offset == OFFSET_INVALID:
        print("커밋된 Offset이 없습니다.")

    elif committed_offset < low_offset:
        print("커밋 위치가 현재 로그 시작점보다 이전입니다.")

    elif committed_offset > high_offset:
        print("유효하지 않은 Offset입니다.")

    else:
        # 4. Consumer Lag 계산
        lag = high_offset - committed_offset

        print("Consumer Lag:", lag)

        if lag == 0:
            print("Freshness(ms): 0")
            print("Freshness(s): 0.00")

        else:
            # 5. 조회할 Record 위치 지정
            consumer.assign([
                TopicPartition("freshness-retention-lab", 0, committed_offset)
            ])

            # 6. Record 조회
            msg = consumer.poll(10.0)

            if msg is None:
                print("메시지가 없습니다.")

            elif msg.error():
                print("Kafka 오류:", msg.error())

            else:
                # 7. Timestamp 추출
                timestamp_type, record_timestamp_ms = msg.timestamp()
                now_ms = int(time.time() * 1000)

                # 8. Freshness 계산
                calculated_freshness = calculate_freshness(
                    now_ms,
                    record_timestamp_ms,
                    lag
                )

                print("Record Offset:", msg.offset())
                print("Record Timestamp:", record_timestamp_ms)
                print("Current Time:", now_ms)
                print(f"Freshness(ms): {calculated_freshness}")
                print(f"Freshness(s): {calculated_freshness / 1000:.2f}")

except ValueError as e:
    print("Freshness 측정 실패:", e)

except KafkaException as e:
    print("Kafka 오류:", e)

finally:
    consumer.close()