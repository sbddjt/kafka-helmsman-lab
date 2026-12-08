from confluent_kafka import Consumer

config = {
    "bootstrap.servers": "localhost:19092",
    "group.id": "freshness-retention-lab-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}

consumer = Consumer(config)
consumer.subscribe(["freshness-retention-lab"])

try:
    msg = consumer.poll(30.0)

    if msg is None:
        print("메시지가 없습니다.")

    elif msg.error():
        print("Kafka 오류:", msg.error())

    else:
        print("Offset:", msg.offset())
        print("Timestamp:", msg.timestamp())
        print("Value:", msg.value().decode("utf-8"))

        consumer.commit(message=msg, asynchronous=False)
        print("Commit 성공")
finally:
    consumer.close()
