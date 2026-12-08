from confluent_kafka import Producer
import json

config = {
    "bootstrap.servers": "localhost:19092",
    "acks": "all",
    "message.timeout.ms": 10000,
}

producer = Producer(config)

vehicle = {
    "vehicle_id": "CAR-001",
    "latitude": 37.4979,
    "longitude": 127.0276,
    "speed": 60
}

vehicle_json = json.dumps(vehicle)

def delivery_report(err, msg):
    if err is not None:
        print("전송 실패", err)
    else:
        print("전송 성공")
        print("Partition:", msg.partition())
        print("Offset:", msg.offset())
producer.produce(
    topic = "freshness-retention-lab",
    key = vehicle["vehicle_id"],
    value = vehicle_json,
    callback = delivery_report
)
producer.flush()