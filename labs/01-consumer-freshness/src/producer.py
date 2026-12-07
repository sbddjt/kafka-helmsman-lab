from confluent_kafka import Producer
import json

config = {
    "bootstrap.servers": "localhost:19092",
    "acks": "all",
}

producer = Producer(config)

vehicle = {
    "vehicle_id": "CAR-001",
    "latitude": 37.4979,
    "longitude": 127.0276,
    "speed": 60
}

vehicle_json = json.dumps(vehicle)
producer.produce(
    topic = "freshness-lab",
    key = vehicle["vehicle_id"],
    value = vehicle_json
)
producer.flush()