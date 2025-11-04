import json, os
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")

def get_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=10,
    )

def produce(topic: str, event: dict):
    p = get_producer()
    p.send(topic, event)
    p.flush()
