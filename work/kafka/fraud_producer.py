import json
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "fraud-applications"

def send_application(application):
    """Send one application dictionary to the FraudShield Kafka request topic."""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    try:
        metadata = producer.send(KAFKA_TOPIC, value=application).get(timeout=15)
        producer.flush()
        return metadata
    finally:
        producer.close()
