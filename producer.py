import json
from kafka import KafkaProducer

BOOTSTRAP_SERVER = "localhost:9094"
TOPIC = "policy-events"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

events = [
    {
        "eventId": "E001",
        "eventType": "PolicyCreated",
        "policyNumber": "P1001",
        "customerId": "C001",
        "premium": 1200.50,
    },
    {
        "eventId": "E002",
        "eventType": "PolicyUpdated",
        "policyNumber": "P1001",
        "customerId": "C001",
        "premium": 1350.75,
    },
    {
        "eventId": "E003",
        "eventType": "PolicyCreated",
        "policyNumber": "",
        "customerId": "C002",
        "premium": 900.00,
    },
]

for event in events:
    key = event["policyNumber"] or "INVALID_POLICY"
    producer.send(TOPIC, key=key, value=event)
    print(f"Produced event: {event['eventId']} with key: {key}")

producer.flush()
producer.close()