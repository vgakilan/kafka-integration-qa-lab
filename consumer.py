import json
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVER = "localhost:9094"
SOURCE_TOPIC = "policy-events"
DLQ_TOPIC = "policy-events-dlq"
GROUP_ID = "policy-validator"

consumer = KafkaConsumer(
    SOURCE_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVER,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    key_deserializer=lambda key: key.decode("utf-8") if key else None,
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

def is_valid(event):
    required_fields = ["eventId", "eventType", "policyNumber", "customerId", "premium"]

    for field in required_fields:
        if field not in event or event[field] in [None, ""]:
            return False, f"Missing or empty field: {field}"

    if event["eventType"] not in ["PolicyCreated", "PolicyUpdated", "PolicyCancelled"]:
        return False, "Invalid eventType"

    if not isinstance(event["premium"], (int, float)):
        return False, "Premium must be numeric"

    return True, "Valid"


print("Consumer started. Press Ctrl+C to stop.")

for message in consumer:
    event = message.value
    key = message.key

    valid, reason = is_valid(event)

    if valid:
        print(f"VALID: {event['eventId']} | policy={event['policyNumber']} | offset={message.offset}")
    else:
        dlq_event = {
            "originalEvent": event,
            "errorReason": reason,
            "sourceTopic": SOURCE_TOPIC,
            "sourceOffset": message.offset,
            "sourcePartition": message.partition,
        }

        producer.send(DLQ_TOPIC, key=key or "INVALID", value=dlq_event)
        producer.flush()

        print(f"INVALID SENT TO DLQ: {event.get('eventId')} | reason={reason}")