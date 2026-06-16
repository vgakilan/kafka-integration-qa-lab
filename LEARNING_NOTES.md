# Kafka Integration QA Lab - Learning Notes

## Objective

The goal of this lab was not to become a Kafka developer but to understand Kafka from an Integration QA perspective.

I wanted to understand:

* What Kafka is
* How messages are produced and consumed
* How Topics, Partitions and Offsets work
* How Consumer Groups work
* How failures are handled
* How Kafka integrations can be tested

---

# Environment Setup

## Create Working Folder

```powershell
mkdir C:\kafka-lab
cd C:\kafka-lab
```

## Create docker-compose.yml

The docker compose file contains:

* Kafka
* AKHQ (Kafka UI)

Start services:

```powershell
docker compose up -d
```

Verify containers:

```powershell
docker ps
```

Expected:

```text
kafka
akhq
```

Open AKHQ:

```text
http://localhost:8080
```

---

# Kafka Exploration

## Enter Kafka Container

```powershell
docker exec -it kafka bash
```

---

## Create Topic

```bash
/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server kafka:9092 \
--create \
--topic orders \
--partitions 1 \
--replication-factor 1
```

List topics:

```bash
/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server kafka:9092 \
--list
```

Expected:

```text
orders
```

---

## Produce Messages

Start producer:

```bash
/opt/kafka/bin/kafka-console-producer.sh \
--bootstrap-server kafka:9092 \
--topic orders
```

Enter messages:

```text
{"orderId":1,"amount":100}
{"orderId":2,"amount":250}
```

Exit:

```text
Ctrl+C
```

---

## Consume Messages

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
--bootstrap-server kafka:9092 \
--topic orders \
--from-beginning
```

Expected:

```json
{"orderId":1,"amount":100}
{"orderId":2,"amount":250}
```

---

# Understanding Kafka Concepts

## Topic

A Topic is a category of events.

Examples:

```text
policy-events
claim-events
payment-events
```

A Topic contains messages.

---

## Partition

A Partition is a subdivision of a Topic.

Purpose:

```text
Parallel Processing
```

Example:

```text
policy-events

Partition 0
Partition 1
Partition 2
```

Multiple consumers can process different partitions simultaneously.

---

## Offset

Offset is the position of a message inside a partition.

Example:

```text
Partition 0

Offset 0
Offset 1
Offset 2
Offset 3
```

Kafka tracks progress using offsets.

---

## Consumer Group

A Consumer Group is a team of consumers.

Example:

```text
Consumer A
Consumer B
Consumer C
```

Kafka distributes partitions among consumers.

---

## Message Key

Kafka uses the key to decide which partition receives a message.

Rule:

```text
Same Key → Same Partition
```

Example:

```text
Policy P1001
Policy P1001
Policy P1001
```

All events remain ordered.

---

## Rebalancing

When a consumer joins or leaves a consumer group, Kafka redistributes partition ownership.

Example:

Before:

```text
P0 -> Consumer A
P1 -> Consumer B
P2 -> Consumer C
```

Consumer B crashes.

After rebalance:

```text
P0 -> Consumer A
P1 -> Consumer C
P2 -> Consumer C
```

---

## Retention

Kafka keeps messages even after they are consumed.

Important:

```text
Consumed ≠ Deleted
```

Benefits:

* Replay
* Recovery
* Auditing
* Reprocessing

---

# Building Kafka Integration QA Lab

## Create Topics

Enter Kafka container:

```powershell
docker exec -it kafka bash
```

Create main topic:

```bash
/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server kafka:9092 \
--create \
--topic policy-events \
--partitions 3 \
--replication-factor 1
```

Create DLQ:

```bash
/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server kafka:9092 \
--create \
--topic policy-events-dlq \
--partitions 1 \
--replication-factor 1
```

Verify:

```bash
/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server kafka:9092 \
--list
```

---

# Python Setup

Create virtual environment:

```powershell
python -m venv .venv
```

Activate:

```powershell
.venv\Scripts\activate
```

Install dependencies:

```powershell
pip install kafka-python-ng
```

Generate requirements:

```powershell
pip freeze > requirements.txt
```

---

# Producer

Run:

```powershell
python producer.py
```

Expected:

```text
Produced event: E001
Produced event: E002
Produced event: E003
```

---

# Consumer

Run:

```powershell
python consumer.py
```

Consumer:

* Polls Kafka
* Validates events
* Processes valid events
* Routes invalid events to DLQ

---

# Error Handling

Invalid event:

```json
{
  "eventId": "E003",
  "policyNumber": ""
}
```

Flow:

```text
Producer
    ↓
Kafka
    ↓
Consumer Validation
    ↓
DLQ
```

Important:

Kafka did NOT reject the message.

The Consumer performed validation.

---

# Offset Commit

Successful processing:

```text
Read Message
    ↓
Process Message
    ↓
Commit Offset
```

Kafka now knows processing completed.

---

# Consumer Crash Scenario

Scenario:

```text
Consumer reads message
Consumer crashes
Offset not committed
```

Result:

```text
Kafka delivers message again
```

Possible outcome:

```text
Duplicate Processing
```

---

# Replay Testing

Create a new consumer group:

```text
qa-team
```

Consume again:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
--bootstrap-server kafka:9092 \
--topic policy-events \
--group qa-team \
--from-beginning
```

Result:

```text
All historical messages become available
```

Because Kafka stores messages independently of consumers.

---

# Key Takeaways

1. Kafka stores events, not business logic.
2. Consumers perform validation and processing.
3. Offsets track consumer progress.
4. Consumer Groups enable scalability.
5. Keys preserve ordering.
6. Rebalancing improves resilience.
7. Retention enables replay and recovery.
8. DLQs help handle failed messages.
9. Kafka testing is not only about messages but also recovery, replay, ordering and error handling.
10. Building a working lab was the fastest way to understand Kafka fundamentals.
