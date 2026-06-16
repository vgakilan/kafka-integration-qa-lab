# Kafka Integration QA Lab

## Overview

This project was built to learn Kafka from an Integration QA perspective.

The lab simulates a simple policy integration where a producer publishes policy events to Kafka and a consumer validates and processes those events. Invalid events are routed to a Dead Letter Queue (DLQ).

The objective is to understand how Kafka-based integrations can be tested, monitored and validated in enterprise environments.

### Concepts Demonstrated

* Producer / Publish
* Consumer / Poll
* Topics
* Partitions
* Offsets
* Consumer Groups
* Message Keys
* Offset Commit
* Rebalancing
* Retention
* Dead Letter Queue (DLQ)
* Error Handling

---

## Architecture

```text
Producer
    │
    ├─ Publish Event
    ▼
Topic: policy-events
    │
    ├─ Store Message
    ├─ Assign Partition
    ├─ Assign Offset
    ▼
Consumer Group: policy-validator
    │
    ├─ Poll Message
    ▼
Consumer
    │
    ├─ Validate Event
    │
    ├─ Commit Offset (Valid)
    │
    └─ Publish To DLQ (Invalid)
    ▼
Topic: policy-events-dlq
```

---

## Business Scenario

A policy administration system publishes policy events.

Example:

```json
{
  "eventId": "E001",
  "eventType": "PolicyCreated",
  "policyNumber": "P1001",
  "customerId": "C001",
  "premium": 1200.50
}
```

The consumer performs business validation.

* Valid events are processed.
* Invalid events are published to the DLQ.

---

## Kafka Concepts

### Topic

A Topic is a logical category of events.

Examples:

* policy-events
* policy-events-dlq

In this project, policy events are published to `policy-events`.

![Topic](docs/policy-events.png)

---

### Partition

A Partition is a subdivision of a Topic that enables scalability and parallel processing.

This project uses:

```text
policy-events -> 3 partitions
```

Messages with the same key are routed to the same partition to preserve ordering.

**Rule:**

```text
Same Key → Same Partition
```

![Partitions](docs/partitions.png)

---

### Offset

An Offset is the position of a message within a partition.

Kafka uses offsets to track message progress for each consumer group.

Example:

```text
Partition 0

Offset 0 -> PolicyCreated
Offset 1 -> PolicyUpdated
Offset 2 -> Invalid Policy Event
```

![Offsets](docs/offsets.png)

---

### Consumer Group

A Consumer Group is a set of consumers working together.

This project uses:

```text
policy-validator
```

Kafka tracks progress and lag for the consumer group.

The consumer polls messages from Kafka and commits offsets after successful processing.

![Consumer Groups](docs/consumer-groups.png)

---

### Rebalance

When a consumer joins or leaves a consumer group, Kafka redistributes partition ownership among the available consumers.

This process is called a rebalance.

Example:

```text
Before

P0 → Consumer A
P1 → Consumer B
P2 → Consumer C

Consumer B crashes

After Rebalance

P0 → Consumer A
P1 → Consumer C
P2 → Consumer C
```

---

### Retention

Kafka does not delete messages when they are consumed.

Messages remain available according to configured retention policies.

```text
Consumed ≠ Deleted
```

Kafka stores messages independently of consumers and tracks progress using offsets.

---

### Dead Letter Queue (DLQ)

Invalid messages are redirected to:

```text
policy-events-dlq
```

instead of being silently lost.

In this project, events with invalid business data are routed to the DLQ by the consumer.

![DLQ](docs/dlq.png)

---

### Lag

Lag represents the number of messages waiting to be processed.

Example:

```text
Latest Offset = 100
Consumer Offset = 95

Lag = 5
```

Lag is an important operational metric used to monitor consumer health and processing delays.

---

## Example QA Test Scenarios

### Happy Path

* Publish a valid policy event
* Verify the message appears in Kafka
* Verify the consumer processes the event

### Validation Failure

* Publish an invalid policy event
* Verify the consumer rejects the event
* Verify the event is routed to the DLQ

### Consumer Recovery

* Stop the consumer
* Publish messages
* Restart the consumer
* Verify pending messages are processed

### Replay Testing

* Create a new consumer group
* Consume from the beginning
* Verify historical messages are available

---

## Key Learning

Kafka stores events independently of consumers and tracks consumption using offsets.

Through this project I learned:

* How producers publish events to Kafka topics
* How consumers poll and process messages
* How partitions enable scalability
* How offsets track consumer progress
* How consumer groups support parallel consumption
* How keys preserve message ordering
* How rebalancing provides resiliency
* How retention allows message replay
* How DLQs support error handling and investigation

Most importantly, Kafka does not validate business rules. Kafka stores and delivers messages, while consumers are responsible for validation, processing and error handling.
