# CommerceETLAV Ingestor

[← Back to CommerceETLAV Main README](https://github.com/orbartal/commerce-etlav-manager/blob/main/README.md)

## Overview

**CommerceETLAV Ingestor** (`commerce-etlav-ingestor`) is a microservice in the [CommerceETLAV](https://github.com/orbartal/commerce-etlav-manager) project.  \
CommerceETLAV demonstrates Big Data, ETL, streaming, analytics, and AI/ML using a microservice architecture. \
Ingestor belongs to the CommerceETLAV event-streaming flow: Generator -> Kafka -> Ingestor -> MinIO.

Ingestor consumes commerce events from Apache Kafka, add to each event its metadata, and persists events in MinIO to be used by other services. \
Ingestor consume from Kafka and write to MinIO but also exposes Ingestor Rest APIs for operational control, monitoring, and testing. \
MVP prioritizes deterministic behavior, reproducible tests, simple services and clear failure investigation. Later versions will add scale and resilience.

## Table of Contents

- [1. Context and Goals](#1-context-and-goals)
- [2. Scenario and Event Model](#2-scenario-and-event-model)
- [3. Ingestor Architecture](#3-ingestor-architecture)
- [4. Technology Stack](#4-technology-stack)
- [5. MVP Scope and Limitations](#5-mvp-scope-and-limitations)
- [6. Event Processing](#6-event-processing)
- [7. State Management](#7-state-management)
- [8. Ingestor API](#8-ingestor-api)
- [9. Errors and Tracing](#9-errors-and-tracing)
- [10. Ingestor Configuration](#10-ingestor-configuration)
- [11. Testing and Cleanup](#11-testing-and-cleanup)
- [12. Development and Deployment](#12-development-and-deployment)
- [13. Future Extensions and References](#13-future-extensions-and-references)

---

## 1. Context and Goals

### CommerceETLAV Context

CommerceETLAV is a proof-of-concept project designed to demonstrate Big Data, distributed systems, event streaming, ETL, analytics, and AI/ML.  \
The project simulates an analytics platform receiving commerce events from a fictional retailer. \
In production, commerce events would originate from external business systems rather than Generator.  \
Ingestor is responsible for the boundary between event transport and raw event storage.

The initial event-streaming pipeline is:

```text
Generator → Kafka → Ingestor → MinIO
```

Each component has a separate responsibility:

| Component | Responsibility |
|---|---|
| Generator | Generates predefined commerce scenarios and publishes events |
| Kafka | Transports events between services |
| Ingestor | Consumes events and persists their raw history |
| MinIO | Stores persisted events for downstream processing |
| Tester | Orchestrates and validates end-to-end tests |
| InfraGate | Provides test-only REST access to infrastructure |

### Ingestor Goals

Ingestor must:

1. Consume original commerce events from a configurable Kafka topic.
2. Preserve the complete original event JSON without modification.
3. Add technical ingestion and storage timestamps.
4. Persist events in MinIO using deterministic object keys.
5. Preserve the history of unique source events.
6. Commit Kafka offsets only after successful persistence.
7. Detect duplicate event identifier pairs since the last data reset or application startup.
8. Expose operational state, counters, and successfully stored event identifiers.
9. Support explicit consumer control and test-data reset through REST APIs.
10. Provide clear errors and tracing for failure investigation.

### Non-Responsibilities

Ingestor does not:

- Generate commerce events.
- Define or manage scenarios.
- Reconstruct current business entities or business state.
- Perform business analytics or transformations.
- Validate complete commerce business workflows.
- Manage Kafka or MinIO infrastructure cleanup.
- Determine when a scenario has finished.
- Automatically repair failed processing.
- Coordinate end-to-end tests.

These responsibilities belong to other CommerceETLAV services.

---

## 2. Scenario and Event Model

Ingestor receives events generated upstream by Generator.   \
A developer need to know the overall CommerceETLAV architecture but not every microservice details inorder to understand this contracts. \
For the complete Generator specification, see the [Generator README](https://github.com/orbartal/commerce-etlav-generator/blob/main/README.md).

### Scenario Model

A scenario represents a predefined, reproducible sequence of commerce events.

Each scenario has:

- An immutable scenario UUID.
- A unique name and description.
- One predefined dataset UUID.
- A predefined sequence of events.
- Deterministic original event content.

Generator stores scenarios and their original events in PostgreSQL. \
Generator publishes the original events to Kafka in their predefined order. \
Ingestor does not receive or manage scenario definitions.

### Event Model

The initial commerce event types are:

1. `SESSION_START`
2. `ORDER_CREATED`
3. `ORDER_ITEM_ADDED`
4. `ORDER_SUBMITTED`
5. `PURCHASE`
6. `DELIVERED`
7. `SESSION_END`

Each event contains:

- `eventId`: Immutable event UUID.
- `datasetId`: UUID identifying the dataset.
- Event type.
- Original business data.
- Original event timestamps.
- Event sequence information.

The exact event JSON structure is defined by the shared 
[CommerceETLAV Event Model](https://github.com/orbartal/commerce-etlav-manager/blob/main/docs/events.md). \
Ingestor treats business-specific fields as opaque data. \
It validates only the technical identifiers required for ingestion.

### Event Identity

The event UUID identifies an original source event. \
The dataset UUID identifies the dataset to which that event belongs. \
The same event may be delivered more than once by Kafka. \
Repeated delivery does not create a new original event.

For storage and in-memory tracking, Ingestor uses the pair:

```text
(datasetId, eventId)
```



### Event Ordering

Generator publishes events sequentially in scenario order.

For MVP:

- Kafka uses one topic partition.
- Ingestor uses one consumer.
- Ingestor processes one event at a time.
- Kafka offsets are committed sequentially.

This preserves consumption order within the single Kafka partition. \
Ingestor does not independently validate business event sequence continuity. \
Future versions may support multiple partitions, consumers, and datasets.

### Scenario Isolation

Ingestor has no concept of scenario execution.

It does not know:

- Which scenario Tester is currently running.
- How many events belong to that scenario.
- Whether all scenario events have been published.
- Whether the next Kafka event belongs to a new scenario.

Although an event contains `datasetId`, Ingestor cannot inspect that value before consuming the event. \
Therefore, Ingestor cannot independently prevent events from different test scenarios from being mixed. \
**Tester is responsible for scenario isolation and test lifecycle coordination.** \
For MVP, only one test runs at a time.

---

## 3. Ingestor Architecture

### Architecture Diagram

```mermaid
flowchart LR
    subgraph Pipeline["Event Processing Pipeline"]
        Generator["Generator<br/>Original Events"]
        Kafka[("Apache Kafka<br/>Event Topic")]
        Ingestor["Ingestor<br/>Kafka Consumer"]
        MinIO[("MinIO<br/>Raw Event History")]

        Generator -->|"Publish JSON events"| Kafka
        Kafka -->|"Consume sequentially"| Ingestor
        Ingestor -->|"PutObject"| MinIO
    end

    subgraph Testing["Test-Only Services"]
        Tester["Tester"]
        InfraGate["InfraGate"]
    end

    Tester -.->|"REST: control and inspect"| Ingestor
    Tester -.->|"REST: publish and inspect"| Generator
    Tester -.->|"REST: infrastructure operations"| InfraGate

    InfraGate -.->|"Kafka cleanup and inspection"| Kafka
    InfraGate -.->|"MinIO cleanup and inspection"| MinIO
```

Solid arrows represent the event-processing pipeline. \
Dashed arrows represent test-only REST or infrastructure operations. \
InfraGate is not part of the production event-processing pipeline.

### Internal Components

Ingestor contains the following logical components:

| Component | Responsibility |
|---|---|
| Kafka Consumer | Receives Kafka messages and manages offsets |
| Event Processor | Validates technical identifiers and coordinates persistence |
| Event Storage | Persists event envelopes in MinIO |
| Runtime Settings | Maintains consumer enablement and validity in memory |
| Operational State | Tracks the current event and derives the operational state |
| Event Registry | Tracks successfully stored event identifiers in memory |
| Statistics | Maintains in-memory event counters since the last data reset or application startup |
| REST Controller | Exposes settings, state, control, and inspection APIs |
| Error and Tracing | Produces structured errors and diagnostic logs |

These are logical responsibilities, not a requirement to create a separate Java class for every row.

### Kafka Integration

Ingestor subscribes to a configurable Kafka topic.

MVP defaults:

| Property | Value |
|---|---|
| Kafka topic | `stores.commerce.events` |
| Consumer group | `commerce-etlav-ingestor` |
| Topic partitions | 1 |
| Active consumers | 1 |
| Processing concurrency | 1 |
| Offset commits | Manual, after successful storage |

The Kafka message contains:

- Key: `datasetId` UUID.
- Value: Complete original Generator event JSON.

The Kafka topic and consumer group are independently configurable.

### MinIO Integration

Ingestor stores events using the S3-compatible API provided by MinIO.

MVP default bucket:

```text
stores.commerce.events
```

The bucket name and Kafka topic name happen to share the same default value. \
They are independent configuration properties. \
Ingestor uses the AWS SDK for Java v2 S3 client rather than a MinIO-specific SDK.

### Storage Abstraction

MinIO access must be isolated behind a small storage abstraction. \
The event-processing logic should not depend directly on S3 SDK operations. \
For MVP, the storage abstraction only needs to support writing event objects. \
This allows a future storage implementation to replace MinIO without changing the event-processing workflow.

### Persistence Boundaries

Ingestor maintains two different forms of data:

**Persistent event history**

Stored in MinIO.

Contains original events and ingestion metadata.

**Transient operational data**

Stored in Ingestor memory.  \
Contains runtime settings, current-event information, event identifiers, counters, timestamps, and error details.  \
Operational state is derived from runtime settings and current-event information.  \
Ingestor does not use an additional database in MVP.

---

## 4. Technology Stack

| Component | Technology |
|---|---|
| Programming language | Java 27 |
| Application framework | Spring Boot 4 |
| Build system | Maven 3 |
| Kafka integration | Spring Kafka |
| Object storage integration | AWS SDK for Java v2 — S3 |
| REST API | Spring MVC |
| Application health | Spring Boot Actuator |
| Event transport | Apache Kafka |
| Object storage | MinIO |
| Containerization | Docker |
| Local orchestration | Docker Compose |

### Technology Principles

- Prefer standard, established libraries.
- Keep the implementation small and understandable.
- Use synchronous event processing for MVP.
- Avoid unnecessary concurrency and background workers.
- Avoid additional databases and queues.
- Separate infrastructure integration from processing logic.
- Favor deterministic behavior and diagnostics over throughput.
- Preserve a clear path to more scalable implementations.

Tester uses Awaitility for asynchronous validation.

Awaitility is a Tester dependency, not an Ingestor dependency.

---

## 5. MVP Scope and Limitations

CommerceETLAV is initially developed by one engineer over approximately two weeks. \
The objective is a working, demonstrable end-to-end event-processing pipeline. \
MVP is not intended to provide production-grade throughput, resilience, or multi-tenant isolation.

### MVP Scope

| Capability | MVP | Future / Production |
|---|---|---|
| Kafka topic | One configured topic | Multiple topics |
| Kafka partitions | One | Multiple |
| Kafka consumers | One | Consumer groups with parallel processing |
| Event processing | Sequential, synchronous | Parallel and asynchronous |
| Dataset processing | One active test dataset | Multiple concurrent datasets |
| Scenario awareness | None | Optional test-aware isolation |
| Event persistence | MinIO object storage | Scalable object storage architecture |
| Original event payload | Preserved unchanged | Preserved unchanged |
| Ingestion metadata | Basic timestamps | Extended metadata |
| Duplicate detection | In-memory event identifiers | Persistent, scalable deduplication |
| Event identifier API | Paginated in-memory collection | Persistent event lookup |
| Operational state | Three states | Richer lifecycle model |
| Consumer control | Explicit REST API | Automated orchestration where appropriate |
| Offset management | Manual sequential commits | Scalable offset and recovery management |
| Error handling | Fail-fast | Retries, recovery, and dead-letter handling |
| Process restart recovery | Not supported | Persistent recovery state |
| Test execution | One test at a time | Concurrent tests |
| Data isolation | Tester-controlled cleanup | Dataset/test isolation |
| Authentication | Not required locally | Authentication and authorization |
| Logging | Structured diagnostic logs | Centralized log collection and observability |
| Deployment | Local Docker Compose | Distributed production deployment |

### MVP Constraints

The initial implementation should support approximately 1,000 events per test. \
The design should remain extensible toward larger datasets, including millions or billions of events, without implementing that complexity in MVP. \

MVP intentionally excludes:

- Distributed transactions.
- Exactly-once end-to-end processing guarantees.
- Automatic process recovery.
- Automatic retries and dead-letter queues.
- Persistent operational counters.
- Persistent deduplication state.
- Multiple concurrent scenarios.
- Business state reconstruction.
- Production authentication and authorization.

### Failure Philosophy

MVP prioritizes preserving evidence over automatic recovery.

When an unexpected processing error occurs:

1. Stop processing.
2. Mark Ingestor invalid.
3. Preserve available state and data.
4. Report diagnostic information.
5. Require developer/QA investigation.

The system must not silently discard failures or automatically hide them through recovery.

---

## 6. Event Processing

### Normal Processing Flow

Ingestor processes one Kafka event at a time.

The normal flow is:

1. Receive the Kafka message.
2. Record the ingestion timestamp and update consumption statistics.
3. Validate required technical identifiers.
4. Construct the storage envelope and object key.
5. Write the object to MinIO and await confirmation.
6. Update storage statistics and the in-memory event registry.
7. Commit the Kafka offset.
8. Emit successful processing logs.

The event-processing workflow is synchronous.

The next event must not start processing before the current event completes successfully.

Before admitting an event into processing, Ingestor must check consumer enablement and validity.

- If enabled and valid, Ingestor may start processing the next event.
- If disabled or invalid, Ingestor must not start processing another event.
- An event already being processed must continue until completion or failure.

Admission must atomically check the settings and set `hasCurrentEvent` to true.
Initially, `currentEventId` is null.
Once the event identifier is validated, Ingestor sets `currentEventId` to the event UUID.

The event remains active until all processing steps, including offset commit and statistics updates, have completed.
On success, Ingestor clears `currentEventId` and sets `hasCurrentEvent` to false in one operation.
On failure, Ingestor follows the processing failure workflow in Section 6.11.

Event admission, completion, and runtime setting changes must be synchronized.
The synchronization must not block a disable request for the duration of event processing.

Kafka offsets must not be committed for unprocessed events.

### 6.1 Receive Event

Ingestor receives:

- Kafka message key.
- Original event JSON.
- Kafka topic.
- Kafka partition.
- Kafka offset.

The Kafka message key is the dataset UUID.

Ingestor does not modify the original event JSON.

### 6.2 Validate Identifiers

Ingestor validates:

- The event contains a valid `eventId` UUID.
- The event contains a valid `datasetId` UUID.
- The Kafka message key matches the event's `datasetId`.

Once Ingestor validates the event's `eventId` UUID, it records it as `currentEventId`.
The identifier remains available while the event is being processed.

If the event identifier cannot be extracted or is invalid, `currentEventId` remains null.
The event is still active until failure handling completes.

Invalid technical identifiers cause processing failure.

Ingestor does not validate commerce business rules.

### 6.3 Ingestion Timestamp

`ingestedAt` records when Ingestor receives the event for processing.

It is a technical timestamp generated by Ingestor.

It is independent of the original business event timestamps.

### 6.4 MinIO Object Key

Each original event is stored under:

```text
{datasetId}/{eventId}.json
```

For example:

```text
550e8400-e29b-41d4-a716-446655440000/a7f00000-0000-4000-8000-000000000001.json
```

The key is deterministic.

Repeated delivery of the same event writes to the same object key.

### 6.5 Storage Envelope

MinIO stores a JSON envelope containing the complete original event and technical metadata.

The envelope has the following structure:

```json
{
  "event": {
    "eventId": "a7f00000-0000-4000-8000-000000000001",
    "datasetId": "550e8400-e29b-41d4-a716-446655440000"
  },
  "metadata": {
    "ingestedAt": "2026-10-19T14:00:00Z",
    "storedAt": "2026-10-19T14:00:01Z"
  }
}
```

The `event` object above is abbreviated for illustration.

In actual storage, it contains the **entire original Generator event JSON**, including all original business fields, timestamps, and sequence information.

The original event must remain unchanged.

### 6.6 Storage Timestamps

The two metadata timestamps have different meanings.

| Field | Meaning |
|---|---|
| `ingestedAt` | Time Ingestor received the event for processing |
| `storedAt` | Time immediately before initiating the MinIO write |

`storedAt` is not the exact time MinIO confirmed persistence.

This definition avoids requiring a second MinIO write after confirmation.

Both timestamps should use UTC ISO 8601 representation.

### 6.7 Persist Event

Ingestor writes the envelope using the S3 `PutObject` operation.

Requirements:

- Use the configured MinIO bucket.
- Use the deterministic object key.
- Set content type to `application/json`.
- Wait for successful completion.
- Treat unsuccessful or uncertain persistence as an error.

Ingestor must not commit the Kafka offset before successful storage confirmation.

### 6.8 Commit Kafka Offset

After MinIO confirms the write, Ingestor synchronously commits the next Kafka offset.

Requirements:

- Use manual offset management.
- Disable automatic offset commits.
- Wait for commit confirmation before processing the next event.
- Treat an unsuccessful or uncertain offset commit as a processing failure.
- Preserve the MinIO object when an offset commit fails.

When consumption starts, Ingestor uses the consumer group's valid committed offset.

If no valid committed offset exists, Kafka applies the configured `earliest` offset reset policy.

Ingestor does not independently reset consumer group offsets during test-data cleanup.

### 6.9 Update Statistics

Ingestor updates operational statistics at the corresponding processing stages:

- `consumedEventCount`: Increment when an event is received for processing.
- `storedEventCount`: Increment after MinIO confirms successful persistence.
- `uniqueEventCount`: Increment when a new `(datasetId, eventId)` pair is added to the event registry.
- `failedEventCount`: Increment once when an event-processing attempt fails.
- `lastConsumedAt`: Update when an event is received for processing.
- `lastStoredAt`: Update when MinIO confirms successful persistence.

The event registry is updated only after confirmed MinIO persistence.

A Kafka offset commit failure does not undo successful storage statistics or registry updates.

The event is considered fully processed only after successful storage and Kafka offset commit.



### 6.10 Duplicate Events

A duplicate is another Kafka delivery with an already successfully stored `(datasetId, eventId)` pair.

For MVP:

- Detect duplicates using the in-memory event registry.
- Log duplicates at WARN level.
- Do not fail processing solely because of duplication.
- Write the event to the same MinIO object key.
- Allow the existing object to be overwritten.
- Commit the Kafka offset after successful storage.
- Increment `consumedEventCount` for every delivery.
- Increment `storedEventCount` only after confirmed MinIO persistence.
- Do not increment `uniqueEventCount` for an existing event identifier pair.
- Increment `failedEventCount` if processing fails.

The original event payload remains unchanged. \
The ingestion metadata may change when a duplicate overwrites the object. \
Duplicate detection applies only to events registered since the last data reset or application startup. \
Ingestor does not perform a MinIO lookup to detect duplicates.

### 6.11 Processing Failure

Any unexpected failure during validation, persistence, or offset commit causes Ingestor to:

1. Record the failure.
2. Update failure statistics.
3. Log diagnostic information.
4. Set the consumer enablement setting to false.
5. Set the validity setting to false.
6. Clear `currentEventId` and set `hasCurrentEvent` to false.
7. Expose the derived operational state `FAILED`.

Steps 4–6 form one synchronized failure-state update.

No new event may start after a processing failure.
Failure details, including available event identifiers, must be preserved before clearing current-event information.

No automatic retry, dead-letter queue, or recovery mechanism is required in MVP.

---

## 7. State Management

Ingestor distinguishes between static configuration, runtime settings, and operational state.

Its lifecycle state is derived from three properties:

1. Consumer enablement setting.
2. Validity setting.
3. Whether an event is currently being processed.

Event collection emptiness is an independent property.

### 7.1 State Properties

| Property | Values | Meaning |
|---|---|---|
| Consumer enablement | Enabled / Disabled | Runtime setting that permits new event processing |
| Validity | Valid / Invalid | Runtime setting that certifies Ingestor for use |
| `hasCurrentEvent` | true / false | Whether an event is currently being processed |
| `currentEventId` | UUID / null | Validated identifier of the current event, if available |
| Events | Empty / Non-empty | Whether the in-memory successful-event registry contains entries |

Runtime settings can be modified using REST APIs.
Operational state cannot be modified directly through REST APIs.

When `hasCurrentEvent` is false, `currentEventId` must be null.
When `hasCurrentEvent` is true, the identifier may be null until a valid UUID is available.

### 7.2 Operational States

| State | Consumer Enablement | Has Current Event | Validity |
|---|---|---|---|
| `STOPPED` | Disabled | false | Valid |
| `RUNNING` | Enabled | false | Valid |
| `RUNNING` | Enabled | true | Valid |
| `RUNNING` | Disabled | true | Valid |
| `FAILED` | Disabled | false | Invalid |

Only these five combinations are valid.

An invalid Ingestor must have consumption disabled and no active event after failure handling completes.
When valid, Ingestor is `RUNNING` if consumption is enabled or an event is active.
Otherwise, it is `STOPPED`.

The operational state is derived from these properties and is not an independently mutable flag.
All properties must be read as one consistent snapshot.

Event collection emptiness does not determine the operational state.

### 7.3 Initial State

After successful application initialization:

- Consumer enablement is false.
- Validity is true.
- `hasCurrentEvent` is false.
- `currentEventId` is null.
- Event registry is empty.
- Counters are initialized.
- Derived operational state is `STOPPED`.

Ingestor must not automatically start consuming Kafka events. \
Consumption begins only after an explicit REST API request.

### 7.4 Valid State Transitions

| From | To | Trigger |
|---|---|---|
| `STOPPED` | `RUNNING` | Enable consumer API |
| `RUNNING` | `STOPPED` | Consumer disabled and no current event remains |
| `RUNNING` | `FAILED` | Automatic processing failure |
| `STOPPED` | `FAILED` | Developer/QA marks validity invalid |
| `FAILED` | `STOPPED` | Developer/QA marks validity valid |
| `STOPPED` | `STOPPED` | Data reset |

The consumer-disable operation must be synchronized with the start of new event processing.

When a disable request is accepted:

1. Set consumer enablement to false.
2. Prevent new events from entering processing.
3. Return HTTP `200 OK` without waiting for the current event to complete.

An event already being processed continues independently of the REST request. \
While that event is active, `hasCurrentEvent` remains true and the operational state remains `RUNNING`. \
If the current event completes successfully while consumption is disabled, Ingestor becomes `STOPPED`. \
If there is no current event, a valid Ingestor becomes `STOPPED` immediately. \
If the current event fails, Ingestor follows the normal processing failure workflow and becomes `FAILED`. \
A successful disable request guarantees that no new event starts processing until consumption is enabled again. \
It does not guarantee that the current event has completed. \
The caller can query `GET /api/v1/state` to determine whether an event remains active.

### 7.5 Invalid Operations

| Current State | Operation | Reason |
|---|---|---|
| `RUNNING` | Enable consumer | Consumer is already enabled, or a current event is still active |
| `RUNNING` | Reset data | Consumer must be disabled and no event may be active |
| `RUNNING` | Modify validity through API | Consumer must be disabled and no event may be active |
| `FAILED` | Enable consumer | Invalid state cannot consume |
| `FAILED` | Reset data | Invalid state must be manually certified first |

Consumer disablement is idempotent. \
Repeated disable requests return HTTP `200 OK` without modifying the current event-processing workflow. \
Disabling an already disabled consumer is a valid operation.

Invalid operations must raise dedicated application exceptions. \
Rejected operations must not modify settings, current-event information, or operational state.

### 7.6 Validity Certificate

Validity is a runtime setting maintained in memory. \
It can be modified through manual certification or automatically invalidated by a processing failure. \
It is **not** a deterministic health check.

Validity follows these rules:

- Successful application initialization sets validity to valid.
- Processing failures automatically set validity to invalid.
- Manual certification may change validity only while consumption is disabled and no event is active.
- Invalid validity must not be automatically restored during the current process lifetime.
- Validity is not preserved across application restarts.

Application initialization does not certify the correctness of existing Kafka or MinIO data. \
Tester is responsible for verifying pipeline readiness before enabling consumption.

During the current process lifetime, only an explicit call to:

```text
POST /api/v1/settings/validity
```

with the following request body:

```json
{
  "valid": true
}
```

may restore validity.

This call:

- Changes the validity flag.
- Does not repair infrastructure.
- Does not restart consumption.
- Does not reset data.
- Does not verify persisted events.
- Does not automatically resolve the original failure.

The developer/QA engineer must investigate and resolve the issue before making this call.

### 7.7 Application Health vs Operational State

Ingestor exposes two different health-related APIs.

**Application health**

```text
GET /actuator/health
```

Answers whether the Spring Boot application is running and healthy.

**Operational state**

```text
GET /api/v1/state
```

Returns the derived operational state, current-event information, counters, and relevant runtime context. \
An application may be healthy while Ingestor is operationally `FAILED`. \
These are different conditions, not contradictory results. \
Both APIs should be used by Tester.

---

## 8. Ingestor API

Ingestor exposes nine REST endpoints in MVP:

- Two POST endpoints for modifying runtime settings.
- One POST endpoint for resetting in-memory test data.
- Five GET endpoints for reading settings, state, statistics, and event identifiers.
- One GET endpoint for application health.

### 8.1 Endpoint Summary

| Method | Endpoint | Responsibility |
|---|---|---|
| POST | `/api/v1/settings/consumer/enable` | Enable or disable Kafka consumption |
| GET | `/api/v1/settings` | Read runtime settings |
| POST | `/api/v1/data/reset` | Clear in-memory test data |
| GET | `/api/v1/data/empty` | Check whether event data is empty |
| POST | `/api/v1/settings/validity` | Modify validity certification |
| GET | `/api/v1/state/valid` | Read validity certification |
| GET | `/api/v1/state` | Read operational state and statistics |
| GET | `/api/v1/events` | List paginated successfully stored event identifiers |
| GET | `/actuator/health` | Read Spring Boot application health |

### Successful POST Responses

All successful POST operations return:

- HTTP `200 OK`.
- An empty response body.
- An `X-Request-Id` response header containing the request UUID.

POST operations modify runtime settings or reset test data. \
POST operations do not return updated settings or state objects. \
Clients use the corresponding GET APIs to retrieve runtime settings or operational state.

### 8.2 Consumer Enablement

**Modify**

```text
POST /api/v1/settings/consumer/enable
```

Request body:

```json
{
  "enable": true
}
```

| Field | Type | Required | Description |
|---|---|---|---|
| `enable` | Boolean | Yes | Enable or disable Kafka consumption |

MVP supports only one configured Kafka topic.
The setting applies to the configured consumer.
The Kafka topic is defined in the application configuration.

**Enable (`true`)**

Preconditions:

- Consumer enablement is false.
- Validity is true.
- `hasCurrentEvent` is false.
- Consumer initialization is complete.
- Derived operational state is `STOPPED`.

Precondition checks and the enablement update must be synchronized with other control operations.

Result:

- Consumer enablement is set to true.
- Ingestor may start processing Kafka events.
- Derived operational state becomes `RUNNING`.

**Disable (`false`)**

The disable operation is allowed in every operational state.

Processing:

- Set the consumer enablement setting to false.
- Prevent new events from entering processing.
- Do not interrupt the current event.
- Do not wait for the current event to complete.
- Do not commit offsets for unprocessed Kafka records.

Successful result:

- The consumer enablement setting is false.
- Return HTTP `200 OK` with an empty response body.

Repeated disable requests return the same successful response.

A processing failure occurring after disablement is handled independently of the REST request.

The caller must not assume that the current event has completed after a successful disable response.

The caller should query `GET /api/v1/state` to determine whether event processing has completed.
When `hasCurrentEvent` is false, there is no active event.

A valid Ingestor with consumption disabled and no active event is `STOPPED`.
If the event failed, the operational state is `FAILED`.

Tester must distinguish successful completion from processing failure.


**Read Settings**

```text
GET /api/v1/settings
```

Example response:

```json
{
  "requestId": "b5a62c2e-718e-49fa-88b4-faf8e2ab85f3",
  "consumer": {
    "enable": false
  },
  "valid": true
}
```

Returns the current runtime settings of Ingestor.

MVP supports two runtime settings:

- Consumer enablement.
- Validity certification.

Future versions may expose additional settings, including settings specific to individual Kafka consumers.

### 8.3 Data Reset

**Modify**

```text
POST /api/v1/data/reset
```

Preconditions:

- Consumer enablement is false.
- Validity is true.
- `hasCurrentEvent` is false.
- Derived operational state is `STOPPED`.

Precondition checks and the data reset must be synchronized with runtime setting changes and event admission.

The operation clears:

- In-memory successful-event registry.
- All four event counters.
- Last consumed timestamp.
- Last stored timestamp.
- Last error details.
- Other transient per-test processing metadata.

The operation does not:

- Change consumer enablement.
- Change validity.
- Delete Kafka records.
- Reset Kafka offsets.
- Delete MinIO objects.
- Delete Generator scenario data.

After a successful reset, Ingestor remains `STOPPED`.

A reset request from `RUNNING` or `FAILED` must return HTTP `409 Conflict` through a dedicated exception.
A rejected reset must not modify settings, operational data, or operational state.

**Read**

```text
GET /api/v1/data/empty
```

Example response:

```json
{
  "requestId": "b5a62c2e-718e-49fa-88b4-faf8e2ab85f3",
  "empty": true
}
```

The result describes the in-memory successful-event registry. \
It does not indicate whether Kafka or MinIO contains data.

### 8.4 Validity Certification

**Modify**

```text
POST /api/v1/settings/validity
```

Request body:

```json
{
  "valid": true
}
```

| Field | Type | Required | Description |
|---|---|---|---|
| `valid` | Boolean | Yes | Requested validity certification |

Preconditions:

- Consumer enablement is false.
- `hasCurrentEvent` is false.

Precondition checks and the validity update must be synchronized with runtime setting changes and event admission.
A request that conflicts with these preconditions must return HTTP `409 Conflict`.

**Set invalid (`false`)**

- Allowed from `STOPPED`.
- Changes validity to invalid.
- Derived operational state becomes `FAILED`.

This supports manual invalidation when a developer discovers a problem through logs, event data, or investigation.

**Set valid (`true`)**

- Allowed from `FAILED`.
- Changes validity to valid.
- Derived operational state becomes `STOPPED`.

This is a manual developer/QA certification. \
It does not perform recovery or validation automatically.

**Read**

```text
GET /api/v1/state/valid
```

Example response:

```json
{
  "requestId": "b5a62c2e-718e-49fa-88b4-faf8e2ab85f3",
  "valid": true
}
```

### 8.5 Operational State

```text
GET /api/v1/state
```

Example response:

```json
{
  "requestId": "b5a62c2e-718e-49fa-88b4-faf8e2ab85f3",
  "state": "RUNNING",
  "consumerEnabled": false,
  "valid": true,
  "hasCurrentEvent": true,
  "currentEventId": "9fda4bd2-f2d3-48d2-84cb-509b77d4d74c",
  "consumerGroup": "commerce-etlav-ingestor",
  "kafkaTopic": "stores.commerce.events",
  "minioBucket": "stores.commerce.events",
  "consumedEventCount": 101,
  "storedEventCount": 100,
  "uniqueEventCount": 100,
  "failedEventCount": 0,
  "lastConsumedAt": "2026-10-19T14:00:02Z",
  "lastStoredAt": "2026-10-19T14:00:01Z",
  "lastError": null
}
```

This example shows an event still being processed after a successful consumer-disable request.
No new event can start while consumer enablement is false.

### State Fields

| Field | Description |
|---|---|
| `requestId` | Unique REST request UUID |
| `state` | Derived operational state: `STOPPED`, `RUNNING`, or `FAILED` |
| `consumerEnabled` | Boolean snapshot of the setting that permits new event processing |
| `valid` | Boolean snapshot of current validity certification |
| `hasCurrentEvent` | Boolean indicating whether an event is currently being processed |
| `currentEventId` | Validated UUID of the current event, or null if unavailable or no event is active |
| `consumerGroup` | Configured Kafka consumer group (read-only context) |
| `kafkaTopic` | Configured Kafka topic (read-only context) |
| `minioBucket` | Configured MinIO bucket (read-only context) |
| `consumedEventCount` | Total Kafka deliveries received |
| `storedEventCount` | Total successful MinIO writes |
| `uniqueEventCount` | Distinct successfully stored event identifiers |
| `failedEventCount` | Failed processing attempts |
| `lastConsumedAt` | Timestamp of most recently received event |
| `lastStoredAt` | Timestamp of most recent successful storage |
| `lastError` | Most recent processing error details |

Counters are maintained in memory. \
Duplicate deliveries may increase `consumedEventCount` and `storedEventCount` without increasing `uniqueEventCount`. \
The event counters and timestamps are reset through the data-reset API.

The response is a consistent read-only snapshot of operational state, current-event information, and statistics.
All runtime values must represent the same logical observation.

Both current-event fields must be present in every response.

- When no event is active, `hasCurrentEvent` is false and `currentEventId` is null.
- When an event is active and its UUID is known, `hasCurrentEvent` is true and `currentEventId` contains that UUID.
- When an event is active but its UUID is not yet available, `hasCurrentEvent` is true and `currentEventId` is null.

The caller must use `hasCurrentEvent`, not the nullability of `currentEventId`, to determine whether an event is active.

The state endpoint cannot modify configuration, settings, or state.
Use `GET /api/v1/settings` to query runtime settings.
Use the settings POST endpoints to modify those settings.

### 8.6 Successfully Stored Events

```text
GET /api/v1/events?index=0&size=10
```

Returns a page of unique event identifiers successfully stored since the last data reset or application startup.

#### Request Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `index` | Integer | 0 | Zero-based page index |
| `size` | Integer | 10 | Maximum number of items per page |

Pagination rules:

- `index` must be greater than or equal to 0.
- `size` must be between 1 and 1000.
- Invalid parameters return HTTP `400 Bad Request`.
- A page beyond the available results returns an empty collection.

#### Response

```json
{
  "requestId": "b5a62c2e-718e-49fa-88b4-faf8e2ab85f3",
  "index": 0,
  "size": 10,
  "totalCount": 2,
  "responseCount": 2,
  "items": [
    {
      "eventId": "a7f00000-0000-4000-8000-000000000001",
      "datasetId": "550e8400-e29b-41d4-a716-446655440000"
    },
    {
      "eventId": "b8200000-0000-4000-8000-000000000002",
      "datasetId": "550e8400-e29b-41d4-a716-446655440000"
    }
  ]
}
```

| Field | Description |
|---|---|
| `requestId` | Unique REST request UUID |
| `index` | Requested page index |
| `size` | Requested maximum page size |
| `totalCount` | Total unique event identifiers in the registry |
| `responseCount` | Number of items returned in the current response |
| `items` | Unique successfully stored event identifiers |

Events are ordered by their first successful storage.
Duplicate deliveries do not create additional entries or change their ordering.

Tester should retrieve all pages while Ingestor is `STOPPED`, with consumption disabled and no active event.

MVP limitations:

- No persistent event registry.
- No historical lookup after process restart.
- No event payload retrieval.

### 8.7 Application Health

```text
GET /actuator/health
```

Uses Spring Boot Actuator.

Its responsibility is application health, not operational validity certification.

Tester should check this endpoint separately from `/api/v1/state`.

### 8.8 REST Error Responses

REST errors use the shared exception architecture described in Section 9.

Examples of rejected requests include:

- Enabling an already enabled consumer.
- Enabling a disabled consumer while a current event remains active.
- Enabling consumption while invalid.
- Resetting data outside `STOPPED`.
- Modifying validity while consumption is enabled or an event remains active.
- Starting consumption before initialization completes.

Each distinct failure condition must have a distinct exception type.

---

## 9. Errors and Tracing

### 9.1 Error Handling Principles

Ingestor follows these principles:

- Fail fast on unexpected processing errors.
- Never silently discard events.
- Preserve diagnostic information.
- Do not automatically recover from processing failures.
- Use dedicated exception types for distinct failure conditions.
- Keep REST errors consistent with other CommerceETLAV microservices.

### 9.2 Exception Architecture

Ingestor follows the exception architecture established by Generator.

`IngestorException` extends `RuntimeException`.

Each exception contains:

- Human-readable message.
- Error type.
- Unique exception-instance UUID.
- Optional original cause.

`HttpIngestorException` extends `IngestorException` and additionally contains an HTTP status. \
An `ErrorType` interface is implemented by Java enums. \
Each error-type enum value identifies a unique exception factory location in the Java implementation. \
Exception factories construct application exceptions with consistent messages, types, causes, and HTTP statuses. \
Application components should use exception factories instead of constructing application exceptions directly.

### 9.3 Error Categories

The implementation must distinguish at least the following error conditions:

| Category | Example |
|---|---|
| Invalid request body | Missing or malformed required request field |
| Invalid pagination | Invalid page index or page size |
| Invalid event identifier | Missing or malformed `eventId` |
| Invalid dataset identifier | Missing or malformed `datasetId` |
| Kafka key mismatch | Message key differs from event dataset |
| MinIO persistence failure | Object write unsuccessful |
| Kafka offset commit failure | Offset cannot be committed |
| Consumer already enabled | Enable requested when the consumer enablement setting is true |
| Invalid operational state | Enable requested while invalid or while a disabled consumer still has an active event |
| Consumer initialization failure | Consumer cannot be started |
| Invalid validity transition | Certification requested while enabled, during active processing, or from a prohibited state |
| Data reset rejected | Reset requested outside `STOPPED` |

Each distinct failure condition must have its own error type.

Exception class organization may group related conditions, but error types must remain distinguishable.

### 9.4 REST Error Contract

A centralized REST exception handler converts exceptions into consistent responses.

Example:

```json
{
  "requestId": "b5a62c2e-718e-49fa-88b4-faf8e2ab85f3",
  "status": "FAILED",
  "error": {
    "type": "DATA_RESET_INVALID_STATE",
    "instance": "ba8c7817-43e1-4e64-96a5-d82b7d339ed8",
    "message": "Data reset is allowed only when Ingestor is STOPPED."
  }
}
```

Every application REST request receives a unique UUID named `requestId`.

- The request UUID is returned in the `X-Request-Id` response header.
- JSON responses include the same UUID in their `requestId` field.
- Empty responses contain only the response header.
- Error responses include both the request UUID and exception-instance UUID.
- Both identifiers must be available in logs.
- Internal stack traces must not be exposed to REST callers.

Spring Boot Actuator endpoints retain their standard response format.

| HTTP Status | Meaning |
|---|---|
| `200 OK` | Successful operation |
| `400 Bad Request` | Invalid request body or parameters |
| `409 Conflict` | Operation conflicts with the current operational state |
| `500 Internal Server Error` | Unexpected application or infrastructure failure |

### 9.5 Processing Failures

When event processing fails:

1. Record the failed operation.
2. Increment the failed-event counter.
3. Preserve relevant event and infrastructure identifiers.
4. Emit an ERROR log.
5. Set consumer enablement to false.
6. Set validity to false.
7. Clear `currentEventId` and set `hasCurrentEvent` to false.
8. Expose the derived `FAILED` state through the operational state API.

Steps 5–7 form one synchronized update, as defined in Section 6.11.

A processing failure must not automatically restore Ingestor to a valid state. \
If MinIO persistence succeeds but Kafka offset commit fails, the MinIO object remains stored. \
Ingestor must report the failure rather than treating the event as fully processed.

### 9.6 Duplicate Events

Duplicate deliveries are not considered fatal processing errors.

Ingestor:

- Detects duplicates within its in-memory registry.
- Emits a WARN log.
- Overwrites the existing MinIO object.
- Continues processing after successful persistence and offset commit.

Previously registered event identifiers are forgotten after a data reset or process restart.

### 9.7 Structured Logging

Ingestor produces structured diagnostic logs.

Event-processing logs should include relevant identifiers:

- Event UUID.
- Dataset UUID.
- Kafka topic.
- Kafka partition.
- Kafka offset.
- MinIO bucket.
- MinIO object key.
- Processing timestamps.
- Processing outcome.
- Exception type and instance when applicable.

Recommended log levels:

| Level | Usage |
|---|---|
| INFO | Normal lifecycle changes and successful event processing |
| WARN | Duplicate event delivery and recoverable abnormal conditions |
| ERROR | Processing failures, infrastructure failures, and invalidation |

### 9.8 Distributed Tracing

CommerceETLAV will define shared cross-project logging and tracing standards.

Each log record must support:

**Transaction ID**

Identifies an end-to-end operation spanning multiple microservices.

**Trigger ID**

Identifies the immediate cause of an operation within one microservice.

Examples include:

- REST request.
- Kafka event.
- Scheduled job.
- Initialization operation.

Transaction IDs and trigger IDs have different responsibilities. \
The shared standards will be defined separately in the Manager documentation. \
A future dedicated microservice may aggregate logs from multiple services. \
The MVP should retain sufficient identifiers for manual investigation without implementing a full distributed tracing platform.

### 9.9 Manual Recovery

After a processing failure, Ingestor remains `FAILED` until manual certification or successful application restart.

A developer or QA engineer must:

1. Inspect Ingestor logs and operational state.
2. Inspect relevant Kafka and MinIO state.
3. Identify the failure cause.
4. Repair the underlying issue manually.
5. Decide whether the previous test can be repeated.
6. Explicitly restore Ingestor validity through REST API if Ingestor is still in `FAILED`.
7. Prepare the next test through Tester.

The validity API is an acknowledgment of recovery, not the recovery operation itself.

---

## 10. Ingestor Configuration

Ingestor distinguishes between configuration, settings, and state:

- **Configuration:** Static application properties loaded at startup.
- **Settings:** Mutable runtime properties maintained in memory and controlled through REST APIs.
- **State:** Read-only operational information derived from settings and actual processing.

Configuration uses Spring Boot properties and environment variables. \
Configuration values must not be hard-coded in Java. \
Runtime settings include consumer enablement and validity. \
A processing failure automatically disables consumption and sets validity to false. \
Operational state includes the derived lifecycle state, current-event information, statistics, and error details. \
REST APIs may modify settings but cannot directly modify configuration or operational state. \
The data-reset API clears transient test data when its preconditions are satisfied. \

Use `GET /api/v1/settings` to read settings and `GET /api/v1/state` to read operational state. \
MVP does not expose a separate configuration API.

### 10.1 Kafka Configuration

Required configurable properties include:

| Property | MVP Default |
|---|---|
| Kafka bootstrap servers | Environment-specific |
| Kafka topic | `stores.commerce.events` |
| Kafka consumer group | `commerce-etlav-ingestor` |
| Kafka offset auto-commit | Disabled |
| Kafka offset reset policy (`auto.offset.reset`) | `earliest` |
| Kafka consumer concurrency | 1 |

Kafka topic and consumer group must be configured independently. \
The configured Kafka topic must match the topic used by Generator.

### 10.2 MinIO Configuration

Required configurable properties include:

| Property | MVP Default |
|---|---|
| MinIO endpoint | Environment-specific |
| MinIO bucket | `stores.commerce.events` |
| Access key | Environment-specific |
| Secret key | Environment-specific |
| Region | Environment-specific |
| Path-style access | Configurable |

MinIO credentials must not be committed to the repository. \
The configured bucket must exist and be accessible before ingestion begins. \
Ingestor requires permission to write event objects. \
The MVP does not require MinIO object listing or reading for duplicate detection.

### 10.3 REST Configuration

Configuration includes:

- Spring Boot server port.
- Actuator health endpoint exposure.
- Logging levels.
- REST error-handling configuration where required.

### 10.4 Consumer Settings

Ingestor must start with Kafka consumption disabled. \
The consumer must not automatically begin processing when the Spring Boot application starts. \
Only the consumer-enable REST API may start normal consumption. \
The application must validate required configuration before accepting consumer-start requests.

### 10.5 Storage Configuration

The MinIO bucket name is independent of the Kafka topic name.

The object key format is:

```text
{datasetId}/{eventId}.json
```

The JSON envelope contains:

- `event`
- `metadata.ingestedAt`
- `metadata.storedAt`

### 10.6 Test Configuration

Tester, not Ingestor, owns asynchronous validation configuration.

Tester uses Awaitility with configurable Spring Boot properties for:

- Initial polling delay.
- Polling interval.
- Maximum timeout.

Proposed initial defaults:

| Property | Default |
|---|---|
| Initial polling delay | 0 ms |
| Polling interval | 500 ms |
| Maximum timeout | 30 seconds |

These static properties belong to Tester configuration and are documented here only as an integration contract.

### 10.7 Startup Validation

On application startup, Ingestor must validate required local configuration. \
Invalid required configuration should cause initialization failure. \
Successful startup leaves Ingestor in `STOPPED`. \
The consumer-start operation must verify that the required consumer initialization is complete.

---

## 11. Testing and Cleanup

Ingestor is validated through the external `commerce-etlav-tester` microservice.

Tester orchestrates the complete test lifecycle.

### 11.1 Test Service Responsibilities

**Tester**

- Coordinates test preparation and execution.
- Calls CommerceETLAV microservices through REST APIs.
- Modifies Ingestor runtime settings and queries its derived operational state.
- Triggers Generator scenarios.
- Validates event counts, identifiers, and original event content.
- Reports test results.
- Preserves failed-test evidence.

**InfraGate**

Repository:

```text
commerce-etlav-infra-gateway
```

Short name:

```text
InfraGate
```

InfraGate is a test-only helper microservice.

It hides infrastructure-specific APIs behind controlled REST endpoints.

For MVP, it communicates directly with:

- Kafka.
- MinIO.

InfraGate provides infrastructure cleanup, inspection, and event retrieval operations. \
It is not part of the production event-processing pipeline. \
Other production microservices communicate directly with infrastructure.

### 11.2 Test Isolation

MVP supports one test at a time.

Tester must ensure:

- Generator publication is disabled and no publication remains active during cleanup.
- Ingestor is `STOPPED`, with consumer enablement false, validity true, and `hasCurrentEvent` false.
- Ingestor's in-memory event registry, counters, and transient test data are cleared.
- Kafka transient event data is cleared from the configured topic.
- MinIO objects under the selected scenario's dataset prefix are cleared.
- Generator's persistent scenario data and unrelated MinIO datasets are preserved.
- The next test starts from a known clean state.

A successful Ingestor disable response alone does not establish that processing has stopped.

Tester must query the operational state and wait for any active event to complete before resetting data or starting cleanup.

Tester also ensures that no external client changes Kafka or MinIO test data during cleanup or validation.

Ingestor does not independently validate scenario boundaries.

### 11.3 Test Preparation

Tester prepares the pipeline using the following sequence:

1. Check application health and obtain Generator scenario details, including its fixed `datasetId` and expected event count.
2. Disable Generator publication and confirm that publication has stopped.
3. Inspect Ingestor settings and operational state.
4. Disable Ingestor consumption using `POST /api/v1/settings/consumer/enable` with `enable=false`.
5. Poll `GET /api/v1/state` until no event is active.
6. If Ingestor is `FAILED`, require developer/QA investigation and manual recovery before continuing.
7. If recovery was required, restore validity only after recovery is approved. Verify `STOPPED` in all cases.
8. Reset Ingestor's in-memory test data and verify that the event registry is empty.
9. Request InfraGate to reset the Kafka topic and verify that it is empty.
10. Request InfraGate to delete MinIO objects for the selected dataset and verify successful deletion.
11. Verify the pipeline is ready for the selected scenario.
12. Enable Ingestor consumption and confirm the setting is enabled and the state is `RUNNING`.
13. Enable Generator publication.

The preparation is successful only after all preconditions and cleanup operations succeed.
Tester then triggers Generator scenario publication as the execution phase.

Tester must ensure that:

- Generator publication remains disabled until cleanup has completed.
- Ingestor remains valid, disabled, and idle until cleanup has completed.
- No InfraGate preparation is active during infrastructure cleanup.
- The Kafka topic contains no readable events from previous tests.
- The Kafka consumer group is ready to consume all newly published events.
- The selected MinIO dataset prefix is empty.
- Both Ingestor consumption and Generator publication are enabled before scenario publication begins.

If an Ingestor disable request succeeds while an event is active, Tester waits separately for that event to finish.
Tester uses the polling configuration in Section 10.6.
A timeout or unexpected failure prevents reset, cleanup, and execution.

Kafka cleanup does not require offsets to return to zero.
The cleanup mechanism belongs to InfraGate's design.
Tester is responsible for confirming the configured topic and consumer group are ready for the next test.

### 11.4 Test Lifecycle Sequence Diagram

```mermaid
sequenceDiagram
    autonumber

    participant T as Tester
    participant I as Ingestor
    participant G as InfraGate
    participant K as Kafka
    participant M as MinIO
    participant P as Generator

    Note over T,P: Test Preparation

    T->>I: GET /actuator/health
    I-->>T: Application health
    T->>P: GET /api/v1/scenarios/{scenarioId}
    P-->>T: Scenario details and datasetId
    T->>P: GET /api/v1/scenarios/{scenarioId}/events (paged)
    P-->>T: Expected event identifiers
    loop Each expected event
        T->>P: GET /api/v1/scenarios/{scenarioId}/events/{eventId}
        P-->>T: Original event payload
    end

    T->>P: POST /api/v1/settings/publisher/enable (enable=false)
    P-->>T: HTTP 200 OK, publication stopped

    T->>I: GET /api/v1/settings
    I-->>T: Runtime settings
    T->>I: GET /api/v1/state
    I-->>T: Operational state
    T->>I: POST /api/v1/settings/consumer/enable (enable=false)
    I-->>T: HTTP 200 OK, no new events admitted

    loop Awaitility until no active event or timeout
        T->>I: GET /api/v1/state
        I-->>T: State and hasCurrentEvent
    end

    opt Ingestor is FAILED
        Note over T,I: Developer/QA investigates and repairs the failure
        T->>I: POST /api/v1/settings/validity (valid=true)
        I-->>T: HTTP 200 OK after approved recovery
    end

    T->>I: GET /api/v1/state
    I-->>T: STOPPED, valid, disabled and idle
    T->>I: POST /api/v1/data/reset
    I-->>T: HTTP 200 OK
    T->>I: GET /api/v1/data/empty
    I-->>T: empty=true

    T->>G: POST Kafka topic reset
    G->>K: Clear readable topic data
    K-->>G: Cleanup result
    G-->>T: Reset result
    T->>G: GET Kafka topic empty
    G-->>T: Topic is empty

    T->>G: DELETE MinIO dataset
    G->>M: Delete selected dataset objects
    M-->>G: Deletion and empty verification
    G-->>T: isDatasetEmpty=true

    T->>I: POST /api/v1/settings/consumer/enable (enable=true)
    I-->>T: HTTP 200 OK
    T->>I: GET /api/v1/state
    I-->>T: RUNNING, consumerEnabled=true
    T->>P: POST /api/v1/settings/publisher/enable (enable=true)
    P-->>T: HTTP 200 OK

    Note over T,P: Test Execution

    par Synchronous Generator publication
        T->>P: POST /api/v1/scenarios/{scenarioId}/publish
        P->>K: Publish scenario events sequentially
        K-->>P: Kafka acknowledgments
        P-->>T: Publication result
    and Example concurrent Ingestor processing
        opt One event processed during publication
            K->>I: Deliver event
            I->>M: Persist original event and metadata
            M-->>I: Storage confirmation
            I->>K: Commit offset
        end
    end

    Note over I,K: Processing can continue after publication completes
    Note over T,P: Completion and Validation

    T->>P: POST /api/v1/settings/publisher/enable (enable=false)
    P-->>T: HTTP 200 OK, publication stopped

    loop Awaitility until expected unique count, failure, or timeout
        T->>I: GET /api/v1/state
        I-->>T: Counts and operational state
    end

    T->>I: POST /api/v1/settings/consumer/enable (enable=false)
    I-->>T: HTTP 200 OK
    loop Awaitility until STOPPED, FAILED, or timeout
        T->>I: GET /api/v1/state
        I-->>T: State, current event and final counters
    end

    Note over T,M: Validate STOPPED and expected counters before preparing stable data

    T->>G: POST Kafka topic prepare
    G-->>T: HTTP 202 Accepted
    loop Awaitility until READY, FAILED, or timeout
        T->>G: GET Kafka preparation status
        G-->>T: Preparation status
    end

    T->>G: POST MinIO dataset prepare
    G-->>T: HTTP 202 Accepted
    loop Awaitility until READY, FAILED, or timeout
        T->>G: GET MinIO preparation status
        G-->>T: Preparation status
    end

    T->>I: GET /api/v1/events (paged)
    I-->>T: Stored event identifiers
    T->>G: GET Kafka and MinIO event summaries (paged)
    G-->>T: Event IDs and counts

    Note over T: Compare counts and identifiers across all four sources

    T->>G: GET Kafka and MinIO details by eventId (paged)
    G-->>T: Original payloads and adapter metadata

    Note over T: Compare original Generator, Kafka and MinIO payloads
    Note over T: Report success only after all validation and teardown checks pass
    Note over T,M: Preserve test data for inspection
```

The diagram illustrates the successful first MVP event-flow test.
The InfraGate operation names refer to the contracts in Section 11.10.
The publication response does not wait for Ingestor to finish processing all events.

Any failed precondition, processing failure, preparation failure, validation error, or timeout interrupts the successful workflow.
Tester follows the failed-test and teardown procedure in Section 11.9 instead of continuing to later stages.
Manual recovery requires developer/QA approval and must not certify a failed test as successful.

### 11.5 Completion Checks

Tester validates the pipeline in six logical stages.

**Stage 1 — Expected Events**

Obtain the selected scenario from Generator before execution, including its fixed dataset UUID and expected event count.
Retrieve expected event identifiers using the Generator event-list API with standard pagination.
Retrieve each original event using `GET /api/v1/scenarios/{scenarioId}/events/{eventId}`.

**Stage 2 — Publication Completion**

Verify Generator successfully published the expected number of events.

MVP publication is synchronous, so Tester must inspect the publication result before declaring publication complete.
Tester disables Generator publication after the publication request finishes, preventing new writes to Kafka.
Future asynchronous publication may require a separate completion query.

**Stage 3 — Ingestor Completion**

While consumption is enabled, use `GET /api/v1/state` to wait until:

```text
uniqueEventCount == expectedEventCount
```

Tester must fail this stage if Ingestor enters `FAILED`, becomes invalid, reports a failed event, or exceeds the expected unique count.

The expected unique count alone does not prove that the final event's offset was committed.
After the expected count is reached, Tester disables consumption and polls the state separately.

Before continuing, Tester must confirm from one state response:

- `state == STOPPED`
- `consumerEnabled == false`
- `valid == true`
- `hasCurrentEvent == false`
- `currentEventId == null`
- `uniqueEventCount == expectedEventCount`
- `failedEventCount == 0`

Tester also records the consumed and stored event counts for validation and diagnostics.

A processing failure during completion or a polling timeout fails the test.
A successful disable response is not proof of successful processing.

**Stage 4 — Infrastructure Preparation**

Generator publication and Ingestor processing must both remain stopped before any InfraGate preparation begins.

Prepare Kafka and MinIO in separate asynchronous preparation operations.
Each accepted prepare call returns HTTP `202 Accepted` with no response body.
Tester polls the corresponding preparation status until `READY`, `FAILED`, or timeout.

Only one Kafka or MinIO preparation may run at a time in MVP.
Tester prepares Kafka first, then MinIO after Kafka preparation reaches `READY`.

A preparation failure, timeout, or detected change to the prepared data fails the test.
Tester must preserve stable Kafka and MinIO data until all validation is complete.

**Stage 5 — Counts and Event Identifiers**

Retrieve all event identifier pages from Generator, Ingestor, Kafka, and MinIO.

Compare the expected event count with the Ingestor unique count and the Kafka and MinIO summary counts.
The first clean test expects one Kafka record and one MinIO object for each original event.

Compare the complete identifier collections to detect missing, unexpected, and duplicate Kafka records.
Equal counts alone do not demonstrate equality of event identifiers.

The MinIO validation scope is the selected dataset, not the whole bucket.
The Kafka validation scope is the configured topic, which contains only the test dataset in MVP.

Duplicate Kafka deliveries remain supported by Ingestor and are not processing failures solely because of duplication.
An unexpected duplicate Kafka record fails the first clean test and is reported separately from ingestion errors.
Redelivery of the same Kafka record is not, by itself, a duplicate Kafka record.

**Stage 6 — Event Comparison**

Obtain all matching event details from Kafka and MinIO using the InfraGate detail APIs with standard pagination.
For each expected event, validate the event and dataset UUIDs against Generator.

Compare the complete original Generator event with the original payload returned by both InfraGate adapters.
The InfraGate `payload` field contains the original event; adapter-specific technical metadata is separate.

Ingestor is not used to retrieve complete original event content.
Any missing event, unexpected event, payload mismatch, or unexplained count mismatch fails validation.

### 11.6 Asynchronous Validation

Tester uses Awaitility for polling-based completion checks.

The mechanism must:

- Evaluate a condition repeatedly.
- Wait a configurable interval between checks.
- Finish immediately when the condition succeeds.
- Fail when the configured timeout expires.
- Stop early when a fatal operational failure is detected.
- Report useful diagnostics on timeout or failure.

Tester applies this mechanism when waiting for:

- Ingestor to reach the expected unique event count.
- An already admitted event to finish after consumer disablement.
- Kafka and MinIO preparation to reach `READY`.

A temporarily incomplete event count or `BUILDING` preparation is a pending condition, not a failure.
During successful validation, `FAILED` Ingestor state or `FAILED` preparation must end the wait immediately.

During preparation or failure teardown, a quiescent `FAILED` Ingestor must not be mistaken for a valid `STOPPED` service.
No new test starts without valid, stopped Ingestor state.

The polling mechanism is shared across Tester validation stages. \
Configuration values are defined through Tester Spring Boot properties. \
Unexpected exceptions must not be silently ignored.

The consumer-disable REST call itself does not use Awaitility or wait for active processing to finish.
The timeout belongs to Tester's independent completion check, not to the disable API.

### 11.7 Event Comparison

Tester uses four independent sources:

| Source | Data |
|---|---|
| Generator | Original expected event identifiers and payloads |
| Ingestor | Successfully stored event identifiers and ingestion statistics |
| Kafka through InfraGate | Published event identifiers, original payloads, and Kafka metadata |
| MinIO through InfraGate | Persisted event identifiers, original payloads, and MinIO metadata |

Tester retrieves complete paginated collections using the standard `index` and `size` request parameters.
Use `totalCount` for the total number of matches and `responseCount` for the current page length.
All pages must belong to stable data.

For the initial scenario, Tester compares the expected identifier set against the Ingestor and MinIO identifier sets.
Kafka summary results preserve duplicates, so Tester also compares the Kafka identifier multiplicities and total record count.

Ingestor exposes stored identifier pairs.
Each pair must contain the expected event UUID and the selected dataset UUID.
InfraGate summaries expose event UUIDs, and detail responses expose both event and dataset UUIDs.
Tester validates the dataset using scenario scope and detail responses.

Original content comparison uses the complete Generator event and the normalized InfraGate `payload` field:

```text
Generator original event == Kafka.payload == MinIO.payload
```

Compare JSON values without requiring an identical whitespace or property order.
The MinIO adapter obtains the original payload from the Ingestor storage envelope's `event` object.
The comparison excludes adapter-specific technical metadata from original-payload equality.

### 11.8 Test Completion

After successful validation, Tester confirms that:

1. Generator publication is disabled and no publication remains active.
2. Ingestor is `STOPPED`, with consumer enablement false, validity true, and no active event.
3. No InfraGate preparation remains active.
4. All expected count, identifier, and original-payload checks have passed.
5. Test data remains available for inspection.

Generator and Ingestor must already be stopped before infrastructure preparation and event comparison.
Tester performs final teardown checks before reporting success.
A failure or timeout during teardown prevents a successful test result.

The in-memory test data, Kafka records, and MinIO objects are not automatically cleared at test completion. \
The next test performs cleanup during its preparation phase.

### 11.9 Failed Tests

When a test fails, Tester records the failed stage and performs best-effort teardown:

1. Disable Generator publication, preventing new publications and ending any active publication according to its API.
2. Disable Ingestor consumption without interrupting the current event.
3. Poll Ingestor until no event is active, or until the configured timeout expires.
4. Record the final available settings, operational state, counters, and error diagnostics.
5. Record any teardown or preparation failure and report the failed test.

A stopped or failed Ingestor may have completed its final event after the disable response.
A timeout or unsuccessful disable means Tester cannot guarantee that data is stable.
Tester must not begin cleanup or another test until the problem is resolved.

An active InfraGate preparation must finish before any subsequent cleanup or preparation starts.
Tester must not initiate further validation or cleanup after a fatal failure.

Preserve available evidence:

- Kafka records.
- MinIO objects.
- Ingestor counters, event identifiers, and logs.
- Generator publication results and relevant InfraGate preparation results.

A developer or QA engineer must investigate the failure before another test begins. \
If Ingestor remains in `FAILED`, manual recovery and explicit validity certification are required. \
No automatic cleanup or validity restoration is performed during failed-test teardown.

### 11.10 InfraGate Contracts

InfraGate provides test-only infrastructure operations.
The Kafka and MinIO adapter documents own the exact infrastructure API contracts.

For the initial test, Tester uses the following base paths:

| Adapter | Base path |
|---|---|
| Kafka | `/infragate/api/v1/kafka` |
| MinIO | `/infragate/api/v1/minio` |

Paths in the table below are relative to the corresponding base path.

| Adapter | Method | Path | Purpose |
|---|---|---|---|
| Kafka | POST | `/topics/{topic}/reset` | Delete readable topic records and invalidate its index |
| Kafka | GET | `/topics/{topic}/empty` | Verify that the topic is empty |
| Kafka | POST | `/topics/{topic}/prepare` | Start asynchronous preparation |
| Kafka | GET | `/topics/{topic}/status` | Read preparation status |
| Kafka | GET | `/topics/{topic}/events/summary/all` | Page event UUIDs |
| Kafka | GET | `/topics/{topic}/events/details/eventid/{eventId}` | Page matching event details by UUID |
| MinIO | DELETE | `/buckets/{bucket}/datasets/{datasetId}` | Delete the selected dataset and verify emptiness |
| MinIO | POST | `/buckets/{bucket}/datasets/{datasetId}/prepare` | Start asynchronous preparation |
| MinIO | GET | `/buckets/{bucket}/datasets/{datasetId}/status` | Read preparation status |
| MinIO | GET | `/buckets/{bucket}/datasets/{datasetId}/events/summary/all` | Page event UUIDs |
| MinIO | GET | `/buckets/{bucket}/datasets/{datasetId}/events/details/eventid/{eventId}` | Page matching event details by UUID |

The summary and detail endpoints require prepared data in `READY` status.
Tester uses standard pagination for both endpoint types.
A prepare request returns HTTP `202 Accepted` and does not wait for preparation to complete.
Only one preparation may execute at a time across both adapters.

Tester guarantees stable data before preparation and throughout event retrieval.
InfraGate detects data changes that it can observe; its preparation status is not a substitute for this guarantee.

The InfraGate README and adapter documents define all response DTOs and infrastructure-specific details:
[InfraGate README](https://github.com/orbartal/commerce-etlav-infra-gateway/blob/main/README.md).

The Tester README owns the complete first-test workflow.
Ingestor must not depend on InfraGate for normal event processing.

---

## 12. Development and Deployment

### 12.1 Development Principles

The implementation should:

- Remain small enough for a single developer.
- Keep responsibilities clearly separated.
- Follow standard Spring Boot conventions.
- Use configuration rather than hard-coded infrastructure values.
- Keep Kafka consumption sequential in MVP.
- Keep MinIO access behind a small abstraction.
- Keep operational state and counters in memory.
- Expose useful REST APIs for testing.
- Produce actionable errors and logs.
- Avoid implementing future scalability features prematurely.

### 12.2 Local Development

The initial implementation should support local execution before full Docker Compose integration.

Required infrastructure:

- Apache Kafka.
- MinIO.

Generator and Tester are required for end-to-end testing but not for isolated Ingestor startup. \
The Spring Boot application starts in `STOPPED`. \
A developer must explicitly enable Kafka consumption through REST API.

### 12.3 Docker Compose

The initial event-processing test environment includes:

- Generator.
- PostgreSQL.
- Kafka.
- Ingestor.
- MinIO.
- Tester.
- InfraGate.

PostgreSQL belongs to Generator. \
Ingestor does not require PostgreSQL or any other additional database. \
Docker Compose supplies service networking, runtime configuration, and infrastructure dependencies.

### 12.4 Startup Behavior

On startup, Ingestor:

1. Loads Spring Boot configuration.
2. Validates required configuration.
3. Initializes its REST API and application components.
4. Initializes the Kafka consumer without enabling consumption.
5. Initializes in-memory counters and event registry.
6. Initializes consumer enablement to false and validity to true.
7. Initializes `hasCurrentEvent` to false and `currentEventId` to null.
8. Exposes the derived operational state `STOPPED`.

The application does not automatically consume Kafka events after startup.

### 12.5 Shutdown and Restart

MVP does not support recovery of transient operational state after process restart.

A restart clears:

- In-memory event identifiers.
- Event counters.
- Last-event timestamps.
- Transient error details.
- Previous runtime settings.
- Previous current-event information.

Persisted MinIO objects, Kafka records, and committed Kafka offsets are preserved across Ingestor restarts. \
After successful initialization, consumer enablement is false and validity is true. \
`hasCurrentEvent` is false and `currentEventId` is null. \
The derived operational state is `STOPPED`. \
Restarting Ingestor is not an automatic recovery mechanism. \
A restart during a test invalidates that test execution. \
A developer/QA engineer must investigate any previous failure before another test begins. \
Tester must perform the complete test preparation lifecycle before starting a new test.

### 12.6 Implementation Testing

Implementation should include tests for:

- Valid event persistence.
- Original event payload preservation.
- MinIO envelope structure.
- Deterministic object keys.
- Kafka offset commit ordering.
- Duplicate event handling.
- Event counter correctness.
- All five valid operational state combinations and invalid state transitions.
- Consumer enablement and disablement, including RUNNING while enabled and idle.
- Current-event tracking before and after identifier validation.
- Null current-event identifier during malformed-event processing.
- Immediate successful disablement while an event remains active.
- Prevention of new event admission after disablement.
- Completion and offset commit of the active event after disablement.
- Idempotent repeated and concurrent disable requests.
- Successful completion of the active event leading to STOPPED when disabled.
- Failed completion of the active event leading to FAILED and cleared current-event information.
- Consistent state snapshots during concurrent event processing and settings changes.
- Rejection of re-enablement, reset, and manual validity changes while an event remains active.
- Data reset preconditions and preservation of settings and external infrastructure data.
- Manual validity certification.
- REST error responses.
- Fail-fast processing behavior.
- Ingestor startup and restart in `STOPPED` with disabled consumption and no active event.

The end-to-end Tester workflow provides integration validation across Generator, Kafka, Ingestor, MinIO, and InfraGate.

Tester integration tests should also verify:

- Cleanup and infrastructure preparation wait for Ingestor to finish its active event.
- A successful disable response does not imply completion of processing.
- Polling timeouts and processing failures fail the test without triggering unsafe cleanup.
- Kafka and MinIO preparations are executed sequentially after publication and ingestion stop.
- Successful and failed test teardown preserve test data and diagnostics.

---

## 13. Future Extensions and References

### 13.1 Future Extensions

Possible future capabilities include:

- Multiple Kafka topics.
- Multiple Kafka partitions and parallel consumers.
- Higher-throughput event ingestion.
- Persistent event identifier tracking.
- Persistent operational state and counters.
- Multiple concurrent datasets and tests.
- Test UUID-aware operational state.
- Dataset-specific reset and inspection.
- Automatic retry and recovery mechanisms.
- Dead-letter queues.
- Consumer restart and recovery without full test reset.
- Advanced lifecycle states.
- Additional consumer-control APIs.
- Stronger duplicate detection and idempotency.
- Richer ingestion metadata.
- Distributed tracing and centralized log aggregation.
- Authentication and authorization.
- Production monitoring and alerting.
- More sophisticated Kafka offset and delivery guarantees.

These are future design directions, not MVP implementation requirements.

### 13.2 Related Documents

- [CommerceETLAV Main README](https://github.com/orbartal/commerce-etlav-manager/blob/main/README.md)
- [CommerceETLAV Architecture](https://github.com/orbartal/commerce-etlav-manager/blob/main/docs/architecture.md)
- [CommerceETLAV Business Model](https://github.com/orbartal/commerce-etlav-manager/blob/main/docs/business.md)
- [CommerceETLAV Event Model](https://github.com/orbartal/commerce-etlav-manager/blob/main/docs/events.md)
- [CommerceETLAV Generator README](https://github.com/orbartal/commerce-etlav-generator/blob/main/README.md)

### 13.3 Related Microservices

| Microservice | Repository | Responsibility |
|---|---|---|
| Manager | [commerce-etlav-manager](https://github.com/orbartal/commerce-etlav-manager) | Project architecture and coordination |
| Generator | [commerce-etlav-generator](https://github.com/orbartal/commerce-etlav-generator) | Scenario generation and Kafka publication |
| Ingestor | [commerce-etlav-ingestor](https://github.com/orbartal/commerce-etlav-ingestor) | Kafka consumption and MinIO persistence |
| Tester | `commerce-etlav-tester` | End-to-end test orchestration |
| InfraGate | `commerce-etlav-infra-gateway` | Test-only infrastructure access |

### 13.4 Documentation Precedence

CommerceETLAV documentation evolves incrementally as the initial end-to-end pipeline is implemented.

When older documentation conflicts with newer approved design decisions, the newer decisions take precedence.

In particular:

- The former Cleaner service is now named **InfraGate**.
- InfraGate is test-only and provides REST access to infrastructure.
- Tester does not communicate directly with Kafka or MinIO.
- Ingestor uses the operational state model and nine REST endpoints specified in this README.

Older repository documentation may still contain superseded terminology until the first end-to-end demonstration is complete and the documentation is reconciled.