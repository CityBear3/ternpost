# [Design Doc] Ternpost Local Notification Prototype

> Date: 2026-07-31
> Status: Approved for prototype implementation
> Canonical: This is the canonical English Design Doc. The [Japanese document](./local-prototype.ja.md) is a reference translation. If the two documents conflict, this English document controls.
> Related: [Ternpost Notification System Behavioral Specification](../requirements/notification-system.md)

## Context and scope

This document defines a local-only prototype for validating the design of a self-hosted open-source notification platform. Its intended readers are adopters integrating the software into existing systems and contributors extending the notification platform.

The prototype runs as an independent service and limits its public boundary with existing systems to gRPC. The RabbitMQ, ScyllaDB, PostgreSQL, and Redis topology and internal events are not public APIs. This keeps adopters decoupled from specific brokers and storage systems and allows adapters to be replaced in the future.

In this document, "effectively once" does not mean that the platform alone guarantees strict exactly-once behavior. It is a conditional guarantee that observed side effects converge to one when a stable `delivery_id` is passed to the destination and the destination also processes that ID idempotently.

### Goals

- Demonstrate locally a vertical slice for the Webhook channel, from gRPC acceptance through real HTTP delivery, status queries, retries, and final-failure notification.
- Use the ScyllaDB Event Store as the System of Record (SoR) and show that delivery can resume after failures by combining CDC, RabbitMQ, and a Reconciler.
- Return the original acceptance result for the same idempotency key and the same payload, and do not deliver when the same key is used with a different payload.
- Separate broker redelivery from business-level retries.
- Make Recipient, Contact, Preference, Template, and Notification Status manageable or queryable through the public gRPC API.
- Place channels, queues, authentication, and failure notification behind Port/Adapter boundaries and demonstrate future replacement points.
- Preserve payload and destination consistency across retries while also deleting PII after delivery reaches a terminal state.

### Non-goals

- Actual delivery for Push, Email, SMS, or Slack. Only type and Port extension points are reserved.
- Adapter implementations for Kafka, Cloud Pub/Sub, SQS, Cloud Tasks, or similar systems.
- Demonstrating cloud deployment, multi-AZ operation, high availability, or disaster recovery.
- Proving 100 million notifications per day, a peak of 30,000 notifications per second, or 99.9% availability. Local load testing is limited to observing bottlenecks.
- Multi-tenancy, user accounts, administrator RBAC, SSO, or an administration UI.
- A REST Gateway, official client SDKs, batch sending, or gRPC result streaming.
- Application-level payload encryption. Only a boundary that permits adding an encryption adapter is provided.
- An exactly-once guarantee when the destination does not interpret an idempotency key.

## Overview

### Key decisions

| Area | Decision |
|---|---|
| Delivery model | Independent service used by existing systems through gRPC |
| Runtime environment | Local-only topology using Docker Compose |
| Implementation boundary | Define the Core Domain and Ports in Rust and isolate external technologies in Adapters |
| System of record | Immutable event sequence in ScyllaDB |
| Low-latency propagation | ScyllaDB CDC; correctness does not depend on CDC retention |
| Delivery queue | RabbitMQ durable queues, persistent messages, publisher confirms, and manual ACKs |
| Retries | Application Retry Scheduler; RabbitMQ TTL/DLX loops are not used for business retries |
| Idempotency | Redis 24-hour guard, Event Store inspection, Worker `attempt_id`, and destination `delivery_id` |
| Recipient identity | The platform issues `recipient_id` and maps `(client_id, external_recipient_id)` |
| Authentication | One logical tenant with multiple `client_id` values; static API keys locally |
| Delivery content | The initial Worker processing fixes `DeliveryPrepared`; retries use the same snapshot |
| Result notification | Internal Result Event Bus branches to the state Projection and Operator Webhook |

### System context

```mermaid
C4Context
    title Ternpost - System Context

    System_Ext(client, "Existing Systems", "client_id A / B / ...")
    System(notify, "Ternpost", "Self-hosted OSS notification service")
    System_Ext(receiver, "Webhook Receiver", "Processes delivered notifications")
    System_Ext(operator, "Operator Webhook", "Receives final-failure notifications")
    System_Ext(providers, "Future Providers", "Future channel delivery destinations")

    Rel(client, notify, "Uses", "gRPC")
    Rel(notify, receiver, "Delivers", "HTTPS")
    Rel(notify, operator, "Reports final failures", "HTTPS")
    Rel(notify, providers, "Supports through future adapters")

    UpdateLayoutConfig($c4ShapeInRow="3", $c4BoundaryInRow="1")
```

The Operator Webhook is an Adapter that reports final failures to an operations console or similar endpoint. The design does not require an adopter's API server to read RabbitMQ directly to inspect the outcome of a distributed transaction. Ordinary clients query the Projection through `GetNotificationStatus`.

### Local deployment topology

Processes are started by role from one Rust codebase and container image. Roles are separated to enable independent scaling and fault isolation; this does not mean splitting the prototype into separate repositories or binaries.

```mermaid
flowchart TB
    client["Client"]
    receiver["Local Webhook Receiver"]
    operator["Local Operator Webhook Receiver"]

    subgraph notify["Ternpost - Docker Compose"]
        direction TB

        subgraph ingress["Ingress and configuration"]
            direction LR
            api["API"]
            redis[("Redis<br/>Idempotency")]
            postgres[("PostgreSQL<br/>Recipient / configuration")]
        end

        scylla[("ScyllaDB<br/>Events / payloads")]

        subgraph propagation["Event propagation and scheduling"]
            direction LR
            cdc["CDC Dispatcher"]
            reconciler["Reconciler"]
            retry["Retry Scheduler"]
            resultDispatcher["Result Event Dispatcher"]
        end

        subgraph queues["RabbitMQ logical queues"]
            direction LR
            dispatchQueue["Dispatch Queue"]
            statusQueue["Status Queue"]
            resultExchange["Result Exchange"]
        end

        subgraph consumers["Delivery and result consumers"]
            direction LR
            worker["Webhook Worker"]
            statusProjector["Status Projector"]
            failureNotifier["Failure Notifier"]
        end
    end

    client -->|gRPC| api
    api --> redis
    api --> postgres
    api -->|Append accepted event| scylla

    scylla -->|CDC| cdc
    reconciler -. Repair scan .-> scylla
    scylla -->|Due retries| retry
    scylla -->|CDC + reconciliation| resultDispatcher

    cdc --> dispatchQueue
    reconciler --> dispatchQueue
    retry --> dispatchQueue
    dispatchQueue --> worker

    resultDispatcher --> statusQueue
    resultDispatcher --> resultExchange
    statusQueue --> statusProjector
    resultExchange --> failureNotifier

    worker -. Resolve configuration .-> postgres
    worker -->|Append delivery events| scylla
    worker -->|HTTP| receiver
    failureNotifier -->|HTTP| operator
```

The local topology includes the API, CDC Dispatcher, Webhook Worker, Retry Scheduler, Reconciler, Result Event Dispatcher, Status Projector, Failure Notifier, test Webhook Receiver, test Operator Webhook Receiver, PostgreSQL, Redis, ScyllaDB, and RabbitMQ.

## Detailed design

### Component responsibilities

| Component | Responsibility | Must not own |
|---|---|---|
| API | Authentication, input validation, idempotency reservation, and persistence of `NotificationAccepted` | Direct delivery to RabbitMQ or external HTTP sending |
| CDC Dispatcher | Propagate new events to RabbitMQ with low latency and advance checkpoints after confirms | Event system of record or business retry timing |
| Reconciler | Scan the Event Store to re-enqueue CDC gaps or unpropagated events and clean up orphaned Payloads without an acceptance Event | Low-latency path for normal delivery |
| Webhook Worker | Determine delivery eligibility, prepare Payload, make external attempts, and append result events | Retry waiting or public state Projection |
| Retry Scheduler | Enqueue due logical retries with a new `attempt_id` | HTTP delivery or RabbitMQ redelivery control |
| Result Event Dispatcher | Publish state changes to the Status Queue and terminal results to the internal Result Exchange | Public API or system of record for state |
| Status Projector | Apply Result Events idempotently by `event_id` and update query state | Notification delivery |
| Failure Notifier | Notify the Operator Webhook of `FAILED_FINAL` | Recursively reporting its own failure |

### Port and adapter boundaries

The Core Domain depends only on the following Ports. RabbitMQ, ScyllaDB, PostgreSQL, Redis, and the HTTP client remain on the Adapter side.

| Port | Principal operations | Local adapter |
|---|---|---|
| `EventStorePort` | append, load stream, scan undispatched | ScyllaDB |
| `DeliveryPayloadStorePort` | put snapshot, get snapshot, expire after terminal, scan orphan candidates | ScyllaDB |
| `DispatchQueuePort` | publish with confirm, receive, ack, reject to DLQ | RabbitMQ |
| `RetrySchedulePort` | schedule, find due, mark enqueued | ScyllaDB projection |
| `RecipientRepositoryPort` | recipient/contact/preference/template CRUD and resolve | PostgreSQL |
| `IdempotencyGuardPort` | reserve, read, commit, recover | Redis |
| `ChannelDeliveryPort` | deliver prepared payload | HTTP Webhook adapter |
| `ResultSinkPort` | publish operational result | Operator Webhook adapter |
| `ClientAuthenticatorPort` | credential to authenticated principal/scopes | static API-key config |
| `ClockPort` | now | system clock / deterministic test clock |
| `PayloadCipherPort` | seal, open | pass-through local adapter; production adapter deferred |

#### Dispatch queue contract

```text
publish(attempt_id, delivery_id, work_ref) -> publisher confirmation
receive() -> message
ack(message)
reject_to_dlq(message, reason)
extend_lease(message)   // no-op or heartbeat-capable adapter
```

The queue is at least once. Worker processing is made idempotent with `attempt_id` under the assumption that the same message may be redelivered. Work must not be recorded as enqueued before a publisher confirm is received.

Only messages whose schema cannot be decoded, unsupported versions, and unrecoverable internal invariant violations are poison messages sent to the DLQ. Business outcomes such as HTTP 4xx/5xx are not sent to the DLQ; they are handled by the Delivery state and Application Retry Scheduler.

### Command data flow

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant API as API / Auth Interceptor
    participant Redis as Redis Idempotency Guard
    participant Payload as Scylla Payload Store
    participant Events as Scylla Event Store
    participant CDC as CDC Dispatcher
    participant Reconciler
    participant Queue as RabbitMQ Dispatch Queue
    participant Worker as Webhook Worker
    participant Config as PostgreSQL
    participant Receiver as Webhook Receiver

    Client->>API: SendNotification(idempotency_key, recipient_id, category, template, channels)
    API->>Redis: Reserve key with request fingerprint
    alt Same key and same payload
        Redis-->>API: Return prior outcome
        API-->>Client: Return prior response
    else Same key and different payload
        Redis-->>API: Fingerprint conflict
        API-->>Client: FAILED_PRECONDITION / IDEMPOTENCY_KEY_REUSED
    else New key
        Redis-->>API: Reservation acquired
        API->>Payload: Store intent variables
        Payload-->>API: intent_payload_ref
        API->>Events: Append NotificationAccepted
        Events-->>API: Durable acceptance
        API->>Redis: Commit notification_id and accepted outcome
        Redis-->>API: Commit completed
        API-->>Client: Notification accepted
        alt Low-latency CDC path
            Events-->>CDC: New accepted event
            CDC->>Queue: Publish dispatch work
            Queue-->>CDC: Publisher confirm
        else CDC gap recovery
            Reconciler->>Events: Scan for unpropagated accepted events
            Events-->>Reconciler: Missing work
            Reconciler->>Queue: Republish dispatch work
            Queue-->>Reconciler: Publisher confirm
        end
        Queue->>Worker: Deliver dispatch work
        Worker->>Config: Resolve recipient, contact, preference, and template
        Config-->>Worker: Current configuration
        Worker->>Events: Append DeliveryPrepared
        Worker->>Receiver: Deliver immutable prepared payload
    end
```

The API returns success once the Intent Payload and the `NotificationAccepted` event referring to it have been persisted. Completion of the RabbitMQ enqueue is not a condition for a successful response. The CDC Dispatcher or Reconciler propagates accepted events to the queue asynchronously.

### Recipient and configuration model

```mermaid
erDiagram
    AUTHENTICATED_CLIENT ||--o{ RECIPIENT : owns
    AUTHENTICATED_CLIENT ||--o{ TEMPLATE : owns
    RECIPIENT ||--o{ CONTACT : has
    RECIPIENT ||--o{ PREFERENCE : defines
    TEMPLATE ||--|{ TEMPLATE_VERSION : versions

    AUTHENTICATED_CLIENT {
        string client_id PK
    }
    RECIPIENT {
        string recipient_id PK
        string client_id FK
        string external_recipient_id
        string etag
        string roles
        timestamp deleted_at
    }
    CONTACT {
        string contact_id PK
        string recipient_id FK
        string channel
        string endpoint
        int version
        string etag
        timestamp revoked_at
    }
    PREFERENCE {
        string recipient_id FK
        string category
        string channel
        boolean allowed
        string etag
    }
    TEMPLATE {
        string template_id PK
        int current_version
        string etag
    }
    TEMPLATE_VERSION {
        string template_id FK
        int version
        string body
        string variable_schema
        timestamp created_at
    }
```

- `recipient_id` is an opaque ID generated by the platform; adopters must not depend on its format or ordering.
- `(client_id, external_recipient_id)` has a uniqueness constraint. Repeating `UpsertRecipient` returns the same `recipient_id`.
- In the prototype, one active Contact per channel is allowed for each Recipient.
- Deleting a Recipient erases PII while retaining a keyed HMAC of the internal and external IDs as a tombstone. A deleted external ID is not reassigned to another person.
- Updating a Template creates a new version without changing existing versions.
- Mutable Resources use `etag` and `update_mask` to prevent lost updates.

### Preparation and immutable retry payload

At API acceptance, a Notification Intent records an `intent_payload_ref` that points to the Recipient reference, category, Template reference, target channels, mandatory-notification flag, and variables. The template variables themselves are stored in the Payload Store first rather than embedded in the Event. If appending the Event fails, a scavenger can delete the orphaned Payload using its acceptance time and whether an Event refers to it. During a Worker's initial processing, it resolves the latest Contact, Preference, and Template.

Before external sending, the Worker persists the destination, rendered body, headers, Template/Contact versions, and Payload fingerprint as `DeliveryPrepared`. Retries reuse this snapshot and do not switch the body or destination even if the Template or Contact is updated.

Immediately before every external attempt, only the latest opt-out and Contact revocation status are rechecked. If a normal notification has been opted out of or the Contact has been revoked, the Delivery transitions to `SUPPRESSED`. Only a client with the `notifications.send.mandatory` scope can set `mandatory=true`, which overrides an opt-out.

```mermaid
flowchart TD
    accepted["NotificationAccepted"] --> resolve["Resolve current configuration"]
    resolve --> allowed{"Delivery allowed?"}
    allowed -- No --> suppressed["SUPPRESSED"]
    allowed -- Yes --> prepared["Persist DeliveryPrepared<br/>before external call"]
    prepared --> deliver["Deliver prepared payload"]
    deliver -- Retryable failure --> retry["RETRY_SCHEDULED"]
    retry --> recheck["Recheck eligibility only"]
    recheck --> eligible{"Still eligible?"}
    eligible -- No --> suppressed
    eligible -- Yes --> same["Reuse the same prepared payload"]
    same --> deliver
```

### Event model and state machine

The principal events are as follows.

| Event | Meaning |
|---|---|
| `NotificationAccepted` | The API durably stored the notification Intent |
| `DeliveryPrepared` | The content for one channel delivery was fixed as an immutable snapshot |
| `DeliveryQueued` | A logical attempt was confirmed by the queue |
| `DeliveryAttemptStarted` | A Worker started a logical attempt |
| `DeliveryRetryScheduled` | The retry reason and `not_before` were recorded in the system of record |
| `DeliveryRetryEnqueued` | The Scheduler recorded the next attempt after its confirm |
| `DeliverySucceeded` | The Adapter observed success |
| `DeliveryFailedFinal` | A non-retryable error occurred or the maximum attempt count was reached |
| `DeliverySuppressed` | No external send occurred because of an opt-out, Contact revocation, or similar condition |

Each Notification has an independent Delivery for each channel. The prototype actually creates only Webhook Deliveries, but the state model is shared by other channels.

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> QUEUED: dispatch confirmed
    QUEUED --> PROCESSING: worker starts
    PROCESSING --> SUCCEEDED: delivery succeeds
    PROCESSING --> RETRY_SCHEDULED: retryable failure
    PROCESSING --> FAILED_FINAL: non-retryable or retry limit reached
    RETRY_SCHEDULED --> QUEUED: due and publish confirmed

    PENDING --> SUPPRESSED: policy or contact rejection
    QUEUED --> SUPPRESSED: policy or contact rejection
    PROCESSING --> SUPPRESSED: policy or contact rejection before send
    RETRY_SCHEDULED --> SUPPRESSED: policy or contact rejection

    SUCCEEDED --> [*]
    FAILED_FINAL --> [*]
    SUPPRESSED --> [*]
```

`SUCCEEDED` means that the Channel Adapter determined the delivery succeeded. For a Webhook, this means HTTP 2xx, but does not guarantee completion of subsequent business processing after receipt. Provider-specific delivery information is kept separately as `provider_status` rather than mixed into the common state.

The terminal states are `SUCCEEDED`, `FAILED_FINAL`, and `SUPPRESSED`. No transition occurs from a terminal state to another state.

### Identifier invariants

| Identifier | Stability and purpose |
|---|---|
| `notification_id` | Identifies one accepted notification |
| `delivery_id` | Identifies a channel delivery within a Notification and remains unchanged across all logical retries |
| `attempt_id` | Identifies one external-send attempt; derived stably from `delivery_id + attempt_no` and differs for each business retry |
| `event_id` | Used to deduplicate Event consumers |
| `failure_notification_id` | Remains unchanged across all retries of an Operator Webhook notification |

Transport redelivery caused by a lost RabbitMQ connection or similar failure retains the same `attempt_id` and does not consume the logical retry count.

### Idempotency

The API scopes idempotency by authenticated `client_id`, RPC method, and `idempotency_key`. It normalizes the request semantically and creates a SHA-256 fingerprint using versioned canonicalization rules. Map ordering and differences in Protobuf wire representation do not affect the fingerprint; only semantically meaningful input values are included.

Conceptually, the Redis record stores the following.

```text
scope
idempotency_key
notification_id
request_fingerprint
fingerprint_version
state = RESERVED | COMMITTED
reserved_at
```

The 24-hour window is fixed from the initial `RESERVED` state and is not extended by duplicate access.

| Condition within 24 hours | API behavior |
|---|---|
| key not found | reserve, append accepted event, commit and return new response |
| same key + same fingerprint + `COMMITTED` | return the original `notification_id` and response |
| same key + same fingerprint + live `RESERVED` | return `ABORTED / IDEMPOTENCY_REQUEST_IN_PROGRESS` with `RetryInfo` |
| same key + same fingerprint + stale `RESERVED` | inspect Event Store and recover the same reservation |
| same key + different fingerprint | `FAILED_PRECONDITION / IDEMPOTENCY_KEY_REUSED` |
| Redis unavailable | fail closed with `UNAVAILABLE / IDEMPOTENCY_STORE_UNAVAILABLE` |

After 24 hours, the call is treated as a new request and returns a new `notification_id`. Clients are required to use a new key unless they intend to resend.

The Event Store also records the idempotency scope, key, and fingerprint, allowing an existing acceptance to be reconstructed after Redis state is lost. If the Redis initialization marker is missing, the API does not become ready; it reconstructs records from acceptance Events within the previous 24 hours before resuming acceptance.

`delivery_id` is derived stably from `notification_id + channel`. Because the same idempotent request resolves to the same `notification_id`, ordinary retries and post-recovery processing also use the same `delivery_id`. Intentionally reusing the same key after the 24-hour window produces a new `notification_id` and `delivery_id`. If the Dispatcher or Worker sees different fingerprints within the same idempotency scope, it records the inconsistency without delivering the later input.

Each layer has the following responsibility.

| Layer | Duplicate detected by | Same payload | Different payload |
|---|---|---|---|
| API / Redis | idempotency scope + key + fingerprint | original response | synchronous reject |
| Event Store / Dispatcher | persisted key + fingerprint | converge to canonical delivery | suppress conflicting delivery |
| Worker | `attempt_id` and delivery state | no repeated logical processing | poison/conflict event |
| Webhook Receiver | `delivery_id` + payload fingerprint | cached result | HTTP 409 without side effect |

Without LWT, the design does not guarantee synchronously unique acceptance across boundary failures where Redis and ScyllaDB both lose state or an old API process continues writing without being isolated before restoration. API readiness and the recovery procedure exclude these cases from the normal path. If strict unique acceptance under every failure becomes necessary, LWT or another strongly consistent Idempotency Coordinator will be reconsidered.

### Retry model

Business retries are limited to five attempts, including the initial send as attempt 1. Exponential backoff uses full jitter.

```text
delay(attempt_no) = random(0, min(60s, 1s * 2^(attempt_no - 2)))

attempt 2: 0..1s
attempt 3: 0..2s
attempt 4: 0..4s
attempt 5: 0..8s
```

| Retryable | Non-retryable |
|---|---|
| connect failure | invalid URL |
| timeout | template/rendering failure |
| HTTP 408, 425, 429 | missing or invalid Contact |
| HTTP 5xx | HTTP 4xx other than 408, 425, 429 |

#### Success commit and ambiguous outcomes

Provider acknowledgement and Queue acknowledgement are distinct. Provider acknowledgement means that the Channel Adapter observed acceptance of the request; it does not guarantee display on a device or completion of subsequent business processing at the destination. `SUCCEEDED` represents this Channel Adapter success determination, while more detailed delivery information is handled as `provider_status`.

Before external sending, the Worker appends `DeliveryAttemptStarted` to the Event Store and confirms its persistence. If the Channel Adapter returns success, the Worker ACKs the current Queue message only after appending `DeliverySucceeded` and confirming its persistence. A Queue ACK must never precede persistence of the result Event.

```mermaid
sequenceDiagram
    participant Queue as Dispatch Queue
    participant Worker
    participant Store as Event Store
    participant Provider

    Queue->>Worker: Dispatch attempt
    Worker->>Store: Append DeliveryAttemptStarted
    Store-->>Worker: Durable
    Worker->>Provider: Send prepared payload
    Provider-->>Worker: Provider acknowledgement
    Note over Worker,Store: Crash before outcome Event leaves an ambiguous outcome
    Worker->>Store: Append DeliverySucceeded
    Store-->>Worker: Durable
    Note over Worker,Queue: Crash here causes redelivery without another provider call
    Worker->>Queue: ACK
```

If the Worker crashes after appending `DeliverySucceeded` but before the Queue ACK, the same `attempt_id` is transport-redelivered. The Worker observes that the Delivery is already in a terminal state and ACKs the Queue message without repeating the external send.

An attempt has an ambiguous outcome when external sending has begun but Provider acceptance cannot be durably determined. A crash during the Provider call leaves only `DeliveryAttemptStarted` in the Event Store; after a timeout or lost response, even when `DeliveryRetryScheduled` remains, the Provider may have processed the request. In either case, the platform alone cannot distinguish unsent, unaccepted, and accepted outcomes.

The Webhook Adapter resends the same `delivery_id`, fingerprint, and Prepared Payload, relying on Receiver idempotency to converge side effects to one. Every future Provider-specific Adapter must explicitly define in its channel contract which of the following capabilities recovers ambiguous outcomes.

- Resend the same Delivery using a stable Provider idempotency key.
- Query the Provider acceptance result using a stable client reference before determining success or resending.
- If neither capability is available, choose either to prioritize delivery by accepting possible duplicates or to prioritize duplicate avoidance by stopping automatic retries.

Because this prototype implements only an idempotent Webhook Receiver, it chooses to resend after an ambiguous outcome and does not add `OUTCOME_UNKNOWN` to the common state. Provider-specific guarantees for Push, Email, SMS, and other channels, and whether an unknown-outcome state is necessary, are decided when each Adapter is designed.

#### Failure commit and retry scheduling

On a business failure, the Worker first appends `DeliveryRetryScheduled` to the Event Store and then ACKs the current RabbitMQ message. If it crashes before the append, the same `attempt_id` is transport-redelivered. If it crashes after the append but before the ACK, the Worker recognizes the existing state, does not resend to the Provider, and ACKs the message.

The Scheduler finds a due record, publishes a new `attempt_id`, and appends `DeliveryRetryEnqueued` after receiving a publisher confirm. If it crashes after publishing but before appending the Event, it can republish the same `attempt_id`, which the Worker deduplicates.

RabbitMQ TTL/DLX loops are not used for business retries. The boundary remains explicit: redelivery of an unacknowledged message is transport recovery, while the Application Retry Scheduler makes business decisions.

### Webhook delivery contract

The Webhook Adapter sends at least the following headers.

```text
Idempotency-Key: <delivery_id>
X-Ternpost-Notification-Id: <notification_id>
X-Ternpost-Delivery-Id: <delivery_id>
X-Ternpost-Attempt-Id: <attempt_id>
X-Ternpost-Payload-Fingerprint: <fingerprint>
```

The Webhook Receiver retains `delivery_id` for at least the platform's maximum redelivery period and returns its stored result when the same fingerprint is resent. If it receives a different fingerprint with the same `delivery_id`, it returns HTTP 409 without producing a business side effect. Because the prototype has no delivery deadline, the Local Receiver also has no automatic TTL. External Webhook adopters are likewise required to choose a retention period consistent with their own delivery deadline.

If a response is lost, the Worker cannot determine whether the destination processed the request. Retries resolve this ambiguity, and Receiver idempotency prevents duplicate side effects.

### Result event flow

```mermaid
flowchart TD
    change["Any delivery state change"] -->|Append domain event| store["Scylla Event Store<br/>(Source of Record)"]
    store -->|CDC + Reconciler| dispatcher["Result Event Dispatcher"]

    dispatcher -->|All state changes| statusQueue["Status Projector Queue"]
    statusQueue --> projector["Status Projector"]
    projector --> projection["Current Status Projection"]
    projection --> statusApi["GetNotificationStatus"]

    dispatcher -->|Terminal DeliveryResultEvent| resultExchange["Internal RabbitMQ Result Exchange"]
    resultExchange --> failureQueue["Failure Notifier Queue"]
    failureQueue --> notifier["Failure Notifier"]
    notifier -->|FAILED_FINAL only| operator["Operator Webhook"]
    resultExchange --> future["Future result consumers"]
```

The Status Projector applies every state-change event idempotently by `event_id`. A `DeliveryResultEvent` issued at a terminal state contains at least the following.

```text
event_id
notification_id
delivery_id
channel
outcome = SUCCEEDED | FAILED_FINAL | SUPPRESSED
attempt_count
provider_status
failure_reason
occurred_at
```

Both state-change events and Result Events are at least once, and every consumer deduplicates by `event_id`. The Result Exchange is an internal contract, not a public API.

The Failure Notifier uses `failure_notification_id` as the Webhook idempotency key and retries a finite number of times through the same Application Retry Scheduler. If the notification itself ultimately fails, it records a metric and structured log without generating a recursive failure notification. The Operator payload does not include the body, destination, or Contact; it contains only Notification/Delivery IDs, channel, reason, attempt count, time, and a status-query reference.

### CDC recovery and reconciliation

CDC is a low-latency change notification, not the system of record. Because a CDC log or checkpoint can have finite retention, consumer outages, or gaps after restart, delivery correctness does not depend on CDC alone.

The CDC Dispatcher advances its checkpoint after a RabbitMQ publisher confirm. A crash after the confirm but before the checkpoint produces a duplicate publish, which the Worker deduplicates by `attempt_id`.

The Event Store can be scanned by ingestion-time bucket and shard so that the Reconciler does not depend on a full scan or a single partition. The Reconciler scans buckets from a durable watermark and detects and republishes the following conditions.

- There is no Delivery queue-confirmation event after `NotificationAccepted`.
- `DeliveryRetryScheduled.not_before` has passed without an enqueue confirmation.
- There is no Result publish confirmation after a terminal event.
- The Projection application position lags behind the Event Store.

The Reconciler itself reuses the same IDs, so races with the CDC Dispatcher converge to duplicate at-least-once messages rather than duplicate delivery.

### Persistence model and retention

| Store | Data | Consistency role | Retention |
|---|---|---|---|
| PostgreSQL | Recipient, Contact, Preference, Template, tombstone | Strongly consistent CRUD for managed Resources | According to administrator deletion and configuration |
| Redis | API idempotency reservation/result | 24-hour synchronous fast guard | Fixed 24 hours from initial reservation |
| Scylla `domain_events` | Immutable domain events, hashes, and status metadata scannable by ingestion bucket/shard | SoR, replay, reconciliation | Configurable; not deleted in the prototype |
| Scylla `delivery_payloads` | Intent including template variables and prepared snapshot of destination, body, and headers | Initial preparation and retry Payload | Retained while non-terminal; deleted 24 hours after terminal state |
| Scylla status/retry projections | current status, due retry, consumer position | Rebuildable read model | Rebuildable according to event retention |
| RabbitMQ | dispatch/result messages, DLQ | Temporary delivery buffer | Until ACK or operational purge |

`domain_events` and Result Events do not contain plaintext template variables, bodies, or destinations. Although `delivery_payloads` uses a pass-through cipher in the local prototype, values are not emitted to logs, metrics, or error messages. The Payload TTL after a terminal state is configurable and defaults to 24 hours. The TTL does not start while delivery is pending, preserving recoverability after an extended outage. A Notification Intent starts its TTL after all Deliveries reach a terminal state; a Prepared Payload starts its TTL after its corresponding Delivery reaches a terminal state.

## API

### Overview

The public API is unary gRPC in the `ternpost.v1` package. The prototype is provided as an independent service and does not expose an in-process API as a Rust crate. Protobuf compatibility is based on additive changes; field numbers and enum values that have been used are never reused. Clients receiving an unknown enum value or `ErrorInfo.reason` fall back to the gRPC canonical code.

The public Services are as follows.

```text
NotificationService
  SendNotification

NotificationStatusService
  GetNotificationStatus

RecipientService
  UpsertRecipient
  GetRecipient
  GetRecipientByExternalId
  UpdateRecipient
  DeleteRecipient

ContactService
  UpsertContact
  GetContact
  DeleteContact

PreferenceService
  SetPreference
  GetPreference
  DeletePreference

TemplateService
  PutTemplate
  GetTemplate
```

### Resource model

#### Design decisions

- Separate Notification and Delivery to represent independent state and retry counts for each channel.
- The platform issues `recipient_id`; `external_recipient_id` is a mapping within the authenticated `client_id`.
- Recipient, Contact, and Preference use `etag` to control concurrent updates.
- Template is split into a stable `template_id` and immutable versions so that the body cannot change during delivery retries.
- `mandatory` is an ordinary boolean, but only clients with a dedicated scope can set it to true.

#### Guidance

The principal Resources have the following fields. The `.proto` used for implementation preserves these semantic contracts.

| Resource | Principal fields |
|---|---|
| `Notification` | `notification_id`, `recipient_id`, `category`, `mandatory`, `deliveries`, `accepted_at` |
| `Delivery` | `delivery_id`, `channel`, `state`, `attempt_count`, `provider_status`, `failure_reason`, `updated_at` |
| `Recipient` | `recipient_id`, `external_recipient_id`, `roles`, `etag`, `deleted_at` |
| `Contact` | `contact_id`, `recipient_id`, `channel`, `endpoint`, `version`, `etag`, `revoked_at` |
| `Preference` | `recipient_id`, `category`, `channel`, `allowed`, `etag` |
| `Template` | `template_id`, `current_version`, `etag` |
| `TemplateVersion` | `template_id`, `version`, `body`, `variable_schema`, `created_at` |

`Delivery.state` is one of `PENDING`, `QUEUED`, `PROCESSING`, `RETRY_SCHEDULED`, `SUCCEEDED`, `FAILED_FINAL`, or `SUPPRESSED`.

An API key is not itself a Resource. Local configuration resolves it to a `client_id` and set of scopes. Clients cannot self-declare `client_id` in a request field.

Notifications and managed Resources belong to the namespace of the creating `client_id`. If another `client_id` specifies their IDs, the API returns `NOT_FOUND` without disclosing that the Resource exists.

#### Examples

```text
Recipient {
  recipient_id: "rcp_..."
  external_recipient_id: "customer-8421"
  roles: ["customer"]
  etag: "v3:..."
}

Delivery {
  delivery_id: "dlv_..."
  channel: WEBHOOK
  state: RETRY_SCHEDULED
  attempt_count: 2
  failure_reason: "HTTP_503"
}
```

### SendNotification

#### Design decisions

- Use a unary RPC that synchronously returns a durably persisted acceptance result. It does not wait for delivery to complete.
- Require `idempotency_key` to enable safe client retries within 24 hours.
- Allow multiple channels in one request, although the prototype enables only Webhook.
- Do not provide a path for passing an endpoint directly when sending; delivery always goes through Recipient and Contact.

#### Guidance

The request contains `idempotency_key`, `recipient_id`, `category`, `template_id`, template variables, target channels, and `mandatory`. A successful response returns `notification_id`, `accepted_at`, and the initial Delivery for each channel.

The original response is returned for the same key and the same semantic payload. The same key with a different semantic payload is rejected regardless of the prior processing outcome. The Send hot path does not synchronously resolve current Recipient, Contact, Preference, or Template values, so missing references and configuration errors are represented after acceptance as channel-level `FAILED_FINAL` or `SUPPRESSED` outcomes. Delivery failures after acceptance are not converted into RPC errors.

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_REQUEST`
- `CHANNEL_NOT_ENABLED`
- `IDEMPOTENCY_KEY_REUSED`
- `IDEMPOTENCY_REQUEST_IN_PROGRESS`
- `IDEMPOTENCY_STORE_UNAVAILABLE`
- `EVENT_STORE_UNAVAILABLE`

#### Examples

Safe retries:

```text
Send(key=K, payload=P) -> notification_id=N
Send(key=K, payload=P) -> notification_id=N
Send(key=K, payload=Q) -> FAILED_PRECONDITION / IDEMPOTENCY_KEY_REUSED
```

### GetNotificationStatus

#### Design decisions

- Provide a unary snapshot query; do not expose RabbitMQ reads or a long-lived stream.
- Use the Status Projection as the ordinary path; if the Projection is missing, repair it by folding the target stream from the Event Store.
- Return `observed_at` to state explicitly when the eventually consistent view was observed.

#### Guidance

The response contains the overall Notification and per-channel Delivery state. Even if the Projection is temporarily delayed, the API must not return `NOT_FOUND` while an accepted Event exists. Arrival order across channels is not guaranteed.

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `NOTIFICATION_NOT_FOUND`
- `EVENT_STORE_UNAVAILABLE`

### UpsertRecipient

#### Design decisions

- Provide an atomic upsert by external reference so an existing system can safely retry creating the mapping.
- The platform issues `recipient_id` only on the first call.

#### Guidance

The unique key is the authenticated `client_id` and `external_recipient_id`. If the same external reference is active, return the existing Recipient without changing it; use `UpdateRecipient` for attribute changes. If the reference matches a tombstone, do not create a new Recipient.

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_REQUEST`
- `EXTERNAL_RECIPIENT_ID_RETIRED`

### GetRecipient and GetRecipientByExternalId

#### Design decisions

- Provide retrieval by internal ID and re-resolution by external reference so adopters can recover mappings.

#### Guidance

Do not return PII for a deleted Recipient. Treat an external reference created by another `client_id` as nonexistent.

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `RECIPIENT_NOT_FOUND`

### UpdateRecipient

#### Design decisions

- Require `update_mask` and `etag` to prevent unintended full replacement and lost updates.

#### Guidance

`recipient_id` and `external_recipient_id` are immutable. In the prototype, only roles can be updated.

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_UPDATE_MASK`
- `IMMUTABLE_FIELD`
- `RECIPIENT_NOT_FOUND`
- `ETAG_MISMATCH`

### DeleteRecipient

#### Design decisions

- Use PII scrubbing plus a tombstone rather than a hard delete, preventing accidental reuse of an external ID.

#### Guidance

Reject new notifications after deletion. A non-terminal Delivery for which the `DeliveryPrepared` event has already been recorded transitions to `SUPPRESSED` when the revocation check runs immediately before an attempt.

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `RECIPIENT_NOT_FOUND`
- `ETAG_MISMATCH`

### UpsertContact, GetContact, and DeleteContact

#### Design decisions

- Permit one active Contact per `(recipient_id, channel)`, avoiding ambiguous destination selection in the prototype.
- Increment the version on every update so that the version referenced by a Prepared Payload can be audited.

#### Guidance

Contact updates validate `etag`. Get returns the current active Contact by `recipient_id + channel`. Delete records a revocation and suppresses preparation of new Deliveries and the next attempt of non-terminal Deliveries.

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_REQUEST`
- `RECIPIENT_NOT_FOUND`
- `CONTACT_NOT_FOUND`
- `ETAG_MISMATCH`

### SetPreference, GetPreference, and DeletePreference

#### Design decisions

- Use `category × channel` as the unique key and manage it as policy rather than per-notification data.
- Default to allow when no Preference exists.

#### Guidance

Updates use `etag`. Get returns the explicit setting for `recipient_id + category + channel`; when there is no setting, it returns an effective value of `allowed=true` and indicates that no explicit setting exists. Only an authorized notification with `mandatory=true` overrides a denial.

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_REQUEST`
- `RECIPIENT_NOT_FOUND`
- `ETAG_MISMATCH`

### PutTemplate and GetTemplate

#### Design decisions

- Put generates a new immutable version while retaining the stable Template ID.
- Fix the version at delivery time and do not switch to the latest version during retries.

#### Guidance

The Template ID is an opaque key chosen by the adopter. Put validates the Template syntax and variable schema themselves. The Send hot path validates only the size and format of variables; the Worker performs full validation against the Template version. Missing required variables or type mismatches found there produce `FAILED_FINAL`.

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_REQUEST`
- `TEMPLATE_NOT_FOUND`
- `ETAG_MISMATCH`

### Errors

#### Design decisions

- Use gRPC canonical codes for broad categories and return a machine-readable reason in `google.rpc.ErrorInfo.reason`.
- The implementation and tests use a reference enum, while the wire representation is an UPPER_SNAKE_CASE string.
- Attach `RetryInfo` to transient errors to prevent client-specific immediate retry loops.
- Fix `domain` to `ternpost`.

#### Guidance

The principal reason vocabulary is as follows.

| reason | gRPC code | Methods | Client behavior |
|---|---|---|---|
| `AUTHENTICATION_REQUIRED` | `UNAUTHENTICATED` | all | configure credentials again |
| `INSUFFICIENT_SCOPE` | `PERMISSION_DENIED` | all | correct the scope configuration |
| `INVALID_REQUEST` | `INVALID_ARGUMENT` | write methods | correct the `BadRequest` field violation |
| `INVALID_UPDATE_MASK` | `INVALID_ARGUMENT` | update methods | correct the mask |
| `IMMUTABLE_FIELD` | `INVALID_ARGUMENT` | update methods | remove immutable fields from the mask |
| `RECIPIENT_NOT_FOUND` | `NOT_FOUND` | recipient/contact/preference | verify the mapping |
| `CONTACT_NOT_FOUND` | `NOT_FOUND` | contact | verify the Contact |
| `TEMPLATE_NOT_FOUND` | `NOT_FOUND` | template | register the Template |
| `NOTIFICATION_NOT_FOUND` | `NOT_FOUND` | status | verify the ID and retention period |
| `EXTERNAL_RECIPIENT_ID_RETIRED` | `FAILED_PRECONDITION` | recipient | stop reusing the external ID |
| `CHANNEL_NOT_ENABLED` | `FAILED_PRECONDITION` | send | verify the enabled adapter |
| `IDEMPOTENCY_KEY_REUSED` | `FAILED_PRECONDITION` | send | use a new key |
| `IDEMPOTENCY_REQUEST_IN_PROGRESS` | `ABORTED` | send | resend the same request after `RetryInfo` |
| `ETAG_MISMATCH` | `ABORTED` | update/delete | Get the Resource and retry the update |
| `IDEMPOTENCY_STORE_UNAVAILABLE` | `UNAVAILABLE` | send | retry after `RetryInfo` |
| `EVENT_STORE_UNAVAILABLE` | `UNAVAILABLE` | send/status | retry after `RetryInfo` |

New reasons are backward-compatible additions. Clients receiving an unknown reason decide based on the canonical code. `RetryInfo` is attached to `UNAVAILABLE` and retryable `ABORTED` errors. `ErrorInfo.metadata` contains no secrets or Recipient endpoints, only Resource IDs needed for correlation.

#### Examples

```text
google.rpc.Status {
  code: FAILED_PRECONDITION
  message: "idempotency key was already used with a different request"
  details: [
    ErrorInfo {
      reason: "IDEMPOTENCY_KEY_REUSED"
      domain: "ternpost"
      metadata: {
        notification_id: "ntf_..."
        fingerprint_version: "1"
      }
    }
  ]
}
```

```text
google.rpc.Status {
  code: ABORTED
  message: "recipient was modified by another request"
  details: [
    ErrorInfo {
      reason: "ETAG_MISMATCH"
      domain: "ternpost"
      metadata: { recipient_id: "rcp_..." }
    }
  ]
}
```

## Cross-cutting concerns

### Authentication and authorization

One deployment is one organization and one logical tenant, with multiple authenticated `client_id` values. A gRPC interceptor passes the credential to `ClientAuthenticatorPort`, which sets the `client_id` and scopes in the Request Context.

The local Adapter stores static API-key hashes, `client_id`, and scopes in a configuration file. Plaintext API keys are not logged. Future JWT, mTLS, and authentication-proxy integrations replace the Adapter without introducing an authentication method into the Domain.

At a minimum, scopes are separated for notification sending, mandatory-notification sending, status queries, Recipient management, and Template management.

### Reliability and failure behavior

| Failure point | Observable result | Recovery |
|---|---|---|
| Redis unavailable before acceptance | gRPC `UNAVAILABLE` | fail closed; client retry |
| Payload write fails | no acceptance response | stale reservation recovery |
| Event Store append fails after Payload write | no acceptance response | stale reservation recovery and orphan cleanup |
| API crashes after Event append | client may miss response | same idempotency key returns original result |
| CDC is delayed or expires | queue dispatch is delayed | Reconciler scans Event Store |
| Rabbit publish confirmed, checkpoint not written | duplicate message | Worker dedup by `attempt_id` |
| Worker crashes before external call | message redelivery | same attempt resumes |
| Receiver processes but response is lost | outcome ambiguous | same `delivery_id` retry; Receiver dedup |
| Worker crashes after possible Provider acceptance, before outcome Event | outcome ambiguous; message redelivery | Adapter-specific recovery; Webhook retries the same `delivery_id` |
| Worker crashes after outcome Event, before Queue ACK | duplicate message | existing terminal/retry state prevents another external call; ACK duplicate |
| Retry publish confirmed, event not written | duplicate retry message | Worker dedup by `attempt_id` |
| Status consumer crashes | projection lag | result redelivery and `event_id` dedup |
| Failure Notifier exhausts retries | operator callback missing | metric/log only; no recursive alert |

RabbitMQ is a single local node, and the prototype does not demonstrate HA for node loss. Durable queues and persistent messages are used to verify process restarts but do not prove production availability.

### Performance and scaling

- Do not use Scylla LWT on the Send hot path. Use atomic Redis reservation on the synchronous fast path.
- RabbitMQ consumers use bounded prefetch and manual ACKs to preserve Worker memory limits and backpressure.
- Webhook Worker, CDC Dispatcher, and Status Projector have role-level boundaries that permit horizontal scaling.
- PostgreSQL configuration resolution occurs only during initial preparation; retries use the Prepared Payload.
- Separate appends to the Event Store from Projection updates so query load does not affect acceptance durability.
- Local load tests measure where saturation occurs among acceptance, CDC lag, queue lag, Worker processing time, PostgreSQL resolution, and Event appends. They do not claim to achieve a peak of 30,000 notifications per second.

### Observability

Every log and trace includes applicable values for `notification_id`, `delivery_id`, `attempt_id`, and `event_id`. Bodies, endpoints, API keys, and template variables are not recorded.

The minimum observed metrics are as follows.

- gRPC request count/latency/error by method and reason
- idempotency hit/conflict/in-progress/recovery
- Event Store append latency/error
- CDC lag and checkpoint age
- Reconciler repaired event count
- RabbitMQ ready/unacked/DLQ depth
- Delivery attempt/success/retry/final failure/suppression by channel and reason
- ambiguous delivery outcome and recovery action by channel
- Retry due lag
- Status Projection lag
- Operator Webhook success/final failure

Readiness succeeds only when the dependencies required by a role are reachable and its consumers can process work. The API is not ready if Redis or the Event Store is unavailable.

### Security and privacy

- Keep delivery endpoint and body snapshots only in `delivery_payloads`; do not copy them into Events, Results, or logs. Keep the canonical managed Contact in PostgreSQL.
- Do not send PII to the Operator Webhook.
- The local Receiver is for testing and is not intended to be publicly exposed.
- Webhook URL allow rules, SSRF protection for private networks, TLS verification, and secret-header management are mandatory for a production Adapter, but the local prototype is restricted to an allowlist for loopback and the Compose network.
- Reserve payload encryption through `PayloadCipherPort`; do not treat the pass-through Adapter as a production-recommended configuration.

### Verification strategy

The prototype automatically verifies the following.

- The same idempotency key with the same payload returns the same `notification_id`.
- The same idempotency key with a different payload is rejected synchronously.
- Duplicate RabbitMQ messages do not increase external side effects.
- HTTP timeouts, 429, and 5xx responses retry up to five attempts under a deterministic Clock.
- A non-retryable 4xx immediately becomes `FAILED_FINAL`.
- The system recovers after crashing a process at every write-before-ack boundary in the Worker, Scheduler, and Dispatcher.
- Crashing the Worker after a successful Provider response but before appending `DeliverySucceeded` causes a resend with the same `delivery_id` without increasing side effects at the Local Receiver.
- Crashing the Worker after appending `DeliverySucceeded` but before the Queue ACK causes the redelivered message to be ACKed without an external HTTP call.
- The Reconciler recovers undelivered Events even when the CDC path is stopped.
- A retry after a Template or Contact update does not change the Prepared Payload.
- An opt-out or Contact revocation while waiting to retry becomes `SUPPRESSED`.
- Rebuilding the Status Projection produces the same result as folding the Event stream.
- A final failure is reported to the Operator Receiver as one side effect.
- Payload is deleted 24 hours after the terminal state while Event metadata and Status remain.

## Alternatives considered

### Architecture comparison

| Approach | Throughput | Recovery | Operational complexity | Decision |
|---|---|---|---|---|
| PostgreSQL transactional outbox | DB write amplification and polling can bottleneck at high rate | strong atomicity between domain row and outbox | familiar, but table cleanup/partitioning required | not selected for the prototype |
| Kafka log-first | high sequential throughput and replay | mature consumer offsets and retention | local operation and coupling to Kafka semantics are heavy | rejected |
| Scylla Event Store + CDC + queue + Reconciler | append scale, queue absorbs bursts | repair CDC gaps with a SoR scan | components are more numerous | selected |
| Direct CDC Worker-to-Receiver | one less hop | receiver outage and CDC retention become coupled | superficially simple | rejected |

### Rejected or deferred choices

- **Kafka as a log-first SoR**: Although strong for throughput and replay, it would make Kafka partition, offset, and retention semantics part of the Domain operational contract and exceed the purpose of the local prototype.
- **Conflating Event Sourcing with log-first**: Event Sourcing is a modeling choice to derive state from immutable events; log-first is a choice of the first durable commit location. This design uses Event Sourcing but is not Kafka log-first.
- **Cloud Pub/Sub emulator**: Although it avoids real cloud credentials, demonstrating the RabbitMQ Adapter and Application Retry Scheduler in a local-only environment better fits the objective.
- **Business retries using RabbitMQ TTL/DLX**: This would conflict with retries provided by managed brokers and mix logical attempt counts with transport redelivery.
- **Scylla LWT on the Send hot path**: This would trade the Paxos round trip and contention cost for stronger uniqueness.
- **Sending directly from CDC to the Receiver**: Recovery would fail if a Receiver outage exceeded CDC retention, and backpressure and redelivery control would be weaker.
- **Exposing a RabbitMQ Result Queue**: This would couple adopters to an internal broker and event format. Public results use gRPC Status, and operational notifications use the ResultSink Adapter.
- **Embedding as an in-process Rust library**: This would expose the implementation language, dependent stores, and failure boundaries to existing systems.
- **Using an adopter-issued ID as `recipient_id`**: This would couple the bounded context to an external ID system. An external-reference mapping is used instead.
- **Inline endpoint at send time**: This would allow Contact and opt-out policy to be bypassed and is not used in the prototype.
- **Resolving Template/Contact again for every retry**: This would change the body or destination of the same Delivery.
- **Preparing the entire Payload during API acceptance**: This would concentrate PostgreSQL reads and rendering on the API hot path.
- **Embedding the body and destination in Events**: This would prevent replay metadata and PII retention periods from being separated.

### Explicitly deferred

- Storage independence for the Event Store, Change Feed, checkpoints, and Reconciler scans, and future ScyllaDB alternatives using Cloud Spanner, Cloud Bigtable, and AlloyDB/Cloud SQL for PostgreSQL Adapters. The existing ScyllaDB Adapter is the only prototype implementation target; listing candidates does not select them.
- Push, Email, SMS, and Slack Provider Adapters and receipts from each provider.
- Queue Adapters other than RabbitMQ and managed-broker-specific lease/visibility semantics.
- Multi-tenant isolation, user RBAC, and JWT/mTLS Adapters.
- Aliasing multiple external IDs to one Recipient and Recipient merge.
- Destination selection among multiple Contacts, locale, timezone, and delivery optimization.
- Batch send, REST gateway, result streaming, and official SDKs.
- Production payload encryption, key rotation, and detailed data-retention policy.
- Production deployment profiles, HA topology, and capacity benchmarks.
- Per-provider guarantee levels choosing between delivery priority and duplicate avoidance for channels where a Receiver or Provider supports neither idempotency nor result queries.
