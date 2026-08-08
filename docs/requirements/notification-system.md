# Ternpost Notification System Behavioral Specification

> This is the canonical English specification. The [Japanese document](./notification-system.ja.md) is a reference translation. If the two documents conflict, this English specification controls.
>
> This document defines **what the system is intended to achieve and how it should behave** independently of any implementation. Technology choices and architecture are outside its scope and belong in the Design Doc.

## ① Background and Motivation

**Background**: Many products need notifications, but building and operating a large-scale notification platform with high throughput, high availability, and extensibility from scratch is costly. Its design is also a valuable learning exercise; the notification-system chapter of *System Design Interview* was the starting point.

**Primary purposes (both)**
- **Learning and practice** — Turn large-scale distributed-system design skills into working open-source software.
- **Practical use** — Enable teams that need a notification platform but lack the resources to build one from scratch to adopt a large-scale-capable platform with ease.

**Gap to fill**: Self-hosted open-source software that teams can launch with ease, without dedicated resources, while planning for large-scale use.

## ② Goals / Non-goals

**Goals**
- Enable a team with the prerequisite knowledge to use AI agents to implement and set up its own notification platform in approximately **3–5 days**.
- Prioritize **making a large-scale architecture straightforward to assemble** over making startup effortless. Adopters are expected to have some relevant knowledge.

**Out of scope (for v1 and the future)**
- Notification copy authoring or a template-editing UI.
- Offering the system as a managed SaaS.

**Out of scope for v1 (reserve seams and APIs for future work)**
- In-app streaming delivery (plane B).
- Machine-learning-based recipient preference learning or delivery optimization.
- Automatic removal of invalid device tokens for push notifications.

## ③ Target Users

- **Primary persona**: A **small team** whose members share development and operations responsibilities.
- **Pain point**: The team needs a notification platform but **does not have the resources to build one from scratch**.
- **Prerequisite knowledge**: Some exposure to operating containers, Kubernetes, or Cloud Run; integrating APIs; and the basic concepts of messaging infrastructure such as queues. Complete beginners are not the target audience.

## ④ Use Cases

- **① SaaS / asynchronous job notifications** — A backend notifies a user when a job completes.
- **② Consumer multi-channel notifications** — A consumer-facing service sends notifications to users through each device (push) and email.
- **③ Dispatch-style / multi-role recipients** — A service that must notify drivers or other roles in addition to users extends the platform as needed and uses it as shared infrastructure.

Use case ③ implies that recipients are not limited to a single role and that the platform can be extended for diverse uses.

## ⑤ Behavioral Requirements

1. **A single API call can send through multiple channels** (fan-out). Success, failure, and status are handled independently for each channel. If only some channels fail, only those channels are retried.
2. Supported channels: **Push notifications / Email / SMS / Webhook / Slack**.
3. The **delivery status of a sent notification can be queried** per channel: accepted → sent → delivered / failed.
4. Failed deliveries are **retried automatically**. An **unrecoverable final failure after all retries are exhausted is reported to the adopter**. The adopter can choose and configure the reporting mechanism.
5. **The same notification is not sent more than once** (idempotency). Arrival order is not guaranteed; delivery without duplication takes priority.
6. A recipient and the recipient's **contact point for each channel** (device token / email / telephone number) can be created, updated, and deleted. At send time, the platform **resolves the addresses from the specified recipient**.
7. **Recipients are not limited to a single role**; multiple recipient roles can be handled.
8. Each notification has a **category**. A recipient can opt out at the **category × channel** level, and the platform respects that preference.
9. **Opt-out override** — Important or mandatory notifications, such as security notifications and required transactional notifications, can be sent despite an opt-out.
10. The notification body can be **generated from a template**. The platform does not provide an editing UI.

## ⑥ Quality Attributes

1. **High throughput** — **100 million notifications/day**, averaging **~1,157/s** and peaking at **~30,000/s**. These are design targets and proof points for verification, not upper limits.
2. **High availability** — A design target of **99.9%** when the reference configuration is deployed correctly. Actual availability depends on the adopter's deployment configuration.
3. **Scalability** — As traffic increases, the deployment can scale out incrementally without rebuilding its configuration from scratch.
4. **Reliability** — Accepted notifications are not lost and are delivered after recovery from a failure.
5. **Extensibility** — New channels and recipient roles can be added later.
6. **Portability** — The system can run as a container image on Kubernetes (GKE/EKS), Cloud Run, ECS Fargate, and similar platforms.
7. **Security** — Only authenticated API clients can send notifications.
8. **Observability** — Metrics, delivery statuses, and failures can be observed so that operators can understand the system's condition.

## ⑦ Constraints and Assumptions

- The system is **published as open-source software** and is not offered as a managed SaaS. Adopters operate its **Docker image** on their own container platforms, such as Kubernetes (GKE/EKS), Cloud Run, or ECS Fargate.
- Adopters are assumed to have some exposure to operating containers, Kubernetes, or Cloud Run; integrating APIs; and the basic concepts of messaging infrastructure.
- **The platform stores and manages recipient contact points and opt-out settings (category × channel)**. Adopters register them in advance, and the platform resolves them from the specified recipient at send time.
- **Adopters provide templates**. The platform uses and stores them but does not provide an editing UI.
- **A recipient is identified by a platform-issued `recipient_id`**. An adopter's own ID is linked to a recipient in the platform as an external reference scoped to each authenticated client.

---

> **Technical decisions deferred to the Design Doc (outside this document's scope)**: The external API protocol (gRPC), provider selection for each channel (APNs/FCM and similar services), broker and store topology, reconciling Cloud Run or ECS Fargate with queue placement, the concrete mechanism for reporting delivery failures, idempotency-key conventions, and related decisions.
