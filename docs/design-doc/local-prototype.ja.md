# [Design Doc] Ternpost ローカル通知基盤プロトタイプ

> Date: 2026-07-31
> Status: Approved for prototype implementation
> Canonical: 本書は[英語の正本](./local-prototype.md)の日本語参考訳である。内容が矛盾する場合は英語版を優先する。
> Related: [通知システム要件](../requirements/notification-system.ja.md)

## Context and scope

本書は、自己ホスト型OSS通知基盤の設計を検証するローカル専用プロトタイプを定義する。対象読者は、このOSSを既存システムへ導入する採用者と、通知基盤を拡張するコントリビュータである。

プロトタイプは独立サービスとして動作し、既存システムとの公開境界をgRPCに限定する。RabbitMQ、ScyllaDB、PostgreSQL、Redisの構成や内部イベントは公開APIにしない。これにより、導入側を特定ブローカーやストレージへ結合せず、将来アダプタを差し替えられる。

本書における「effectively-once」は、基盤内部だけで厳密なexactly-onceを保証する意味ではない。安定した`delivery_id`を配送先へ渡し、配送先も同じIDを冪等に処理する場合に、観測される副作用を一回へ収束させる条件付き保証を指す。

### Goals

- Webhookチャネルについて、gRPC受付から実HTTP配送、状態照会、再試行、最終失敗通知までの垂直スライスをローカルで実証する。
- ScyllaDB Event Storeを正本（System of Record、以下SoR）とし、CDC、RabbitMQ、Reconcilerを組み合わせて障害後に配送を再開できることを示す。
- 同じ冪等キーと同じペイロードには元の受付結果を返し、同じキーと異なるペイロードは配送しない。
- ブローカーの再配送と、業務上の再試行を分離する。
- Recipient、Contact、Preference、Template、Notification Statusを公開gRPC APIで管理・参照できるようにする。
- チャネル、キュー、認証、失敗通知をPort/Adapter境界に置き、将来の差し替え点を実証する。
- 本文・宛先の再試行時一貫性と、終端後のPII削除を両立する。

### Non-goals

- Push、Email、SMS、Slackの実配送。型とPortの拡張点のみ予約する。
- Kafka、Cloud Pub/Sub、SQS、Cloud Tasksなどのアダプタ実装。
- クラウド環境へのデプロイ、マルチAZ、高可用性、ディザスタリカバリの実証。
- 日次1億件、ピーク3万件/秒、可用性99.9%の達成証明。ローカル負荷試験はボトルネック観測に限る。
- マルチテナント、利用者アカウント、管理者RBAC、SSO、管理UI。
- REST Gateway、公式クライアントSDK、バッチ送信、結果のgRPCストリーミング。
- アプリケーションレベルのPayload暗号化。暗号化アダプタを追加できる境界だけを置く。
- 配送先が冪等キーを解釈しない場合のexactly-once保証。

## Overview

### Key decisions

| 領域 | 決定 |
|---|---|
| 提供形態 | 既存システムからgRPCで利用する独立サービス |
| 実行環境 | Docker Composeによるローカル専用構成 |
| 実装境界 | Core DomainとPortをRustで定義し、外部技術をAdapterに隔離 |
| 正本 | ScyllaDBの不変イベント列 |
| 低遅延伝播 | ScyllaDB CDC。正しさはCDCの保持期間へ依存させない |
| 配送キュー | RabbitMQのdurable queue、persistent message、publisher confirm、manual ACK |
| 再試行 | Application Retry Scheduler。RabbitMQのTTL/DLXループは業務再試行に使わない |
| 冪等性 | Redisの24時間ガード、Event Storeの検査、Workerの`attempt_id`、配送先の`delivery_id` |
| 受信者ID | 基盤が`recipient_id`を払い出し、`(client_id, external_recipient_id)`を対応付ける |
| 認証 | 単一論理テナント、複数`client_id`。ローカルでは静的APIキー |
| 配送内容 | 初回Worker処理で`DeliveryPrepared`を確定し、再試行では同じスナップショットを利用 |
| 結果通知 | 内部Result Event Busから状態ProjectionとOperator Webhookへ分岐 |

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

Operator Webhookは最終失敗を運用コンソールなどへ通知するためのAdapterである。採用者のAPIサーバーがRabbitMQを直接読み、分散トランザクションの結果を確認する設計ではない。通常の利用側は`GetNotificationStatus`でProjectionを照会する。

### Local deployment topology

一つのRustコードベースとコンテナイメージから、役割ごとにプロセスを起動する。役割を分けるのは独立スケールと障害分離を可能にするためであり、プロトタイプで別リポジトリや別バイナリへ分割することを意味しない。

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

ローカル構成には、API、CDC Dispatcher、Webhook Worker、Retry Scheduler、Reconciler、Result Event Dispatcher、Status Projector、Failure Notifier、テスト用Webhook Receiver、テスト用Operator Webhook Receiver、PostgreSQL、Redis、ScyllaDB、RabbitMQを含める。

## Detailed design

### Component responsibilities

| Component | Responsibility | Must not own |
|---|---|---|
| API | 認証、入力検証、冪等性予約、`NotificationAccepted`の永続化 | RabbitMQへの直接配送、外部HTTP送信 |
| CDC Dispatcher | 新規イベントをRabbitMQへ低遅延で伝播し、confirm後にcheckpointを進める | イベント正本、業務再試行時刻 |
| Reconciler | Event Storeを走査してCDC欠落や未伝播イベントを再投入し、受付Eventを持たない孤立Payloadを清掃する | 通常配送の低遅延経路 |
| Webhook Worker | 配信可否判定、Payload準備、外部試行、結果イベント追記 | 再試行待機、公開状態Projection |
| Retry Scheduler | 期限到来した論理再試行を新しい`attempt_id`でキューへ投入する | HTTP配送、RabbitMQの再配送制御 |
| Result Event Dispatcher | 状態変更をStatus Queueへ、終端結果を内部Result Exchangeへ公開する | 公開API、状態の正本 |
| Status Projector | Result Eventを`event_id`で冪等適用し、照会用状態を更新する | 通知配送 |
| Failure Notifier | `FAILED_FINAL`をOperator Webhookへ通知する | 自身の失敗を再帰的に通知すること |

### Port and adapter boundaries

Core Domainは次のPortだけへ依存する。RabbitMQ、ScyllaDB、PostgreSQL、Redis、HTTPクライアントはAdapter側に置く。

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

キューはat-least-onceである。同じメッセージが再配送される可能性を前提とし、`attempt_id`でWorker処理を冪等化する。publisher confirmを受ける前に「投入済み」と記録してはならない。

schemaをdecodeできないmessage、未対応version、回復不能な内部invariant違反だけをpoison messageとしてDLQへ送る。HTTP 4xx/5xxなどの業務結果はDLQへ送らず、Delivery stateとApplication Retry Schedulerで処理する。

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

APIが成功を返す条件は、Intent Payloadと、それを参照する`NotificationAccepted`が永続化されたことである。RabbitMQへの投入完了は成功応答の条件にしない。CDC DispatcherまたはReconcilerが、受付済みイベントを非同期にキューへ伝播する。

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

- `recipient_id`は基盤が生成する不透明なIDであり、採用者は形式や並び順へ依存してはならない。
- `(client_id, external_recipient_id)`には一意制約を置く。`UpsertRecipient`の再実行は同じ`recipient_id`を返す。
- プロトタイプでは、一つのRecipientにつきチャネルごとに一つの有効Contactを許可する。
- Recipient削除時はPIIを消去する一方、内部IDと外部IDのkeyed HMACをtombstoneとして残す。削除済み外部IDを別人へ再割り当てしない。
- Templateの更新は既存versionを変更せず、新しいversionを作る。
- 更新可能Resourceは`etag`と`update_mask`を使い、lost updateを防ぐ。

### Preparation and immutable retry payload

API受付時には、Recipient参照、カテゴリ、Template参照、対象チャネル、必須通知フラグ、変数を指す`intent_payload_ref`をNotification Intentとして記録する。template variablesそのものはEventへ埋め込まず、Payload Storeへ先に保存する。Event追記に失敗した場合の孤立Payloadは、受付時刻とEvent参照の有無を使うscavengerで削除できる。Workerの初回処理時に、最新のContact、Preference、Templateを解決する。

外部送信より前に、Workerは宛先、レンダリング済み本文、ヘッダー、Template/Contact version、Payload fingerprintを`DeliveryPrepared`として永続化する。再試行ではこのスナップショットを再利用し、TemplateやContactが更新されても本文や宛先を切り替えない。

各外部試行の直前には、最新のopt-outとContact失効状態だけを再確認する。通常通知がopt-outされた場合、またはContactが失効した場合は`SUPPRESSED`へ遷移する。`mandatory=true`は`notifications.send.mandatory` scopeを持つクライアントだけが指定でき、opt-outを貫通する。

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

主要イベントは次のとおりである。

| Event | Meaning |
|---|---|
| `NotificationAccepted` | APIが通知Intentを耐久化した |
| `DeliveryPrepared` | 一つのチャネル配送内容が不変スナップショットとして確定した |
| `DeliveryQueued` | 論理試行がキューでconfirmされた |
| `DeliveryAttemptStarted` | Workerが論理試行を開始した |
| `DeliveryRetryScheduled` | 再試行理由と`not_before`を正本へ記録した |
| `DeliveryRetryEnqueued` | Schedulerが次の試行をconfirm後に記録した |
| `DeliverySucceeded` | Adapterが成功を観測した |
| `DeliveryFailedFinal` | 非再試行エラー、または最大試行回数到達 |
| `DeliverySuppressed` | opt-out、Contact失効などにより外部送信しなかった |

一つのNotificationはチャネルごとに独立したDeliveryを持つ。プロトタイプで実際に生成されるのはWebhook Deliveryだけだが、状態モデルは他チャネルでも共通である。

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

`SUCCEEDED`はChannel Adapterが成功と判定した状態である。WebhookではHTTP 2xxを意味するが、受信後の業務処理完了までは保証しない。プロバイダ固有の到達情報は共通状態へ混ぜず、`provider_status`として別に保持する。

終端状態は`SUCCEEDED`、`FAILED_FINAL`、`SUPPRESSED`である。終端状態から別の状態へは遷移しない。

### Identifier invariants

| Identifier | Stability and purpose |
|---|---|
| `notification_id` | 一回の受理通知を識別する |
| `delivery_id` | Notification内のチャネル配送を識別し、全論理再試行で不変 |
| `attempt_id` | 一回の外部送信試行を識別。`delivery_id + attempt_no`から安定して導出し、業務再試行ごとに異なる |
| `event_id` | Event consumerの重複排除に使用 |
| `failure_notification_id` | Operator Webhook通知の全再試行で不変 |

RabbitMQの接続切断などによるtransport redeliveryは、同じ`attempt_id`を維持し、論理再試行回数を消費しない。

### Idempotency

APIは、認証済み`client_id`、RPC method、`idempotency_key`を冪等性スコープとする。リクエストを意味的に正規化し、version付きcanonicalization規則でSHA-256 fingerprintを作る。Mapの順序やProtobufのwire表現差はfingerprintへ影響させず、意味のある入力値だけを対象とする。

Redis recordは概念上、次を保持する。

```text
scope
idempotency_key
notification_id
request_fingerprint
fingerprint_version
state = RESERVED | COMMITTED
reserved_at
```

初回の`RESERVED`から24時間を固定windowとし、重複アクセスで延長しない。

| Condition within 24 hours | API behavior |
|---|---|
| key not found | reserve, append accepted event, commit and return new response |
| same key + same fingerprint + `COMMITTED` | return the original `notification_id` and response |
| same key + same fingerprint + live `RESERVED` | return `ABORTED / IDEMPOTENCY_REQUEST_IN_PROGRESS` with `RetryInfo` |
| same key + same fingerprint + stale `RESERVED` | inspect Event Store and recover the same reservation |
| same key + different fingerprint | `FAILED_PRECONDITION / IDEMPOTENCY_KEY_REUSED` |
| Redis unavailable | fail closed with `UNAVAILABLE / IDEMPOTENCY_STORE_UNAVAILABLE` |

24時間経過後は新しいリクエストとして扱い、新しい`notification_id`を返す。クライアントには再送意図がない限り新しいキーを使うことを求める。

Event Storeにも冪等性スコープ、キー、fingerprintを記録し、Redisの状態消失後に既存受付を再構築する。Redisの初期化markerが失われている場合、APIはreadyにならず、直近24時間の受付Eventからrecordを復元してから受付を再開する。

`delivery_id`は`notification_id + channel`から安定して導出する。同じ冪等リクエストは同じ`notification_id`へ解決されるため、通常の再試行と復元後も同じ`delivery_id`になる。24時間windowの経過後に同じキーを意図的に再利用した場合は、新しい`notification_id`と`delivery_id`になる。DispatcherとWorkerは同じ冪等性スコープに異なるfingerprintが現れた場合、後続を配送せず矛盾を記録する。

レイヤごとの役割は次のとおりである。

| Layer | Duplicate detected by | Same payload | Different payload |
|---|---|---|---|
| API / Redis | idempotency scope + key + fingerprint | original response | synchronous reject |
| Event Store / Dispatcher | persisted key + fingerprint | converge to canonical delivery | suppress conflicting delivery |
| Worker | `attempt_id` and delivery state | no repeated logical processing | poison/conflict event |
| Webhook Receiver | `delivery_id` + payload fingerprint | cached result | HTTP 409 without side effect |

RedisとScyllaDBが同時に状態を失う境界障害や、復元前の古いAPIプロセスが隔離されずに書き込みを継続する状況まで、LWTなしで同期的な一意受付を保証するものではない。API readinessと復元手順で通常経路からは除外するが、あらゆる障害下で厳密な一意受付が必要になった場合は、LWTまたは別の強整合Idempotency Coordinatorを再検討する。

### Retry model

業務再試行は最大5回で、初回送信を1回目に含める。指数バックオフにfull jitterを適用する。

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

Provider acknowledgementとQueue acknowledgementを区別する。Provider acknowledgementはChannel Adapterがリクエストの受理を観測したことを意味し、端末表示や配送先での後続業務の完了を保証しない。`SUCCEEDED`はこのChannel Adapterの成功判定を表し、より詳細な到達情報は`provider_status`として扱う。

Workerは外部送信前に`DeliveryAttemptStarted`をEvent Storeへ追記し、永続化を確認する。Channel Adapterが成功を返した場合、Workerは`DeliverySucceeded`を追記して永続化を確認した後に限り、現在のQueue messageをACKする。Queue ACKを結果Eventの永続化より先に行ってはならない。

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

`DeliverySucceeded`追記後・Queue ACK前にクラッシュした場合、同じ`attempt_id`がtransport redeliveryされる。WorkerはDeliveryが既に終端状態であることを確認し、外部送信を繰り返さずQueue messageをACKする。

外部送信を開始した後、Provider受理の有無を耐久的に確定できない試行をambiguous outcomeとする。Provider呼び出し中のクラッシュではEvent Storeに`DeliveryAttemptStarted`までしか残らず、timeoutや応答喪失では`DeliveryRetryScheduled`が残ってもProviderが処理した可能性がある。いずれの場合も基盤だけでは、未送信、未受理、受理済みを区別できない。

Webhook Adapterは同じ`delivery_id`、fingerprint、Prepared Payloadを再送し、Receiverの冪等性によって副作用を一回へ収束させる。将来のProvider固有Adapterは、曖昧な結果を次のどの能力で回復するかをチャネル契約として明示する。

- 安定したProvider冪等キーを使って同じDeliveryを再送する。
- 安定したclient referenceでProviderの受理結果を照会してから、成功確定または再送を行う。
- どちらも提供されない場合、重複の可能性を受け入れて配送を優先するか、自動再送を停止して重複回避を優先するかを選ぶ。

本プロトタイプは冪等なWebhook Receiverだけを実装するため、ambiguous outcomeでは再送を選び、共通状態へ`OUTCOME_UNKNOWN`を追加しない。Push、Email、SMSなどのProvider別保証と、結果不明状態が必要かどうかは各Adapterの設計時に決定する。

#### Failure commit and retry scheduling

Workerは業務失敗時、先に`DeliveryRetryScheduled`をEvent Storeへ追記し、その後に現在のRabbitMQ messageをACKする。追記前に落ちれば同じ`attempt_id`がtransport redeliveryされる。追記後・ACK前に落ちても、Workerは既存状態を認識してプロバイダへ再送せずACKする。

Schedulerは期限到来レコードを見つけ、新しい`attempt_id`をpublishし、publisher confirmを受けてから`DeliveryRetryEnqueued`を追記する。publish後・イベント追記前に落ちた場合は同じ`attempt_id`を再publishでき、Workerが重複排除する。

RabbitMQのTTL/DLXループは業務再試行に使用しない。未ACK messageの再配送はtransport recovery、Application Retry Schedulerは業務判断という境界を維持する。

### Webhook delivery contract

Webhook Adapterは少なくとも次のヘッダーを送る。

```text
Idempotency-Key: <delivery_id>
X-Ternpost-Notification-Id: <notification_id>
X-Ternpost-Delivery-Id: <delivery_id>
X-Ternpost-Attempt-Id: <attempt_id>
X-Ternpost-Payload-Fingerprint: <fingerprint>
```

Webhook Receiverは`delivery_id`を基盤の最大再配送期間以上保持し、同じfingerprintの再送には保存済み結果を返す。同じ`delivery_id`で異なるfingerprintを受けた場合は、業務副作用を起こさずHTTP 409を返す。プロトタイプには配送期限を設けないため、Local Receiverも自動TTLを設定しない。外部のWebhook採用者にも、自身の配送期限と整合する保持期間を求める。

レスポンスが失われた場合、Workerは送信先が処理したかを判定できない。この曖昧性は再試行で解決し、Receiverの冪等性によって副作用の重複を防ぐ。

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

Status Projectorは全状態変更イベントを`event_id`で冪等適用する。終端時に発行される`DeliveryResultEvent`は少なくとも次を含む。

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

状態変更イベントとResult Eventはいずれもat-least-onceであり、全consumerは`event_id`で重複排除する。Result Exchangeは内部契約で、公開APIではない。

Failure Notifierは`failure_notification_id`をWebhookの冪等キーとして使い、同じApplication Retry Schedulerを通して有限回だけ再試行する。通知自体が最終失敗した場合はmetricとstructured logを残し、再帰的な失敗通知は生成しない。Operator payloadには本文、宛先、Contactを含めず、Notification/Delivery ID、チャネル、理由、試行回数、時刻、状態照会参照だけを含める。

### CDC recovery and reconciliation

CDCは低遅延の変更通知であり、正本ではない。CDC logやcheckpointには有限保持、consumer停止、再起動時のgapがあり得るため、配送の正しさをCDCだけへ依存させない。

CDC DispatcherはRabbitMQ publisher confirm後にcheckpointを進める。confirm後・checkpoint前のクラッシュは重複publishを生むが、Workerが`attempt_id`を排除する。

Event Storeは取り込み時刻のbucketとshardで走査可能にし、Reconcilerが全件scanや単一partitionへ依存しないようにする。Reconcilerはdurable watermark以降のbucketを走査し、次の条件を検出して再publishする。

- `NotificationAccepted`後にDeliveryのqueue確認イベントがない。
- `DeliveryRetryScheduled`の`not_before`を過ぎてもenqueue確認がない。
- 終端イベント後にResult publish確認がない。
- Projectionの適用位置がEvent Storeより遅れている。

Reconciler自身も同じIDを再利用するため、CDC Dispatcherとの競合は重複配送ではなくat-least-onceの重複messageへ収束する。

### Persistence model and retention

| Store | Data | Consistency role | Retention |
|---|---|---|---|
| PostgreSQL | Recipient、Contact、Preference、Template、tombstone | 管理Resourceの強整合CRUD | 管理者削除・設定に従う |
| Redis | API idempotency reservation/result | 24時間の同期fast guard | 初回予約から固定24時間 |
| Scylla `domain_events` | ingest bucket/shardで走査可能なimmutable domain events、hash、status metadata | SoR、replay、reconciliation | 設定可能。prototypeでは削除しない |
| Scylla `delivery_payloads` | template variablesを含むintent、宛先・本文・headersのprepared snapshot | 初回準備と再試行Payload | 非終端中は保持、終端24時間後に削除 |
| Scylla status/retry projections | current status、due retry、consumer position | 再構築可能なread model | event retentionに従い再構築可能 |
| RabbitMQ | dispatch/result messages、DLQ | 一時的な配送buffer | ACKまたは運用上のpurgeまで |

`domain_events`とResult Eventには、template variables、本文、宛先の平文を入れない。`delivery_payloads`はローカルプロトタイプではpass-through cipherを使うが、ログ、metric、error messageへ値を出さない。終端後のPayload TTLは設定可能とし、defaultを24時間とする。未配送中にTTLを開始しないため、長時間停止後の回復可能性を失わない。Notification Intentは全Delivery終端後、Prepared Payloadは対応するDelivery終端後にTTLを開始する。

## API

### Overview

公開APIは`ternpost.v1`パッケージのunary gRPCとする。プロトタイプは独立サービスとして提供し、Rust crateとしてのin-process APIは公開しない。互換性はProtobufの追加的変更を基本とし、使用済みfield numberとenum valueを再利用しない。未知のenum値や`ErrorInfo.reason`を受けたクライアントは、gRPC canonical codeへfallbackする。

公開Serviceは次のとおりである。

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

- NotificationとDeliveryを分け、チャネルごとの独立した状態と再試行回数を表現する。
- `recipient_id`は基盤払い出し、`external_recipient_id`は認証済み`client_id`内の対応付けとする。
- Recipient、Contact、Preferenceは`etag`で同時更新を制御する。
- Templateは安定した`template_id`と不変versionに分け、配送再試行時の本文変化を防ぐ。
- `mandatory`は通常のbooleanではあるが、専用scopeを持つclientだけがtrueを指定できる。

#### Guidance

主要Resourceは次のフィールドを持つ。実装時の`.proto`はこの意味契約を維持する。

| Resource | Principal fields |
|---|---|
| `Notification` | `notification_id`, `recipient_id`, `category`, `mandatory`, `deliveries`, `accepted_at` |
| `Delivery` | `delivery_id`, `channel`, `state`, `attempt_count`, `provider_status`, `failure_reason`, `updated_at` |
| `Recipient` | `recipient_id`, `external_recipient_id`, `roles`, `etag`, `deleted_at` |
| `Contact` | `contact_id`, `recipient_id`, `channel`, `endpoint`, `version`, `etag`, `revoked_at` |
| `Preference` | `recipient_id`, `category`, `channel`, `allowed`, `etag` |
| `Template` | `template_id`, `current_version`, `etag` |
| `TemplateVersion` | `template_id`, `version`, `body`, `variable_schema`, `created_at` |

`Delivery.state`は`PENDING`、`QUEUED`、`PROCESSING`、`RETRY_SCHEDULED`、`SUCCEEDED`、`FAILED_FINAL`、`SUPPRESSED`のいずれかである。

APIキー自体はResourceではなく、ローカル設定から`client_id`とscope集合へ解決される。クライアントがリクエストフィールドで`client_id`を自己申告することはできない。

Notificationと管理Resourceは作成元`client_id`のnamespaceに属する。他の`client_id`からIDを指定された場合は、Resourceの存在を漏らさず`NOT_FOUND`を返す。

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

- unary RPCとし、耐久化された受付結果を同期的に返す。配送完了までは待たない。
- `idempotency_key`を必須とし、24時間内の安全なクライアント再試行を可能にする。
- 一回のrequestで複数チャネルを指定できるが、プロトタイプでenabledなのはWebhookだけである。
- 送信時に直接endpointを渡す経路は設けず、必ずRecipientとContactを経由する。

#### Guidance

requestは`idempotency_key`、`recipient_id`、`category`、`template_id`、template variables、対象channels、`mandatory`を含む。成功応答は`notification_id`、`accepted_at`、チャネルごとの初期Deliveryを返す。

同じキーと同じ意味ペイロードには元の応答を返す。同じキーと異なる意味ペイロードは、過去の処理結果に関係なく拒否する。Send hot pathではRecipient、Contact、Preference、Templateの現在値を同期解決しないため、参照先の不存在や設定不備は受付後にチャネル単位の`FAILED_FINAL`または`SUPPRESSED`として表す。受付後の配送失敗はRPC errorへ変換しない。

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

安全な再送:

```text
Send(key=K, payload=P) -> notification_id=N
Send(key=K, payload=P) -> notification_id=N
Send(key=K, payload=Q) -> FAILED_PRECONDITION / IDEMPOTENCY_KEY_REUSED
```

### GetNotificationStatus

#### Design decisions

- unary snapshot取得とし、RabbitMQの読み取りやlong-lived streamを公開しない。
- Status Projectionを通常経路とし、Projection欠落時はEvent Storeから対象streamをfoldして修復できる。
- `observed_at`を返し、eventual consistencyの観測時刻を明示する。

#### Guidance

Notification全体とチャネルごとのDelivery stateを返す。Projectionが一時的に遅れていても、受付済みEventが存在する限り`NOT_FOUND`にしてはならない。チャネル間の到着順序は保証しない。

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `NOTIFICATION_NOT_FOUND`
- `EVENT_STORE_UNAVAILABLE`

### UpsertRecipient

#### Design decisions

- 外部参照による原子的upsertとし、既存システムがmapping作成を安全に再試行できるようにする。
- 初回だけ基盤が`recipient_id`を払い出す。

#### Guidance

一意キーは認証済み`client_id`と`external_recipient_id`である。同じ外部参照が有効なら既存Recipientを変更せずに返し、属性変更は`UpdateRecipient`で行う。tombstoneと一致する場合は新しいRecipientを作らない。

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_REQUEST`
- `EXTERNAL_RECIPIENT_ID_RETIRED`

### GetRecipient and GetRecipientByExternalId

#### Design decisions

- 内部IDによる取得と外部参照による再解決を両方提供し、採用者がmappingを復旧できるようにする。

#### Guidance

削除済みRecipientのPIIは返さない。別`client_id`が作成した外部参照は存在しないものとして扱う。

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `RECIPIENT_NOT_FOUND`

### UpdateRecipient

#### Design decisions

- `update_mask`と`etag`を必須とし、意図しない全置換とlost updateを防ぐ。

#### Guidance

`recipient_id`と`external_recipient_id`は不変である。prototypeで更新できるのはrolesである。

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_UPDATE_MASK`
- `IMMUTABLE_FIELD`
- `RECIPIENT_NOT_FOUND`
- `ETAG_MISMATCH`

### DeleteRecipient

#### Design decisions

- hard deleteではなくPII scrub + tombstoneとし、外部IDの誤再利用を防ぐ。

#### Guidance

削除後の新規通知は拒否する。`DeliveryPrepared`イベントが記録済みの非終端Deliveryは、試行直前の失効確認により`SUPPRESSED`へ遷移する。

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `RECIPIENT_NOT_FOUND`
- `ETAG_MISMATCH`

### UpsertContact, GetContact, and DeleteContact

#### Design decisions

- `(recipient_id, channel)`ごとに一つの有効Contactとし、宛先選択の曖昧性をプロトタイプへ持ち込まない。
- 更新ごとにversionを進め、Prepared Payloadが参照した版を監査できるようにする。

#### Guidance

Contact更新は`etag`を検証する。Getは`recipient_id + channel`で現在の有効Contactを返す。削除は失効として記録し、新しいDeliveryの準備と未終端Deliveryの次回試行を抑止する。

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_REQUEST`
- `RECIPIENT_NOT_FOUND`
- `CONTACT_NOT_FOUND`
- `ETAG_MISMATCH`

### SetPreference, GetPreference, and DeletePreference

#### Design decisions

- `category × channel`を一意キーとし、個別通知ではなく方針として管理する。
- Preferenceが存在しない場合のdefaultはallowとする。

#### Guidance

更新には`etag`を使用する。Getは`recipient_id + category + channel`の明示設定を返し、設定がない場合は`allowed=true`のeffective valueと、明示設定がないことを示す。`mandatory=true`かつ権限のある通知だけがdenyを貫通する。

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_REQUEST`
- `RECIPIENT_NOT_FOUND`
- `ETAG_MISMATCH`

### PutTemplate and GetTemplate

#### Design decisions

- PutはTemplateの安定IDを維持したまま新しい不変versionを生成する。
- 配送時にversionを固定し、再試行で最新版へ切り替えない。

#### Guidance

Template IDは採用者が決める不透明なkeyとする。Put時にはTemplate構文とvariable schema自体を検証する。Send hot pathはvariablesのサイズや形式だけを検証し、Template versionとの完全照合はWorkerで行う。そこで判明した必須変数の欠落や型不一致は`FAILED_FINAL`とする。

**Possible errors** — see Errors for details

- `AUTHENTICATION_REQUIRED`
- `INSUFFICIENT_SCOPE`
- `INVALID_REQUEST`
- `TEMPLATE_NOT_FOUND`
- `ETAG_MISMATCH`

### Errors

#### Design decisions

- gRPC canonical codeを大分類に使い、`google.rpc.ErrorInfo.reason`で機械判定可能な理由を返す。
- 実装とテストではreference enumを使用するが、wire上はUPPER_SNAKE_CASE文字列とする。
- 一時エラーには`RetryInfo`を付与し、クライアント独自の即時ループを防ぐ。
- `domain`は`ternpost`で固定する。

#### Guidance

主要reason vocabularyは次のとおりである。

| reason | gRPC code | Methods | Client behavior |
|---|---|---|---|
| `AUTHENTICATION_REQUIRED` | `UNAUTHENTICATED` | all | credentialを設定し直す |
| `INSUFFICIENT_SCOPE` | `PERMISSION_DENIED` | all | scope設定を修正する |
| `INVALID_REQUEST` | `INVALID_ARGUMENT` | write methods | `BadRequest`のfield violationを修正する |
| `INVALID_UPDATE_MASK` | `INVALID_ARGUMENT` | update methods | maskを修正する |
| `IMMUTABLE_FIELD` | `INVALID_ARGUMENT` | update methods | 不変fieldをmaskから除く |
| `RECIPIENT_NOT_FOUND` | `NOT_FOUND` | recipient/contact/preference | mappingを確認する |
| `CONTACT_NOT_FOUND` | `NOT_FOUND` | contact | Contactを確認する |
| `TEMPLATE_NOT_FOUND` | `NOT_FOUND` | template | Templateを登録する |
| `NOTIFICATION_NOT_FOUND` | `NOT_FOUND` | status | IDと保持期間を確認する |
| `EXTERNAL_RECIPIENT_ID_RETIRED` | `FAILED_PRECONDITION` | recipient | 外部IDの再利用を止める |
| `CHANNEL_NOT_ENABLED` | `FAILED_PRECONDITION` | send | enabled adapterを確認する |
| `IDEMPOTENCY_KEY_REUSED` | `FAILED_PRECONDITION` | send | 新しいkeyを使う |
| `IDEMPOTENCY_REQUEST_IN_PROGRESS` | `ABORTED` | send | `RetryInfo`後に同じrequestを再送する |
| `ETAG_MISMATCH` | `ABORTED` | update/delete | Getしてから更新をやり直す |
| `IDEMPOTENCY_STORE_UNAVAILABLE` | `UNAVAILABLE` | send | `RetryInfo`後に再送する |
| `EVENT_STORE_UNAVAILABLE` | `UNAVAILABLE` | send/status | `RetryInfo`後に再送する |

新しいreasonは後方互換な追加とする。未知のreasonを受けたクライアントはcanonical codeで判断する。`UNAVAILABLE`と再試行可能な`ABORTED`には`RetryInfo`を付ける。`ErrorInfo.metadata`には秘密情報やRecipient endpointを含めず、相関に必要なResource IDだけを含める。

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

一デプロイを一組織・一論理テナントとし、複数の認証済み`client_id`を許可する。gRPC interceptorがcredentialを`ClientAuthenticatorPort`へ渡し、`client_id`とscopeをRequest Contextへ設定する。

ローカルAdapterは設定ファイルに静的APIキーのhash、`client_id`、scopeを保持する。平文APIキーをログへ出さない。将来のJWT、mTLS、認証プロキシ連携はAdapter差し替えで行い、Domainへ認証方式を持ち込まない。

最低限のscopeは、通知送信、必須通知送信、状態参照、Recipient管理、Template管理に分ける。

### Reliability and failure behavior

| Failure point | Observable result | Recovery |
|---|---|---|
| Redis unavailable before acceptance | gRPC `UNAVAILABLE` | fail closed; client retry |
| Payload write fails | acceptance responseを返さない | stale reservation recovery |
| Event Store append fails after Payload write | acceptance responseを返さない | stale reservation recovery and orphan cleanup |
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

RabbitMQはsingle local nodeであり、ノード喪失へのHAは実証しない。durable queueとpersistent messageはプロセス再起動の検証に使うが、本番可用性の証明にはならない。

### Performance and scaling

- Send hot pathでScylla LWTを使用しない。Redisの原子的reservationを同期fast pathに使う。
- RabbitMQ consumerはbounded prefetchとmanual ACKを使い、Workerのメモリ上限とbackpressureを保つ。
- Webhook Worker、CDC Dispatcher、Status Projectorは役割単位で水平スケールできる境界にする。
- PostgreSQLによる設定解決は初回準備だけに行い、再試行ではPrepared Payloadを使う。
- Event Storeへの追記とProjection更新を分離し、照会負荷が受付の耐久化へ影響しないようにする。
- ローカル負荷試験では受付、CDC lag、queue lag、Worker処理時間、PostgreSQL解決、Event appendのどこが飽和するかを測る。ピーク3万件/秒の達成を主張しない。

### Observability

全ログとtraceに`notification_id`、`delivery_id`、`attempt_id`、`event_id`の該当値を付ける。本文、endpoint、APIキー、template variablesは記録しない。

最低限観測するmetricは次のとおりである。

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

readinessは、役割ごとに必要な依存先へ接続でき、consumerが処理可能な場合だけ成功させる。APIはRedisまたはEvent Storeが利用不能ならreadyにしない。

### Security and privacy

- 配送用endpointと本文のスナップショットは`delivery_payloads`だけに置き、Event、Result、ログへ複製しない。管理上のContact原本はPostgreSQLに保持する。
- Operator WebhookへPIIを送らない。
- ローカルReceiverはテスト用であり、外部公開を前提にしない。
- Webhook URLの許可規則、private networkへのSSRF対策、TLS検証、secret header管理は本番Adapterで必須だが、ローカルプロトタイプではloopback/Compose networkのallowlistに限定する。
- Payload暗号化は`PayloadCipherPort`で予約し、pass-through Adapterを本番推奨構成として扱わない。

### Verification strategy

プロトタイプで次を自動検証する。

- 同一冪等キー・同一ペイロードが同じ`notification_id`を返す。
- 同一冪等キー・異なるペイロードが同期拒否される。
- RabbitMQ message重複で外部副作用が増えない。
- HTTP timeout、429、5xxが決定的Clockの下で最大5回まで再試行される。
- 非再試行4xxが直ちに`FAILED_FINAL`になる。
- Worker/Scheduler/Dispatcherの各write-before-ack境界でプロセスを落としても回復する。
- Provider成功応答後・`DeliverySucceeded`追記前にWorkerを落としても、同じ`delivery_id`の再送がLocal Receiverの副作用を増やさない。
- `DeliverySucceeded`追記後・Queue ACK前にWorkerを落とした場合、再配送されたmessageを外部HTTP callなしでACKする。
- CDC経路を停止してもReconcilerが未配送Eventを回収する。
- Template/Contact更新後の再試行がPrepared Payloadを変えない。
- 再試行待ち中のopt-outまたはContact失効が`SUPPRESSED`になる。
- Status Projectionの再構築結果がEvent streamのfold結果と一致する。
- 最終失敗がOperator Receiverへ一回の副作用として通知される。
- 終端24時間後にPayloadが削除され、Event metadataとStatusは残る。

## Alternatives considered

### Architecture comparison

| Approach | Throughput | Recovery | Operational complexity | Decision |
|---|---|---|---|---|
| PostgreSQL transactional outbox | DB write amplification and polling can bottleneck at high rate | strong atomicity between domain row and outbox | familiar, but table cleanup/partitioning required | prototypeでは不採用 |
| Kafka log-first | high sequential throughput and replay | mature consumer offsets and retention | local運用とKafka semanticsへの結合が重い | 不採用 |
| Scylla Event Store + CDC + queue + Reconciler | append scale, queue absorbs bursts | CDC gapをSoR scanで修復 | components are more numerous | 採用 |
| Direct CDC Worker-to-Receiver | one less hop | receiver outage and CDC retention become coupled | superficially simple | 不採用 |

### Rejected or deferred choices

- **KafkaをSoRにするLog-first**: throughputとreplayには優れるが、Kafkaのpartition、offset、retentionをDomain運用契約にし、ローカルプロトタイプの目的を超えるため採用しない。
- **Event SourcingとLog-firstを同一視すること**: Event Sourcingは状態を不変イベントから導出するモデリング判断、Log-firstは最初の耐久commit場所の判断である。本設計はEvent Sourcingを使うが、Kafka log-firstではない。
- **Cloud Pub/Sub emulator**: 実クラウドcredential不要という利点はあるが、ローカル専用でRabbitMQ AdapterとApplication Retry Schedulerを実証する方が目的に合うため採用しない。
- **RabbitMQ TTL/DLXによる業務再試行**: managed broker固有の再試行と衝突し、論理試行回数とtransport redeliveryが混ざるため採用しない。
- **Scylla LWTをSend hot pathへ置くこと**: 強い一意性と引き換えにPaxosのround tripと競合コストがかかるため採用しない。
- **CDCからReceiverへ直接送ること**: Receiver停止時間がCDC保持期間を超えると回復できず、backpressureと再配送制御も弱いため採用しない。
- **RabbitMQ Result Queueを公開すること**: 採用者を内部ブローカーとイベント形式へ結合するため採用しない。公開結果はgRPC Status、運用通知はResultSink Adapterを使う。
- **Rustライブラリとしてin-process組み込み**: 導入言語、依存ストア、障害境界を既存システムへ漏らすため採用しない。
- **採用者払い出しIDを`recipient_id`にすること**: bounded contextを外部ID体系へ結合するため不採用。外部参照mappingを使う。
- **送信時のinline endpoint**: Contactとopt-outを迂回できるためプロトタイプでは採用しない。
- **リトライごとにTemplate/Contactを再解決すること**: 同じDeliveryの本文や宛先が変わるため採用しない。
- **API受付時に全Payloadを準備すること**: API hot pathへPostgreSQL読み取りとrenderingを集中させるため採用しない。
- **イベントへ本文と宛先を埋め込むこと**: replay metadataとPII保持期間を分離できなくなるため採用しない。

### Explicitly deferred

- Event Store、Change Feed、checkpoint、Reconciler走査のストレージ非依存化と、Cloud Spanner、Cloud Bigtable、AlloyDB／Cloud SQL for PostgreSQL Adapterの追加は将来検討とする。プロトタイプの実装対象は既存のScyllaDB Adapterのみとし、候補列挙は採用決定を意味しない。
- Push、Email、SMS、SlackのProvider Adapterと各provider receipt。
- RabbitMQ以外のQueue Adapterと、managed broker固有のlease/visibility semantics。
- マルチテナント分離、利用者RBAC、JWT/mTLS Adapter。
- 複数外部IDを一つのRecipientへaliasする機能とRecipient merge。
- 複数Contactからの宛先選択、locale、timezone、配信最適化。
- batch send、REST gateway、result streaming、公式SDK。
- 本番用Payload暗号化、key rotation、詳細なdata retention policy。
- production deployment profile、HA構成、capacity benchmark。
- ReceiverまたはProviderが冪等性も結果照会も提供しないチャネルで、配送優先と重複回避のどちらを選ぶかというprovider別保証レベル。
