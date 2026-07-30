# Event-Driven Webhook Reliability Platform

A webhook delivery platform built in **Go** and **AWS** to explore reliable event delivery under real-world failure conditions.

The system accepts events through a REST API, creates deliveries for subscribed webhook endpoints, signs outbound requests, records delivery attempts, retries transient failures, prevents duplicate processing, and supports manual replay.

![Go](https://img.shields.io/badge/Go-00ADD8?style=flat&logo=go&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-232F3E?style=flat&logo=amazonwebservices&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)
![DynamoDB](https://img.shields.io/badge/DynamoDB-4053D6?style=flat&logo=amazondynamodb&logoColor=white)
![AWS Lambda](https://img.shields.io/badge/Lambda-FF9900?style=flat&logo=awslambda&logoColor=white)
![Amazon API Gateway](https://img.shields.io/badge/API_Gateway-FF4F8B?style=flat&logo=amazonapigateway&logoColor=white)
![Amazon SQS](https://img.shields.io/badge/SQS-FF4F8B?style=flat&logo=amazonsqs&logoColor=white)
![AWS IAM](https://img.shields.io/badge/AWS_IAM-232F3E?style=flat&logo=amazonwebservices&logoColor=white)
![AWS SAM](https://img.shields.io/badge/AWS_SAM-232F3E?style=flat&logo=amazonwebservices&logoColor=white)
![Bash](https://img.shields.io/badge/Bash-4EAA25?style=flat&logo=gnubash&logoColor=white)

---

## Why this project?

Sending a webhook once is easy.

Delivering it **reliably** is harder.

This project focuses on the failure cases that appear in distributed systems:

- What happens when a destination returns `500`?
- What if the receiver rate-limits requests?
- What if a request times out?
- What if the same queue message is delivered more than once?
- What if application state is saved but queue publication fails?
- How can a receiver verify that a webhook is authentic?
- How can failed deliveries be inspected and replayed?

The platform treats those cases as part of the normal delivery lifecycle instead of edge cases.

---

## Highlights

- **Idempotent event creation** using client-supplied idempotency keys
- **Transactional outbox pattern** for durable event-to-queue handoff
- **Serverless AWS API** exposed through Amazon API Gateway and AWS Lambda
- **Asynchronous AWS delivery pipeline** using DynamoDB Streams, Lambda, and SQS
- **AWS IAM permissions** for controlled access between deployed cloud resources
- **Infrastructure as code** with AWS SAM (`template.yaml` + `samconfig.toml`)
- **Bash automation** for unit, coverage, integration, E2E, smoke, and performance workflows
- **Duplicate-safe workers** using delivery-attempt locking
- **HMAC-SHA256 webhook signatures**
- **Hashed API-key authentication**
- **Automatic retries** with bounded backoff and jitter
- **Permanent failure and exhausted-attempt states**
- **Delivery attempt history** with status, duration, error, and response preview
- **Manual replay** of deliveries
- **Local failure simulator** for success, failure, timeout, rate-limit, and flaky behavior
- **Unit, integration, end-to-end, smoke, and performance test tooling**

---

## Architecture

### AWS

```mermaid
flowchart LR
    Client[API Client] --> Gateway[API Gateway]
    Gateway --> API[API Lambda]
    API --> DB[(DynamoDB)]

    DB --> Stream[DynamoDB Streams]
    Stream --> Dispatcher[Dispatcher Lambda]
    Dispatcher --> Queue[SQS]
    Queue --> Worker[Worker Lambda]

    Worker --> Endpoint[Webhook Endpoint]
    Worker --> DB

    Queue -. repeated infrastructure failures .-> DLQ[Dead-Letter Queue]
```

### Local development

```mermaid
flowchart LR
    Client[API Client] --> API[Local API :8080]
    API --> DB[(DynamoDB Local)]
    API --> Worker[Inline Worker]
    Worker --> Receiver[Test Receiver :9999]
    Worker --> DB
```

Local mode reuses the same service and delivery logic while executing delivery inline, making the project easier to run without provisioning the full AWS messaging stack.

---

## How it works

1. A client authenticates using `X-API-Key`.
2. The client registers one or more webhook endpoints.
3. Each endpoint subscribes to selected event types.
4. The client creates an event using an `Idempotency-Key`.
5. The platform creates deliveries for matching endpoints.
6. The delivery worker sends a signed HTTP `POST`.
7. Successful attempts are persisted.
8. Retryable failures create delayed retry work.
9. Permanent failures stop immediately.
10. Deliveries that fail can be inspected and replayed.

---

## Reliability model

### Idempotent event creation

`POST /events` requires:

```http
Idempotency-Key: <client-generated-key>
```

The key allows a caller to safely retry an event-creation request without creating duplicate logical events when the original request has an uncertain outcome.

### Transactional outbox

The AWS path separates durable persistence from queue publication.

```text
Application transaction
        │
        ▼
DynamoDB outbox record
        │
        ▼
DynamoDB Stream
        │
        ▼
Dispatcher Lambda
        │
        ▼
SQS
        │
        ▼
Worker Lambda
```

The dispatcher publishes pending outbox records and marks them as sent.

If publication succeeds but marking the outbox record fails, the record may be published again. The worker is designed to tolerate that by rejecting duplicate or stale delivery attempts.

### Retry policy

The default configuration permits up to **5 delivery attempts**.

| Attempt | Base delay |
| ---: | ---: |
| 1 | Immediate |
| 2 | 30 seconds |
| 3 | 2 minutes |
| 4 | 5 minutes |
| 5 | 15 minutes |

A retry adds up to **10 seconds of random jitter**.

The following responses are retryable:

```text
408  Request Timeout
425  Too Early
429  Too Many Requests
500  Internal Server Error
502  Bad Gateway
503  Service Unavailable
504  Gateway Timeout
```

Network and timeout errors are also retried.

Other non-2xx HTTP responses are treated as permanent failures.

### Delivery states

Typical state transitions are:

```text
PENDING ───────────────► SUCCEEDED

PENDING ─► RETRYING ──► SUCCEEDED

PENDING ─► RETRYING ──► EXHAUSTED

PENDING ───────────────► FAILED
```

---

## Security

### API authentication

Protected API routes require:

```http
X-API-Key: <api-key>
```

The authentication layer hashes API keys with **SHA-256** before looking up the associated customer record.

### Webhook signing

Outbound deliveries include:

```http
X-Webhook-ID: <delivery-id>
X-Webhook-Event-ID: <event-id>
X-Webhook-Timestamp: <unix-timestamp>
X-Webhook-Signature: v1=<signature>
```

The signature is an **HMAC-SHA256** over:

```text
timestamp + "." + raw_request_body
```

A receiver can recompute the signature using its webhook secret and reject modified or unauthenticated payloads.

### Additional protections

- Automatic redirects are disabled for outbound webhook requests.
- Private/local webhook targets are disabled by default.
- Delivery workers suppress duplicate or stale attempts.
- API keys should be treated as secrets and never committed.
- Webhook secrets should be stored securely by receivers.

---

## Tech stack

| Area | Technology |
| --- | --- |
| Language | Go |
| API | Go `net/http`, Amazon API Gateway |
| Compute | AWS Lambda |
| Database | Amazon DynamoDB |
| Messaging | Amazon SQS |
| Event propagation | DynamoDB Streams |
| Identity & access | AWS IAM |
| Infrastructure as code | AWS SAM |
| Deployment configuration | `template.yaml`, `samconfig.toml` |
| Reliability | Transactional outbox, idempotency, retries, attempt locking |
| Security | SHA-256 API-key hashing, HMAC-SHA256 signing |
| Automation | Bash scripts, Makefile |
| Local infrastructure | Docker, Docker Compose, DynamoDB Local |
| Testing | Go `testing`, `httptest`, Bash test workflows |
| Performance testing | Go performance client + Bash automation |

### AWS services

```text
Amazon API Gateway
AWS Lambda
Amazon DynamoDB
DynamoDB Streams
Amazon SQS
AWS IAM
AWS SAM
```

### Development and automation

```text
Go
Bash
Docker
Docker Compose
Git
Make
AWS SAM CLI
```

---

## Project structure

```text
.
├── .aws-sam/                    # Generated AWS SAM build output
├── cmd/
│   ├── api-lambda/              # API Gateway Lambda entrypoint
│   │   ├── main.go
│   │   └── main_test.go
│   ├── dispatcher-lambda/       # DynamoDB Stream -> SQS dispatcher
│   ├── local-api/               # Local HTTP API
│   ├── migrate/                 # DynamoDB table/bootstrap utility
│   ├── receiver/                # Local webhook receiver/failure simulator
│   ├── seed-customer/           # Local customer and API-key seeding
│   └── worker-lambda/           # SQS webhook delivery worker
├── coverage/                    # Generated coverage output
├── internal/
│   ├── auth/                    # API-key authentication
│   ├── config/                  # Environment configuration
│   ├── delivery/                # Delivery worker, signing, retry policy
│   ├── domain/                  # Domain models
│   ├── ids/                     # Identifier generation
│   ├── publisher/               # Inline/SQS publishing
│   ├── service/                 # Application services
│   ├── store/                   # Persistence abstraction/DynamoDB store
│   └── testutil/                # Shared test helpers and fake store
├── performance-results/         # Generated performance-test results
├── scripts/                     # Bash automation and validation workflows
│   ├── setup_performance_endpoint.sh
│   ├── test_aws_smoke.sh
│   ├── test_coverage.sh
│   ├── test_local_e2e.sh
│   ├── test_performance.sh
│   ├── test_store_integration.sh
│   └── test_unit.sh
├── test/
│   └── performance/
│       └── main.go              # Performance-test client
├── .env.local.example
├── .gitignore
├── docker-compose.yml
├── go.mod
├── go.sum
├── Makefile                     # Common development/test commands
├── samconfig.toml                # AWS SAM deployment configuration
└── template.yaml                 # AWS SAM infrastructure definition
```

---

## API

All application endpoints except the local health check require `X-API-Key`.

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/health` | Local API health check |
| `POST` | `/webhooks` | Register a webhook endpoint |
| `GET` | `/webhooks` | List webhook endpoints |
| `POST` | `/events` | Create an event |
| `GET` | `/events/{eventId}/deliveries` | List deliveries for an event |
| `GET` | `/deliveries/{deliveryId}` | Inspect a delivery and attempts |
| `POST` | `/deliveries/{deliveryId}/replay` | Replay a delivery |

### Register a webhook

```bash
curl -X POST http://localhost:8080/webhooks \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $API_KEY" \
  -d '{
    "url": "http://127.0.0.1:9999/success",
    "eventTypes": ["order.created"]
  }'
```

Example response:

```json
{
  "endpointId": "ep_...",
  "secret": "whsec_...",
  "enabled": true
}
```

Save the returned `secret`. The receiving service uses it to verify future webhook deliveries.

### Create an event

```bash
curl -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $API_KEY" \
  -H "Idempotency-Key: order-123-created" \
  -d '{
    "type": "order.created",
    "payload": {
      "orderId": "ord_123"
    }
  }'
```

Example response:

```json
{
  "eventId": "evt_...",
  "status": "QUEUED",
  "deliveryCount": 1
}
```

### List an event's deliveries

```bash
curl \
  -H "X-API-Key: $API_KEY" \
  http://localhost:8080/events/<event-id>/deliveries
```

### Inspect a delivery

```bash
curl \
  -H "X-API-Key: $API_KEY" \
  http://localhost:8080/deliveries/<delivery-id>
```

### Replay a delivery

```bash
curl -X POST \
  -H "X-API-Key: $API_KEY" \
  http://localhost:8080/deliveries/<delivery-id>/replay
```

---

# Local development

## Prerequisites

Install:

- **Go**
- **Docker**
- **Git**

Clone the repository:

```bash
git clone https://github.com/ducmanhto/webhook-reliability-platform.git
cd webhook-reliability-platform
```

---

## 1. Configure the environment

Use the included example as the starting point:

```bash
cp .env.local.example .env.local
```

Review the values before starting the application.

The application supports the following configuration:

| Variable | Default | Description |
| --- | --- | --- |
| `APP_ENV` | `local` | Runtime environment |
| `AWS_REGION` | `us-west-2` | AWS region |
| `TABLE_NAME` | `WebhookPlatform` | DynamoDB table name |
| `QUEUE_URL` | empty | Required when `QUEUE_MODE=sqs` |
| `DYNAMODB_ENDPOINT` | empty | DynamoDB endpoint override |
| `QUEUE_MODE` | `inline` | `inline` for local delivery or `sqs` for queue publishing |
| `ALLOW_PRIVATE_ENDPOINTS` | `false` | Permit private/local webhook URLs |
| `HTTP_TIMEOUT_SECONDS` | `8` | Outbound HTTP timeout |
| `MAX_ATTEMPTS` | `5` | Maximum delivery attempts |
| `DELIVERY_RATE_LIMIT` | `60` | Delivery rate-limit setting |
| `API_RATE_LIMIT` | `100` | API rate-limit setting |
| `LOG_LEVEL` | `info` | Logging level |

For local receiver testing, the application must be allowed to call `127.0.0.1`:

```bash
export ALLOW_PRIVATE_ENDPOINTS=true
```

A minimal local configuration is:

```bash
export APP_ENV=local
export AWS_REGION=us-west-2
export TABLE_NAME=WebhookPlatform
export DYNAMODB_ENDPOINT=http://localhost:8000
export QUEUE_MODE=inline
export ALLOW_PRIVATE_ENDPOINTS=true

# Dummy credentials are sufficient for DynamoDB Local.
export AWS_ACCESS_KEY_ID=local
export AWS_SECRET_ACCESS_KEY=local
```

---

## 2. Start local infrastructure

The repository includes:

```text
docker-compose.yml
```

Use the project Docker Compose configuration for local infrastructure:

```bash
docker compose up -d
```

Confirm the containers are running:

```bash
docker compose ps
```

---

## 3. Create the DynamoDB schema

Run the migration/bootstrap command:

```bash
go run ./cmd/migrate
```

This creates the application's DynamoDB table and secondary index if they do not already exist.

---

## 4. Seed a customer

Create a development customer and API key:

```bash
go run ./cmd/seed-customer
```

The command prints values similar to:

```text
CUSTOMER_ID=cust_...
API_KEY=api_...
```

Export the generated API key:

```bash
export API_KEY="api_..."
```

The raw API key is not recoverable from DynamoDB, so keep the generated value for the development session.

---

## 5. Start the local API

```bash
go run ./cmd/local-api
```

The API listens on:

```text
http://localhost:8080
```

Verify it:

```bash
curl http://localhost:8080/health
```

Expected response:

```json
{
  "status": "ok"
}
```

---

## 6. Register a receiver endpoint

Start by registering:

```text
http://127.0.0.1:9999/success
```

using the [Register a webhook](#register-a-webhook) request.

Copy the returned webhook secret.

---

## 7. Start the test receiver

In another terminal:

```bash
export WEBHOOK_SECRET="whsec_..."
go run ./cmd/receiver
```

The receiver listens on:

```text
http://localhost:9999
```

It exposes several behaviors for deterministic failure testing:

| Endpoint | Behavior |
| --- | --- |
| `/success` | Validates signature and returns `200` |
| `/fail` | Validates signature and returns `500` |
| `/rate-limit` | Validates signature and returns `429` with `Retry-After` |
| `/flaky` | Returns either success or server failure |
| `/slow` | Sleeps long enough to exceed the default client timeout |
| `/verify` | Returns success only for a valid signature |

---

## 8. Send an event

Create an event using:

```bash
curl -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $API_KEY" \
  -H "Idempotency-Key: local-test-001" \
  -d '{
    "type": "order.created",
    "payload": {
      "orderId": "ord_123"
    }
  }'
```

Use the returned event ID to inspect its deliveries.

---

## 9. Stop local infrastructure

```bash
docker compose down
```

---

# Testing

## Go test suite

Run all Go tests:

```bash
go test ./...
```

Run with the race detector:

```bash
go test -race ./...
```

Run with coverage:

```bash
go test -cover ./...
```

The test suite covers behavior including:

- authentication requirements
- API-key hashing
- disabled and invalid API keys
- webhook creation and listing
- event idempotency requirements
- event-to-delivery creation
- HMAC signing and verification
- tampered-payload rejection
- retryable HTTP status classification
- retry delay and jitter bounds
- successful webhook delivery
- retry creation after transient failure
- permanent failure handling
- exhausted retry handling
- duplicate/stale attempt suppression
- disabled endpoints
- outbox dispatch
- SQS partial batch failures

---

## Test scripts

The repository includes repeatable **Bash-based** test workflows under `scripts/`.

```text
scripts/test_unit.sh
scripts/test_coverage.sh
scripts/test_store_integration.sh
scripts/test_local_e2e.sh
scripts/test_aws_smoke.sh
scripts/test_performance.sh
scripts/setup_performance_endpoint.sh
```

Run a script from the repository root, for example:

```bash
./scripts/test_unit.sh
```

Local end-to-end validation:

```bash
./scripts/test_local_e2e.sh
```

Coverage:

```bash
./scripts/test_coverage.sh
```

Store integration testing:

```bash
./scripts/test_store_integration.sh
```

AWS smoke testing:

```bash
./scripts/test_aws_smoke.sh
```

Performance testing:

```bash
./scripts/test_performance.sh
```

Generated reports are kept outside the application source:

```text
coverage/
performance-results/
```

---


# Automation and developer tooling

The repository uses **Bash scripts** and a **Makefile** to keep common development and validation workflows repeatable.

### Bash workflows

| Script | Purpose |
| --- | --- |
| `scripts/test_unit.sh` | Run the unit-test workflow |
| `scripts/test_coverage.sh` | Generate/test code coverage |
| `scripts/test_store_integration.sh` | Exercise persistence/integration behavior |
| `scripts/test_local_e2e.sh` | Run the local end-to-end workflow |
| `scripts/test_aws_smoke.sh` | Validate a deployed AWS environment |
| `scripts/setup_performance_endpoint.sh` | Prepare the endpoint used for performance testing |
| `scripts/test_performance.sh` | Execute the performance-test workflow |

This keeps important validation steps executable rather than leaving them as manual README instructions.

The repository also includes a `Makefile` for convenient command entrypoints and AWS SAM files for reproducible cloud builds and deployment.

---

# AWS deployment

The production-style cloud path is defined and deployed with **AWS SAM**.

SAM describes the serverless application in `template.yaml`, while `samconfig.toml` stores deployment configuration. The deployed architecture uses **Amazon API Gateway** as the public HTTP entrypoint, **AWS Lambda** for compute, **DynamoDB** for persistence, **DynamoDB Streams** for outbox events, **SQS** for asynchronous delivery work, and **AWS IAM** to control access between AWS resources.

Relevant files and entrypoints:

```text
template.yaml
samconfig.toml
cmd/api-lambda/
cmd/dispatcher-lambda/
cmd/worker-lambda/
```

### AWS components

| Component | Role |
| --- | --- |
| Amazon API Gateway | Public REST API entrypoint |
| API Lambda | Handles authenticated API requests |
| DynamoDB | Stores customers, endpoints, events, deliveries, attempts, and outbox state |
| DynamoDB Streams | Emits changes used by the outbox dispatcher |
| Dispatcher Lambda | Publishes pending outbox work to SQS |
| Amazon SQS | Buffers asynchronous webhook delivery jobs |
| Worker Lambda | Performs outbound webhook delivery |
| AWS IAM | Restricts permissions used by deployed AWS components |
| AWS SAM | Defines, builds, and deploys the serverless application |

Build the deployment artifacts:

```bash
sam build
```

The generated build output is written under:

```text
.aws-sam/
```

Deploy using the repository's SAM configuration:

```bash
sam deploy
```

For an initial deployment where local SAM configuration has not yet been established, use:

```bash
sam deploy --guided
```

# Design decisions

## Why a transactional outbox?

A naive implementation can lose work:

```text
1. Save event to database      ✓
2. Publish queue message       ✗
3. Process crashes
```

The database now contains the event, but no delivery work exists in the queue.

The outbox pattern persists the intent to publish alongside application state. A separate dispatcher can retry publication independently.

---

## Why attempt-level idempotency?

Queues generally provide **at-least-once delivery**, so duplicate messages must be expected.

Before delivering a webhook, the worker acquires a lock for the specific delivery attempt. Duplicate or stale queue messages therefore become harmless no-ops instead of duplicate outbound HTTP requests.

---

## Why HMAC signatures?

Possession of a webhook URL does not prove who sent a request.

Signing the exact payload and timestamp allows the receiver to verify:

- the sender possessed the endpoint secret
- the request body was not modified after signing

---

## Why distinguish retryable failures?

Not every failure should be retried.

A temporary `503` may recover.

A permanent `400` generally will not.

Classifying errors prevents unnecessary retry traffic while still recovering from transient downstream failures.

---

## Why save delivery attempts?

A final state such as:

```text
FAILED
```

does not explain what happened.

Attempt history provides operational context such as:

```text
attempt
status code
duration
error
response preview
timestamp
```

That makes the system easier to debug and makes manual replay an informed decision.

---

# What I learned

This project was primarily an exercise in **reliability engineering and distributed-systems design**.

The most important lesson was that a reliable system is not one where failures never happen. It is one where failures are:

- expected
- observable
- bounded
- recoverable
- safe to retry

Building both local and AWS execution paths also reinforced the value of separating application logic from infrastructure-specific code so the same core behavior can be tested without requiring a full cloud deployment.

---

## Author

**Duc Manh To (Tom)**  
B.Sc. Computing Science — Simon Fraser University  
AI & Computing Systems

Email: [tomanh2104@gmail.com](mailto:tomanh2104@gmail.com)
