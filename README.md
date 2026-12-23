# Distributed Payments — failure-window laboratory

**A synthetic architectural demonstration, not a real payment processor.** No money moves, no financial institutions are contacted, and no card numbers, accounts or customer data are accepted. This repository is an original portfolio example, not employer code.

The interesting problem is not how to send a Kafka event. It is what happens when a process dies in the gap between two independently durable systems. This small Java 17 / Spring Boot service demonstrates how to make that gap survivable without claiming distributed exactly-once delivery.

## System design

```mermaid
flowchart LR
  Client["Client (stable idempotency key)"] --> API["Intent HTTP API"]
  API -->|"One local transaction"| DB[("PostgreSQL: intents + outbox")]
  DB -->|"Lease, then publish"| Relay["Outbox relay"]
  Relay -->|"Kafka ack before marking published"| Kafka["Kafka: payment-intents.v1"]
  Relay -->|"Lease token fences stale writers"| DB
  Kafka --> Consumer["Projection consumer"]
  Consumer -->|"One local transaction"| Inbox[("PostgreSQL: inbox + projection")]
  Consumer -->|"Commit offset after transaction"| Kafka
```

The producer and projection share a database server for convenience but they do not use a cross-component transaction. Their separate tables represent local consistency boundaries.

### Observe the crash window

| Failure | Durable state | What recovery does |
|---|---|---|
| HTTP response lost after commit | Intent and outbox both exist | Same key + content returns original intent. Different content returns 409. |
| Broker unavailable | Intent and outbox exist | Poller releases lease and backs off; HTTP request does not wait on broker. |
| Broker accepts, relay dies before marking published | Kafka record exists, lease remains | Expired lease allows another relay to publish the same event ID. Duplicate records are permitted. |
| Consumer commits but dies before acknowledging | Inbox and projection exist | Replayed event is a no-op; acknowledgment can proceed. |
| Projection insert fails | Neither inbox nor projection change is committed | Transaction rolls back. A poison event stops the consumer in this demo instead of silently advancing past it. |
| Relay A stalls past its lease, relay B claims | Two publishes might occur | Lease token fences old database mutations; consumer inbox handles duplicate messages. |

Invariant: every accepted intent has one outbox record. Every successfully applied event has one inbox marker and one corresponding projection row. Assumption: trusted producer, immutable serialized payload per event ID, durable database constraints and retained inbox.

## Run locally

Prerequisites: Docker with Compose v2; Java 17+ and Maven 3.9+ only if running outside Docker.

```sh
docker compose up --build -d
docker compose logs -f api
```

After the application starts, create an intent. Money is an integer in minor units (1299 = BRL 12.99). No payment is authorized or settled.

```sh
curl -i -X POST http://localhost:8080/payment-intents \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: checkout-42' \
  -d '{"amountMinor":1299,"currency":"BRL"}'
```

Expected HTTP 201 and a JSON body with `intent.id`, `intent.amountMinor`, `intent.currency`, `replayed:false`. Repeat exactly: HTTP 200, same ID, `replayed:true`. Change the amount under that key: HTTP 409. Missing/invalid key, invalid currency or nonpositive/out-of-range amount: HTTP 400. Retrieve original state with `GET /payment-intents/{id}` (404 when unknown).

Check persistent effects after allowing time for the asynchronous worker:

```sh
docker compose exec postgres psql -U demo -d payments -c \
 'select event_id, attempts, published_at from payment_outbox;'
docker compose exec postgres psql -U demo -d payments -c \
 'select * from payment_projection;'
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
 --bootstrap-server kafka:29092 --topic payment-intents.v1 --from-beginning --timeout-ms 5000
```

Try a broker outage: `docker compose stop kafka`. Submit a new intent using a **new** idempotency key. It should be accepted even while Kafka is offline. Inspect the outbox attempts and next_attempt. Restart Kafka using `docker compose start kafka`; confirm the row is eventually published and applied. This is a single-broker demo, not a broker durability benchmark.

Alternative to containerized API:

```sh
docker compose up -d postgres kafka
mvn spring-boot:run
```

Stop with `docker compose down` (preserves the Postgres volume). For a completely fresh **local demo** only, `docker compose down -v` deletes its data. All compose credentials are deliberately disposable, localhost-bound examples. Do not reuse them.

## Deterministic failure tests

```sh
mvn verify
```

The test suite executes API requests using Spring MVC and real SQL transactions on H2 in PostgreSQL compatibility mode. No Kafka broker is required, so the tests run offline after dependencies have been cached. They verify:

- identical HTTP retry and changed-body conflict;
- rollback of an intent if event serialization fails before outbox insertion;
- simultaneous requests under one idempotency key;
- the combined broker-ack/consumer-ack crash window by replaying the identical persisted payload and expiring the lease explicitly;
- stale lease fencing and delayed retry;
- rollback of the inbox marker when the projection fails.

The crash test simulates the storage boundaries deterministically; it does **not** demonstrate a real broker crash or prove PostgreSQL's full production behavior. Docker Compose is provided for the live broker exercise. The Kafka listener's error behavior deliberately stops processing on an unhandled event error; operator recovery is out of scope.

## Architecture decision records

| Decision | Alternatives considered | Why this design | Cost / when to revisit |
|---|---|---|---|
| Atomic intent + outbox | Publish after DB commit; two-phase commit | No dual-write gap; no Kafka on synchronous HTTP path | Polling load and delivery delay. At scale evaluate CDC (Debezium) or partitioned workers. |
| Lease + token fencing | Lock row while waiting for broker; single relay | No database lock held during network I/O. Multiple workers can race safely | Lease expiry can lead to duplicate delivery; no lease proves exactly-once. Use DB-clock leases and contention-aware claim SQL at scale. |
| Local consumer inbox | Trust Kafka producer idempotence; Kafka transactional offset/effect | External SQL effect and dedupe marker commit together | Inbox retention is a business correctness decision. Kafka transactions alone cannot atomically update external SQL. |
| Integer minor units | Floating-point amounts | Avoid binary floating-point rounding and preserve stable request equality | Currency-specific exponent handling, multi-tenancy and rounding rules needed for real domains. |
| Stable immutable event ID | Regenerate an event on every retry | Recover from ambiguous send results; projection sees same ID | Requires durable retention and same payload. Conflicting payload under same ID is rejected. |

Events use key = intent ID with the following schema (illustrative UUIDs):

```json
{
  "eventId": "31a69b3e-d5c7-43c0-ac1a-7f89f55eed91",
  "type": "PaymentIntentCreated",
  "version": 1,
  "paymentId": "2e8159d8-6ddf-4aa6-9ff2-bd65702ef45a",
  "amountMinor": 1299,
  "currency": "BRL"
}
```

This is a one-event-per-intent example, not a full payment lifecycle. The projection is an independent materialization, not a ledger. Idempotency key uniqueness is global in the demo; a real system would scope it to authenticated tenant and operation, and define a retention policy.

### Production boundaries

- There is no actual authorization, clearing, ledger, reconciliation, PCI certification, authentication, TLS or PII.
- Kafka replica count is 1, retry is bounded to a 60-second delay but not a maximum attempt count, one event is claimed per poll, and no DLQ/operator dashboard exists. A real system needs monitored retry age, lag, circuit breaking, alerting and a deliberate poison-event policy.
- Application-clock leases assume synchronized clocks; use a database time source and tune leases with latency budgets for production. The claim protocol prevents old workers modifying new claims, not duplicate broker writes.
- A single database is used for convenience; separate databases, schema migrations, connection budgets, backups, observability and failure isolation would be designed explicitly.
- No ordering guarantee across payment IDs. Kafka keying only gives partition-local order; adding multiple event types requires sequence/version checks and compensation design.
- The request contract accepts BRL, USD, EUR only, with amounts limited to 1,000,000,000 minor units. This is a lab limit, not a risk rule.
