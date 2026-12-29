# Resilient Order/Booking Pipeline

An event-driven service that reads order and booking events from Kafka,
confirms each one with an external partner system, and keeps working when
things break.

**Contents:** [Purpose](#purpose) · [How it works](#how-it-works) ·
[Tech stack](#tech-stack) · [Design decisions](#design-decisions) ·
[Run it](#run-it) · [Test it](#test-it) · [Operate it](#operate-it) ·
[Scope and next steps](#scope-and-next-steps) · [Project layout](#project-layout)

## Purpose

I built this to work through a problem common to booking and payment
platforms: many partner systems must be told when a booking is created or a
payment captured. The call itself is easy. The design work is in what happens
when something fails:

| What goes wrong | Risk | How this app handles it |
|---|---|---|
| The same event is delivered twice | Customer charged or booked twice | Redis records which events are in progress or done |
| The app crashes mid-processing | Event silently lost | The Kafka offset is committed only after the outcome is recorded |
| A partner fails or hangs | Threads pile up, everything slows | Timeouts, short retries and a circuit breaker per partner |
| One event keeps failing | Events behind it are stuck | It moves to a retry topic, later to a dead-letter topic |
| Redis or Kafka is down | Good events thrown away | They are retried until the outage clears |
| A message is unreadable | Consumer loops forever | It goes to the dead-letter topic |

The focus is correctness under failure. It runs on a local Docker stack, with
WireMock standing in for the partners.

## How it works

```mermaid
flowchart LR
    U[Upstream system] -->|publish| M[(order-events)]
    M --> C[Consumer]
    C --> I{Redis:<br/>done or claimed?}
    I -->|done| S[Skip]
    I -->|claimed by another| R[(order-events.retry)]
    I -->|free: claim it| P[Call partner<br/>breaker + retry + timeout]
    P -->|success| D[Mark done]
    P -->|failed, retries left| R
    P -->|retries used up<br/>or unknown partner| Q[(order-events.DLQ)]
    R -->|after a delay| C
    Q -->|replay by hand| M
```

1. An upstream system publishes an event to `order-events`.
2. The consumer checks Redis. A finished event is skipped. Otherwise it claims
   the event, so no one else processes it at the same time.
3. It calls the partner: `POST /{partnerId}/confirmations`.
   `BOOKING_CANCELLED` events need no call.
4. On success it marks the event done, then commits the Kafka offset.
5. On failure it releases the claim and republishes the event to
   `order-events.retry`, waiting 2, 4, 8, 16, then 32 seconds.
6. If the fifth retry also fails, the event goes to `order-events.DLQ` (the
   dead-letter queue, a holding topic for events that need attention), with the
   reason attached.

Each processing attempt makes up to 3 quick HTTP tries (500ms, then 1s apart)
before it counts as failed.

### Event format

```json
{
  "eventId": "evt-123",
  "orderId": "order-42",
  "partnerId": "healthy-partner",
  "type": "BOOKING_CREATED",
  "amount": 100.00,
  "currency": "USD",
  "occurredAt": "2026-01-01T10:00:00Z",
  "attempt": 0
}
```

- `eventId` identifies the event for de-duplication. A redelivery must reuse it.
- `type` is `BOOKING_CREATED`, `PAYMENT_AUTHORIZED`, `PAYMENT_CAPTURED`,
  `PROTECTION_ATTACHED` or `BOOKING_CANCELLED`.
- `attempt` is managed by the app. Publishers send `0`.

## Tech stack

| Component | Role here | Why I chose it |
|---|---|---|
| **Java 17** | Language | Long-term support release; records and switch expressions keep the code small. The blocking partner calls run on a few consumer threads, so I did not need virtual threads |
| **Spring Boot 3.3** | Application framework | Kafka, Redis, health and metrics with little wiring, so the code stays about failure handling |
| **Apache Kafka** | Events, retries, dead letters | Events must survive crashes and be replayable, and partitions let consumers work in parallel. A plain work queue gives weaker replay |
| **Spring Kafka** | Listeners and error handling | I wrote the retry consumer myself instead of using `@RetryableTopic`, to keep the flow explicit: an event claimed elsewhere is re-queued without using up a retry |
| **Redis** | De-duplication | An atomic "set if absent" with expiry is exactly the claim I need. The service has no database of its own, so adding one just for this was not worth it |
| **Resilience4j** | Circuit breaker and retry | Lets me create a breaker per partner in code. A service mesh would add infrastructure that a single service does not need |
| **Spring `RestClient`** | Partner calls | Simple blocking HTTP with timeouts, matching the blocking consumer. A reactive client would add complexity without a need for it |
| **Actuator + Micrometer** | Operations | Health, metrics, breaker state and the replay endpoint in one place |
| **WireMock** | Mock partner | I can make a partner fail or hang on demand |
| **Docker Compose** | Local infrastructure | Three brokers, ZooKeeper, Redis and WireMock with one command, so a broker can be killed locally |
| **JUnit, Testcontainers, Embedded Kafka** | Tests | Real Redis behaviour, with Kafka in-process to keep the tests quick |
| **Maven** | Build | Standard for Spring projects, and this is a single small module |

## Design decisions

Each has a longer record in [`docs/adr/`](docs/adr).

**Commit offsets manually, after processing** ([ADR-0001](docs/adr/0001-manual-offset-commit.md)).
*Not auto-commit:* it can commit an event before it is processed, so a crash
loses it. The price is that events can be delivered again.

**De-duplicate in Redis** ([ADR-0002](docs/adr/0002-idempotency-via-redis-claim.md)).
*Not Kafka transactions alone:* they cover reads and writes inside Kafka, not an
HTTP call to a partner. *Not an in-memory cache:* it is lost on restart and not
shared between instances.

**Retry through a separate topic** ([ADR-0003](docs/adr/0003-retry-topic-not-blocking-retry.md)).
*Not retrying in place:* one failing event would block every event behind it in
the partition. The price is that events for one order can be processed out of
order.

**A hand-written retry consumer, not `@RetryableTopic`.** An event is re-queued
for two different reasons: the partner call failed, or another consumer still
holds its claim. Only the first should use up a retry. With my own consumer I
re-queue a claimed event with the same attempt count, and the whole retry path
stays visible in one class.
*What it costs:* the retry consumer pauses while it waits, so a long delay can
hold up a shorter one behind it. `@RetryableTopic` gives each delay its own
topic and avoids that. It could be made to handle claimed events too, but they
would need special treatment. With more volume I would switch to it or build
delay tiers.

**One circuit breaker per partner** ([ADR-0004](docs/adr/0004-circuit-breaker-per-partner.md)).
*Not one shared breaker:* a single bad partner would cut off all of them. A
breaker opens when at least half of the last 20 calls fail (minimum 10 calls),
waits 15s, then tries 5 calls. Only listed partners are accepted, so bad input
cannot create unlimited breakers.

**Claims expire after 60s** ([ADR-0005](docs/adr/0005-claim-ttl-sizing.md)).
A claim must outlive the slowest attempt (about 17s with a 5s read timeout and
3 tries) but still expire, so a crashed instance does not block its event
forever. "Done" markers are kept for 72 hours.

**Give up after 5 retries** ([ADR-0006](docs/adr/0006-dlq-not-retry-forever.md)).
*Not retry forever:* permanently bad events would pile up unnoticed. *Not
drop:* the event would be lost. Redis and Kafka outages are the exception,
because they say nothing about the event.

**Commit the offset after dead-lettering** ([ADR-0007](docs/adr/0007-ack-on-failure-path-too.md)).
Once the event is safely on the dead-letter topic, the partition can move on.

**Three brokers, even locally** ([ADR-0008](docs/adr/0008-three-broker-cluster.md)).
Topics have 3 copies and need 2 in sync, so one broker can fail without losing
data. One broker would be lighter but could not show this.

### Delivery guarantee

Delivery is **at least once**. The effect happens once **if the partner honors
idempotency**. If the app crashes after the partner confirms but before Redis
records it, the call is repeated. Every call carries `eventId` in an
`Idempotency-Key` header so the partner can recognise the repeat. A change to
this app alone cannot close that gap, because the partner and Redis cannot be
updated in one transaction.

## Run it

**You need:** JDK 17, Maven, Docker (with Compose) and, for the chaos scripts,
`bash`, `curl` and `python3`. On macOS:

```bash
brew install maven
brew install --cask docker-desktop
```

**Start** (from the project folder, with Docker running):

```bash
docker compose up -d      # Kafka, Redis, mock partner
docker compose ps         # all six services should be Up
mvn spring-boot:run       # leave this running
```

If your default JDK is not 17, on macOS run
`export JAVA_HOME=$(/usr/libexec/java_home -v 17)` first.

**Check it,** in a second terminal:

```bash
curl http://localhost:8080/actuator/health
```

**Send an event:**

```bash
echo '{"eventId":"demo-1","orderId":"order-1","partnerId":"healthy-partner","type":"BOOKING_CREATED","amount":100.00,"currency":"USD","occurredAt":"2026-01-01T10:00:00Z","attempt":0}' |
  docker compose exec -T kafka-1 kafka-console-producer \
    --bootstrap-server kafka-1:29092 --topic order-events
```

The app log shows `Order order-1 confirmed with partner healthy-partner`.
Send the same line again and it is skipped as already completed.

**Stop:** Ctrl+C the app, then `docker compose down`.

### Settings

| Environment variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092,localhost:9093,localhost:9094` | Kafka brokers |
| `REDIS_HOST`, `REDIS_PORT` | `localhost`, `6379` | Redis |
| `PARTNER_BASE_URL` | `http://localhost:8089` | Partner gateway |
| `PARTNER_IDS` | `healthy-partner,partner-degraded` | Accepted partners, comma-separated |
| `SERVER_ADDRESS` | `127.0.0.1` | Interface the app listens on |

Timeouts, retry, breaker and claim settings are in
[`application.yml`](src/main/resources/application.yml).

## Test it

### Automated tests

```bash
mvn test
```

Docker must be running. The tests start their own Redis; Kafka and the partner
run inside the test process, so the app and Compose stack are not needed.

| Test | Checks |
|---|---|
| `IdempotencyRaceTest` | Only one of many concurrent claims wins (uses an in-memory model of the store) |
| `OrderEventJsonTest` | An event survives conversion to JSON and back |
| `OrderPipelineIntegrationTest` | Duplicates, dead-lettering, replay, partner isolation, timeouts, unknown partners, unreadable messages, Redis faults, Kafka health |

### Chaos scripts

*Chaos engineering* means breaking a system on purpose to see that it copes.
With the Compose stack and the app running:

```bash
./chaos/kill-broker.sh      # stop a Kafka broker under load
./chaos/kill-consumer.sh    # force-kill the app, restart it (and leave it running)
./chaos/degrade-partner.sh  # make one partner fail; only its breaker should open
```

`verify-exactly-once.sh` compares the events sent with the successful calls the
mock partner received, and fails on any missing or repeated one. Results are
logged in [`chaos/RESULTS.md`](chaos/RESULTS.md); entries marked illustrative
there are examples, not real runs.

## Operate it

| Task | Command or place |
|---|---|
| Health (includes Kafka and Redis) | `GET /actuator/health` |
| Breaker states | `GET /actuator/circuitbreakers` |
| Metrics | `GET /actuator/metrics/orderpipeline.events.processed` (also `orderpipeline.events.retried`, `orderpipeline.events.dead_lettered`, `orderpipeline.idempotency.rejected`; each appears after first use) |
| Replay dead letters | `curl -X POST -H 'Content-Type: application/json' -d '{}' http://localhost:8080/actuator/dlqreplay` |

Replay after fixing the cause. It resends up to 1000 events (send
`{"max": 10}` to limit it) with a fresh retry budget. Finished events are
skipped, and unreadable messages stay on the dead-letter topic. Dead letters
carry headers saying why they failed.

## Scope and next steps

I kept the scope to failure handling on a local stack. These are the known
gaps and how I would close them:

| Current scope | Next step |
|---|---|
| No authentication or TLS; everything listens on localhost only | Spring Security, Kafka SASL/TLS, Redis passwords |
| A repeat partner call is possible after a crash (see [Delivery guarantee](#delivery-guarantee)) | Where a partner ignores the key, look up the status before calling again |
| A partner outage over about a minute dead-letters its events | Longer retry delays per tier; automatic replay when the breaker closes |
| A long retry delay can hold up shorter ones behind it | A retry topic per delay, or a scheduler |
| Events for one order can be processed out of order | Version numbers checked before applying |
| A single Redis instance | Redis Cluster or a replicated store |
| Partner list is fixed at startup; all breakers share thresholds | Per-partner configuration |
| Replay is bulk and manual | A tool to inspect, edit and select events |
| Not load tested; no tracing or alerting | Load tests, OpenTelemetry, alerts on dead-letter depth |
| Spring Boot 3.3 is past free support | Upgrade to a supported release |

## Project layout

```
src/main/java/com/example/orderpipeline/
  consumer/        Kafka listeners: main and retry topics
  service/         Order processing and the partner client
  idempotency/     Claim and complete, backed by Redis
  dlq/             Dead-letter publisher and replay endpoint
  config/          Kafka setup, topics, error handling
  health/          Kafka health check
  model/           The event and its types
src/test/          Automated tests
chaos/             Failure scripts, mock partner stubs, results log
docs/DESIGN.md     Priorities, tradeoffs, rollout plan
docs/adr/          Architecture Decision Records
docs/postmortems/  Illustrative incident write-ups
docker-compose.yml Local infrastructure
```
