# Sports Live Event Poller

Spring Boot service that:

1. Accepts event status updates via [`POST /events/status`](src/main/java/com/example/sports/controller/EventStatusController.java:1).
2. When an event becomes `LIVE`, starts a **per-event scheduled poller** that calls an external REST API every **10 seconds**.
3. Publishes each polled “live score update” to **Kafka** (with retry) when Kafka publishing is enabled.

This matches the assignment requirements around: REST endpoint to mark events live/not-live, scheduled REST polling while live, and publishing updates (Kafka).

---

## API

### `POST /events/status`

**Purpose:** mark an event as `LIVE` or `NOT_LIVE`.

Request body (see [`EventStatusRequest`](src/main/java/com/example/sports/model/EventStatusRequest.java:1)):

```json
{
  "eventId": "1234",
  "status": "LIVE"
}
```

Response body (see [`EventStatusResponse`](src/main/java/com/example/sports/model/EventStatusResponse.java:1)):

```json
{
  "eventId": "1234",
  "status": "LIVE",
  "jobScheduled": true
}
```

Example (Windows `cmd.exe`):

```bat
curl -X POST http://localhost:8080/events/status ^
  -H "Content-Type: application/json" ^
  -d "{\"eventId\":\"1234\",\"status\":\"LIVE\"}"
```

To stop polling for an event:

```bat
curl -X POST http://localhost:8080/events/status ^
  -H "Content-Type: application/json" ^
  -d "{\"eventId\":\"1234\",\"status\":\"NOT_LIVE\"}"
```

---

## Scheduling (10s per live event)

When an event is marked `LIVE`, the service schedules a dedicated job for that event via [`EventLifecycleService`](src/main/java/com/example/sports/service/EventLifecycleService.java:1) which runs [`PollingJob`](src/main/java/com/example/sports/service/PollingJob.java:1) at a fixed rate.

Default interval is **10 seconds**, configured via:

* `app.polling.interval-ms` (default: `10000`)

You can change it in [`application.yml`](src/main/resources/application.yml:1) or override at runtime:

```bat
mvn spring-boot:run -Dspring-boot.run.arguments=--app.polling.interval-ms=2000
```

---

## External REST API

The poller calls the external endpoint:

* `GET {app.external-api.base-url}/{eventId}/live`

Implemented in [`ExternalSportsApiClient`](src/main/java/com/example/sports/client/ExternalSportsApiClient.java:1).

Expected JSON response (see [`ExternalEventResponse`](src/main/java/com/example/sports/model/ExternalEventResponse.java:1)):

```json
{
  "eventId": "1234",
  "currentScore": "10:0"
}
```

### Running with the built-in mock external API

This repo includes a mock controller for the external API:

* [`MockExternalSportsApiController`](src/main/java/com/example/sports/mock/MockExternalSportsApiController.java:1)
* Enabled when the Spring profile `mock-external` is active
* Exposes: `GET /api/events/{eventId}/live`

The default base URL in [`application.yml`](src/main/resources/application.yml:1) points to the local mock path (`http://localhost:8080/api/events`) so you can run everything in one process.

---

## Kafka publishing

Polling results are turned into a Kafka payload (see [`KafkaMessage`](src/main/java/com/example/sports/model/KafkaMessage.java:1)) and published using an `EventPublisher` implementation.

### `app.kafka.enabled`

* Property: `app.kafka.enabled`
* Default: `true` (see [`AppProperties.Kafka`](src/main/java/com/example/sports/config/AppProperties.java:47))
* When `true`, [`KafkaPublisher`](src/main/java/com/example/sports/kafka/KafkaPublisher.java:1) is used.
* When `false`, publishing is disabled (a no-op publisher is used).

### `mock-external` disables Kafka

The `mock-external` profile sets:

* `app.kafka.enabled: false` in [`application-mock-external.yml`](src/main/resources/application-mock-external.yml:1)

This is useful for local runs when you do not have a Kafka broker.

### Enabling Kafka and choosing the topic

When Kafka is enabled, you must provide:

* `app.kafka.topic` (default is `events.live.updates` in [`application.yml`](src/main/resources/application.yml:1))
* a reachable broker (default bootstrap server is `localhost:9092` in [`application.yml`](src/main/resources/application.yml:1))

If Kafka is enabled and no broker/topic exists, publishing will fail (and the poller logs warnings/errors).

---

## How to run

Prereqs:

* Java + Maven installed (project is built with Maven)

### Run (default configuration)

```bat
mvn spring-boot:run
```

Notes:

* Default config enables Kafka (`app.kafka.enabled=true`). You need a Kafka broker + the configured topic.

### Run using the built-in mock external API and Kafka disabled

```bat
mvn -Dspring-boot.run.profiles=mock-external spring-boot:run
```

---

## Tests

### Unit tests (no Docker required)

Most tests in this project are pure unit / component tests and do **not** require Docker.

```bat
mvn test
```

Tests live under [`src/test/java`](src/test/java:1) and cover the controller, scheduling lifecycle logic, and Kafka publisher behavior.

### Integration test (Kafka-compatible broker via Testcontainers)

The project includes an integration test that verifies end-to-end message publishing to a Kafka-compatible broker using Testcontainers.

For this purpose, Redpanda is used as a lightweight and reliable Kafka API–compatible broker for test environments.

#### Requirements:

Docker Desktop / Docker Engine must be installed and running

To run the integration test:

```bat
mvn -Dtest=KafkaPublisherIntegrationTest test
```

If Docker is not available, the integration test is automatically skipped due to:

@Testcontainers(disabledWithoutDocker = true)

---

## Design decisions & assumptions

* **Per-event scheduler:** each live event gets its own scheduled task (instead of one global poll loop) to simplify start/stop behavior and keep event lifecycles independent.
* **Idempotent status updates:** setting the same state repeatedly does not create duplicate scheduled jobs.
* **Blocking external call:** polling uses a blocking WebClient call because the job runs on a scheduler thread and the logic is simple (see [`ExternalSportsApiClient.fetchLiveEvent()`](src/main/java/com/example/sports/client/ExternalSportsApiClient.java:28)).
* **Best-effort polling:** failures during a tick are logged and do not stop the scheduler (see [`PollingJob.run()`](src/main/java/com/example/sports/service/PollingJob.java:25)).
* **Kafka retry:** publishing retries a small number of times with backoff for transient failures (see [`KafkaPublisher.publishWithRetry()`](src/main/java/com/example/sports/kafka/KafkaPublisher.java:31)).
* **Topic existence is treated as misconfiguration:** missing topic is treated as non-retriable (see [`KafkaPublisher.isRetriable()`](src/main/java/com/example/sports/kafka/KafkaPublisher.java:62)).

---

## AI usage disclosure

AI assistance was used to:

* AI tools were used to assist with documentation wording and structure.
* All functionality was implemented, reviewed, and verified manually.

Verification steps performed after AI-assisted changes:

* ran Maven build/test lifecycle locally (`mvn test`, `mvn -DskipTests package`)
* ensured README statements match the code/config in:
  * [`application.yml`](src/main/resources/application.yml:1)
  * [`application-mock-external.yml`](src/main/resources/application-mock-external.yml:1)
  * [`EventLifecycleService`](src/main/java/com/example/sports/service/EventLifecycleService.java:1)
  * [`KafkaPublisher`](src/main/java/com/example/sports/kafka/KafkaPublisher.java:1)
