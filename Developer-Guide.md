# Developer Guide

Everything you need to use **kafka-production-guard** in a Spring Boot Kafka consumer: what it does, how to wire it,
how to configure it, and the pitfalls to avoid.

> Applies to version **0.1.0** · Java 17+ · Spring Boot 3.5.x · Spring for Apache Kafka

## Contents

1. [What problem does it solve?](#1-what-problem-does-it-solve)
2. [How it works](#2-how-it-works)
3. [Quick start (5 minutes)](#3-quick-start-5-minutes)
4. [Choosing an idempotency store](#4-choosing-an-idempotency-store)
5. [Configuration reference](#5-configuration-reference)
6. [Idempotency keys](#6-idempotency-keys)
7. [Failure handling: retries, poison messages and the DLT](#7-failure-handling-retries-poison-messages-and-the-dlt)
8. [Metrics](#8-metrics)
9. [Extending the library](#9-extending-the-library)
10. [Guarantees and gotchas (read this)](#10-guarantees-and-gotchas-read-this)
11. [Testing your integration](#11-testing-your-integration)
12. [Troubleshooting](#12-troubleshooting)
13. [FAQ](#13-faq)

---

## 1. What problem does it solve?

Kafka consumers are **at-least-once**: after a rebalance, a crash before the offset commit, or a producer retry, the
same record can reach your listener more than once. Two further problems hurt production systems:

| Problem | Without the guard | With the guard |
|---|---|---|
| **Duplicate delivery** | Side effects (payments, e-mails, DB writes) run twice | The second delivery is detected and skipped |
| **Two instances take the same record** | Both process it concurrently | One wins an atomic claim; the other waits and then skips |
| **Poison message** (cannot ever succeed) | Retried forever, or blocks the partition | Detected as non-retryable and sent straight to a Dead Letter Topic (DLT) |
| **Transient failure** (DB down, timeout) | Immediate redelivery storm | Retried with exponential backoff, then dead-lettered |
| **No visibility** | You find out from customers | Micrometer counters for skipped, conflicting and dead-lettered records |

You add a dependency and a few lines of YAML. **No change to your `@KafkaListener` code** is required.

## 2. How it works

The starter auto-configures three things on Spring Boot's default listener container factory:

1. **`IdempotencyAdvice`** wraps every single-record listener call.
2. **`DefaultErrorHandler`** with exponential backoff and a `DeadLetterPublishingRecoverer`.
3. **Metrics** (Micrometer when available, otherwise a no-op).

```mermaid
flowchart TD
    A[Record arrives] --> B{Resolve key}
    B -- null --> P[Run listener, no guard]
    B -- key --> C["store.claim(group|key)"]
    C -- DUPLICATE --> D[Skip, commit offset<br/>metric: duplicates.skipped]
    C -- IN_PROGRESS --> E[Throw ConcurrentProcessingException<br/>retry with backoff<br/>metric: inprogress.conflicts]
    C -- ACQUIRED --> F[Run your listener]
    F -- success --> G["store.complete(key, retention)"]
    F -- exception --> H["store.release(key)"] --> I{Error handler}
    I -- retryable --> J[Backoff and retry] --> A
    I -- non-retryable --> K[Publish to topic.DLT as POISON]
    I -- retries exhausted --> L[Publish to topic.DLT as RETRIES_EXHAUSTED]
```

Key points:

- The store key is **`<consumer-group>|<idempotency-key>`**, so two different consumer groups can each process the
  same message once. Duplicates are only detected **within a group**.
- A claim is one of `ACQUIRED`, `DUPLICATE` (already `COMPLETED`) or `IN_PROGRESS` (held by someone else).
- On failure the claim is **released**, so a retry can acquire it again. On success it becomes `COMPLETED` and is
  kept for `retention`.
- Skipping a duplicate means the listener returns normally, so the offset is committed.

## 3. Quick start (5 minutes)

### 3.1 Dependencies (Redis store, recommended)

```xml
<dependency>
  <groupId>io.github.palmurugan</groupId>
  <artifactId>kafka-production-guard-spring-boot-starter</artifactId>
  <version>0.1.0</version>
</dependency>
<dependency>
  <groupId>io.github.palmurugan</groupId>
  <artifactId>kafka-production-guard-redis</artifactId>
  <version>0.1.0</version>
</dependency>
<dependency>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-data-redis</artifactId>
</dependency>
```

For a database instead, replace the Redis modules with `kafka-production-guard-jdbc` (see [section 4](#4-choosing-an-idempotency-store)).

### 3.2 Configuration

```yaml
spring:
  kafka:
    bootstrap-servers: broker:9092
    consumer:
      group-id: my-service          # the guard scopes keys per consumer group
  data:
    redis:
      host: redis-host
      port: 6379

kafka:
  guard:
    idempotency:
      store-type: redis             # fail fast if Redis is not wired (recommended in production)
      in-progress-ttl: 60s          # must be longer than your slowest listener
      retention: 7d                 # how long a processed key is remembered
    retry:
      max-attempts: 3               # retries after the first delivery
      initial-interval: 1s
      multiplier: 2.0
      max-interval: 30s
```

### 3.3 Send messages with an idempotency key

```java
ProducerRecord<String, String> record = new ProducerRecord<>("orders", payload);
record.headers().add("idempotency-key", "order-12345".getBytes(StandardCharsets.UTF_8));
kafkaTemplate.send(record);
```

### 3.4 Your listener stays unchanged

```java
@KafkaListener(topics = "orders", groupId = "my-service")
public void onOrder(ConsumerRecord<String, String> record) {
    orderService.process(record.value());   // runs once per idempotency key
}
```

> The sample app and all tests use listeners whose first parameter is a `ConsumerRecord`, which is the verified shape.
> The guard itself only intercepts invocations whose first argument is a `ConsumerRecord`; other signatures are untested.

### 3.5 Pre-create the dead letter topics

For each guarded topic `X`, a topic `X.DLT` must exist (or broker auto-creation must be on):

```
kafka-topics.sh --create --topic orders.DLT --partitions 1 --replication-factor 3 --bootstrap-server broker:9092
```

## 4. Choosing an idempotency store

| `store-type` | Module | Safe across instances | Use for |
|---|---|---|---|
| `redis` | `kafka-production-guard-redis` | Yes (atomic Lua scripts) | **Production default** |
| `jdbc` | `kafka-production-guard-jdbc` | Yes (primary-key insert) | You already have a DB; PostgreSQL validated |
| `memory` | core | **No** (single JVM only) | Local development and tests |
| `auto` (default) | n/a | Depends | Prefers Redis, then JDBC, then memory. Convenient, but can silently end up on `memory` |

**Recommendation:** set `store-type` explicitly in production. An explicit `redis` or `jdbc` makes startup fail with a
clear message if the module or its driver bean (`StringRedisTemplate` / `JdbcTemplate`) is missing, instead of silently
falling back to the in-memory store.

### Redis

- Bring your own `StringRedisTemplate` (usually via `spring-boot-starter-data-redis`).
- Keys: `<key-prefix><group>|<idempotency-key>`, default prefix `kafka-guard:idempotency:`.
- Values are `IN_PROGRESS` or `COMPLETED`; Redis TTLs do the expiry, so there is nothing to clean up.
- `claim` and `release` are single Lua scripts (atomic). `release` only deletes a key that is still `IN_PROGRESS`.

### JDBC (including PostgreSQL)

```sql
CREATE TABLE kafka_guard_idempotency (
    idempotency_key VARCHAR(255) NOT NULL PRIMARY KEY,
    status VARCHAR(16) NOT NULL,
    expires_at TIMESTAMP NOT NULL
);
CREATE INDEX idx_kafka_guard_idem_expires ON kafka_guard_idempotency (expires_at);
```

- Plain ANSI SQL, works unmodified on PostgreSQL.
- Rows are **not** removed automatically. Call `JdbcIdempotencyStore.purgeExpired()` from a scheduled job:

```java
@Scheduled(fixedDelay = 3_600_000)
void purge() { jdbcIdempotencyStore.purgeExpired(); }
```

- The key column is 255 characters. Keys are `<group>|<id>`, so keep ids short.
- Custom table name: `kafka.guard.idempotency.jdbc.table`.

### In-memory

Only for development and tests. Logs a warning at startup. Two application instances do **not** share state.

## 5. Configuration reference

All properties are under `kafka.guard`.

| Property | Default | Description |
|---|---|---|
| `enabled` | `true` | Master switch. `false` disables the guard, the error handler and the DLT setup entirely |
| `idempotency.enabled` | `true` | Turns the idempotency advice on or off (retry/DLT stay active) |
| `idempotency.header-name` | `idempotency-key` | Record header holding the business key |
| `idempotency.in-progress-ttl` | `60s` | How long a claim is valid while a record is being processed |
| `idempotency.retention` | `7d` | How long a completed key is remembered |
| `idempotency.store-type` | `auto` | `auto`, `memory`, `redis` or `jdbc` |
| `idempotency.redis.key-prefix` | `kafka-guard:idempotency:` | Prefix for Redis keys |
| `idempotency.jdbc.table` | `kafka_guard_idempotency` | Table name for the JDBC store |
| `retry.max-attempts` | `5` | Number of **retries** after the first delivery (total deliveries = this + 1) |
| `retry.initial-interval` | `1s` | First backoff |
| `retry.multiplier` | `2.0` | Backoff multiplier |
| `retry.max-interval` | `30s` | Cap for a single backoff |
| `retry.non-retryable-exceptions` | none | Extra exception class names that go straight to the DLT |
| `dlt.enabled` | `true` | `false` = log and skip after retries instead of publishing to a DLT |
| `dlt.suffix` | `.DLT` | Appended to the source topic name |

## 6. Idempotency keys

### Default resolution

1. If the record has the `idempotency-key` header, its value is the key.
2. Otherwise the key is `topic-partition@offset`.

> **The fallback only protects against redelivery of the same log entry** (for example after a rebalance). If a
> producer publishes the same business event twice, the two records have different offsets and both are processed.
> **Use a business id header for real deduplication.**

### What makes a good key

- Stable across producer retries: an order id, payment id or event id. Never a random UUID generated per send attempt.
- Unique per logical operation. Reusing one key for different operations drops the later ones as duplicates.
- Short: it is stored in Redis/DB for the whole `retention` period.

### Custom resolver

Derive the key from the payload, or return `null` to skip the guard for a record:

```java
@Bean
IdempotencyKeyResolver payloadKeyResolver() {
    return record -> {
        OrderEvent e = parse(record.value());
        return e.orderId() == null ? null : "order:" + e.orderId();   // null => not guarded
    };
}
```

A user-defined `IdempotencyKeyResolver` bean replaces the default.

## 7. Failure handling: retries, poison messages and the DLT

### 7.1 What happens to a failed record

| Failure | Behaviour | DLT header `kpg-failure-type` |
|---|---|---|
| Transient (any other exception) | Retried with backoff up to `max-attempts`, then dead-lettered | `RETRIES_EXHAUSTED` |
| Poison (non-retryable) | **No retries**, dead-lettered immediately | `POISON` |
| Record already in progress elsewhere | `ConcurrentProcessingException`, retried (then usually skipped as a duplicate) | n/a |

With the defaults in section 5 a record that always fails is delivered `max-attempts + 1` times. The total wait is
about `initial-interval × (1 + multiplier + multiplier² …)` capped by `max-interval`.

### 7.2 Built-in poison exceptions

`DeserializationException`, `MessageConversionException`, `ConversionException`, `MethodArgumentResolutionException`,
`ClassCastException` and `NonRetryableException`. Causes are inspected too, so a wrapped exception is still detected.

### 7.3 Marking your own exceptions as poison

**Option A: extend `NonRetryableException`.** Its constructors are `protected`, so you must subclass it:

```java
public class InvalidOrderException extends NonRetryableException {
    public InvalidOrderException(String message) { super(message); }
}
```

**Option B: configure existing classes** (useful for third-party exceptions):

```yaml
kafka:
  guard:
    retry:
      non-retryable-exceptions:
        - com.example.ValidationException
        - org.springframework.dao.DataIntegrityViolationException
```

### 7.4 Handling malformed payloads (deserialization)

Wrap your value deserializer so a bad payload becomes a `DeserializationException` instead of crashing the consumer:

```yaml
spring:
  kafka:
    consumer:
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
```

The original raw bytes are republished to the DLT, so nothing is lost.

### 7.5 What lands on the DLT

- Topic: `<source-topic><suffix>` (default `orders.DLT`), partition chosen by the producer from the record key.
- Original key, value and headers are preserved.
- Extra headers added by the guard: `kpg-failure-type` (`POISON` or `RETRIES_EXHAUSTED`) and `kpg-failed-at`
  (ISO-8601 instant). Spring adds its own `kafka_dlt-exception-*` headers with the exception class, message and stack
  trace.
- The failed record's idempotency claim is **released**, so replaying it later from the DLT works.

### 7.6 Replaying from the DLT

Re-publish the record (with the same idempotency key header) to the original topic after fixing the cause. Because the
claim was released on failure, it is processed normally. Do not reuse keys of records that completed successfully.

## 8. Metrics

When Micrometer is on the classpath (Spring Boot Actuator), these counters are registered automatically:

| Metric | Tags | Meaning |
|---|---|---|
| `kafka.guard.duplicates.skipped` | `topic` | Records skipped because the key was already `COMPLETED` |
| `kafka.guard.inprogress.conflicts` | `topic` | Times a record found its key `IN_PROGRESS` (each triggers a retry) |
| `kafka.guard.dead.lettered` | `topic`, `type` (`POISON` / `RETRIES_EXHAUSTED`) | Records sent to the DLT |

```
GET /actuator/metrics/kafka.guard.duplicates.skipped
GET /actuator/metrics/kafka.guard.dead.lettered?tag=type:POISON
```

Add `micrometer-registry-prometheus` to scrape them. Counters are **per instance and reset on restart**, so sum across
instances in your monitoring.

Suggested alerts:

- `kafka.guard.dead.lettered` increasing → someone must look at the DLT.
- `type=POISON` spike → producer or schema change.
- `inprogress.conflicts` sustained high → listener slower than expected or `in-progress-ttl` too small.

Provide your own `GuardMetrics` bean to publish elsewhere.

## 9. Extending the library

| To change… | Provide a bean of… | Notes |
|---|---|---|
| Where state is stored | `IdempotencyStore` | `claim` **must** be atomic across all instances |
| How the key is derived | `IdempotencyKeyResolver` | Return `null` to skip the guard |
| Metrics sink | `GuardMetrics` | Replaces the Micrometer/no-op implementation |
| Poison classification | `FailureClassifier` | Or just use `non-retryable-exceptions` |
| Retry and DLT behaviour | `CommonErrorHandler` | **Replaces the guard's error handler entirely** (see below) |

Every bean is `@ConditionalOnMissingBean`, so defining your own wins.

### Custom store skeleton

```java
public class MyStore implements IdempotencyStore {
    public ClaimResult claim(String key, Duration inProgressTtl) { /* atomic: ACQUIRED | DUPLICATE | IN_PROGRESS */ }
    public void complete(String key, Duration retention)       { /* mark COMPLETED, expire after retention */ }
    public void release(String key)                             { /* drop an IN_PROGRESS claim */ }
}
```

Rules for a correct store: an expired claim or completion may be re-acquired; `release` must not delete a claim that
another instance legitimately re-acquired; `complete` should still record completion if the claim expired meanwhile.

## 10. Guarantees and gotchas (read this)

1. **It is at-least-once with best-effort deduplication, not exactly-once.** If your service crashes after its side
   effect but before `complete()` is stored, the claim expires after `in-progress-ttl` and the record is processed again.
   Make the side effect itself idempotent where it matters (unique constraints, upserts).
2. **`in-progress-ttl` must be longer than your slowest listener.** If a handler is still running when the claim
   expires, another consumer can re-acquire the key and run it a second time. The sample app demonstrates this
   (8 s handler vs 5 s TTL → processed twice).
3. **Deduplication is per consumer group.** Different groups each process the message once, by design.
4. **Batch listeners are not guarded in 0.1.0.** They pass through untouched. Use single-record listeners where you need
   deduplication.
5. **Only Boot's default listener container factory is customized.** If you define your own
   `ConcurrentKafkaListenerContainerFactory`, the idempotency advice is not applied automatically. Add an
   `IdempotencyAdvice` to its container properties yourself.
6. **Defining your own `CommonErrorHandler` bean disables the guard's retry and DLT handling.** Idempotency still runs,
   but retry/backoff/DLT/poison classification no longer come from the library.
7. **Retries block the partition.** Backoff happens in the consumer thread, so a poisoned or slow record delays later
   records on that partition for the total backoff time. Keep `max-attempts` and `max-interval` modest.
8. **The DLT topic must exist** (or auto-creation must be enabled), otherwise dead-lettering itself fails.
9. **Records without a resolvable key are not guarded** (custom resolver returned `null`).
10. **The default key is not a business key.** See [section 6](#6-idempotency-keys).
11. **Clean up.** Redis expires keys itself; the JDBC store needs `purgeExpired()` scheduled.
12. **The DLT consumer is also guarded** if you consume `*.DLT` topics through the default factory: its keys are the
    original idempotency keys, scoped to the DLT consumer's group.

## 11. Testing your integration

Run through the scenarios below against a real Kafka and Redis. The
`kafka-guard-sample` application (a Spring Boot app in the author's workspace; publish it next to the library and link it here) implements all of them with REST triggers, an
inspection API and automated integration tests.

| Scenario | Expected |
|---|---|
| Same key sent N times | Business logic runs once; N-1 counted in `duplicates.skipped` |
| Same key on two partitions concurrently | One processes; the other conflicts, retries, then skips |
| Listener fails twice then succeeds | Retried with backoff; key ends `COMPLETED` |
| Listener always fails | `max-attempts + 1` deliveries, then `orders.DLT` with `RETRIES_EXHAUSTED`; claim released |
| `NonRetryableException` | One delivery, DLT with `POISON` |
| Malformed payload | DLT with the raw bytes, listener never invoked |
| Two app instances | Exactly one processing per key per group |
| Key older than `retention` | Processed again |

Tips: use unique keys per test run, wait for consumer rebalances after restarts, and never run two copies of a test
suite against the same consumer groups at once (records get split between them).

## 12. Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| Startup fails: `store-type=redis was requested, but no IdempotencyStore could be configured` | Redis module or `StringRedisTemplate` missing. Add `kafka-production-guard-redis` and `spring-boot-starter-data-redis` |
| Log says `using IN-MEMORY idempotency store` in production | `store-type: auto` found neither Redis nor JDBC. Set `store-type` explicitly |
| Duplicates are still processed | Producer is not sending the `idempotency-key` header (fallback key is per offset), different consumer groups, or `retention` already expired |
| Same record processed twice, no duplicate sent | Listener ran longer than `in-progress-ttl`, or the service crashed before `complete()` |
| Nothing lands on the DLT | `dlt.enabled: false`, DLT topic missing, or you defined your own `CommonErrorHandler` |
| Poison message retried several times | Exception not classified as poison. Extend `NonRetryableException` or add it to `non-retryable-exceptions` |
| Consumers log `Connection to node 1 (localhost…) could not be established` | The broker advertises `localhost`. Set its advertised listener to an address clients can reach |
| Consumers idle after a restart | Group rebalance; wait for the session timeout of the previous instance |
| Many `inprogress.conflicts` | Listener slow, or two instances racing on the same key; check `in-progress-ttl` and handler latency |

Enable detailed logging with:

```yaml
logging:
  level:
    io.github.palmurugan.kafkaguard: DEBUG   # TRACE for per-record claim details
```

## 13. FAQ

**Do I need to change my listeners?** No. The advice is attached to the container factory.

**Does it work with Kafka transactions / exactly-once semantics?** It is independent of them. It adds application-level
deduplication on top of at-least-once delivery.

**Can I share one Redis between services?** Yes. Keys include the consumer group; also set a distinct
`idempotency.redis.key-prefix` per service if group names could collide.

**What happens if Redis/DB is down?** `claim` throws, the record fails and goes through the normal retry/DLT path. It
is not processed unguarded.

**Can I disable only the DLT?** Yes: `kafka.guard.dlt.enabled: false`. Failed records are logged and skipped after
retries.

**Can I disable deduplication but keep retries and DLT?** Yes: `kafka.guard.idempotency.enabled: false`.

**Why is my message processed once per consumer group, not once overall?** By design: two groups are two independent
subscribers of the same topic.

---

*Found a gap in this page? Open an issue or edit the wiki.*
