# Transactional Outbox Scheduler (Java 17 + SQLite)

A transactional outbox and scheduled task dispatcher in Java 17 and SQLite featuring atomic state-plus-outbox commits, lease expiration recovery, exponential backoff retries, and dead-letter queue (DLQ) handling.

## Architecture Overview

```text
Atomic Commit via BEGIN IMMEDIATE
  ├── domain_orders (CONFIRMED)
  └── outbox_tasks  (PENDING, run_at = now + delay)
         │
         ▼
Recover Expired Leases (DISPATCHING where lease_expires_at <= now -> RETRYING / DEAD_LETTER)
         │
         ▼
Claim Due Task (DISPATCHING, attempts + 1, lease_owner, lease_expires_at)
         │
         ├── Dispatch Success ──▶ SENT (lease cleared, last_error = NULL)
         │
         └── Dispatch Failure ──▶ attempts < max_attempts ?
                                    ├── Yes ──▶ RETRYING (run_at = now + backoff)
                                    └── No  ──▶ DEAD_LETTER (inspect & requeue later)
```

## Key Components

* `schema.sql` — `domain_orders` and `outbox_tasks` tables with indexes for due tasks and lease expiry.
* `DatabaseManager.java` — SQLite connection factory configured with `WAL` mode, `busy_timeout=5000`, and `foreign_keys=ON`.
* `OutboxTaskRecord.java` — Immutable record representing persisted outbox task state and lease metadata.
* `OutboxSchedulerRepository.java` — Atomic order-plus-task commits, expired lease recovery, lease-based claiming, backoff retries, and DLQ inspection/requeueing.
* `OutboxTaskDispatcher.java` — Functional interface for downstream task delivery.
* `OutboxDispatcherWorker.java` — Single-step (`runOnce`) and drain-loop (`runDrainLoop`) worker execution.
* `OutboxDemoMain.java` — End-to-end demo showing order creation, retry recovery, and DLQ routing.

## Running Tests & Demo

### Run JUnit 5 Tests

Run `OutboxSchedulerTest` directly in IntelliJ IDEA via the gutter run icon (`▶`), or run from terminal if Maven is on your `PATH`:

```cmd
mvn test
```

### Run the Demo (`OutboxDemoMain`)

Run `OutboxDemoMain.main` in IntelliJ IDEA to exercise scheduled dispatch, transient retry recovery, and dead-letter queue inspection on `demo-outbox.db`.