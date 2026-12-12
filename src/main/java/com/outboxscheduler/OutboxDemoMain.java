package com.outboxscheduler;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class OutboxDemoMain {
    public static void main(String[] args) throws Exception {
        Path dbPath = Path.of("demo-outbox.db");
        DatabaseManager dbManager = new DatabaseManager(dbPath.toString());
        dbManager.initializeSchema();

        OutboxSchedulerRepository repository = new OutboxSchedulerRepository(dbManager);
        AtomicInteger attempts = new AtomicInteger(0);

        long now = Instant.now().toEpochMilli();
        repository.createOrderWithScheduledTask(
                "cust_101", 19900L, "PAYMENT_CAPTURE", "{\"orderAmount\":19900}", 0L, 3, now);
        repository.createOrderWithScheduledTask(
                "cust_202", 45000L, "FULFILLMENT_NOTIFY", "{\"retryTest\":true}", 0L, 4, now);
        repository.createOrderWithScheduledTask(
                "cust_303", 9900L, "WEBHOOK_DELIVERY", "{\"permanentFail\":true}", 0L, 2, now);

        OutboxDispatcherWorker worker = new OutboxDispatcherWorker(
                "dispatcher-1",
                10_000L,
                repository,
                task -> {
                    if ("FULFILLMENT_NOTIFY".equals(task.taskType()) && attempts.incrementAndGet() < 3) {
                        throw new RuntimeException("Downstream 503 timeout");
                    }
                    if ("WEBHOOK_DELIVERY".equals(task.taskType())) {
                        throw new IllegalArgumentException("Invalid merchant endpoint");
                    }
                    System.out.printf("Dispatched %s for order %s%n", task.taskType(), task.aggregateId());
                }
        );

        int cycles = worker.runDrainLoop(200L, 6);
        System.out.println("Total worker dispatch cycles: " + cycles);

        List<OutboxTaskRecord> deadLetters = repository.listDeadLetterTasks();
        System.out.println("Dead-letter outbox tasks: " + deadLetters.size());
        for (OutboxTaskRecord dlq : deadLetters) {
            System.out.printf("DLQ -> id=%s, order=%s, error=%s%n", dlq.id(), dlq.aggregateId(), dlq.lastError());
        }
    }
}
