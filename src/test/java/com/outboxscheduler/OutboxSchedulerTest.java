package com.outboxscheduler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutboxSchedulerTest {

    @TempDir
    Path tempDir;

    @Test
    void respectsScheduledRunAtDelayBeforeDispatching() {
        DatabaseManager db = new DatabaseManager(tempDir.resolve("scheduled.db").toString());
        db.initializeSchema();
        OutboxSchedulerRepository repo = new OutboxSchedulerRepository(db);

        long t0 = 1_700_000_000_000L;
        OutboxTaskRecord task = repo.createOrderWithScheduledTask(
                "cust_1", 2500L, "SEND_RECEIPT", "{\"ok\":true}", 5_000L, 3, t0);

        AtomicInteger deliveries = new AtomicInteger(0);
        OutboxDispatcherWorker worker = new OutboxDispatcherWorker("w1", 2_000L, repo, rec -> deliveries.incrementAndGet());

        assertFalse(worker.runOnce(t0 + 4_999L));
        assertEquals(0, deliveries.get());

        assertTrue(worker.runOnce(t0 + 5_000L));
        assertEquals(1, deliveries.get());
        OutboxTaskRecord updated = repo.findTaskById(task.id()).orElseThrow();
        assertEquals("SENT", updated.status());
        assertNull(updated.leaseOwner());
    }

    @Test
    void recoversExpiredLeaseAfterCrashedWorkerAndCompletes() {
        DatabaseManager db = new DatabaseManager(tempDir.resolve("lease.db").toString());
        db.initializeSchema();
        OutboxSchedulerRepository repo = new OutboxSchedulerRepository(db);

        long t0 = 1_700_000_000_000L;
        OutboxTaskRecord task = repo.createOrderWithScheduledTask(
                "cust_2", 7500L, "RESERVE_INVENTORY", "{\"sku\":\"A1\"}", 0L, 3, t0);

        // Simulate worker-a claiming task with a 1000ms lease and crashing before markSent/recordFailure
        OutboxTaskRecord claimedByCrashWorker = repo.claimNextDueTask("worker-a", t0, 1_000L).orElseThrow();
        assertEquals("DISPATCHING", claimedByCrashWorker.status());
        assertEquals("worker-a", claimedByCrashWorker.leaseOwner());
        assertEquals(1, claimedByCrashWorker.attempts());

        // Before lease expires (t0 + 999ms), worker-b cannot claim it
        assertTrue(repo.claimNextDueTask("worker-b", t0 + 999L, 1_000L).isEmpty());

        // After lease expires (t0 + 1000ms), recovery moves task to RETRYING with +500ms backoff (t0 + 1500ms)
        AtomicInteger dispatched = new AtomicInteger(0);
        OutboxDispatcherWorker workerB = new OutboxDispatcherWorker("worker-b", 2_000L, repo, rec -> dispatched.incrementAndGet());
        assertFalse(workerB.runOnce(t0 + 1_000L));
        assertTrue(workerB.runOnce(t0 + 1_500L));
        assertEquals(1, dispatched.get());

        OutboxTaskRecord completed = repo.findTaskById(task.id()).orElseThrow();
        assertEquals("SENT", completed.status());
        assertEquals(2, completed.attempts());
        assertNull(completed.leaseOwner());
    }

    @Test
    void movesExhaustedTaskToDeadLetterAndSupportsRequeue() {
        DatabaseManager db = new DatabaseManager(tempDir.resolve("dlq.db").toString());
        db.initializeSchema();
        OutboxSchedulerRepository repo = new OutboxSchedulerRepository(db);

        long t0 = 1_700_000_000_000L;
        OutboxTaskRecord task = repo.createOrderWithScheduledTask(
                "cust_3", 1200L, "CHARGE_CARD", "{\"card\":\"tok_x\"}", 0L, 2, t0);

        OutboxDispatcherWorker failingWorker = new OutboxDispatcherWorker("w-fail", 1_000L, repo, rec -> {
            throw new RuntimeException("Card declined");
        });

        assertTrue(failingWorker.runOnce(t0)); // attempt 1 -> RETRYING (+500ms)
        assertTrue(failingWorker.runOnce(t0 + 500L)); // attempt 2 -> DEAD_LETTER

        assertEquals("DEAD_LETTER", repo.findTaskById(task.id()).orElseThrow().status());
        assertEquals(1, repo.listDeadLetterTasks().size());

        assertTrue(repo.requeueDeadLetterTask(task.id(), t0 + 1_000L));
        OutboxTaskRecord requeued = repo.findTaskById(task.id()).orElseThrow();
        assertEquals("PENDING", requeued.status());
        assertEquals(0, requeued.attempts());
    }
}
