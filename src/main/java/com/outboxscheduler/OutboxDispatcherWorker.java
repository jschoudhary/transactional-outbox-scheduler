package com.outboxscheduler;

import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

public class OutboxDispatcherWorker {
    private final String workerId;
    private final long leaseDurationMs;
    private final OutboxSchedulerRepository repository;
    private final OutboxTaskDispatcher dispatcher;

    public OutboxDispatcherWorker(
            String workerId,
            long leaseDurationMs,
            OutboxSchedulerRepository repository,
            OutboxTaskDispatcher dispatcher
    ) {
        if (leaseDurationMs <= 0) {
            throw new IllegalArgumentException("leaseDurationMs must be positive");
        }
        this.workerId = workerId;
        this.leaseDurationMs = leaseDurationMs;
        this.repository = repository;
        this.dispatcher = dispatcher;
    }

    public boolean runOnce(long nowEpochMs) {
        Optional<OutboxTaskRecord> claimedOpt = repository.claimNextDueTask(workerId, nowEpochMs, leaseDurationMs);
        if (claimedOpt.isEmpty()) {
            return false;
        }

        OutboxTaskRecord task = claimedOpt.get();
        try {
            dispatcher.dispatch(task);
            repository.markSent(task.id(), workerId, nowEpochMs);
        } catch (Exception ex) {
            String errMsg = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            String nextStatus = repository.recordFailure(task.id(), workerId, errMsg, nowEpochMs);
            System.out.printf("[%s] Task %s (order=%s) attempt %d/%d failed (%s) -> %s%n",
                    workerId, task.id(), task.aggregateId(), task.attempts(), task.maxAttempts(), errMsg, nextStatus);
        }
        return true;
    }

    public int runDrainLoop(long pollSleepMs, int maxIdlePolls) throws InterruptedException {
        int dispatchedCount = 0;
        int idlePolls = 0;

        while (idlePolls < maxIdlePolls) {
            long now = Instant.now().toEpochMilli();
            boolean worked = runOnce(now);
            if (worked) {
                dispatchedCount++;
                idlePolls = 0;
            } else {
                idlePolls++;
                TimeUnit.MILLISECONDS.sleep(pollSleepMs);
            }
        }
        return dispatchedCount;
    }
}
