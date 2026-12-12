package com.outboxscheduler;

public record OutboxTaskRecord(
        String id,
        String aggregateType,
        String aggregateId,
        String taskType,
        String payloadJson,
        String status,
        int attempts,
        int maxAttempts,
        long runAtEpochMs,
        String leaseOwner,
        Long leaseExpiresAtEpochMs,
        String lastError,
        long createdAtEpochMs,
        long updatedAtEpochMs
) {}