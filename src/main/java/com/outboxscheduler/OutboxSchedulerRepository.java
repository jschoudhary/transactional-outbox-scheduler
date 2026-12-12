package com.outboxscheduler;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public class OutboxSchedulerRepository {
    private static final long BASE_BACKOFF_MS = 500L;
    private static final long MAX_BACKOFF_MS = 60_000L;

    private final DatabaseManager databaseManager;

    public OutboxSchedulerRepository(DatabaseManager databaseManager) {
        this.databaseManager = databaseManager;
    }

    public OutboxTaskRecord createOrderWithScheduledTask(
            String customerId,
            long amountCents,
            String taskType,
            String payloadJson,
            long delayMs,
            int maxAttempts,
            long nowEpochMs
    ) {
        if (amountCents < 0) {
            throw new IllegalArgumentException("amountCents must be non-negative");
        }
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be at least 1");
        }

        String orderId = "ord_" + UUID.randomUUID().toString().replace("-", "");
        String taskId = "tsk_" + UUID.randomUUID().toString().replace("-", "");
        long runAtEpochMs = nowEpochMs + Math.max(0L, delayMs);

        String insertOrderSql = """
                INSERT INTO domain_orders (
                    order_id, customer_id, amount_cents, status, created_at_epoch_ms, updated_at_epoch_ms
                ) VALUES (?, ?, ?, 'CONFIRMED', ?, ?)
                """;
        String insertTaskSql = """
                INSERT INTO outbox_tasks (
                    id, aggregate_type, aggregate_id, task_type, payload_json, status,
                    attempts, max_attempts, run_at_epoch_ms, lease_owner, lease_expires_at_epoch_ms,
                    last_error, created_at_epoch_ms, updated_at_epoch_ms
                ) VALUES (?, 'ORDER', ?, ?, ?, 'PENDING', 0, ?, ?, NULL, NULL, NULL, ?, ?)
                """;

        try (Connection conn = databaseManager.getConnection();
             Statement txStmt = conn.createStatement()) {
            txStmt.execute("BEGIN IMMEDIATE");
            try {
                try (PreparedStatement orderPs = conn.prepareStatement(insertOrderSql)) {
                    orderPs.setString(1, orderId);
                    orderPs.setString(2, customerId);
                    orderPs.setLong(3, amountCents);
                    orderPs.setLong(4, nowEpochMs);
                    orderPs.setLong(5, nowEpochMs);
                    orderPs.executeUpdate();
                }

                try (PreparedStatement taskPs = conn.prepareStatement(insertTaskSql)) {
                    taskPs.setString(1, taskId);
                    taskPs.setString(2, orderId);
                    taskPs.setString(3, taskType);
                    taskPs.setString(4, payloadJson);
                    taskPs.setInt(5, maxAttempts);
                    taskPs.setLong(6, runAtEpochMs);
                    taskPs.setLong(7, nowEpochMs);
                    taskPs.setLong(8, nowEpochMs);
                    taskPs.executeUpdate();
                }

                Optional<OutboxTaskRecord> created = findTaskById(conn, taskId);
                txStmt.execute("COMMIT");
                return created.orElseThrow();
            } catch (Exception ex) {
                rollbackQuietly(txStmt);
                throw ex;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to commit order and scheduled outbox task", e);
        }
    }

    public int recoverExpiredLeases(long nowEpochMs) {
        String selectExpiredSql = """
                SELECT id, attempts, max_attempts, run_at_epoch_ms
                FROM outbox_tasks
                WHERE status = 'DISPATCHING'
                  AND lease_expires_at_epoch_ms IS NOT NULL
                  AND lease_expires_at_epoch_ms <= ?
                """;
        String updateExpiredSql = """
                UPDATE outbox_tasks
                SET status = ?,
                    run_at_epoch_ms = ?,
                    lease_owner = NULL,
                    lease_expires_at_epoch_ms = NULL,
                    last_error = ?,
                    updated_at_epoch_ms = ?
                WHERE id = ?
                  AND status = 'DISPATCHING'
                """;

        try (Connection conn = databaseManager.getConnection();
             Statement txStmt = conn.createStatement()) {
            txStmt.execute("BEGIN IMMEDIATE");
            try {
                List<ExpiredTaskRow> expiredRows = new ArrayList<>();
                try (PreparedStatement selectPs = conn.prepareStatement(selectExpiredSql)) {
                    selectPs.setLong(1, nowEpochMs);
                    try (ResultSet rs = selectPs.executeQuery()) {
                        while (rs.next()) {
                            expiredRows.add(new ExpiredTaskRow(
                                    rs.getString("id"),
                                    rs.getInt("attempts"),
                                    rs.getInt("max_attempts"),
                                    rs.getLong("run_at_epoch_ms")
                            ));
                        }
                    }
                }

                int recoveredCount = 0;
                try (PreparedStatement updatePs = conn.prepareStatement(updateExpiredSql)) {
                    for (ExpiredTaskRow row : expiredRows) {
                        String nextStatus;
                        long nextRunAt;
                        if (row.attempts() < row.maxAttempts()) {
                            nextStatus = "RETRYING";
                            nextRunAt = nowEpochMs + computeBackoffMs(row.attempts());
                        } else {
                            nextStatus = "DEAD_LETTER";
                            nextRunAt = row.runAtEpochMs();
                        }

                        updatePs.setString(1, nextStatus);
                        updatePs.setLong(2, nextRunAt);
                        updatePs.setString(3, "Lease expired while DISPATCHING");
                        updatePs.setLong(4, nowEpochMs);
                        updatePs.setString(5, row.id());
                        recoveredCount += updatePs.executeUpdate();
                    }
                }

                txStmt.execute("COMMIT");
                return recoveredCount;
            } catch (Exception ex) {
                rollbackQuietly(txStmt);
                throw ex;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to recover expired task leases", e);
        }
    }

    public Optional<OutboxTaskRecord> claimNextDueTask(String workerId, long nowEpochMs, long leaseDurationMs) {
        if (leaseDurationMs <= 0) {
            throw new IllegalArgumentException("leaseDurationMs must be positive");
        }
        recoverExpiredLeases(nowEpochMs);

        String selectDueSql = """
                SELECT id FROM outbox_tasks
                WHERE status IN ('PENDING', 'RETRYING')
                  AND run_at_epoch_ms <= ?
                ORDER BY run_at_epoch_ms ASC, created_at_epoch_ms ASC
                LIMIT 1
                """;
        String claimSql = """
                UPDATE outbox_tasks
                SET status = 'DISPATCHING',
                    attempts = attempts + 1,
                    lease_owner = ?,
                    lease_expires_at_epoch_ms = ?,
                    updated_at_epoch_ms = ?
                WHERE id = ?
                  AND status IN ('PENDING', 'RETRYING')
                  AND run_at_epoch_ms <= ?
                """;

        long leaseExpiresAt = nowEpochMs + leaseDurationMs;

        try (Connection conn = databaseManager.getConnection();
             Statement txStmt = conn.createStatement()) {
            txStmt.execute("BEGIN IMMEDIATE");
            try {
                String candidateId = null;
                try (PreparedStatement selectPs = conn.prepareStatement(selectDueSql)) {
                    selectPs.setLong(1, nowEpochMs);
                    try (ResultSet rs = selectPs.executeQuery()) {
                        if (rs.next()) {
                            candidateId = rs.getString("id");
                        }
                    }
                }

                if (candidateId == null) {
                    txStmt.execute("COMMIT");
                    return Optional.empty();
                }

                int updatedRows;
                try (PreparedStatement updatePs = conn.prepareStatement(claimSql)) {
                    updatePs.setString(1, workerId);
                    updatePs.setLong(2, leaseExpiresAt);
                    updatePs.setLong(3, nowEpochMs);
                    updatePs.setString(4, candidateId);
                    updatePs.setLong(5, nowEpochMs);
                    updatedRows = updatePs.executeUpdate();
                }

                if (updatedRows == 0) {
                    txStmt.execute("COMMIT");
                    return Optional.empty();
                }

                Optional<OutboxTaskRecord> claimed = findTaskById(conn, candidateId);
                txStmt.execute("COMMIT");
                return claimed;
            } catch (Exception ex) {
                rollbackQuietly(txStmt);
                throw ex;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to claim next due outbox task", e);
        }
    }

    public boolean markSent(String taskId, String workerId, long nowEpochMs) {
        String sql = """
                UPDATE outbox_tasks
                SET status = 'SENT',
                    lease_owner = NULL,
                    lease_expires_at_epoch_ms = NULL,
                    last_error = NULL,
                    updated_at_epoch_ms = ?
                WHERE id = ?
                  AND status = 'DISPATCHING'
                  AND lease_owner = ?
                """;
        try (Connection conn = databaseManager.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, nowEpochMs);
            ps.setString(2, taskId);
            ps.setString(3, workerId);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to mark outbox task SENT: " + taskId, e);
        }
    }

    public String recordFailure(String taskId, String workerId, String errorMessage, long nowEpochMs) {
        try (Connection conn = databaseManager.getConnection();
             Statement txStmt = conn.createStatement()) {
            txStmt.execute("BEGIN IMMEDIATE");
            try {
                OutboxTaskRecord current = findTaskById(conn, taskId)
                        .orElseThrow(() -> new IllegalArgumentException("Outbox task not found: " + taskId));

                String nextStatus;
                long nextRunAt;
                if (current.attempts() < current.maxAttempts()) {
                    nextStatus = "RETRYING";
                    nextRunAt = nowEpochMs + computeBackoffMs(current.attempts());
                } else {
                    nextStatus = "DEAD_LETTER";
                    nextRunAt = current.runAtEpochMs();
                }

                String updateSql = """
                        UPDATE outbox_tasks
                        SET status = ?,
                            run_at_epoch_ms = ?,
                            lease_owner = NULL,
                            lease_expires_at_epoch_ms = NULL,
                            last_error = ?,
                            updated_at_epoch_ms = ?
                        WHERE id = ?
                          AND (lease_owner = ? OR lease_owner IS NULL)
                        """;
                try (PreparedStatement ps = conn.prepareStatement(updateSql)) {
                    ps.setString(1, nextStatus);
                    ps.setLong(2, nextRunAt);
                    ps.setString(3, errorMessage);
                    ps.setLong(4, nowEpochMs);
                    ps.setString(5, taskId);
                    ps.setString(6, workerId);
                    ps.executeUpdate();
                }

                txStmt.execute("COMMIT");
                return nextStatus;
            } catch (Exception ex) {
                rollbackQuietly(txStmt);
                throw ex;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to record outbox task failure: " + taskId, e);
        }
    }

    public List<OutboxTaskRecord> listDeadLetterTasks() {
        String sql = """
                SELECT id, aggregate_type, aggregate_id, task_type, payload_json, status,
                       attempts, max_attempts, run_at_epoch_ms, lease_owner, lease_expires_at_epoch_ms,
                       last_error, created_at_epoch_ms, updated_at_epoch_ms
                FROM outbox_tasks
                WHERE status = 'DEAD_LETTER'
                ORDER BY updated_at_epoch_ms DESC
                """;
        List<OutboxTaskRecord> results = new ArrayList<>();
        try (Connection conn = databaseManager.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                results.add(mapRow(rs));
            }
            return results;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to list dead-letter outbox tasks", e);
        }
    }

    public boolean requeueDeadLetterTask(String taskId, long nowEpochMs) {
        String sql = """
                UPDATE outbox_tasks
                SET status = 'PENDING',
                    attempts = 0,
                    run_at_epoch_ms = ?,
                    lease_owner = NULL,
                    lease_expires_at_epoch_ms = NULL,
                    last_error = NULL,
                    updated_at_epoch_ms = ?
                WHERE id = ?
                  AND status = 'DEAD_LETTER'
                """;
        try (Connection conn = databaseManager.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, nowEpochMs);
            ps.setLong(2, nowEpochMs);
            ps.setString(3, taskId);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to requeue dead-letter outbox task: " + taskId, e);
        }
    }

    public Optional<OutboxTaskRecord> findTaskById(String taskId) {
        try (Connection conn = databaseManager.getConnection()) {
            return findTaskById(conn, taskId);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to find outbox task: " + taskId, e);
        }
    }

    private Optional<OutboxTaskRecord> findTaskById(Connection conn, String taskId) throws SQLException {
        String sql = """
                SELECT id, aggregate_type, aggregate_id, task_type, payload_json, status,
                       attempts, max_attempts, run_at_epoch_ms, lease_owner, lease_expires_at_epoch_ms,
                       last_error, created_at_epoch_ms, updated_at_epoch_ms
                FROM outbox_tasks
                WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapRow(rs));
                }
                return Optional.empty();
            }
        }
    }

    private OutboxTaskRecord mapRow(ResultSet rs) throws SQLException {
        long leaseExpiry = rs.getLong("lease_expires_at_epoch_ms");
        Long nullableExpiry = rs.wasNull() ? null : leaseExpiry;
        return new OutboxTaskRecord(
                rs.getString("id"),
                rs.getString("aggregate_type"),
                rs.getString("aggregate_id"),
                rs.getString("task_type"),
                rs.getString("payload_json"),
                rs.getString("status"),
                rs.getInt("attempts"),
                rs.getInt("max_attempts"),
                rs.getLong("run_at_epoch_ms"),
                rs.getString("lease_owner"),
                nullableExpiry,
                rs.getString("last_error"),
                rs.getLong("created_at_epoch_ms"),
                rs.getLong("updated_at_epoch_ms")
        );
    }

    private void rollbackQuietly(Statement txStmt) {
        try {
            txStmt.execute("ROLLBACK");
        } catch (SQLException ignored) {
        }
    }

    static long computeBackoffMs(int attemptNumber) {
        long multiplier = 1L << Math.min(20, Math.max(0, attemptNumber - 1));
        long delay = BASE_BACKOFF_MS * multiplier;
        return Math.min(MAX_BACKOFF_MS, delay);
    }

    private record ExpiredTaskRow(String id, int attempts, int maxAttempts, long runAtEpochMs) {}
}
