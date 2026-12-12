CREATE TABLE IF NOT EXISTS domain_orders (
                                             order_id TEXT PRIMARY KEY,
                                             customer_id TEXT NOT NULL,
                                             amount_cents INTEGER NOT NULL,
                                             status TEXT NOT NULL CHECK (status IN ('CREATED', 'CONFIRMED', 'CANCELLED')),
    created_at_epoch_ms INTEGER NOT NULL,
    updated_at_epoch_ms INTEGER NOT NULL
    );

CREATE TABLE IF NOT EXISTS outbox_tasks (
                                            id TEXT PRIMARY KEY,
                                            aggregate_type TEXT NOT NULL,
                                            aggregate_id TEXT NOT NULL,
                                            task_type TEXT NOT NULL,
                                            payload_json TEXT NOT NULL,
                                            status TEXT NOT NULL CHECK (status IN ('PENDING', 'DISPATCHING', 'RETRYING', 'SENT', 'DEAD_LETTER')),
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    run_at_epoch_ms INTEGER NOT NULL,
    lease_owner TEXT,
    lease_expires_at_epoch_ms INTEGER,
    last_error TEXT,
    created_at_epoch_ms INTEGER NOT NULL,
    updated_at_epoch_ms INTEGER NOT NULL
    );

CREATE INDEX IF NOT EXISTS idx_outbox_due_tasks
    ON outbox_tasks (status, run_at_epoch_ms);

CREATE INDEX IF NOT EXISTS idx_outbox_lease_expiry
    ON outbox_tasks (status, lease_expires_at_epoch_ms);