-- Migration 020 : Index de performance pour la file d'alertes et les journaux (idempotente).

CREATE INDEX IF NOT EXISTS idx_alerts_queue_order
    ON alerts (priority ASC, score DESC, amount DESC, created_at ASC, alert_id ASC);

CREATE INDEX IF NOT EXISTS idx_alerts_analyst_queue
    ON alerts (analyst, priority ASC, score DESC, amount DESC, created_at ASC, alert_id ASC);

CREATE INDEX IF NOT EXISTS idx_alert_events_created_desc
    ON alert_events (created_at DESC, event_id DESC);

CREATE INDEX IF NOT EXISTS idx_access_log_action_created
    ON access_log (action, created_at DESC);
