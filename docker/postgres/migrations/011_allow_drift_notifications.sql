-- Migration 011 : Autorise les notifications de dérive sans escalation_id (idempotente)

ALTER TABLE notifications
    ALTER COLUMN escalation_id DROP NOT NULL;

ALTER TABLE notifications
    ADD COLUMN IF NOT EXISTS drift_report_id BIGINT REFERENCES drift_reports(report_id) ON DELETE CASCADE;
