-- Migration 013 : Journal immuable des décisions de sélection du modèle de production.

CREATE TABLE IF NOT EXISTS model_decisions (
    decision_id           BIGSERIAL PRIMARY KEY,
    decided_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    action                VARCHAR(32) NOT NULL
        CHECK (action IN ('promotion_initiale', 'promotion', 'conservation', 'rejet')),
    winner_run_id         VARCHAR(64) NOT NULL,
    winner_model_name     VARCHAR(64) NOT NULL,
    winner_version        VARCHAR(32) NOT NULL,
    previous_version      VARCHAR(32),
    val_pr_auc            DOUBLE PRECISION NOT NULL,
    val_recall            DOUBLE PRECISION NOT NULL,
    val_fp                INTEGER NOT NULL,
    inference_ms          DOUBLE PRECISION NOT NULL,
    exact_explainability  BOOLEAN NOT NULL,
    reason                TEXT NOT NULL,
    candidates_summary    JSONB NOT NULL,
    settings_version      INTEGER REFERENCES model_settings (version)
);

CREATE INDEX IF NOT EXISTS idx_model_decisions_decided_at
    ON model_decisions (decided_at DESC);

CREATE OR REPLACE FUNCTION prevent_model_decisions_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'La table model_decisions est un journal immuable : opération % interdite.', TG_OP
        USING ERRCODE = '42501';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_model_decisions_no_update_delete ON model_decisions;
CREATE TRIGGER trg_model_decisions_no_update_delete
    BEFORE UPDATE OR DELETE ON model_decisions
    FOR EACH ROW
    EXECUTE FUNCTION prevent_model_decisions_mutation();
