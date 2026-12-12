-- Migration 003 : Table des comptes utilisateurs et analystes (idempotente)

CREATE TABLE IF NOT EXISTS analysts (
    analyst_id BIGSERIAL PRIMARY KEY,
    login VARCHAR(128) NOT NULL UNIQUE,
    role VARCHAR(32) NOT NULL
        CHECK (role IN ('analyst', 'supervisor', 'admin', 'auditor')),
    password_hash TEXT NOT NULL,
    failed_attempts INTEGER NOT NULL DEFAULT 0 CHECK (failed_attempts >= 0),
    locked_until TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
