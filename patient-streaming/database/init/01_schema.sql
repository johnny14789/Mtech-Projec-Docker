-- MedStream Database Schema
-- PostgreSQL 16

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ─── Patients ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS patients (
    id          VARCHAR(10) PRIMARY KEY,
    name        VARCHAR(120) NOT NULL,
    age         INTEGER,
    gender      VARCHAR(10),
    blood_group VARCHAR(5),
    ward        VARCHAR(50),
    doctor      VARCHAR(100),
    risk_level  VARCHAR(20),
    admitted    DATE,
    conditions  JSONB DEFAULT '[]',
    medications JSONB DEFAULT '[]',
    xray_reports JSONB DEFAULT '[]',
    created_at  TIMESTAMPTZ DEFAULT NOW(),
    updated_at  TIMESTAMPTZ DEFAULT NOW()
);

-- ─── Vitals History ────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS vitals_history (
    id              BIGSERIAL PRIMARY KEY,
    patient_id      VARCHAR(10) REFERENCES patients(id) ON DELETE CASCADE,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    heart_rate      NUMERIC(6,2),
    bp_systolic     NUMERIC(6,1),
    bp_diastolic    NUMERIC(6,1),
    spo2            NUMERIC(5,2),
    temperature     NUMERIC(5,2),
    respiratory_rate NUMERIC(5,1),
    status          VARCHAR(20),
    kafka_offset    BIGINT
);
CREATE INDEX idx_vitals_patient ON vitals_history(patient_id, recorded_at DESC);
CREATE INDEX idx_vitals_time    ON vitals_history(recorded_at DESC);

-- ─── Alerts ────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS alerts (
    id          BIGSERIAL PRIMARY KEY,
    patient_id  VARCHAR(10) REFERENCES patients(id) ON DELETE CASCADE,
    triggered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    message     TEXT,
    severity    VARCHAR(20),
    acknowledged BOOLEAN DEFAULT FALSE,
    ack_at      TIMESTAMPTZ
);
CREATE INDEX idx_alerts_patient ON alerts(patient_id, triggered_at DESC);

-- ─── ML Predictions ────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS ml_predictions (
    id              BIGSERIAL PRIMARY KEY,
    patient_id      VARCHAR(10) REFERENCES patients(id) ON DELETE CASCADE,
    predicted_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    overall_risk    INTEGER,
    overall_category VARCHAR(20),
    cv_risk         INTEGER,
    resp_risk       INTEGER,
    sepsis_risk     INTEGER,
    neuro_risk      INTEGER,
    diabetes_risk   INTEGER,
    model_version   VARCHAR(30),
    feature_vector  JSONB,
    raw_output      JSONB
);
CREATE INDEX idx_pred_patient ON ml_predictions(patient_id, predicted_at DESC);

-- ─── Kafka Offsets Tracking ────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS kafka_offsets (
    topic       VARCHAR(100),
    partition   INTEGER,
    offset      BIGINT,
    updated_at  TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (topic, partition)
);

-- ─── Audit Log ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS audit_log (
    id          BIGSERIAL PRIMARY KEY,
    event_type  VARCHAR(50),
    patient_id  VARCHAR(10),
    details     JSONB,
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

-- ─── Auto-update updated_at trigger ───────────────────────────────────────
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN NEW.updated_at = NOW(); RETURN NEW; END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_patients_updated
    BEFORE UPDATE ON patients
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

-- ─── Retention: keep only 7 days of vitals (run periodically) ─────────────
CREATE OR REPLACE FUNCTION purge_old_vitals() RETURNS void AS $$
BEGIN
  DELETE FROM vitals_history WHERE recorded_at < NOW() - INTERVAL '7 days';
END;
$$ LANGUAGE plpgsql;
