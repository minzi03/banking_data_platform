-- Existing installations only. New replace_day mirrors set these on creation.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE serving.fraud_risk_txn_current SET (
    autovacuum_vacuum_threshold=1000,
    autovacuum_vacuum_scale_factor=0.02,
    autovacuum_analyze_threshold=500,
    autovacuum_analyze_scale_factor=0.01,
    autovacuum_vacuum_cost_limit=400,
    autovacuum_vacuum_cost_delay=2
);
ALTER TABLE serving.aml_monitoring_current SET (
    autovacuum_vacuum_threshold=1000,
    autovacuum_vacuum_scale_factor=0.02,
    autovacuum_analyze_threshold=500,
    autovacuum_analyze_scale_factor=0.01,
    autovacuum_vacuum_cost_limit=400,
    autovacuum_vacuum_cost_delay=2
);
COMMIT;
