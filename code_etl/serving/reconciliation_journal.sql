-- Optional. Install once as the serving owner after the first successful sync.
-- Reinstalling invalidates both proofs. No application rows are modified.
BEGIN;
SET LOCAL lock_timeout = '5s';
CREATE TABLE IF NOT EXISTS serving._reconciliation (
    target regclass PRIMARY KEY,
    revision bigint NOT NULL DEFAULT 0,
    proof text,
    verified_at timestamptz,
    dirty bigint[] NOT NULL DEFAULT '{}'
);

CREATE OR REPLACE FUNCTION serving.record_reconciliation_change()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    touched bigint[] := '{}';
BEGIN
    IF TG_OP IN ('DELETE', 'UPDATE') THEN
        touched := ARRAY(SELECT txn_id FROM prior_rows LIMIT 1025);
    END IF;
    IF TG_OP IN ('INSERT', 'UPDATE') THEN
        touched := touched || ARRAY(SELECT txn_id FROM next_rows LIMIT 1025);
    END IF;
    IF TG_OP <> 'TRUNCATE' AND cardinality(touched) = 0 THEN
        RETURN NULL;
    END IF;
    UPDATE serving._reconciliation
       SET revision = revision + 1,
           proof = CASE WHEN TG_OP = 'TRUNCATE' OR cardinality(dirty) + cardinality(touched) > 1024
                        THEN NULL ELSE proof END,
           dirty = CASE WHEN proof IS NULL OR TG_OP = 'TRUNCATE'
                             OR cardinality(dirty) + cardinality(touched) > 1024
                        THEN '{}'::bigint[] ELSE dirty || touched END
     WHERE target = TG_RELID;
    RETURN NULL;
END
$$;

DO $$
DECLARE
    rel regclass;
    op text;
    refs text;
BEGIN
    FOREACH rel IN ARRAY ARRAY['serving.aml_monitoring_current'::regclass,
                               'serving.fraud_risk_txn_current'::regclass] LOOP
        EXECUTE format('LOCK TABLE %s IN SHARE ROW EXCLUSIVE MODE', rel);
        INSERT INTO serving._reconciliation (target) VALUES (rel)
        ON CONFLICT (target) DO UPDATE SET revision = serving._reconciliation.revision + 1,
            proof = NULL, verified_at = NULL, dirty = '{}';
        FOREACH op IN ARRAY ARRAY['insert', 'update', 'delete', 'truncate'] LOOP
            refs := CASE op
                WHEN 'insert' THEN 'REFERENCING NEW TABLE AS next_rows'
                WHEN 'update' THEN 'REFERENCING OLD TABLE AS prior_rows NEW TABLE AS next_rows'
                WHEN 'delete' THEN 'REFERENCING OLD TABLE AS prior_rows'
                ELSE '' END;
            EXECUTE format('DROP TRIGGER IF EXISTS reconcile_%s ON %s', op, rel);
            EXECUTE format('CREATE TRIGGER reconcile_%s AFTER %s ON %s %s
                FOR EACH STATEMENT EXECUTE FUNCTION serving.record_reconciliation_change()', op, op, rel, refs);
            EXECUTE format('ALTER TABLE %s ENABLE ALWAYS TRIGGER reconcile_%s', rel, op);
        END LOOP;
    END LOOP;
END
$$;
COMMIT;
