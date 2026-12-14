-- Dedicated NOLOGIN groups. Consumers use SET ROLE. No dependency on a swappable Serving schema.
BEGIN;
DO $$
DECLARE principal text;
BEGIN
    FOREACH principal IN ARRAY ARRAY['branch_br030','branch_br090','risk_review','governance_auditor'] LOOP
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = principal) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', principal);
        ELSIF EXISTS (SELECT FROM pg_roles WHERE rolname = principal AND
            (rolcanlogin OR rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb)) THEN
            RAISE EXCEPTION 'Unexpected attributes on %', principal;
        END IF;
    END LOOP;
END $$;

CREATE SCHEMA IF NOT EXISTS governed;
REVOKE ALL ON SCHEMA governed FROM PUBLIC;
GRANT USAGE ON SCHEMA governed TO branch_br030, branch_br090, risk_review, governance_auditor;
CREATE TABLE IF NOT EXISTS governed.access_event (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    engine text NOT NULL,
    actor text NOT NULL,
    principal text NOT NULL,
    resource text NOT NULL,
    outcome text NOT NULL,
    external_id text,
    UNIQUE (engine, external_id)
);
ALTER TABLE governed.access_event ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS own_events ON governed.access_event;
CREATE POLICY own_events ON governed.access_event FOR SELECT TO branch_br030,branch_br090,risk_review
    USING (principal = current_user AND actor = session_user);
DROP POLICY IF EXISTS review_events ON governed.access_event;
CREATE POLICY review_events ON governed.access_event FOR SELECT TO governance_auditor USING (true);
GRANT SELECT ON governed.access_event TO branch_br030, branch_br090, risk_review, governance_auditor;

-- Resolve the effective SET ROLE before reading. No branch is supplied by the client.
CREATE OR REPLACE FUNCTION governed.customer_metrics()
RETURNS TABLE(primary_branch_code text, customer_segment text, aum_total numeric, cob_dt date)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    principal text := current_setting('role');
    branch text := CASE principal WHEN 'branch_br030' THEN 'BR030' WHEN 'branch_br090' THEN 'BR090' END;
BEGIN
    IF branch IS NULL THEN RAISE insufficient_privilege; END IF;
    RAISE LOG 'governed actor=% role=% resource=customer_metrics', session_user, principal;
    INSERT INTO governed.access_event(engine,actor,principal,resource,outcome)
        VALUES ('postgres',session_user,principal,'customer_metrics','read');
    RETURN QUERY SELECT m.primary_branch_code::text, m.customer_segment::text, m.aum_total::numeric, m.cob_dt::date
        FROM serving.mart_customer_360_current m WHERE m.primary_branch_code = branch;
END $$;
CREATE OR REPLACE FUNCTION governed.risk_metrics()
RETURNS TABLE(risk_level integer, txn_amount numeric, cob_dt date)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF current_setting('role') <> 'risk_review' THEN RAISE insufficient_privilege; END IF;
    RAISE LOG 'governed actor=% role=risk_review resource=risk_metrics', session_user;
    INSERT INTO governed.access_event(engine,actor,principal,resource,outcome)
        VALUES ('postgres',session_user,'risk_review','risk_metrics','read');
    RETURN QUERY SELECT m.risk_level::integer, m.txn_amount::numeric, m.cob_dt::date
        FROM serving.fraud_risk_txn_current m WHERE m.risk_level >= 2;
END $$;
REVOKE ALL ON FUNCTION governed.customer_metrics() FROM PUBLIC;
REVOKE ALL ON FUNCTION governed.risk_metrics() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION governed.customer_metrics() TO branch_br030,branch_br090;
GRANT EXECUTE ON FUNCTION governed.risk_metrics() TO risk_review;
-- No parameters or drill-through. One row per source for the reconciliation auditor.
CREATE OR REPLACE FUNCTION governed.source_totals()
RETURNS TABLE(source_name text, transactions bigint, total_amount numeric)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF current_setting('role') <> 'governance_auditor' THEN RAISE insufficient_privilege; END IF;
    RAISE LOG 'governed actor=% role=governance_auditor resource=source_totals', session_user;
    INSERT INTO governed.access_event(engine,actor,principal,resource,outcome)
        VALUES ('postgres',session_user,'governance_auditor','source_totals','read');
    RETURN QUERY SELECT 'account'::text, count(*), sum(txn_amount)::numeric FROM core_banking.txn_account
        UNION ALL SELECT 'card', count(*), sum(txn_amount)::numeric FROM card_crm.card_txn
        UNION ALL SELECT 'online', count(*), sum(amount)::numeric FROM digital_banking.online_transaction;
END $$;
REVOKE ALL ON FUNCTION governed.source_totals() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION governed.source_totals() TO governance_auditor;
COMMIT;
