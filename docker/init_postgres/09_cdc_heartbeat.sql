-- Run once on existing databases before updating the connectors. No slot resets.
BEGIN;
CREATE SCHEMA IF NOT EXISTS cdc_health;
GRANT USAGE ON SCHEMA cdc_health TO cdc_user;
DO $$
DECLARE
    src text;
    rel text;
    pub text;
BEGIN
    FOREACH src IN ARRAY ARRAY['core', 'card', 'digital'] LOOP
        rel := 'pulse_' || src;
        pub := 'debezium_pub_' || src;
        IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = pub) THEN
            RAISE EXCEPTION 'Missing publication %, run 05-cdc-setup.sh first', pub;
        END IF;
        EXECUTE format('CREATE TABLE IF NOT EXISTS cdc_health.%I (
            id integer PRIMARY KEY CHECK (id=1),
            last_tick timestamptz NOT NULL DEFAULT now())', rel);
        EXECUTE format('INSERT INTO cdc_health.%I (id) VALUES (1) ON CONFLICT DO NOTHING', rel);
        EXECUTE format('GRANT SELECT, UPDATE (last_tick) ON cdc_health.%I TO cdc_user', rel);
        IF NOT EXISTS (
            SELECT 1 FROM pg_publication_tables
            WHERE pubname = pub AND schemaname = 'cdc_health' AND tablename = rel
        ) THEN
            EXECUTE format('ALTER PUBLICATION %I ADD TABLE cdc_health.%I', pub, rel);
        END IF;
    END LOOP;
END
$$;
COMMIT;
