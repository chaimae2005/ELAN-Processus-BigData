#!/bin/sh
set -eu
export PGPASSWORD="$POSTGRES_PASSWORD"
psql -h postgres -U "$POSTGRES_USER" -d postgres -v ON_ERROR_STOP=1 -v app_password="$APP_DB_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE commerce_app LOGIN PASSWORD %L', :'app_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='commerce_app') \gexec
SELECT 'CREATE DATABASE elan_commerce OWNER commerce_app'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname='elan_commerce') \gexec
SQL
exists=$(psql -h postgres -U "$POSTGRES_USER" -d elan_commerce -Atc "SELECT to_regclass('public.users') IS NOT NULL")
if [ "$exists" != t ]; then
  PGPASSWORD="$APP_DB_PASSWORD" psql -h postgres -U commerce_app -d elan_commerce -v ON_ERROR_STOP=1 -f /schema.sql
fi
psql -h postgres -U "$POSTGRES_USER" -d elan_commerce -v ON_ERROR_STOP=1 <<'SQL'
ALTER TABLE users ADD COLUMN IF NOT EXISTS consent_marketing boolean NOT NULL DEFAULT false;
ALTER TABLE users ADD COLUMN IF NOT EXISTS city text;
ALTER TABLE users ADD COLUMN IF NOT EXISTS birth_year int;
ALTER TABLE users ADD COLUMN IF NOT EXISTS deleted_at timestamptz;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS session_id text;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS payment_method text DEFAULT 'carte';
ALTER TABLE orders ADD COLUMN IF NOT EXISTS city text;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS updated_at timestamptz DEFAULT now();
ALTER TABLE kpi_1min ADD COLUMN IF NOT EXISTS page_views bigint NOT NULL DEFAULT 0;
CREATE OR REPLACE FUNCTION public.commerce_touch_order() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.updated_at=now(); RETURN NEW; END $$;
DROP TRIGGER IF EXISTS commerce_touch_order ON orders;
CREATE TRIGGER commerce_touch_order BEFORE UPDATE ON orders FOR EACH ROW EXECUTE FUNCTION public.commerce_touch_order();
CREATE TABLE IF NOT EXISTS rgpd_requests (
  id bigserial PRIMARY KEY, user_id int NOT NULL, requested_at timestamptz DEFAULT now(),
  status text DEFAULT 'en attente', processed_at timestamptz, detail text
);
ALTER TABLE rgpd_requests OWNER TO commerce_app;
GRANT CONNECT ON DATABASE elan_commerce TO debezium, spark_writer;
GRANT USAGE ON SCHEMA public TO debezium, spark_writer;
GRANT SELECT ON users,products,orders,order_lines,payments TO debezium, spark_writer;
GRANT SELECT,INSERT,UPDATE ON kpi_1min,kpi_5min,pipeline_status TO spark_writer;
GRANT SELECT,UPDATE ON users,rgpd_requests TO spark_writer;
GRANT SELECT ON alert_rules TO spark_writer;
GRANT SELECT,INSERT ON alerts TO spark_writer;
GRANT USAGE,SELECT ON SEQUENCE alerts_id_seq TO spark_writer;
GRANT INSERT ON audit_log TO spark_writer;
GRANT USAGE ON SEQUENCE audit_log_id_seq TO spark_writer;
CREATE OR REPLACE VIEW public.v_alerts_public AS
SELECT a.id,a.rule_code AS code,r.libelle AS rule,a.observed_value::text AS observed,
       a.threshold::text AS threshold,CASE a.status WHEN 'OPEN' THEN 'ouverte'
       WHEN 'ACK' THEN 'acquittée' ELSE 'résolue' END AS state,a.created_at AS opened_at
FROM public.alerts a JOIN public.alert_rules r ON r.code=a.rule_code;
GRANT CONNECT ON DATABASE elan_commerce TO bi_reader;
GRANT USAGE ON SCHEMA public TO bi_reader;
GRANT SELECT ON kpi_1min,pipeline_status,v_alerts_public TO bi_reader;
-- RGPD : « before » ne contient que la clé, sinon l'anonymisation republierait l'ancien nom dans Kafka.
ALTER TABLE users REPLICA IDENTITY DEFAULT;
-- Un e-mail n'a pas sa place dans le journal d'audit : l'identifiant du compte suffit.
UPDATE audit_log SET target=regexp_replace(target, '[^ ]+@[^ ]+', 'compte') WHERE target LIKE '%@%';
CREATE INDEX IF NOT EXISTS idx_audit_user_action ON audit_log(user_id, action, id);
ALTER TABLE products REPLICA IDENTITY FULL;
ALTER TABLE orders REPLICA IDENTITY FULL;
ALTER TABLE order_lines REPLICA IDENTITY FULL;
ALTER TABLE payments REPLICA IDENTITY FULL;
SELECT 'CREATE PUBLICATION dbz_commerce_publication FOR TABLE users,products,orders,order_lines,payments'
WHERE NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname='dbz_commerce_publication') \gexec
SQL
psql -h postgres -U "$POSTGRES_USER" -d ecommerce -v ON_ERROR_STOP=1 \
  -c "ALTER TABLE app.users REPLICA IDENTITY DEFAULT"
echo 'Base ELAN initialisee, publication CDC prete.'
