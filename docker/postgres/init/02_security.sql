-- =====================================================================
-- Sécurité : moindre privilège par rôle technique
-- =====================================================================
\connect ecommerce

-- Application Streamlit : lecture/écriture sur app + control, lecture sur serving
GRANT USAGE ON SCHEMA app, control, serving TO app_user;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA app, control TO app_user;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA app TO app_user;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO app_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO app_user;

-- Spark : écrit la couche de service, gère les alertes, exécute les effacements RGPD
GRANT USAGE, CREATE ON SCHEMA serving TO spark_writer;
GRANT ALL ON ALL TABLES IN SCHEMA serving TO spark_writer;
GRANT USAGE ON SCHEMA app, control TO spark_writer;
GRANT SELECT ON app.alert_thresholds TO spark_writer;
GRANT SELECT, INSERT, UPDATE ON app.alerts, app.alert_history, app.rgpd_requests, app.users, app.audit_log TO spark_writer;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA app TO spark_writer;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA control TO spark_writer;
-- le générateur (rôle spark_writer) alimente la boutique
GRANT SELECT, INSERT, UPDATE ON app.products, app.orders, app.order_lines TO spark_writer;
GRANT INSERT ON app.users TO spark_writer;

-- BI (Superset, Grafana) : uniquement la couche de service, aucune donnée personnelle
GRANT USAGE ON SCHEMA serving TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE spark_writer IN SCHEMA serving GRANT SELECT ON TABLES TO bi_reader, app_user;
-- alertes visibles dans Grafana via une vue sans auteur nominatif
CREATE VIEW serving.v_alerts AS
  SELECT id, code, rule, observed, threshold, state, opened_at FROM app.alerts;
GRANT SELECT ON serving.v_alerts TO bi_reader, app_user;

-- Debezium : réplication + lecture des tables publiées
GRANT USAGE ON SCHEMA app TO debezium;
GRANT SELECT ON app.users, app.products, app.orders, app.order_lines TO debezium;
