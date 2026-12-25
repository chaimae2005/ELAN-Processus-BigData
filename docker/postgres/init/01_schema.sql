-- =====================================================================
-- Base OLTP "ecommerce" : boutique ELAN + couche de service
-- =====================================================================
\connect ecommerce

CREATE SCHEMA IF NOT EXISTS app;       -- données opérationnelles (source CDC)
CREATE SCHEMA IF NOT EXISTS control;   -- pilotage du générateur
CREATE SCHEMA IF NOT EXISTS serving;   -- couche de service alimentée par Spark (Gold)

-- ---------- Données opérationnelles ----------
CREATE TABLE app.users (
    id                SERIAL PRIMARY KEY,
    full_name         TEXT        NOT NULL,
    email             TEXT        NOT NULL UNIQUE,
    password_hash     TEXT        NOT NULL,            -- bcrypt, jamais en clair
    role              TEXT        NOT NULL CHECK (role IN ('Client','Commercial','Administrateur')),
    active            BOOLEAN     NOT NULL DEFAULT TRUE,
    city              TEXT,
    birth_year        INT,
    consent_marketing BOOLEAN     NOT NULL DEFAULT FALSE,
    consent_at        TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    deleted_at        TIMESTAMPTZ
);

CREATE TABLE app.products (
    id         TEXT PRIMARY KEY,
    name       TEXT          NOT NULL,
    category   TEXT          NOT NULL,
    price      NUMERIC(10,2) NOT NULL CHECK (price > 0),
    active     BOOLEAN       NOT NULL DEFAULT TRUE,
    color_a    TEXT DEFAULT '#1b1714',
    color_b    TEXT DEFAULT '#e7d3c3',
    updated_at TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE app.orders (
    id             TEXT PRIMARY KEY,
    user_id        INT REFERENCES app.users(id),
    session_id     TEXT,
    status         TEXT          NOT NULL,
    total          NUMERIC(12,2) NOT NULL,
    payment_method TEXT,
    city           TEXT,
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX ON app.orders(user_id);
CREATE INDEX ON app.orders(created_at);

CREATE TABLE app.order_lines (
    order_id   TEXT REFERENCES app.orders(id) ON DELETE CASCADE,
    product_id TEXT,
    name       TEXT,
    category   TEXT,
    qty        INT           NOT NULL CHECK (qty > 0),
    unit_price NUMERIC(10,2) NOT NULL,
    PRIMARY KEY (order_id, product_id)
);

CREATE TABLE app.alert_thresholds (
    id                INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    fail_rate         NUMERIC NOT NULL DEFAULT 20,
    fail_min          INT     NOT NULL DEFAULT 20,
    drop_ratio        NUMERIC NOT NULL DEFAULT 60,
    spike_factor      NUMERIC NOT NULL DEFAULT 3,
    conv_rate         NUMERIC NOT NULL DEFAULT 1.5,
    conv_min_sessions INT     NOT NULL DEFAULT 200,
    cooldown_min      INT     NOT NULL DEFAULT 15,
    updated_at        TIMESTAMPTZ DEFAULT now()
);
INSERT INTO app.alert_thresholds(id) VALUES (1);

CREATE TABLE app.alerts (
    id         SERIAL PRIMARY KEY,
    code       TEXT NOT NULL,
    rule       TEXT NOT NULL,
    observed   TEXT NOT NULL,
    threshold  TEXT NOT NULL,
    state      TEXT NOT NULL DEFAULT 'ouverte',
    opened_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE app.alert_history (
    alert_id INT REFERENCES app.alerts(id) ON DELETE CASCADE,
    at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    author   TEXT NOT NULL,
    state    TEXT NOT NULL
);

-- Journal d'audit (sécurité) et registre des demandes RGPD
CREATE TABLE app.audit_log (
    id     BIGSERIAL PRIMARY KEY,
    at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    actor  TEXT NOT NULL,
    action TEXT NOT NULL,
    detail TEXT
);
CREATE TABLE app.rgpd_requests (
    id           SERIAL PRIMARY KEY,
    user_id      INT NOT NULL,
    kind         TEXT NOT NULL CHECK (kind IN ('acces','effacement','opposition')),
    requested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at TIMESTAMPTZ,
    status       TEXT NOT NULL DEFAULT 'en attente',
    detail       TEXT
);

-- ---------- Pilotage du générateur (lu par generator.py) ----------
CREATE TABLE control.generator_settings (
    id             INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    events_per_sec INT NOT NULL DEFAULT 12,
    scenario       TEXT,               -- AL-01..AL-04, LOW ou NULL
    scenario_until TIMESTAMPTZ,
    last_heartbeat TIMESTAMPTZ,
    events_sent    BIGINT DEFAULT 0
);
INSERT INTO control.generator_settings(id) VALUES (1);

-- ---------- Couche de service (Gold exposée à Superset, Grafana, Streamlit) ----------
CREATE TABLE serving.kpi_minute (
    window_start TIMESTAMPTZ NOT NULL,
    category     TEXT        NOT NULL,
    vues         BIGINT  DEFAULT 0,
    paniers      BIGINT  DEFAULT 0,
    commandes    BIGINT  DEFAULT 0,
    payees       BIGINT  DEFAULT 0,
    echecs       BIGINT  DEFAULT 0,
    sessions     BIGINT  DEFAULT 0,
    ca           NUMERIC(14,2) DEFAULT 0,
    logic_version INT DEFAULT 1,
    updated_at   TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (window_start, category)
);
CREATE INDEX ON serving.kpi_minute(category, window_start);

CREATE TABLE serving.stream_health (
    query_name   TEXT PRIMARY KEY,
    batch_id     BIGINT,
    rows_in      BIGINT,
    rows_valid   BIGINT,
    rows_invalid BIGINT,
    max_event_ts TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE serving.data_quality (
    run_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    layer         TEXT,
    dataset       TEXT,
    expectation   TEXT,
    success       BOOLEAN,
    unexpected    BIGINT,
    element_count BIGINT
);

-- ---------- Publication logique pour Debezium (CDC) ----------
ALTER TABLE app.users       REPLICA IDENTITY DEFAULT;  -- RGPD : pas d'ancienne valeur nominative dans le CDC
ALTER TABLE app.products    REPLICA IDENTITY FULL;
ALTER TABLE app.orders      REPLICA IDENTITY FULL;
ALTER TABLE app.order_lines REPLICA IDENTITY FULL;
CREATE PUBLICATION dbz_publication FOR TABLE app.users, app.products, app.orders, app.order_lines;
