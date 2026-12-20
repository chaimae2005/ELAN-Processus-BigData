-- ÉLAN Big Data — Plateforme analytique e-commerce temps réel
-- Schéma PostgreSQL (partie 5.3 du cahier des charges)
-- Exécuté automatiquement au premier démarrage du conteneur postgres.
-- Montants en centimes de MAD (entiers) pour éviter les erreurs d'arrondi.

-- =====================================================================
-- Comptes
-- =====================================================================
CREATE TABLE users (
    id             SERIAL PRIMARY KEY,
    nom            VARCHAR(100) NOT NULL,
    email          VARCHAR(255) NOT NULL UNIQUE,
    password_hash  VARCHAR(255) NOT NULL,              -- bcrypt, jamais le mot de passe en clair
    role           VARCHAR(20)  NOT NULL DEFAULT 'CLIENT'
                   CHECK (role IN ('ADMIN', 'COMMERCIAL', 'CLIENT')),
    active         BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- =====================================================================
-- Mini-boutique
-- =====================================================================
CREATE TABLE products (
    id           SERIAL PRIMARY KEY,
    nom          VARCHAR(150) NOT NULL,
    description  TEXT,
    image_url    VARCHAR(500),
    prix_cents   BIGINT       NOT NULL CHECK (prix_cents > 0),
    categorie    VARCHAR(50)  NOT NULL,
    active       BOOLEAN      NOT NULL DEFAULT TRUE
);

CREATE TABLE orders (
    id           SERIAL PRIMARY KEY,
    customer_id  INT          NOT NULL REFERENCES users(id),
    statut       VARCHAR(20)  NOT NULL DEFAULT 'EN_ATTENTE'
                 CHECK (statut IN ('EN_ATTENTE', 'PAYEE', 'ANNULEE')),
    total_cents  BIGINT       NOT NULL CHECK (total_cents >= 0),
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX idx_orders_customer ON orders(customer_id);

CREATE TABLE order_lines (
    order_id             INT    NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id           INT    NOT NULL REFERENCES products(id),
    quantite             INT    NOT NULL CHECK (quantite > 0),
    prix_unitaire_cents  BIGINT NOT NULL CHECK (prix_unitaire_cents > 0),  -- prix figé au moment de l'achat
    PRIMARY KEY (order_id, product_id)
);

-- Une ligne par tentative de paiement
CREATE TABLE payments (
    id             SERIAL PRIMARY KEY,
    order_id       INT          NOT NULL REFERENCES orders(id),
    statut         VARCHAR(20)  NOT NULL CHECK (statut IN ('REUSSI', 'ECHOUE')),
    montant_cents  BIGINT       NOT NULL CHECK (montant_cents > 0),
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now()
);
-- Une commande ne peut avoir qu'un seul paiement réussi
CREATE UNIQUE INDEX uq_payment_reussi_par_commande
    ON payments(order_id) WHERE statut = 'REUSSI';

-- =====================================================================
-- Indicateurs calculés par Spark
-- category = 'ALL' pour le total global
-- =====================================================================
CREATE TABLE kpi_1min (
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    category         VARCHAR(50) NOT NULL DEFAULT 'ALL',
    revenue_cents    BIGINT NOT NULL DEFAULT 0,
    orders_created   INT    NOT NULL DEFAULT 0,
    orders_paid      INT    NOT NULL DEFAULT 0,
    payments_failed  INT    NOT NULL DEFAULT 0,
    sessions         INT    NOT NULL DEFAULT 0,
    add_to_cart      INT    NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, category)
);

CREATE TABLE kpi_5min (LIKE kpi_1min INCLUDING ALL);

-- =====================================================================
-- Alertes
-- =====================================================================
CREATE TABLE alert_rules (
    code              VARCHAR(10)  PRIMARY KEY,          -- AL-01, AL-02...
    libelle           VARCHAR(150) NOT NULL,
    threshold         DOUBLE PRECISION NOT NULL,
    window_minutes    INT NOT NULL,
    min_volume        INT NOT NULL,
    cooldown_minutes  INT NOT NULL DEFAULT 15,
    active            BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE alerts (
    id              SERIAL PRIMARY KEY,
    rule_code       VARCHAR(10) NOT NULL REFERENCES alert_rules(code),
    window_start    TIMESTAMPTZ NOT NULL,
    observed_value  DOUBLE PRECISION NOT NULL,
    threshold       DOUBLE PRECISION NOT NULL,
    status          VARCHAR(10) NOT NULL DEFAULT 'OPEN'
                    CHECK (status IN ('OPEN', 'ACK', 'RESOLVED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    ack_by          INT REFERENCES users(id),
    ack_at          TIMESTAMPTZ,
    resolved_at     TIMESTAMPTZ,
    resolution_note TEXT
);
CREATE INDEX idx_alerts_status ON alerts(status, created_at DESC);

-- Règles de départ (partie 4.4 du cahier des charges), modifiables par l'admin
INSERT INTO alert_rules (code, libelle, threshold, window_minutes, min_volume, cooldown_minutes) VALUES
  ('AL-01', 'Taux d''échec de paiement élevé', 0.20, 5,  20,  15),
  ('AL-02', 'Chute des ventes (vs même heure la veille)', 0.60, 30, 10, 15),
  ('AL-03', 'Pic de commandes (x fois la moyenne)', 3.0, 5, 20, 15),
  ('AL-04', 'Faible conversion', 0.015, 60, 200, 15);

-- =====================================================================
-- Supervision et audit
-- =====================================================================
CREATE TABLE pipeline_status (
    component        VARCHAR(50) PRIMARY KEY,
    last_event_time  TIMESTAMPTZ,
    last_batch_at    TIMESTAMPTZ,
    rejected_count   BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE audit_log (
    id          SERIAL PRIMARY KEY,
    user_id     INT REFERENCES users(id),
    action      VARCHAR(100) NOT NULL,
    target      VARCHAR(255),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

