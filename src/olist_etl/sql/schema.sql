-- Almacén de datos de Olist: modelo estrella en PostgreSQL.
-- Se puede correr varias veces: solo crea lo que no existe.

CREATE SCHEMA IF NOT EXISTS olist_dw;
SET search_path TO olist_dw;

-- ---------------------------------------------------------------------------- dimensiones

CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INTEGER PRIMARY KEY,          -- AAAAMMDD
    date         DATE        NOT NULL UNIQUE,
    year         SMALLINT    NOT NULL,
    quarter      SMALLINT    NOT NULL,
    month        SMALLINT    NOT NULL,
    month_name   TEXT        NOT NULL,
    year_month   CHAR(7)     NOT NULL,
    day          SMALLINT    NOT NULL,
    day_of_week  SMALLINT    NOT NULL,          -- 1 = lunes
    day_name     TEXT        NOT NULL,
    is_weekend   BOOLEAN     NOT NULL
);

-- Las tres dimensiones siguientes son SCD tipo 2:
--   row_hash    = huella de los atributos que generan una versión nueva
--   valid_from  = desde cuándo aplica la versión (1900-01-01 para la primera)
--   valid_to    = hasta cuándo aplica (9999-12-31 mientras sea la actual)
--   is_current  = solo una versión actual por llave natural (índice único parcial)

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_sk              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_unique_id       TEXT         NOT NULL,
    -- tipo 2: un cambio de dirección crea una versión nueva
    customer_zip_code_prefix CHAR(5),
    customer_city            TEXT,
    customer_state           CHAR(2),
    customer_lat             NUMERIC(9, 6),
    customer_lng             NUMERIC(9, 6),
    -- tipo 1: se actualizan sobre la versión actual, sin crear historia
    first_purchase_at        TIMESTAMP,
    orders_count             INTEGER,
    row_hash                 CHAR(32)     NOT NULL,
    valid_from               TIMESTAMP    NOT NULL,
    valid_to                 TIMESTAMP    NOT NULL DEFAULT '9999-12-31',
    is_current               BOOLEAN      NOT NULL DEFAULT TRUE,
    loaded_run_id            TEXT         NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_customer_current
    ON dim_customer (customer_unique_id) WHERE is_current;
CREATE INDEX IF NOT EXISTS ix_dim_customer_nk_validity
    ON dim_customer (customer_unique_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS dim_seller (
    seller_sk              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seller_id              TEXT         NOT NULL,
    seller_zip_code_prefix CHAR(5),
    seller_city            TEXT,
    seller_state           CHAR(2),
    seller_lat             NUMERIC(9, 6),
    seller_lng             NUMERIC(9, 6),
    row_hash               CHAR(32)     NOT NULL,
    valid_from             TIMESTAMP    NOT NULL,
    valid_to               TIMESTAMP    NOT NULL DEFAULT '9999-12-31',
    is_current             BOOLEAN      NOT NULL DEFAULT TRUE,
    loaded_run_id          TEXT         NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_seller_current
    ON dim_seller (seller_id) WHERE is_current;
CREATE INDEX IF NOT EXISTS ix_dim_seller_nk_validity
    ON dim_seller (seller_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS dim_product (
    product_sk                    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id                    TEXT         NOT NULL,
    -- tipo 2: categoría y medidas físicas (afectan flete y análisis por categoría)
    product_category_name         TEXT,
    product_category_name_english TEXT,
    product_weight_g              INTEGER,
    product_length_cm             INTEGER,
    product_height_cm             INTEGER,
    product_width_cm              INTEGER,
    product_volume_cm3            INTEGER,
    -- tipo 1: datos descriptivos del anuncio
    product_name_length           INTEGER,
    product_description_length    INTEGER,
    product_photos_qty            INTEGER,
    row_hash                      CHAR(32)     NOT NULL,
    valid_from                    TIMESTAMP    NOT NULL,
    valid_to                      TIMESTAMP    NOT NULL DEFAULT '9999-12-31',
    is_current                    BOOLEAN      NOT NULL DEFAULT TRUE,
    loaded_run_id                 TEXT         NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_product_current
    ON dim_product (product_id) WHERE is_current;
CREATE INDEX IF NOT EXISTS ix_dim_product_nk_validity
    ON dim_product (product_id, valid_from, valid_to);

-- --------------------------------------------------------------------------------- hechos

CREATE TABLE IF NOT EXISTS fact_order_items (
    order_id                 TEXT          NOT NULL,
    order_item_id            SMALLINT      NOT NULL,
    customer_sk              BIGINT        NOT NULL REFERENCES dim_customer (customer_sk),
    seller_sk                BIGINT        NOT NULL REFERENCES dim_seller (seller_sk),
    product_sk               BIGINT        NOT NULL REFERENCES dim_product (product_sk),
    purchase_date_key        INTEGER       NOT NULL REFERENCES dim_date (date_key),
    order_purchase_timestamp TIMESTAMP     NOT NULL,
    order_status             TEXT          NOT NULL,
    shipping_limit_date      TIMESTAMP,
    price                    NUMERIC(12, 2) NOT NULL,
    freight_value            NUMERIC(12, 2),
    item_total_value         NUMERIC(12, 2),
    row_hash                 CHAR(32)      NOT NULL,
    loaded_run_id            TEXT          NOT NULL,
    updated_at               TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, order_item_id)
);
CREATE INDEX IF NOT EXISTS ix_fact_items_date ON fact_order_items (purchase_date_key);
CREATE INDEX IF NOT EXISTS ix_fact_items_product ON fact_order_items (product_sk);
CREATE INDEX IF NOT EXISTS ix_fact_items_seller ON fact_order_items (seller_sk);

CREATE TABLE IF NOT EXISTS fact_orders (
    order_id                 TEXT          PRIMARY KEY,
    customer_sk              BIGINT        NOT NULL REFERENCES dim_customer (customer_sk),
    purchase_date_key        INTEGER       NOT NULL REFERENCES dim_date (date_key),
    delivered_date_key       INTEGER       REFERENCES dim_date (date_key),
    estimated_date_key       INTEGER       REFERENCES dim_date (date_key),
    order_status             TEXT          NOT NULL,
    order_purchase_timestamp TIMESTAMP     NOT NULL,
    items_count              INTEGER       NOT NULL,
    sellers_count            INTEGER,
    items_value              NUMERIC(12, 2),
    freight_value            NUMERIC(12, 2),
    payment_value            NUMERIC(12, 2),
    payments_count           INTEGER,
    max_installments         INTEGER,
    main_payment_type        TEXT,
    review_score             SMALLINT,
    has_comment              BOOLEAN,
    approval_hours           NUMERIC(10, 2),
    delivery_days            NUMERIC(10, 2),
    estimated_delivery_days  NUMERIC(10, 2),
    is_late                  BOOLEAN,
    has_date_inconsistency   BOOLEAN       NOT NULL,
    has_payment_mismatch     BOOLEAN       NOT NULL,
    row_hash                 CHAR(32)      NOT NULL,
    loaded_run_id            TEXT          NOT NULL,
    updated_at               TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_fact_orders_date ON fact_orders (purchase_date_key);
CREATE INDEX IF NOT EXISTS ix_fact_orders_customer ON fact_orders (customer_sk);

-- ------------------------------------------------------------------------------ auditoría

CREATE TABLE IF NOT EXISTS etl_load_log (
    run_id       TEXT        NOT NULL,
    table_name   TEXT        NOT NULL,
    rows_staged  INTEGER     NOT NULL,
    inserted     INTEGER     NOT NULL,
    updated      INTEGER     NOT NULL,
    closed       INTEGER     NOT NULL,   -- versiones SCD2 cerradas
    started_at   TIMESTAMPTZ NOT NULL,
    finished_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (run_id, table_name)
);

-- --------------------------------------------------------------------- carga incremental

-- Huella de cada pedido tal como se cargó por última vez. Cambia en la misma transacción
-- que los hechos, así que siempre describe lo que de verdad hay en el almacén.
CREATE TABLE IF NOT EXISTS etl_order_state (
    order_id      TEXT        PRIMARY KEY,
    fingerprint   CHAR(32)    NOT NULL,
    missing_since TIMESTAMPTZ,               -- desde cuándo no viene en el origen
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
