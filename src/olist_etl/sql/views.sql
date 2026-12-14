-- Vistas de analítica: una sola definición de cada métrica para el dashboard, el notebook
-- o cualquier herramienta de BI. Se crean o actualizan en cada carga.
--
-- Venta: ítems de pedidos que no se cancelaron ni quedaron sin stock (unavailable).
-- gmv:   suma del precio de esos ítems, sin flete.
-- Las vistas con mes y estado solo traen cantidades sumables; los promedios y porcentajes se
-- calculan después de sumar, para que sean correctos con cualquier filtro.

SET search_path TO olist_dw;

-- Un pedido por fila, con la ubicación del cliente en el momento de la compra.
CREATE OR REPLACE VIEW v_orders AS
SELECT
    f.order_id,
    c.customer_unique_id,
    f.order_purchase_timestamp,
    date_trunc('month', f.order_purchase_timestamp)::date AS month,
    c.customer_state                                      AS state,
    CASE
        WHEN c.customer_state IN ('AC', 'AM', 'AP', 'PA', 'RO', 'RR', 'TO') THEN 'Norte'
        WHEN c.customer_state IN ('AL', 'BA', 'CE', 'MA', 'PB', 'PE', 'PI', 'RN', 'SE')
            THEN 'Nordeste'
        WHEN c.customer_state IN ('DF', 'GO', 'MS', 'MT') THEN 'Centro-Oeste'
        WHEN c.customer_state IN ('ES', 'MG', 'RJ', 'SP') THEN 'Sudeste'
        WHEN c.customer_state IN ('PR', 'RS', 'SC') THEN 'Sur'
    END                                                   AS region,
    f.order_status,
    f.items_count > 0 AND f.order_status NOT IN ('canceled', 'unavailable') AS is_sale,
    coalesce(f.items_value, 0)                            AS gmv,
    coalesce(f.freight_value, 0)                          AS freight,
    f.review_score,
    f.delivery_days,
    f.is_late
FROM fact_orders f
JOIN dim_customer c USING (customer_sk);

CREATE OR REPLACE VIEW v_sales AS
SELECT month, state, region, count(*) AS orders, sum(gmv) AS gmv, sum(freight) AS freight
FROM v_orders
WHERE is_sale
GROUP BY month, state, region;

CREATE OR REPLACE VIEW v_category_sales AS
SELECT
    o.month,
    o.state,
    o.region,
    p.product_category_name_english AS category,
    count(*)                        AS items,
    sum(i.price)                    AS gmv
FROM fact_order_items i
JOIN v_orders o USING (order_id)
JOIN dim_product p USING (product_sk)
WHERE o.is_sale
GROUP BY o.month, o.state, o.region, p.product_category_name_english;

-- Cumplimiento de entregas, por mes de compra. Solo pedidos entregados con fecha conocida.
CREATE OR REPLACE VIEW v_deliveries AS
SELECT
    month,
    state,
    region,
    is_late,
    review_score,                                -- nulo si el cliente no dejó reseña
    count(*)           AS orders,
    sum(delivery_days) AS delivery_days_total
FROM v_orders
WHERE order_status = 'delivered' AND is_late IS NOT NULL
GROUP BY month, state, region, is_late, review_score;

-- Cohortes: de las personas que compraron por primera vez en un mes, cuántas volvieron a
-- comprar N meses después. El mes 0 es el de la primera compra. Los meses en que no volvió
-- nadie aparecen con 0.
CREATE OR REPLACE VIEW v_cohorts AS
WITH purchases AS (
    SELECT DISTINCT customer_unique_id, month FROM v_orders WHERE is_sale
), firsts AS (
    SELECT customer_unique_id, min(month) AS cohort FROM purchases GROUP BY 1
), sizes AS (
    SELECT cohort, count(*) AS cohort_size FROM firsts GROUP BY 1
), activity AS (
    SELECT f.cohort, p.month, count(*) AS customers
    FROM purchases p
    JOIN firsts f USING (customer_unique_id)
    GROUP BY 1, 2
)
SELECT
    s.cohort,
    m.month::date                                                  AS activity_month,
    ((extract(year FROM m.month) - extract(year FROM s.cohort)) * 12
        + extract(month FROM m.month) - extract(month FROM s.cohort))::int AS month_number,
    s.cohort_size,
    coalesce(a.customers, 0)                                       AS customers,
    round(100.0 * coalesce(a.customers, 0) / s.cohort_size, 2)     AS retention_pct
FROM sizes s
CROSS JOIN LATERAL generate_series(
    s.cohort::timestamp, (SELECT max(month) FROM purchases)::timestamp, interval '1 month'
) AS m (month)
LEFT JOIN activity a ON a.cohort = s.cohort AND a.month = m.month::date;

-- RFM: recencia, frecuencia y monto de cada cliente.
--   recency_days se mide contra la última venta del dataset, no contra la fecha de hoy.
--   r_score y m_score van de 1 a 5 por quintiles (5 = más reciente o más gasto); los empates
--   reciben la misma nota. La frecuencia no usa quintiles porque casi todos compraron una vez.
CREATE OR REPLACE VIEW v_rfm AS
WITH base AS (
    SELECT
        customer_unique_id,
        max(order_purchase_timestamp) AS last_purchase_at,
        count(*)                      AS frequency,
        sum(gmv)                      AS monetary
    FROM v_orders
    WHERE is_sale
    GROUP BY customer_unique_id
), scored AS (
    SELECT
        *,
        max(last_purchase_at) OVER ()::date - last_purchase_at::date           AS recency_days,
        ceil(5 * cume_dist() OVER (ORDER BY last_purchase_at::date))::int      AS r_score,
        ceil(5 * cume_dist() OVER (ORDER BY monetary))::int                    AS m_score
    FROM base
)
SELECT
    customer_unique_id,
    last_purchase_at,
    recency_days,
    frequency,
    monetary,
    r_score,
    m_score,
    CASE
        WHEN frequency >= 2 AND r_score >= 4 THEN 'Recurrentes activos'
        WHEN frequency >= 2                  THEN 'Recurrentes por recuperar'
        WHEN r_score >= 4 AND m_score >= 4   THEN 'Recientes de alto valor'
        WHEN r_score >= 4                    THEN 'Recientes'
        WHEN m_score >= 4                    THEN 'Alto valor inactivos'
        ELSE 'Inactivos'
    END AS segment
FROM scored;
