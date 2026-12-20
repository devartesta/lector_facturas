-- Run inside a single transaction. SL only, PyG net timing, NOT an order or VAT entry.
-- Adrià 2026-12-20: preserve the published November PyG; book the gap in December.
SELECT pg_advisory_xact_lock(hashtext('sl-pyg-carry:202611'));
LOCK TABLE finance.sales_period_freezes IN SHARE MODE;

CREATE TABLE IF NOT EXISTS finance.sl_pyg_sales_carryovers (
    source_period text NOT NULL,
    booking_period text NOT NULL,
    order_name text NOT NULL,
    shipping_country_code text NOT NULL,
    source_hash text NOT NULL,
    published_net_eur numeric(14,2) NOT NULL,
    frozen_net_eur numeric(14,2) NOT NULL,
    net_eur numeric(14,2) GENERATED ALWAYS AS (frozen_net_eur - published_net_eur) STORED,
    reason text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY (source_period, order_name),
    CHECK (booking_period > source_period)
);

DO $$
BEGIN
    IF clock_timestamp() AT TIME ZONE 'Europe/Madrid' NOT BETWEEN
        timestamp '2026-12-01' AND timestamp '2027-01-01 23:59:59.999999'
        OR EXISTS (SELECT FROM finance.sales_period_freezes WHERE period_yyyymm='202612')
    THEN RAISE EXCEPTION 'December is not open'; END IF;
END $$;

-- Only the 13 audited differences, including the zero-net exchange for completeness.
CREATE TEMP TABLE approved_sl_carry ON COMMIT DROP AS
SELECT '202611'::text AS source_period, '202612'::text AS booking_period,
       r->>'order_name' AS order_name, r->>'shipping_country_code' AS shipping_country_code,
       f.source_hash, coalesce(d.shown_net_presentment,0) AS published_net_eur,
       (r->>'shown_net_presentment')::numeric AS frozen_net_eur,
       CASE WHEN d.order_name IS NULL THEN 'REVER omitted from November PyG'
            ELSE 'November PyG included refund; refund already carried in December' END AS reason
FROM finance.sales_period_freezes f
CROSS JOIN LATERAL jsonb_array_elements(f.detail_rows) r
LEFT JOIN finance.informe_vat_gestorias_detalle_202611 d ON d.order_name=r->>'order_name'
WHERE f.company_code='SL' AND f.period_yyyymm='202611'
  AND f.source_hash='fca8dfa469911d6b317f79f12fec55fb00527fe29759bfb3d42227631a22db1f'
  AND ((r->>'order_name' IN ('AS-125956','AS-127801','AS-126107','AS-127655',
        'AS-126182','AS-126742','AS-127789','AS-127786','AS-127072','AS-123902',
        'AS-123685','AS-130528') AND d.order_name IS NULL)
    OR (r->>'order_name'='AS-129100' AND d.shown_net_presentment=26.95));

INSERT INTO finance.sl_pyg_sales_carryovers
    (source_period,booking_period,order_name,shipping_country_code,source_hash,
     published_net_eur,frozen_net_eur,reason)
SELECT * FROM approved_sl_carry ON CONFLICT (source_period,order_name) DO NOTHING;

DO $$
BEGIN
    IF (SELECT count(*) FROM approved_sl_carry) <> 13
       OR (SELECT count(*) FROM finance.sl_pyg_sales_carryovers WHERE source_period='202611') <> 13
       OR EXISTS (SELECT * FROM approved_sl_carry EXCEPT
                  SELECT source_period,booking_period,order_name,shipping_country_code,source_hash,
                         published_net_eur,frozen_net_eur,reason FROM finance.sl_pyg_sales_carryovers)
       OR (SELECT jsonb_object_agg(shipping_country_code, amount) FROM (
               SELECT shipping_country_code, sum(net_eur) AS amount
               FROM finance.sl_pyg_sales_carryovers WHERE source_period='202611' GROUP BY 1
           ) totals) IS DISTINCT FROM '{"DE":207.35,"ES":454.58,"FR":23.55,"NL":15.36}'::jsonb
    THEN RAISE EXCEPTION 'Carryover does not match approved orders and countries'; END IF;
END $$;
DROP TABLE pg_temp.approved_sl_carry;
