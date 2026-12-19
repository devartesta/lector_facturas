"""Read-only SL dispatch metadata. Never use logistics to determine sales or VAT."""
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP


# Matrixfy exports include manual re-routes not present in the scheduled sender.
# Use an export date from the filename when available, not its later import date.
DISPATCH_SQL = """
WITH orders AS MATERIALIZED (
    SELECT o.pedido_id AS name, o.order_id, j.raw_json AS doc
    FROM shopify.orders o JOIN shopify.json_orders j USING (order_id)
    WHERE o.pedido_id = ANY(%s)
), routes AS (
    SELECT order_name AS name, upper(trim(line_sku)) AS sku,
           CASE WHEN destination_folder='canarias' THEN 'Apphoto Canarias'
                WHEN factory_id='dct' THEN 'DCT' ELSE initcap(factory_id) END AS factory,
           created_at AT TIME ZONE 'Europe/Madrid' AS sent, 1 AS priority
    FROM supply.matrixfy_sender JOIN orders ON order_name=orders.name
    WHERE run_mode='production' AND process='sender' AND delivery_status='validated_source'
    UNION ALL
    SELECT d.name, upper(trim(d.line_sku)),
           CASE csv_factory_name WHEN 'orders' THEN 'Apphoto' WHEN 'dct_ok' THEN 'DCT'
                WHEN 'pressing' THEN 'Pressing' WHEN 'canarias' THEN 'Apphoto Canarias'
                WHEN 'jondo_ok' THEN 'Jondo' WHEN 'proco_ok' THEN 'Proco' WHEN 'tginc' THEN 'TG Inc' END,
           coalesce(to_timestamp(substring(csv_origin_filename FROM '_(20[0-9]{6}_[0-9]{4})[.]'),
                                 'YYYYMMDD_HH24MI')::timestamp, csv_consult_date), 0
    FROM supply.matrixfy_detail d JOIN orders USING (name)
    WHERE csv_factory_name IN ('orders','dct_ok','pressing','canarias','jondo_ok','proco_ok','tginc')
      AND line_type='Line Item'
), latest AS (
    SELECT DISTINCT ON (name,sku) name,sku,factory FROM routes
    WHERE nullif(sku,'') IS NOT NULL AND factory IS NOT NULL
    ORDER BY name,sku,sent DESC NULLS LAST,priority DESC,factory
), items AS (
    SELECT name,upper(trim(i->>'sku')) AS sku,
           sum((i->>'price')::numeric * (i->>'quantity')::int -
               coalesce((SELECT sum((a->>'amount')::numeric)
                         FROM jsonb_array_elements(i->'discount_allocations') a),0)) AS amount
    FROM orders CROSS JOIN LATERAL jsonb_array_elements(doc->'line_items') i
    WHERE coalesce((i->>'requires_shipping')::boolean,true)
    GROUP BY 1,2
), weights AS (
    SELECT name,coalesce(factory,'Sin asignar') AS label, sum(amount) AS weight
    FROM items LEFT JOIN latest USING (name,sku) GROUP BY 1,2
), factories AS (
    SELECT name, jsonb_object_agg(label,coalesce(weight,0)::text ORDER BY label) AS weights
    FROM weights GROUP BY name
), packages AS (
    SELECT o.name, f->>'id' AS fid, jsonb_array_length(f->'tracking_numbers') AS expected,
           count(DISTINCT t.lookup_code) AS tracked,
           bool_and(coalesce(l.status_category IN ('delivered','picked_up')
             AND coalesce(l.delivered_at,l.delivered_status_at) IS NOT NULL
             AND l.returned_at IS NULL AND NOT EXISTS (
                 SELECT FROM gls_tracking.tracking_events e
                 WHERE e.target_id=t.id AND e.status_category IN ('returned','returning')
             ),false)) AS complete,
           max(coalesce(l.delivered_at,l.delivered_status_at)) AS last_delivery
    FROM orders o CROSS JOIN LATERAL jsonb_array_elements(o.doc->'fulfillments') f
    LEFT JOIN gls_tracking.tracking_targets t ON t.shopify_order_id='gid://shopify/Order/'||o.order_id
        AND t.shopify_fulfillment_id='gid://shopify/Fulfillment/'||(f->>'id')
        AND t.is_active AND t.carrier IN ('GLS','UPS')
        AND (t.carrier='GLS' OR (f->'tracking_numbers') ? t.lookup_code)
    LEFT JOIN gls_tracking.tracking_latest l ON l.target_id=t.id
    WHERE f->>'status'='success' AND o.doc->>'fulfillment_status'='fulfilled'
    GROUP BY 1,2,3
), delivered AS (
    SELECT name, (max(last_delivery) AT TIME ZONE 'Europe/Madrid')::date AS delivered_on
    FROM packages GROUP BY name
    HAVING bool_and(coalesce(complete AND expected>0 AND tracked=expected,false))
)
SELECT name, weights, delivered_on,
       (nullif(doc->>'cancelled_at','')::timestamptz AT TIME ZONE 'Europe/Madrid')::date AS cancelled_on
FROM orders LEFT JOIN factories USING(name) LEFT JOIN delivered USING(name)
"""


def enrich_dispatch(conn, rows):
    if not rows:
        return
    info = {r["name"]: r for r in conn.execute(DISPATCH_SQL, ([r["order_name"] for r in rows],))}
    for row in rows:
        data = info.get(row["order_name"], {})
        weights = data.get("weights") or {}
        row["factory"] = " + ".join(sorted(weights)) if set(weights) - {"Sin asignar"} else None
        row["factory_weights"] = weights if len(weights) > 1 else {}
        for key in ("delivered_on", "cancelled_on"):
            row[key] = data[key].isoformat() if data.get(key) else None


def allocations(row):
    """Allocate in cents. Leave the residual on the largest share, never change the order."""
    totals = [Decimal(str(row[f"shown_{key}_presentment"])) for key in ("gross","tax","net")]
    weights = {k: Decimal(str(v or 0)) for k,v in row.get("factory_weights", {}).items()}
    total = sum(weights.values())
    if not weights or total <= 0 or min(weights.values()) < 0:
        yield row.get("factory") or "Sin asignar", *totals
        return
    remaining = totals.copy()
    parts = sorted(weights.items(), key=lambda item: (item[1], item[0]))
    for factory, weight in parts[:-1]:
        gross, tax = [(n * weight / total).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
                      for n in totals[:2]]
        amounts = [gross, tax, gross-tax]
        yield factory, *amounts
        remaining = [v-a for v,a in zip(remaining,amounts)]
    yield parts[-1][0], *remaining


def factory_totals(rows):
    groups = defaultdict(lambda: [0, Decimal(0), Decimal(0), Decimal(0)])
    for row in rows:
        for factory, gross, tax, net in allocations(row):
            key = (factory, row.get("shipping_country_code") or "XX", Decimal(str(row.get("tax_rate") or 0)))
            for index, value in enumerate((1,gross,tax,net)):
                groups[key][index] += value
    return sorted(groups.items())
