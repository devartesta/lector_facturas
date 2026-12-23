"""Read-only dispatch metadata. Never use logistics to determine sales or VAT."""
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP


# Matrixfy exports include manual re-routes not present in the scheduled sender.
# Use an export date from the filename when available, not its later import date.
_ORDERS = """
WITH orders AS MATERIALIZED (
    SELECT o.pedido_id AS name, o.order_id, j.raw_json AS doc
    FROM shopify.orders o JOIN shopify.json_orders j USING (order_id)
    WHERE o.pedido_id = ANY(%s)
), routes AS (
"""
_LEGACY_ROUTES = """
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
                WHEN 'jondo_ok' THEN 'Pressing' WHEN 'proco_ok' THEN 'Proco' WHEN 'tginc' THEN 'TG Inc' END,
           coalesce(to_timestamp(substring(csv_origin_filename FROM '_(20[0-9]{6}_[0-9]{4})[.]'),
                                 'YYYYMMDD_HH24MI')::timestamp, csv_consult_date), 0
    FROM supply.matrixfy_detail d JOIN orders USING (name)
    WHERE csv_factory_name IN ('orders','dct_ok','pressing','canarias','jondo_ok','proco_ok','tginc')
      AND line_type='Line Item'
"""
_WEIGHTS = """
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
)
"""
DISPATCH_SQL = _ORDERS + _LEGACY_ROUTES + _WEIGHTS + """
, packages AS (
    SELECT o.name, coalesce(l.delivered_at,l.delivered_status_at) AS delivered_at
    FROM orders o CROSS JOIN LATERAL jsonb_array_elements(o.doc->'fulfillments') f
    JOIN gls_tracking.tracking_targets t ON t.shopify_order_id='gid://shopify/Order/'||o.order_id
        AND t.shopify_fulfillment_id='gid://shopify/Fulfillment/'||(f->>'id')
        AND t.is_active AND t.carrier IN ('GLS','UPS')
        AND (t.carrier='GLS' OR (f->'tracking_numbers') ? t.lookup_code)
    JOIN gls_tracking.tracking_latest l ON l.target_id=t.id
    WHERE f->>'status'='success' AND o.doc->>'cancelled_at' IS NULL
      AND jsonb_array_length(f->'tracking_numbers')>0
      AND l.status_category IN ('delivered','picked_up') AND l.returned_at IS NULL
      AND coalesce(l.delivered_at,l.delivered_status_at)
          BETWEEN (o.doc->>'created_at')::timestamptz AND now()
      AND NOT EXISTS (SELECT FROM gls_tracking.tracking_events e
                      WHERE e.target_id=t.id AND e.status_category IN ('returned','returning'))
), delivered AS (
    SELECT name, (min(delivered_at) AT TIME ZONE 'Europe/Madrid')::date AS delivered_on
    FROM packages GROUP BY name
)
SELECT name, weights, delivered_on,
       (nullif(doc->>'cancelled_at','')::timestamptz AT TIME ZONE 'Europe/Madrid')::date AS cancelled_on
FROM orders LEFT JOIN factories USING(name) LEFT JOIN delivered USING(name)
"""


LIVE_DISPATCH_SQL = """
WITH items AS MATERIALIZED (
    SELECT order_id,order_name,item_id,item,
           CASE WHEN factory_folder='jondo_ok' AND factory='Jondo' THEN 'Pressing' ELSE factory END AS factory
    FROM sales.live_order_items
    WHERE order_name=ANY(%(names)s) AND factory_status<>'not_applicable'
), parts AS (
    SELECT i.order_id,coalesce(i.factory,'Sin asignar') label,
           sum((i.item->>'price')::numeric * (i.item->>'quantity')::int -
               coalesce((SELECT sum((a->>'amount')::numeric)
                         FROM jsonb_array_elements(coalesce(i.item->'discount_allocations',
                              old.line->'discount_allocations')) a),0)) AS weight
    FROM items i LEFT JOIN shopify.json_orders j ON j.order_id=i.order_id
    LEFT JOIN LATERAL (
        SELECT line FROM jsonb_array_elements(j.raw_json->'line_items') line
        WHERE line->>'id'=i.item_id LIMIT 1
    ) old ON true GROUP BY 1,2
), factories AS (
    SELECT order_id,jsonb_object_agg(label,coalesce(weight,0)::text) weights
    FROM parts GROUP BY order_id
)
SELECT o.order_name AS name,f.weights,d.delivered_on,
       (nullif(o.doc->>'cancelled_at','')::timestamptz AT TIME ZONE 'Europe/Madrid')::date cancelled_on
FROM sales.live_orders o LEFT JOIN factories f USING(order_id)
LEFT JOIN sales.live_order_deliveries d USING(order_id)
WHERE o.order_name=ANY(%(names)s)
"""


def enrich_dispatch(conn, rows, *, live=False):
    if not rows:
        return
    names = [r["order_name"] for r in rows]
    info = {r["name"]: r for r in conn.execute(DISPATCH_SQL, (names,))}
    if live:
        for current in conn.execute(LIVE_DISPATCH_SQL, {"names":names}):
            previous = info.get(current["name"], {})
            dates = [d for d in (current["delivered_on"],previous.get("delivered_on")) if d]
            cancelled = current["cancelled_on"] or previous.get("cancelled_on")
            info[current["name"]] = dict(weights=current["weights"] or previous.get("weights"),
                                         cancelled_on=cancelled,
                                         delivered_on=min(dates) if dates and not cancelled else None)
    for row in rows:
        data = info.get(row["order_name"], {})
        weights = data.get("weights") or {}
        row["factory"] = " + ".join(sorted(weights)) if set(weights) - {"Sin asignar"} else None
        row["factory_weights"] = weights if len(weights) > 1 else {}
        for key in ("delivered_on", "cancelled_on"):
            row[key] = data[key].isoformat() if data.get(key) else None


_REGIONAL_DISPATCH = _ORDERS + """
    SELECT order_name AS name, sku_key AS sku,
           CASE WHEN factory='Jondo' AND (factory_folder='jondo_us' OR factory_file ~* '(^|_)US(_|[.])') THEN 'Jondo US'
                WHEN factory='Jondo' AND (factory_folder='jondo_uk' OR factory_file ~* '(^|_)UK(_|[.])') THEN 'Jondo UK'
                ELSE factory END AS factory,
           factory_at AS sent,
           CASE factory_source WHEN 'sender' THEN 2 WHEN 'matrixfy_reference' THEN 0 ELSE 1 END AS priority
    FROM sales.live_factory_routes JOIN orders ON order_name=orders.name
    WHERE factory_at < %s
""" + _WEIGHTS + """
SELECT name, weights, (nullif(doc->>'cancelled_at','')::timestamptz AT TIME ZONE 'Europe/Madrid')::date cancelled_on
FROM orders LEFT JOIN factories USING(name)
"""


def enrich_closed_dispatch(conn, rows, company, deadline):
    """Capture logistics once, at freeze time. Date-only delivery is specific to SL."""
    if company == "SL":
        enrich_dispatch(conn, rows, live=True)
    else:
        names = [r["order_name"] for r in rows]
        info = {r["name"]: r for r in conn.execute(_REGIONAL_DISPATCH, (names, deadline))}
        for row in rows:
            data = info.get(row["order_name"], {})
            weights = data.get("weights") or {}
            row["factory"] = " + ".join(sorted(weights)) if set(weights) - {"Sin asignar"} else None
            row["factory_weights"] = weights if len(weights) > 1 else {}
            cancelled = data.get("cancelled_on")
            row["cancelled_on"] = cancelled.isoformat() if cancelled else None
    for row in rows:
        for field in ("cancelled_on", "delivered_on"):
            if row.get(field) and row[field] >= deadline.date().isoformat():
                row[field] = None


def allocations(row):
    """Allocate in cents. Leave the residual on the largest share, never change the order."""
    totals = [Decimal(str(row[f"shown_{key}_presentment"])) for key in ("gross","tax","net")]
    if row.get("factory_allocations"):
        # A recovered publication already contains the exact rounded line amounts.
        parts = [(factory, *map(Decimal, values)) for factory, *values in row["factory_allocations"]]
        if [sum(column) for column in list(zip(*parts))[1:]] != totals:
            raise ValueError(f"Invalid published allocation: {row['order_name']}")
        yield from parts
        return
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
