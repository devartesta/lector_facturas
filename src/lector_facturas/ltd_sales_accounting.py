"""Closed LTD sales and explicitly reviewed exchanges, calculated in SQL.

The mutable VAT imports remain source data. Published months come from their
saved detail; a reviewed exchange contributes only its unbooked balance to an
open month. A cash refund is settlement, not a second product return.
"""
from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from typing import Any

from psycopg.types.json import Jsonb

from lector_facturas.period_lock import _ensure_period_lock_store, _jsonable, assert_sales_period_open


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS finance.ltd_exchange_accounting (
    original_order_id text PRIMARY KEY,
    replacement_order_ids text[] NOT NULL,
    accounting_period text NOT NULL CHECK (accounting_period ~ '^[0-9]{4}(0[1-9]|1[0-2])$'),
    reason text NOT NULL CHECK (length(trim(reason)) > 0),
    reviewed_at timestamptz NOT NULL DEFAULT now(),
    CHECK (cardinality(replacement_order_ids) > 0),
    CHECK (NOT original_order_id = ANY(replacement_order_ids))
);

CREATE OR REPLACE FUNCTION finance.protect_closed_ltd_sales()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.company_code IN ('SL', 'LTD', 'INC') THEN
        RAISE EXCEPTION 'Published % sales period % is immutable', OLD.company_code, OLD.period_yyyymm;
    END IF;
    RETURN CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
END;
$$;
DROP TRIGGER IF EXISTS protect_closed_ltd_sales ON finance.sales_period_freezes;
CREATE TRIGGER protect_closed_ltd_sales
BEFORE UPDATE OR DELETE ON finance.sales_period_freezes
FOR EACH ROW EXECUTE FUNCTION finance.protect_closed_ltd_sales();

CREATE OR REPLACE VIEW finance.ltd_exchange_operations AS
WITH RECURSIVE
members AS (
    SELECT a.original_order_id, a.accounting_period, a.reason,
           1 + cardinality(a.replacement_order_ids) AS expected_members,
           id.order_id, j.raw_json,
           j.raw_json ->> 'name' AS order_name,
           (j.raw_json #>> '{subtotal_price_set,presentment_money,amount}')::numeric AS initial_gross,
           (j.raw_json #>> '{current_subtotal_price_set,presentment_money,amount}')::numeric AS gross,
           (j.raw_json #>> '{current_total_tax_set,presentment_money,amount}')::numeric AS tax,
           coalesce((SELECT sum((t->>'amount')::numeric)
                     FROM jsonb_array_elements(coalesce(j.raw_json->'refunds','[]'::jsonb)) r
                     CROSS JOIN LATERAL jsonb_array_elements(coalesce(r->'transactions','[]'::jsonb)) t
                     WHERE t->>'kind'='refund' AND t->>'status'='success' AND t->>'currency'='GBP'),0) AS cash_refunded
    FROM finance.ltd_exchange_accounting a
    CROSS JOIN LATERAL unnest(ARRAY[a.original_order_id] || a.replacement_order_ids) id(order_id)
    JOIN shopify.json_orders j ON j.order_id = id.order_id
),
balances AS (
    SELECT original_order_id, accounting_period, reason,
           array_agg(order_name ORDER BY order_id) AS order_names,
           sum(gross) AS gross, sum(tax) AS tax, sum(gross - tax) AS net,
           max(greatest(
               substring(coalesce(raw_json->>'processed_at', raw_json->>'created_at'), 1, 7),
               coalesce((SELECT max(substring(coalesce(r->>'processed_at', r->>'created_at'), 1, 7))
                         FROM jsonb_array_elements(coalesce(raw_json->'refunds', '[]'::jsonb)) r), '')
           )) AS last_event_month
    FROM members GROUP BY original_order_id, accounting_period, reason
    HAVING count(*) = max(expected_members)
       AND bool_and(gross IS NOT NULL AND tax IS NOT NULL
           AND raw_json #>> '{current_subtotal_price_set,presentment_money,currency_code}' = 'GBP'
           AND raw_json #>> '{current_total_tax_set,presentment_money,currency_code}' = 'GBP')
       AND sum(cash_refunded) <= greatest(
           max(initial_gross) FILTER (WHERE order_id=original_order_id) - sum(gross),0) + 0.01
),
booked AS (
    SELECT b.original_order_id,
           coalesce(sum(d.shown_gross_presentment), 0) AS gross,
           coalesce(sum(d.shown_tax_presentment), 0) AS tax,
           coalesce(sum(d.shown_net_presentment), 0) AS net
    FROM balances b
    LEFT JOIN finance.sales_period_freezes f ON f.company_code = 'LTD'
    LEFT JOIN LATERAL jsonb_to_recordset(f.detail_rows) AS d(
        order_name text, shown_gross_presentment numeric,
        shown_tax_presentment numeric, shown_net_presentment numeric
    ) ON d.order_name = ANY(b.order_names)
    GROUP BY b.original_order_id
),
periods AS (
    SELECT b.original_order_id,
           to_date(greatest(b.accounting_period, replace(b.last_event_month, '-', '')), 'YYYYMM') AS month
    FROM balances b
    UNION ALL
    SELECT p.original_order_id, (p.month + interval '1 month')::date
    FROM periods p
    WHERE EXISTS (SELECT 1 FROM finance.sales_period_freezes f
                  WHERE f.company_code = 'LTD' AND f.period_yyyymm = to_char(p.month, 'YYYYMM'))
)
SELECT b.original_order_id, b.order_names, b.reason,
       to_char(p.month, 'YYYYMM') AS accounting_period,
       b.gross, b.tax, b.net,
       k.gross AS booked_gross, k.tax AS booked_tax, k.net AS booked_net,
       b.gross - k.gross AS pending_gross,
       b.tax - k.tax AS pending_tax,
       b.net - k.net AS pending_net
FROM balances b JOIN booked k USING (original_order_id)
JOIN periods p USING (original_order_id)
WHERE NOT EXISTS (SELECT 1 FROM finance.sales_period_freezes f
                  WHERE f.company_code = 'LTD' AND f.period_yyyymm = to_char(p.month, 'YYYYMM'));

CREATE OR REPLACE VIEW finance.pyg_ltd_sales_detail AS
WITH operations AS MATERIALIZED (
    SELECT * FROM finance.ltd_exchange_operations
), managed_periods AS (
    SELECT period_yyyymm AS period FROM finance.sales_period_freezes WHERE company_code='LTD'
    UNION
    SELECT accounting_period FROM operations
    UNION
    SELECT replace(substring(coalesce(j.raw_json->>'processed_at',j.raw_json->>'created_at'),1,7),'-','')
    FROM finance.ltd_exchange_accounting a
    CROSS JOIN LATERAL unnest(ARRAY[a.original_order_id] || a.replacement_order_ids) id(order_id)
    JOIN shopify.json_orders j ON j.order_id=id.order_id
    UNION
    SELECT replace(substring(coalesce(r->>'processed_at',r->>'created_at'),1,7),'-','')
    FROM finance.ltd_exchange_accounting a
    CROSS JOIN LATERAL unnest(ARRAY[a.original_order_id] || a.replacement_order_ids) id(order_id)
    JOIN shopify.json_orders j ON j.order_id=id.order_id
    CROSS JOIN LATERAL jsonb_array_elements(coalesce(j.raw_json->'refunds','[]'::jsonb)) r
)
SELECT d.order_month_yyyymm, d.order_name,
       d.shown_gross_presentment AS gross, d.shown_tax_presentment AS tax,
       d.shown_net_presentment AS net, 'vat_import'::text AS source
FROM finance.informe_vat_gestorias_detalle d
WHERE d.shipping_country_code = 'GB' AND d.payment_currency = 'GBP'
  AND coalesce(d.is_hannun_tag, 0) = 0
  AND d.order_month_yyyymm IN (SELECT period FROM managed_periods)
  AND (coalesce(d.is_rever_tag, 0) = 0
       OR coalesce(d.payment_gateway_names, '[]'::jsonb) @> '["shopify_payments"]'::jsonb)
  AND NOT EXISTS (SELECT 1 FROM finance.sales_period_freezes f
                  WHERE f.company_code = 'LTD' AND f.period_yyyymm = d.order_month_yyyymm)
  AND NOT EXISTS (SELECT 1 FROM operations e
                  WHERE d.order_name = ANY(e.order_names))
UNION ALL
SELECT f.period_yyyymm, d.order_name,
       d.shown_gross_presentment, d.shown_tax_presentment, d.shown_net_presentment,
       'published_excel'::text
FROM finance.sales_period_freezes f
CROSS JOIN LATERAL jsonb_to_recordset(f.detail_rows) AS d(
    order_name text, shown_gross_presentment numeric,
    shown_tax_presentment numeric, shown_net_presentment numeric
)
WHERE f.company_code = 'LTD'
UNION ALL
SELECT e.accounting_period, j.raw_json->>'name',
       e.pending_gross, e.pending_tax, e.pending_net, 'exchange_regularization'::text
FROM operations e
JOIN shopify.json_orders j ON j.order_id = e.original_order_id
WHERE e.pending_gross <> 0 OR e.pending_tax <> 0 OR e.pending_net <> 0
UNION ALL
SELECT v.order_month_yyyymm, NULL::text, sum(v.gross), sum(v.tax), sum(v.net), 'legacy_aggregate'::text
FROM finance.ventas_pyg v
WHERE v.shipping_country_code='GB' AND v.payment_currency='GBP' AND coalesce(v.is_hannun_tag,0)=0
  AND v.order_month_yyyymm NOT IN (SELECT period FROM managed_periods)
GROUP BY v.order_month_yyyymm;

CREATE OR REPLACE VIEW finance.pyg_ltd_sales AS
SELECT order_month_yyyymm, 'GB'::text AS shipping_country_code,
       'GBP'::text AS payment_currency, sum(gross) AS gross, sum(tax) AS tax, sum(net) AS net,
       0::integer AS is_hannun_tag
FROM finance.pyg_ltd_sales_detail GROUP BY order_month_yyyymm;

CREATE OR REPLACE VIEW finance.ltd_exchange_candidates AS
SELECT o.order_id AS original_order_id, o.raw_json->>'name' AS original_order_name,
       c.order_id AS replacement_order_id, c.raw_json->>'name' AS replacement_order_name,
       c.raw_json->>'processed_at' AS exchange_created_at,
       'pending_review'::text AS status
FROM shopify.json_orders c
CROSS JOIN LATERAL jsonb_array_elements(coalesce(c.raw_json->'note_attributes','[]'::jsonb)) a
JOIN shopify.json_orders o ON o.order_id = a->>'value'
WHERE a->>'name'='OriginalShopifyOrderId'
  AND c.raw_json->>'presentment_currency'='GBP'
  AND c.raw_json #>> '{shipping_address,country_code}'='GB'
  AND NOT EXISTS (SELECT 1 FROM finance.ltd_exchange_accounting e
                  WHERE e.original_order_id=o.order_id AND c.order_id=ANY(e.replacement_order_ids));
"""


def install_ltd_sales_accounting(conn: Any) -> None:
    _ensure_period_lock_store(conn)
    conn.execute(SCHEMA_SQL)


def refresh_ltd_sales_period(conn: Any, period: str) -> None:
    """Publish one open month's existing payout-backed detail to every aggregate.

    This restores paid originals omitted after a REVER tag without changing
    refund tax or reviewing/booking the replacement's additional balance.
    """
    assert_sales_period_open(period)
    from lector_facturas.inc_sales_accounting import payout_backed_sales_detail_sql

    query = payout_backed_sales_detail_sql(period, "LTD")
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"ltd-accounting:{period}",))
    if conn.execute(
        "SELECT 1 FROM finance.sales_period_freezes WHERE company_code='LTD' AND period_yyyymm=%s",
        (period,),
    ).fetchone():
        raise ValueError(f"LTD sales period {period} is frozen")
    conn.execute(f"CREATE TEMP TABLE ltd_sales_refresh ON COMMIT DROP AS {query}")
    for table in (f"finance.informe_vat_gestorias_detalle_{period}", "finance.informe_vat_gestorias_detalle"):
        conn.execute(
            f"DELETE FROM {table} WHERE order_month_yyyymm=%s AND shipping_country_code='GB' "
            "AND payment_currency='GBP' AND COALESCE(is_hannun_tag,0)=0", (period,),
        )
        conn.execute(f"INSERT INTO {table} SELECT * FROM ltd_sales_refresh")
    conn.execute(
        "DELETE FROM finance.ventas_pyg WHERE order_month_yyyymm=%s AND shipping_country_code='GB' "
        "AND payment_currency='GBP' AND COALESCE(is_hannun_tag,0)=0", (period,),
    )
    conn.execute(
        "INSERT INTO finance.ventas_pyg (order_month_yyyymm,shipping_country_code,payment_currency,"
        "is_rever_tag,is_hannun_tag,is_mirakl_tag,tax,gross,net) "
        "SELECT order_month_yyyymm,shipping_country_code,payment_currency,is_rever_tag,is_hannun_tag,"
        "is_mirakl_tag,SUM(shown_tax_presentment),SUM(shown_gross_presentment),SUM(shown_net_presentment) "
        "FROM ltd_sales_refresh GROUP BY 1,2,3,4,5,6"
    )
    summary = f"finance.informe_vat_gestorias_resumen_{period}"
    conn.execute(
        f"DELETE FROM {summary} WHERE order_month_yyyymm=%s AND country='GB' "
        "AND payment_currency='GBP' AND COALESCE(is_hannun_tag,0)=0", (period,),
    )
    conn.execute(
        f"INSERT INTO {summary} (order_month_yyyymm,country,shipping_state_code,is_hannun_tag,"
        "payment_method,tax_rate_teorical,tax_rate_shopify,tax_rate_calculated,payment_currency,"
        "num_orders,imp_sales_tax,imp_sales_gross,imp_sales_net) "
        "SELECT order_month_yyyymm,shipping_country_code,shipping_state_code,is_hannun_tag,"
        "payment_gateway_names,standard_rate,tax_rate,"
        "CASE WHEN SUM(shown_net_presentment)=0 THEN 0 "
        "ELSE ROUND(SUM(shown_tax_presentment)/SUM(shown_net_presentment),2) END,"
        "payment_currency,COUNT(*),SUM(shown_tax_presentment),SUM(shown_gross_presentment),"
        "SUM(shown_net_presentment) FROM ltd_sales_refresh GROUP BY 1,2,3,4,5,6,7,9"
    )
    conn.execute("DROP TABLE pg_temp.ltd_sales_refresh")


def collect_ltd_accounting_detail(conn: Any, *, period: str) -> list[dict[str, Any]] | None:
    """Give the sales export the same managed-month rows used by the PYG."""
    exists = conn.execute("SELECT to_regclass('finance.pyg_ltd_sales_detail') AS name").fetchone()
    if not exists or not exists["name"]:
        return None
    invalid = conn.execute(
        """SELECT a.original_order_id FROM finance.ltd_exchange_accounting a
           LEFT JOIN finance.ltd_exchange_operations e USING (original_order_id)
           WHERE e.original_order_id IS NULL"""
    ).fetchall()
    if invalid:
        raise RuntimeError(f"Reviewed LTD exchanges need reconciliation of Shopify balances/refunds: {invalid}")
    rows = conn.execute(
        """WITH operations AS MATERIALIZED (
               SELECT * FROM finance.ltd_exchange_operations WHERE accounting_period=%s
           )
           SELECT s.order_month_yyyymm,s.order_name,s.source AS _accounting_source,
                  d.order_date,'GB'::text AS shipping_country_code,d.shipping_state_code,
                  d.payment_gateway_names,
                  CASE WHEN s.source='exchange_regularization' THEN 1 ELSE coalesce(d.is_rever_tag,0) END AS is_rever_tag,
                  0 AS is_hannun_tag,coalesce(d.is_mirakl_tag,0) AS is_mirakl_tag,
                  coalesce(d.standard_rate,(j.raw_json #>> '{tax_lines,0,rate}')::numeric,0) AS standard_rate,
                  coalesce(d.tax_rate,(j.raw_json #>> '{tax_lines,0,rate}')::numeric,0) AS tax_rate,
                  'GBP'::text AS payment_currency,s.gross AS shown_gross_presentment,
                  s.tax AS shown_tax_presentment,s.net AS shown_net_presentment,
                  s.gross-s.tax-s.net AS descuadre,d.tags,
                  e.order_names AS _exchange_names,e.reason AS _exchange_reason
           FROM finance.pyg_ltd_sales_detail s
           LEFT JOIN finance.informe_vat_gestorias_detalle d
             ON s.source='vat_import' AND d.order_month_yyyymm=s.order_month_yyyymm AND d.order_name=s.order_name
           LEFT JOIN operations e
             ON s.source='exchange_regularization' AND s.order_name=ANY(e.order_names)
           LEFT JOIN shopify.json_orders j ON j.order_id=e.original_order_id
           WHERE s.order_month_yyyymm=%s
           ORDER BY d.order_date,s.order_name""", (period, period),
    ).fetchall()
    if any(row["_accounting_source"] == "legacy_aggregate" for row in rows):
        return None
    result = [dict(row) for row in rows]
    for row in result:
        if row["_accounting_source"] == "exchange_regularization":
            row["order_date"] = f"{period[4:]}/{period[:4]}"
            row["payment_gateway_names"] = []
            row["_accounting_note"] = (
                "Regularizacion exchange: " + " / ".join(row["_exchange_names"])
                + ". " + row["_exchange_reason"]
                + ". Saldo neto pendiente de contabilizar; no representa un cobro nuevo."
            )
    return result


def save_published_ltd_period(
    conn: Any, *, period: str, detail_rows: list[dict[str, Any]], source: str
) -> str:
    """Append the validated published detail; never replace a closed month."""
    if len(period) != 6 or not period.isdigit() or not 1 <= int(period[4:]) <= 12:
        raise ValueError("period must be YYYYMM")
    if not detail_rows or not source.strip():
        raise ValueError("Published detail and its source are required")
    fields = (
        "order_month_yyyymm", "order_date", "order_name", "shipping_country_code",
        "shipping_state_code", "payment_gateway_names", "is_rever_tag", "is_hannun_tag",
        "is_mirakl_tag", "standard_rate", "payment_currency", "tax_rate",
        "shown_tax_presentment", "shown_gross_presentment", "shown_net_presentment", "tags", "descuadre",
    )
    rows = [_jsonable({key: row.get(key) for key in fields}) for row in detail_rows]
    rows.sort(key=lambda row: str(row["order_name"]))
    if len({row["order_name"] for row in rows}) != len(rows):
        raise ValueError("Published detail contains duplicate order names")
    if any(row["order_month_yyyymm"] != period or row["payment_currency"] != "GBP"
           or row["shipping_country_code"] != "GB" for row in rows):
        raise ValueError("Published LTD detail must match the period and GB/GBP scope")
    canonical = json.dumps(rows, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    existing = conn.execute(
        "SELECT source_hash FROM finance.sales_period_freezes WHERE company_code='LTD' AND period_yyyymm=%s",
        (period,),
    ).fetchone()
    if existing:
        if existing["source_hash"] != digest:
            raise ValueError("Published LTD period already exists with different detail")
        return digest
    totals = {"orders": len(rows), "source": source, "currency": "GBP"}
    for field, label in (("shown_gross_presentment", "gross_gbp"),
                         ("shown_tax_presentment", "tax_gbp"), ("shown_net_presentment", "net_gbp")):
        totals[label] = str(sum((Decimal(str(row[field])) for row in rows), Decimal(0)))
    conn.execute(
        """INSERT INTO finance.sales_period_freezes
           (company_code,period_yyyymm,frozen_by,source_hash,detail_rows,totals)
           VALUES ('LTD',%s,'published_accounting_excel',%s,%s,%s)""",
        (period, digest, Jsonb(rows), Jsonb(totals)),
    )
    return digest


def register_ltd_exchange(conn: Any, *, original_name: str, period: str, reason: str) -> dict[str, Any]:
    """Review a linked exchange once; amounts always come from Shopify JSON."""
    original = conn.execute(
        "SELECT order_id,raw_json FROM shopify.json_orders WHERE raw_json->>'name'=%s", (original_name,)
    ).fetchone()
    if not original:
        raise ValueError(f"Unknown original order {original_name}")
    children = conn.execute(
        """SELECT order_id,raw_json FROM shopify.json_orders
           WHERE raw_json->'note_attributes' @> %s::jsonb ORDER BY order_id""",
        (Jsonb([{"name": "OriginalShopifyOrderId", "value": original["order_id"]}]),),
    ).fetchall()
    if not children:
        raise ValueError("No replacement linked by OriginalShopifyOrderId")
    for order in [original, *children]:
        raw = order["raw_json"]
        gross = (raw.get("current_subtotal_price_set") or {}).get("presentment_money") or {}
        tax = (raw.get("current_total_tax_set") or {}).get("presentment_money") or {}
        if gross.get("currency_code") != "GBP" or tax.get("currency_code") != "GBP":
            raise ValueError("Exchange is missing GBP product/VAT balances")
        if (raw.get("shipping_address") or {}).get("country_code") != "GB":
            raise ValueError("Exchange is outside the LTD GB scope")
        if not raw.get("taxes_included"):
            raise ValueError("Exchange with tax-exclusive product prices needs review")
    children_ids = [row["order_id"] for row in children]
    existing = conn.execute(
        "SELECT replacement_order_ids,accounting_period,reason FROM finance.ltd_exchange_accounting WHERE original_order_id=%s",
        (original["order_id"],),
    ).fetchone()
    if existing:
        if existing["replacement_order_ids"] != children_ids or existing["accounting_period"] != period:
            raise ValueError("Exchange already reviewed with a different scope or period")
    else:
        conn.execute(
            """INSERT INTO finance.ltd_exchange_accounting
               (original_order_id,replacement_order_ids,accounting_period,reason) VALUES (%s,%s,%s,%s)""",
            (original["order_id"], children_ids, period, reason),
        )
    result = conn.execute(
        "SELECT * FROM finance.ltd_exchange_operations WHERE original_order_id=%s", (original["order_id"],)
    ).fetchone()
    return dict(result)
