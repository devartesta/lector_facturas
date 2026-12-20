"""Canonical INC order detail; REVER sales require a real payout movement."""
from typing import Any
from decimal import Decimal
import re
from lector_facturas.period_lock import assert_sales_period_open, frozen_periods, get_period_freeze, lock_unfrozen_sales_tables


def exchange_families(orders: list[dict]) -> list[set[str]]:
    links: dict[str, set[str]] = {}
    for order in orders:
        name = order["order_name"]
        note = order.get("note") or ""
        peers = re.findall(r"(?:New exchange order:|exchange from order)\s*(AS-\d+)", note, re.I)
        for peer in peers:
            links.setdefault(name, set()).add(peer)
            links.setdefault(peer, set()).add(name)
    families = []
    while links:
        pending = [next(iter(links))]
        family: set[str] = set()
        while pending:
            name = pending.pop()
            if name in family:
                continue
            family.add(name)
            pending.extend(links.pop(name, set()) - family)
        families.append(family)
    return families


def group_exchange_entries(entries: dict[str, dict], families: list[set[str]], amount_key: str) -> dict[str, dict]:
    """Keep linked orders in one reconciliation bucket, including refund legs."""
    grouped = {name: dict(row) for name, row in entries.items()}
    for family in families:
        names = sorted(family.intersection(grouped))
        if not names:
            continue
        rows = [grouped.pop(name) for name in names]
        label = " / ".join(sorted(family))
        merged = dict(rows[0])
        merged["order_name"] = label
        merged[amount_key] = sum((row[amount_key] or Decimal(0) for row in rows), Decimal(0))
        for flag in ("gift_card", "tiene_chargeback"):
            merged[flag] = any(row.get(flag) for row in rows)
        grouped[label] = merged
    return grouped


def audit_inc_exchange_operations(conn: Any, period: str) -> list[dict]:
    """Reconcile the combined economic operation, never its two orders separately."""
    detail = conn.execute(inc_sales_detail_sql(period)).fetchall()
    booked = {r["order_name"]: r["shown_gross_presentment"] for r in detail}
    orders = conn.execute(
        "SELECT raw_json->>'name' AS order_name, raw_json->>'note' AS note "
        "FROM shopify.json_orders WHERE raw_json #>> '{shipping_address,country_code}'='US' "
        "AND raw_json #>> '{total_price_set,presentment_money,currency_code}'='USD' "
        "AND raw_json->>'note' ILIKE '%exchange%'"
    ).fetchall()
    movements = conn.execute(
        "SELECT order_name,SUM(amount) AS amount FROM invoices.shopify_payout_transactions "
        "WHERE company_code='INC' AND currency='USD' "
        "AND to_char(transaction_date AT TIME ZONE 'Europe/Madrid','YYYYMM')=%s "
        "AND type IN ('charge','refund','shop_cash_credit','shop_cash_debit') GROUP BY order_name", (period,)
    ).fetchall()
    paid = {r["order_name"]: r["amount"] for r in movements}
    result = []
    for family in exchange_families(orders):
        if not family.intersection(booked.keys() | paid.keys()):
            continue
        accounting = sum((booked.get(n, Decimal(0)) for n in family), Decimal(0))
        payment = sum((paid.get(n, Decimal(0)) for n in family), Decimal(0))
        result.append({"orders": sorted(family), "accounting_gross": accounting,
                       "payout_gross": payment, "difference": payment - accounting})
    return result


PAID_ORDERS_SQL = """
    SELECT company_code, order_name FROM invoices.shopify_payout_transactions
    WHERE type IN ('charge','refund','shop_cash_credit','shop_cash_debit') AND amount<>0
    UNION ALL
    SELECT company_code, shopify_order_name FROM invoices.paypal_transactions_raw
    WHERE (tipo='T0006' AND bruto>0) OR (tipo='T1107' AND bruto<0)
"""


def payout_backed_sales_detail_sql(period: str, company: str) -> str:
    if len(period) != 6 or not period.isdigit():
        raise ValueError("Expected YYYYMM")
    scopes = {
        "INC": "d.shipping_country_code='US' AND d.payment_currency='USD'",
        "LTD": "d.shipping_country_code='GB' AND d.payment_currency='GBP'",
        "SL": "COALESCE(d.shipping_country_code,'XX') NOT IN ('GB','US')",
    }
    if company not in scopes:
        raise ValueError("Unknown company")
    def paid(alias: str) -> str:
        return f"EXISTS (SELECT 1 FROM paid_orders p WHERE p.order_name={alias}.order_name)"
    detail = f"finance.informe_vat_gestorias_detalle_{period}"
    sales = f"shopify.ventas_{period}"
    return f"""
        WITH paid_orders AS MATERIALIZED (
            SELECT order_name FROM ({PAID_ORDERS_SQL}) paid WHERE company_code='{company}'
        ), source AS (
            SELECT d.* FROM {detail} d
            UNION ALL
            SELECT (jsonb_populate_record(NULL::{detail}, to_jsonb(v)
                || jsonb_build_object('standard_rate', v.tax_rate, 'descuadre', 0))).*
            FROM {sales} v
            WHERE NOT EXISTS (SELECT 1 FROM {detail} d WHERE d.order_name=v.order_name)
              AND COALESCE(v.is_rever_tag,0)=1
              AND ({paid('v')})
        )
        SELECT d.*
        FROM source d
        WHERE {scopes[company]}
          AND NOT EXISTS (SELECT 1 FROM shopify.json_orders test_order
              WHERE test_order.raw_json ->> 'name' = d.order_name
                AND test_order.raw_json ->> 'test' = 'true')
          AND COALESCE(d.is_hannun_tag,0)=0
          AND (COALESCE(d.is_rever_tag,0)=0
            OR ({paid('d')}))
    """


def inc_sales_detail_sql(period: str) -> str:
    return payout_backed_sales_detail_sql(period, "INC")


def validate_open_sales_detail(conn: Any, period: str, company: str) -> None:
    """Validate the actual monthly source before restoring orders or publishing."""
    query = payout_backed_sales_detail_sql(period, company)
    check = conn.execute(f"""
        SELECT count(*) - count(DISTINCT NULLIF(btrim(order_name), '')) AS bad_ids,
               count(*) FILTER (WHERE order_month_yyyymm IS DISTINCT FROM %s
                   OR NULLIF(btrim(payment_currency), '') IS NULL
                   OR shown_gross_presentment IS NULL OR shown_net_presentment IS NULL
                   OR shown_tax_presentment IS NULL
                   OR abs(shown_gross_presentment-shown_net_presentment-shown_tax_presentment)>0.01
               ) AS bad_movements
        FROM ({query}) s
    """, (period,)).fetchone()
    if check["bad_ids"] or check["bad_movements"]:
        raise RuntimeError(
            f"{company} {period}: {check['bad_ids']} missing/duplicate order IDs, "
            f"{check['bad_movements']} invalid sales movements"
        )


def restore_paid_rever_orders(conn: Any, period: str, company: str) -> None:
    """Restore paid originals omitted by tag-only imports, preserving other rows."""
    assert_sales_period_open(period)
    lock_unfrozen_sales_tables(conn, period)
    validate_open_sales_detail(conn, period, company)
    query = payout_backed_sales_detail_sql(period, company)
    for table in [f"finance.informe_vat_gestorias_detalle_{period}", "finance.informe_vat_gestorias_detalle"]:
        conn.execute(
            f"INSERT INTO {table} SELECT s.* FROM ({query}) s WHERE NOT EXISTS "
            f"(SELECT 1 FROM {table} d WHERE d.order_name=s.order_name AND d.order_month_yyyymm=s.order_month_yyyymm)"
        )
    assert_sales_period_open(period)


def collect_inc_sales_totals(conn: Any, year: int) -> list[dict]:
    frozen = frozen_periods(conn, company_code="INC", year=year)
    periods = conn.execute(
        "SELECT tablename FROM pg_tables WHERE schemaname='finance' "
        "AND tablename ~ %s ORDER BY tablename",
        (f"^informe_vat_gestorias_detalle_{year}[0-9]{{2}}$",),
    ).fetchall()
    if not periods and not frozen:
        return conn.execute(
            "SELECT order_month_yyyymm, shipping_country_code,payment_currency,SUM(net) AS amount_net "
            "FROM finance.ventas_pyg WHERE order_month_yyyymm LIKE %s AND shipping_country_code='US' "
            "AND payment_currency='USD' AND COALESCE(is_hannun_tag,0)=0 GROUP BY 1,2,3",
            (f"{year}%",),
        ).fetchall()
    live_periods = [r for r in periods if r['tablename'][-6:] not in frozen]
    union = " UNION ALL ".join(f"SELECT * FROM ({inc_sales_detail_sql(r['tablename'][-6:])}) s" for r in live_periods)
    rows = conn.execute(
        f"SELECT order_month_yyyymm,shipping_country_code,payment_currency,"
        f"SUM(shown_net_presentment) AS amount_net FROM ({union}) s GROUP BY 1,2,3 ORDER BY 1"
    ).fetchall() if union else []
    for period in sorted(frozen):
        snapshot = get_period_freeze(conn, company_code="INC", period_yyyymm=period)
        rows.append({"order_month_yyyymm": period, "shipping_country_code": "US",
                     "payment_currency": "USD", "amount_net": sum(
                         (Decimal(str(r['shown_net_presentment'])) for r in snapshot['detail_rows']), Decimal(0))})
    return rows


def refresh_inc_sales_period(conn: Any, period: str) -> None:
    """Materialize the same payout-backed scope used by every INC report."""
    assert_sales_period_open(period)
    lock_unfrozen_sales_tables(conn, period)
    query = inc_sales_detail_sql(period)
    for operation in audit_inc_exchange_operations(conn, period):
        if abs(operation["difference"]) > Decimal("0.01"):
            raise ValueError(f"INC exchange operation needs review: {operation}")
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"inc-accounting:{period}",))
    conn.execute(f"CREATE TEMP TABLE inc_sales_refresh ON COMMIT DROP AS {query}")
    for table in [f"finance.informe_vat_gestorias_detalle_{period}", "finance.informe_vat_gestorias_detalle"]:
        conn.execute(
            f"DELETE FROM {table} WHERE order_month_yyyymm=%s AND shipping_country_code='US' "
            "AND payment_currency='USD' AND COALESCE(is_hannun_tag,0)=0", (period,)
        )
        conn.execute(f"INSERT INTO {table} SELECT * FROM inc_sales_refresh")
    conn.execute(
        "DELETE FROM finance.ventas_pyg WHERE order_month_yyyymm=%s AND shipping_country_code='US' "
        "AND payment_currency='USD' AND COALESCE(is_hannun_tag,0)=0", (period,)
    )
    conn.execute(
        "INSERT INTO finance.ventas_pyg (order_month_yyyymm,shipping_country_code,payment_currency,"
        "is_rever_tag,is_hannun_tag,is_mirakl_tag,tax,gross,net) "
        "SELECT order_month_yyyymm,shipping_country_code,payment_currency,is_rever_tag,is_hannun_tag,"
        "is_mirakl_tag,SUM(shown_tax_presentment),SUM(shown_gross_presentment),SUM(shown_net_presentment) "
        "FROM inc_sales_refresh GROUP BY 1,2,3,4,5,6"
    )
    assert_sales_period_open(period)
