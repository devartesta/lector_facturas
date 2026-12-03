"""Exercise the actual SQL in isolated, rolled-back schemas."""
import os
from decimal import Decimal
import uuid

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
import pytest

from lector_facturas.ltd_sales_accounting import SCHEMA_SQL


@pytest.fixture
def accounting():
    url = os.environ.get("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL is required for SQL accounting checks")
    schema = "test_ltd_" + uuid.uuid4().hex
    with psycopg.connect(url, row_factory=dict_row) as conn:
        conn.execute(f"CREATE SCHEMA {schema}")
        conn.execute(f"""
            CREATE TABLE {schema}.sales_period_freezes (
                company_code text,period_yyyymm text,detail_rows jsonb,
                PRIMARY KEY(company_code,period_yyyymm));
            CREATE TABLE {schema}.json_orders (order_id text PRIMARY KEY,raw_json jsonb);
            CREATE TABLE {schema}.informe_vat_gestorias_detalle (
                order_month_yyyymm text,order_name text,shipping_country_code text DEFAULT 'GB',
                order_date text,shipping_state_code text,is_mirakl_tag integer DEFAULT 0,
                standard_rate numeric DEFAULT 0.2,tax_rate numeric DEFAULT 0.2,tags text,
                payment_currency text DEFAULT 'GBP',is_hannun_tag integer DEFAULT 0,
                is_rever_tag integer DEFAULT 0,payment_gateway_names jsonb DEFAULT '[]',
                shown_gross_presentment numeric,shown_tax_presentment numeric,shown_net_presentment numeric);
            CREATE TABLE {schema}.ventas_pyg (
                order_month_yyyymm text,shipping_country_code text DEFAULT 'GB',payment_currency text DEFAULT 'GBP',
                is_hannun_tag integer DEFAULT 0,gross numeric,tax numeric,net numeric);
        """)
        sql = SCHEMA_SQL.replace("finance.", schema + ".").replace("shopify.", schema + ".")
        conn.execute(sql)
        for period, net in (("202501", "111.11"), ("202609", "26281.88"), ("202610", "23421.53")):
            conn.execute(f"INSERT INTO {schema}.ventas_pyg(order_month_yyyymm,gross,tax,net) VALUES (%s,%s,0,%s)",
                         (period, net, net))
            # The old VAT detail intentionally differs in an unrelated month.
            detail_net = "100.00" if period == "202501" else net
            conn.execute(f"""INSERT INTO {schema}.informe_vat_gestorias_detalle
                (order_month_yyyymm,order_name,shown_gross_presentment,shown_tax_presentment,shown_net_presentment)
                VALUES (%s,'OTHER',%s,0,%s)""", (period, detail_net, detail_net))
        for order_id, name, gross, tax, created, refunds in (
            ("1", "ORIGINAL", "40.46", "6.75", "2026-09-14", [{"processed_at": "2026-09-28"}, {"processed_at": "2026-10-15"}]),
            ("2", "REPLACEMENT", "251.30", "41.83", "2026-09-28", []),
        ):
            raw = {"name": name, "processed_at": created, "refunds": refunds,
                   "subtotal_price_set": {"presentment_money": {"amount": "656.33" if order_id=="1" else "251.30"}},
                   "current_subtotal_price_set": {"presentment_money": {"amount": gross,"currency_code":"GBP"}},
                   "current_total_tax_set": {"presentment_money": {"amount": tax,"currency_code":"GBP"}}}
            conn.execute(f"INSERT INTO {schema}.json_orders VALUES (%s,%s)", (order_id, Jsonb(raw)))
        conn.execute(f"INSERT INTO {schema}.ltd_exchange_accounting VALUES ('1',ARRAY['2'],'202610','reviewed',now())")
        baseline = [{"order_name": "OTHER", "shown_gross_presentment": "26281.88",
                     "shown_tax_presentment": "0", "shown_net_presentment": "26281.88"}]
        conn.execute(f"INSERT INTO {schema}.sales_period_freezes VALUES ('LTD','202609',%s)", (Jsonb(baseline),))
        try:
            yield conn, schema, sql, baseline
        finally:
            conn.rollback()


def totals(conn, schema):
    return {row["order_month_yyyymm"]: row["net"]
            for row in conn.execute(f"SELECT * FROM {schema}.pyg_ltd_sales").fetchall()}


def test_omitted_exchange_regularizes_once_and_preserves_published_month(accounting):
    conn, schema, sql, _ = accounting
    expected = {"202501": Decimal("111.11"), "202609": Decimal("26281.88"), "202610": Decimal("23664.71")}
    assert totals(conn, schema) == expected
    # Simulate an importer later adding both sales and the cash refund.
    for period, name, net in (("202609", "ORIGINAL", "546.98"), ("202609", "REPLACEMENT", "209.47"),
                              ("202610", "ORIGINAL", "-303.81")):
        conn.execute(f"""INSERT INTO {schema}.informe_vat_gestorias_detalle
            (order_month_yyyymm,order_name,shown_gross_presentment,shown_tax_presentment,shown_net_presentment)
            VALUES (%s,%s,%s,0,%s)""", (period, name, net, net))
    conn.execute(sql)
    assert totals(conn, schema) == expected
    conn.execute("SAVEPOINT frozen_check")
    with pytest.raises(psycopg.errors.RaiseException, match="immutable"):
        conn.execute(f"UPDATE {schema}.sales_period_freezes SET detail_rows='[]'")
    conn.execute("ROLLBACK TO SAVEPOINT frozen_check")
    assert totals(conn, schema) == expected


def test_previously_booked_original_is_deducted_from_regularization(accounting):
    conn, schema, _, baseline = accounting
    # Use a new snapshot instead of mutating the immutable published record.
    conn.execute(f"ALTER TABLE {schema}.sales_period_freezes DISABLE TRIGGER protect_closed_ltd_sales")
    baseline.append({"order_name": "ORIGINAL", "shown_gross_presentment": "656.33",
                     "shown_tax_presentment": "109.35", "shown_net_presentment": "546.98"})
    conn.execute(f"UPDATE {schema}.sales_period_freezes SET detail_rows=%s", (Jsonb(baseline),))
    conn.execute(f"ALTER TABLE {schema}.sales_period_freezes ENABLE TRIGGER protect_closed_ltd_sales")
    assert totals(conn, schema)["202609"] == Decimal("26828.86")
    assert totals(conn, schema)["202610"] == Decimal("23117.73")


def test_closed_regularization_is_not_reposted_and_later_return_goes_to_next_month(accounting):
    conn, schema, _, _ = accounting
    detail = [{"order_name": "OTHER", "shown_gross_presentment": "23421.53",
               "shown_tax_presentment": "0", "shown_net_presentment": "23421.53"},
              {"order_name": "ORIGINAL", "shown_gross_presentment": "291.76",
               "shown_tax_presentment": "48.58", "shown_net_presentment": "243.18"}]
    conn.execute(f"INSERT INTO {schema}.sales_period_freezes VALUES ('LTD','202610',%s)", (Jsonb(detail),))
    assert totals(conn, schema).get("202611", Decimal(0)) == 0
    conn.execute(f"""UPDATE {schema}.json_orders SET raw_json = raw_json || %s WHERE order_id='2'""",
                 (Jsonb({"current_subtotal_price_set": {"presentment_money": {"amount": "200.00","currency_code":"GBP"}},
                         "current_total_tax_set": {"presentment_money": {"amount": "33.30","currency_code":"GBP"}},
                         "refunds": [{"processed_at": "2026-11-03"}]}),))
    result = totals(conn, schema)
    assert result["202609"] == Decimal("26281.88")
    assert result["202610"] == Decimal("23664.71")
    assert result["202611"] == Decimal("-42.77")


def test_unexplained_cash_refund_requires_review_instead_of_silently_ignoring_it(accounting):
    conn, schema, _, _ = accounting
    conn.execute(f"UPDATE {schema}.json_orders SET raw_json=raw_json || %s WHERE order_id='1'",
                 (Jsonb({"refunds":[{"processed_at":"2026-10-15", "transactions":[
                     {"kind":"refund","status":"success","currency":"GBP","amount":"600.00"}]}]}),))
    invalid = conn.execute(f"""SELECT a.original_order_id FROM {schema}.ltd_exchange_accounting a
        LEFT JOIN {schema}.ltd_exchange_operations e USING(original_order_id)
        WHERE e.original_order_id IS NULL""").fetchall()
    assert [row["original_order_id"] for row in invalid] == ["1"]


def test_sales_export_summary_detail_and_pyg_share_the_regularization(accounting):
    from io import BytesIO
    from openpyxl import load_workbook
    from lector_facturas.ltd_sales_accounting import collect_ltd_accounting_detail
    from lector_facturas.gestoria_workbook import GestoriaReportData, _build_summary_from_detail, build_gestoria_workbook

    conn, schema, _, _ = accounting

    class ScopedConnection:
        def execute(self, query, params=None):
            return conn.execute(query.replace("finance.",schema+".").replace("shopify.",schema+"."),params)

    rows = collect_ltd_accounting_detail(ScopedConnection(),period="202610")
    assert rows is not None
    expected = totals(conn,schema)["202610"]
    assert sum(row["shown_net_presentment"] for row in rows) == expected
    adjustment = next(row for row in rows if row.get("_accounting_note"))
    assert adjustment["shown_net_presentment"] == Decimal("243.18")
    assert "ORIGINAL" in adjustment["_accounting_note"] and "REPLACEMENT" in adjustment["_accounting_note"]
    report = GestoriaReportData(
        period_yyyymm="202610",company_code="LTD",currency="GBP",region="UK",
        resumen_rows=_build_summary_from_detail(rows),detalle_rows=rows,
        fees_by_order={},monthly_total_fee=Decimal(0),accounting_source="finance.pyg_ltd_sales_detail",
    )
    workbook = load_workbook(BytesIO(build_gestoria_workbook(report)),data_only=True)
    summary_total = next(row for row in workbook["Summary"].values if row[0]=="GRAND TOTAL")
    detail_total = next(row for row in workbook["Detail"].values if str(row[0]).startswith("TOTAL  ("))
    assert Decimal(str(summary_total[7])) == expected
    assert Decimal(str(detail_total[9])) == expected
    assert workbook["Detail"].cell(5,15).value == "Accounting note"
    workbook.close()
