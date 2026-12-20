"""Exercise payout-based REVER scope in real SQL without changing live rows."""
import os
import uuid

import psycopg
from psycopg.rows import dict_row
import pytest

from lector_facturas.inc_sales_accounting import exchange_families, group_exchange_entries, inc_sales_detail_sql, refresh_inc_sales_period


def test_exchange_family_combines_original_replacements_and_chained_changes():
    rows = [
        {"order_name": "AS-1", "note": "New exchange order: AS-2"},
        {"order_name": "AS-2", "note": "exchange from order AS-1\nNew exchange order: AS-3"},
        {"order_name": "AS-8", "note": "Unrelated order"},
    ]
    assert exchange_families(rows) == [{"AS-1", "AS-2", "AS-3"}]


def test_exchange_combines_charge_refund_and_replacement_without_losing_difference():
    from decimal import Decimal

    families = [{"AS-1", "AS-2"}]
    accounting = {"AS-1": {"importe_contab": Decimal("0")}, "AS-2": {"importe_contab": Decimal("120")}}
    payments = {"AS-1": {"importe_pago": Decimal("-80")}, "AS-2": {"importe_pago": Decimal("200")}}
    booked = group_exchange_entries(accounting, families, "importe_contab")
    paid = group_exchange_entries(payments, families, "importe_pago")
    assert booked["AS-1 / AS-2"]["importe_contab"] == paid["AS-1 / AS-2"]["importe_pago"] == 120
    payments["AS-2"]["importe_pago"] = Decimal("199")
    assert group_exchange_entries(payments, families, "importe_pago")["AS-1 / AS-2"]["importe_pago"] == 119


def test_rever_requires_payout_and_refresh_is_idempotent(monkeypatch):
    monkeypatch.setattr('lector_facturas.inc_sales_accounting.assert_sales_period_open', lambda period: None)
    url = os.environ.get("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL is required for isolated SQL checks")
    schema = "test_inc_" + uuid.uuid4().hex
    with psycopg.connect(url, row_factory=dict_row) as conn:
        try:
            conn.execute(f"CREATE SCHEMA {schema}")
            for name, model in [
                ("informe_vat_gestorias_detalle_202610", "finance.informe_vat_gestorias_detalle_202610"),
                ("informe_vat_gestorias_detalle", "finance.informe_vat_gestorias_detalle"),
                ("ventas_202610", "shopify.ventas_202610"),
                ("ventas_pyg", "finance.ventas_pyg"),
                ("sales_period_freezes", "finance.sales_period_freezes"),
            ]:
                conn.execute(f"CREATE TABLE {schema}.{name} (LIKE {model} INCLUDING DEFAULTS)")
            conn.execute(f"CREATE TABLE {schema}.shopify_payout_transactions "
                         "(order_name text,company_code text,currency text,type text,amount numeric,transaction_date timestamptz)")
            conn.execute(f"CREATE TABLE {schema}.json_orders (raw_json jsonb)")
            conn.execute(f"CREATE TABLE {schema}.paypal_transactions_raw "
                         "(shopify_order_name text,company_code text,tipo text,bruto numeric)")
            for name, rever, amount in [("NORMAL", 0, 10), ("ORIGINAL", 1, 199), ("REPLACEMENT", 1, 199), ("NO_PAYOUT", 1, 30)]:
                conn.execute(f"INSERT INTO {schema}.ventas_202610 "
                             "(order_name,order_month_yyyymm,shipping_country_code,payment_currency,"
                             "is_rever_tag,is_hannun_tag,shown_gross_presentment,shown_tax_presentment,shown_net_presentment) "
                             "VALUES (%s,'202610','US','USD',%s,0,%s,0,%s)", (name, rever, amount, amount))
            for name in ["NORMAL", "NO_PAYOUT"]:
                conn.execute(f"INSERT INTO {schema}.informe_vat_gestorias_detalle_202610 "
                             "(order_name,order_month_yyyymm,shipping_country_code,payment_currency,"
                             "is_rever_tag,is_hannun_tag,shown_gross_presentment,shown_tax_presentment,shown_net_presentment) "
                             f"SELECT order_name,order_month_yyyymm,shipping_country_code,payment_currency,"
                             f"is_rever_tag,is_hannun_tag,shown_gross_presentment,shown_tax_presentment,shown_net_presentment "
                             f"FROM {schema}.ventas_202610 WHERE order_name=%s", (name,))
            conn.execute(f"INSERT INTO {schema}.shopify_payout_transactions VALUES ('ORIGINAL','INC','USD','charge',199,'2026-10-21')")
            conn.execute(f"INSERT INTO {schema}.paypal_transactions_raw VALUES "
                         "('NO_PAYOUT','INC','T0006',-30),('REPLACEMENT','SL','T0006',199)")

            class IsolatedConnection:
                def execute(self, query, params=None):
                    for prefix in ["finance.", "shopify.", "invoices."]:
                        query = query.replace(prefix, schema + ".")
                    return conn.execute(query, params)

            isolated = IsolatedConnection()
            from lector_facturas.inc_sales_accounting import validate_open_sales_detail
            validate_open_sales_detail(isolated, "202610", "INC")
            conn.execute("SAVEPOINT duplicate_check")
            conn.execute(f"INSERT INTO {schema}.informe_vat_gestorias_detalle_202610 "
                         f"SELECT * FROM {schema}.informe_vat_gestorias_detalle_202610 WHERE order_name='NORMAL'")
            with pytest.raises(RuntimeError, match="duplicate order IDs"):
                validate_open_sales_detail(isolated, "202610", "INC")
            conn.execute("ROLLBACK TO SAVEPOINT duplicate_check")
            conn.execute("SAVEPOINT refund_check")
            conn.execute(f"INSERT INTO {schema}.paypal_transactions_raw VALUES ('NO_PAYOUT','INC','T1107',-30)")
            assert "NO_PAYOUT" in {r["order_name"] for r in isolated.execute(inc_sales_detail_sql("202610"))}
            conn.execute("ROLLBACK TO SAVEPOINT refund_check")
            rows = isolated.execute(inc_sales_detail_sql("202610")).fetchall()
            assert {r["order_name"] for r in rows} == {"NORMAL", "ORIGINAL"}
            for _ in range(2):
                refresh_inc_sales_period(isolated, "202610")
                assert conn.execute(f"SELECT SUM(net) AS net FROM {schema}.ventas_pyg").fetchone()["net"] == 209
                conn.execute("DROP TABLE inc_sales_refresh")
        finally:
            conn.rollback()
