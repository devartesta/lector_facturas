from decimal import Decimal as D
from io import BytesIO
import os

from openpyxl import load_workbook
import pytest

from lector_facturas.gestoria_workbook import GestoriaReportData, build_gestoria_workbook
from lector_facturas.pyg_sync import _check_closed_export
from lector_facturas.sales_month_close import published_sales_detail


def report(company):
    country, currency, factories = {
        "INC": ("US", "USD", ["Jondo US", "TG Inc"]),
        "LTD": ("GB", "GBP", ["Jondo UK", "Proco"]),
        "SL": ("FR", "EUR", ["Apphoto", "DCT"]),
    }[company]
    row = dict(order_name="AS-11", order_date="2026-12-10", shipping_country_code=country,
               shipping_state_code="CA" if company == "INC" else None,
               tax_rate=".20", standard_rate=".20", payment_currency=currency,
               shown_gross_presentment="119.99", shown_tax_presentment="20",
               shown_net_presentment="99.99", factory=" + ".join(factories),
               factory_weights=dict(zip(factories, ["1", "3"])),
               delivered_on="2026-12-15" if company == "SL" else None)
    refund = dict(row, order_name="AS-12", factory=None, factory_weights={},
                  delivered_on=None, cancelled_on="2027-01-01",
                  shown_gross_presentment="-49.47", shown_tax_presentment="-8.25",
                  shown_net_presentment="-41.23")
    carry = dict(order_name="AS-10", source_period="202611", booking_period="202612",
                 amount_net=D("15"), shipping_country_code="ES")
    return GestoriaReportData("202612", company, currency, "", [], [row, refund],
                              {"AS-11": D("1.77")}, D("1.77"),
                              carryovers=(carry,) if company == "SL" else (), monthly_close=True)


@pytest.mark.parametrize("company", ["INC", "LTD", "SL"])
def test_closed_layout_and_recovery(company):
    data = report(company)
    payload = build_gestoria_workbook(data)
    _check_closed_export(payload, data)
    assert data.export_counts == (3, 3)
    rows = published_sales_detail(payload, company=company, period="202612")
    assert len(rows) == 2 and rows[1]["shown_net_presentment"] == D("-41.23")
    from lector_facturas.sales_dispatch import allocations
    assert sorted(allocations(rows[0])) == sorted(allocations(data.detalle_rows[0]))
    wb = load_workbook(BytesIO(payload))
    assert wb.sheetnames == ["Summary", "Detail"]
    s, d = wb["Summary"], wb["Detail"]
    assert d["S9"].value == "Next month"
    assert d["P9"].value == "Cancelled"
    if company == "INC":
        assert s["B7"].value == "California" and s["C7"].value == "CA"
        assert sum(c.value or 0 for c in s["L"][6:]) == 58.76
        assert [d[f"V{i}"].value for i in [7, 8]] == [1.77, None]
    else:
        assert [c.value for c in s[5][5:9]] == [2, 70.52, 11.75, 58.76]
    if company == "SL":
        assert d["V6"].value == "Delivery date" and d["V7"].value.day == 15
        assert d.cell(d.max_row, 7).value == 73.76


@pytest.mark.parametrize("sheet,cell", [("Summary", "L7"), ("Detail", "V7"), ("Detail", "G7")])
def test_bad_publication_cannot_be_adopted(sheet, cell):
    data = report("INC")
    wb = load_workbook(BytesIO(build_gestoria_workbook(data)))
    wb[sheet][cell] = 100
    out = BytesIO()
    wb.save(out)
    with pytest.raises(ValueError):
        _check_closed_export(out.getvalue(), data)


def test_only_payment_fx_may_be_pending_at_close():
    import psycopg
    from psycopg.rows import dict_row
    from lector_facturas.pyg_sales_source import _PAYMENT_ONLY_REVIEW

    url = os.getenv("MONTHLY_TEST_DATABASE_URL")
    if not url:
        pytest.skip("local PostgreSQL required")
    with psycopg.connect(url, row_factory=dict_row) as db:
        db.execute("""
            CREATE TEMP TABLE book_balances (period text, company text, order_name text,
              currency text, gross numeric, tax numeric, net numeric, paid numeric,
              unsettled numeric, rate_eur numeric);
            INSERT INTO book_balances VALUES
              ('202612','SL','AS-1','EUR',63.01,12.60,50.41,NULL,NULL,1),
              ('202612','SL','AS-1','DKK',NULL,NULL,NULL,471,NULL,NULL)
        """)
        sql = "SELECT (" + _PAYMENT_ONLY_REVIEW.replace("sales.", "pg_temp.") + """) allowed
            FROM (SELECT 'review' status, %(details)s::jsonb details) a"""
        def allowed(**extra):
            from psycopg.types.json import Jsonb
            details = dict(missing_fx=1, unidentified_payments=0)
            details.update(extra)
            return db.execute(sql, dict(period="202612", details=Jsonb(details))).fetchone()["allowed"]
        assert allowed()
        assert not allowed(unidentified_payments=1)
        assert not allowed(other_issue=1)
        db.execute("UPDATE book_balances SET rate_eur=NULL WHERE currency='EUR'")
        assert not allowed(missing_fx=2)
        db.execute("DELETE FROM book_balances WHERE currency='EUR'")
        assert not allowed()
