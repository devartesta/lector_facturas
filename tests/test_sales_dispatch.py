from datetime import date
from decimal import Decimal as D
from io import BytesIO

from openpyxl import load_workbook
from lector_facturas.gestoria_workbook import (
    GestoriaReportData, _build_summary_from_detail, build_gestoria_workbook,
)
from lector_facturas.sales_month_close import published_sales_detail
from lector_facturas.sales_dispatch import allocations


def sale():
    return dict(order_name="AS-125386", order_date="04/11/2026", shipping_country_code="DE",
                tax_rate=D(".19"), standard_rate=D(".19"), payment_currency="EUR",
                shown_gross_presentment=D("118.80"), shown_tax_presentment=D("18.97"),
                shown_net_presentment=D("99.83"), factory="Apphoto + DCT",
                factory_weights={"Apphoto": "47.52", "DCT": "71.28"}, delivered_on="2026-11-18")


def test_factory_split_preserves_all_cents_and_unique_accounting_order():
    row = sale()
    parts = list(allocations(row))
    assert parts[0][1] == D("47.52")
    assert parts[1][1] == D("71.28")
    for sign in [1, -1]:
        for field in ("gross", "tax", "net"):
            row[f"shown_{field}_presentment"] *= sign
        for index, field in enumerate(("gross", "tax", "net"), 1):
            assert sum(p[index] for p in allocations(row)) == row[f"shown_{field}_presentment"]
    assert row["tax_rate"] == D(".19")


def test_dispatch_roundtrip_does_not_change_accounting():
    rows = [sale(), dict(sale(), order_name="B", delivered_on=None, factory=None, factory_weights={})]
    report = GestoriaReportData("202611", "SL", "EUR", "EU", _build_summary_from_detail(rows), rows, {}, D(0))
    content = build_gestoria_workbook(report)
    wb = load_workbook(BytesIO(content))
    assert wb["Detail"]["O6"].value == "Apphoto + DCT"
    assert wb["Detail"]["P6"].value.date() == date(2026, 11, 18)
    assert wb["Detail"]["P7"].value is None
    assert "DCT" in {r[0] for r in wb["Summary"].values}
    closed = published_sales_detail(content, company="SL", period="202611")
    assert len(closed) == 2 and closed[0]["delivered_on"] == "2026-11-18"
    assert closed[0]["factory"] == "Apphoto + DCT"
    assert closed[0]["shown_gross_presentment"] == D("118.80")
    assert closed[0]["tax_rate"] == D(".19")
    assert list(allocations(closed[0])) == list(allocations(rows[0]))


def test_receipt_and_timing_do_not_duplicate_sold_order_or_vat():
    rows = [sale()]
    bridge = dict(source_period='202610',booking_period='202611',order_name=rows[0]['order_name'],
                  shipping_country_code='DE',amount_net=D('15.36'))
    data = GestoriaReportData("202611","SL","EUR","EU",_build_summary_from_detail(rows),rows,{},D(0),
                              carryovers=(bridge,))
    content = build_gestoria_workbook(data)
    wb = load_workbook(BytesIO(content))
    assert wb["Detail"]["P5"].value == "Fecha de recepción"
    assert next(r[7] for r in wb["Summary"].values if r[0]=="Shopify · Neto PyG (EUR)")==115.19
    closed = published_sales_detail(content,company="SL",period="202611")
    assert len(closed)==1 and closed[0]['shown_net_presentment']==D('99.83')
    assert closed[0]['shown_tax_presentment']==D('18.97')
    wb["Detail"]["P5"]="Fecha de entrega"
    old=BytesIO()
    wb.save(old)
    assert published_sales_detail(old.getvalue(),company="SL",period="202611")[0]["delivered_on"]=="2026-11-18"


def test_us_summary_preserves_state():
    rows=[dict(sale(),shipping_country_code='US',shipping_state_code=s) for s in ('CA','NY')]
    assert {r['shipping_state_code'] for r in _build_summary_from_detail(rows)}=={'CA','NY'}


def test_dispatch_first_confirmed_package_and_final_sku_route():
    import os
    import psycopg
    import pytest
    from psycopg.rows import dict_row
    from lector_facturas.sales_dispatch import DISPATCH_SQL

    url = os.environ.get("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL required for temporary logistics tables")
    sql = DISPATCH_SQL
    for prefix in ("shopify.", "supply.", "gls_tracking."):
        sql = sql.replace(prefix, "pg_temp.")
    with psycopg.connect(url, row_factory=dict_row) as conn:
        conn.execute("""
            CREATE TEMP TABLE orders (pedido_id text, order_id text);
            CREATE TEMP TABLE json_orders (order_id text, raw_json jsonb);
            CREATE TEMP TABLE matrixfy_sender (order_name text, line_sku text, factory_id text,
                destination_folder text, created_at timestamptz, run_mode text, process text, delivery_status text);
            CREATE TEMP TABLE matrixfy_detail (name text, line_sku text, csv_factory_name text,
                csv_origin_filename text, csv_consult_date timestamp, line_type text);
            CREATE TEMP TABLE tracking_targets (id int, shopify_order_id text,shopify_fulfillment_id text,
                is_active boolean, carrier text, lookup_code text);
            CREATE TEMP TABLE tracking_latest (target_id int, status_category text,
                delivered_at timestamptz, delivered_status_at timestamptz, returned_at timestamptz);
            CREATE TEMP TABLE tracking_events (target_id int, status_category text);
            INSERT INTO orders VALUES ('AS-A','123');
            INSERT INTO json_orders VALUES ('123','{"fulfillment_status":"partial","created_at":"2026-11-01",
                "line_items":[{"sku":"A","quantity":1,"price":"11","discount_allocations":[{"amount":"1"}]},
                              {"sku":"B","quantity":2,"price":"15"}],
                "fulfillments":[{"id":"7","status":"success","tracking_numbers":["z"]},
                                {"id":"8","status":"success","tracking_numbers":["y"]}]}');
            INSERT INTO matrixfy_sender VALUES
                ('AS-A','A','dct','dct','2026-11-01','production','sender','validated_source'),
                ('AS-A','B','dct','dct','2026-11-01','production','sender','validated_source'),
                ('AS-A','B','pressing','pressing','2026-11-03','production','sender','held_for_review');
            INSERT INTO matrixfy_detail VALUES ('AS-A','a','orders','EXTRA.csv','2026-11-02','Line Item');
            INSERT INTO tracking_targets VALUES
                (1,'gid://shopify/Order/123','gid://shopify/Fulfillment/7',true,'UPS','z'),
                (2,'gid://shopify/Order/123','gid://shopify/Fulfillment/8',true,'GLS','y');
            INSERT INTO tracking_latest VALUES (1,'delivered','2026-11-05 10:00+00',null,null);
        """)
        def result():
            return conn.execute(sql, (["AS-A"],)).fetchone()
        assert result()["weights"] == {"Apphoto":"10", "DCT":"30"}
        assert result()["delivered_on"] == date(2026, 11, 5)
        conn.execute("INSERT INTO tracking_latest VALUES (2,'delivered','2026-11-08 23:40+00',null,null)")
        assert result()["delivered_on"] == date(2026, 11, 5)
        conn.execute("INSERT INTO tracking_events VALUES (1,'returned')")
        assert result()["delivered_on"] == date(2026, 11, 9)
        conn.execute("INSERT INTO tracking_events VALUES (2,'returning')")
        assert result()["delivered_on"] is None
