"""Preserve published sales at the monthly deadline; never recalculate a close.

If the database snapshot is missing, recover the original published Excel from
its Finance folder. Amounts come exclusively from that file, not live Shopify.
Missing, ambiguous or internally inconsistent publications stop the read.
"""
from decimal import Decimal
from hashlib import sha256
from io import BytesIO
import json

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from openpyxl import load_workbook

from lector_facturas.google_drive import GoogleDriveClient
from lector_facturas.period_lock import get_period_freeze, is_sales_period_closed, _jsonable
from lector_facturas.settings import load_settings


COMPANIES = {
    "SL": ("Artesta Store, S.L", "EUR"),
    "LTD": ("Artesta Stores (UK) Ltd", "GBP"),
    "INC": ("Artesta Inc", "USD"),
}
# Adopt the new automatic closing policy from the close under review. Older
# published freezes stay authoritative; do not reinterpret historical reports.
MONTHLY_CLOSE_START_PERIOD = "202611"


def published_sales_detail(payload: bytes, *, company: str, period: str) -> list[dict]:
    """Read exact published cents, checking Summary against the full Detail."""
    currency = COMPANIES[company][1]
    workbook = load_workbook(BytesIO(payload), read_only=True, data_only=True)
    money = lambda value: Decimal(str(value)).quantize(Decimal("0.01"))
    try:
        values = iter(workbook["Detail"].values)
        header = next(row for row in values if "Order #" in row and "Gross" in row)
        rows = []
        for values_row in values:
            data = dict(zip(header, values_row))
            name = data.get("Order #")
            if not name:
                continue
            country = str(data.get("Country") or "XX")
            if company == "LTD" and country != "GB" or company == "INC" and country != "US":
                raise ValueError(f"Published {company}/{period} has foreign-scope order {name}")
            if company == "SL" and country in {"GB", "US"}:
                raise ValueError(f"Published SL/{period} has foreign-scope order {name}")
            row = {
                "order_month_yyyymm": period, "order_date": data.get("Date"),
                "order_name": str(name), "shipping_country_code": country,
                "shipping_state_code": data.get("State"), "payment_currency": currency,
                "payment_gateway_names": [v.strip() for v in str(data.get("Payment gateways") or "").split(",") if v.strip()],
                "is_hannun_tag": int(bool(data.get("Hannun"))),
                "is_rever_tag": int(bool(data.get("Rever"))), "is_mirakl_tag": 0,
                "standard_rate": Decimal(str(data.get("VAT rate\n(theor.)") or 0)),
                "tax_rate": Decimal(str(data.get("VAT rate\n(applied)") or 0)),
                "descuadre": money(data.get("Discrepancy") or 0), "tags": None,
            }
            for label, field in [("Gross", "shown_gross_presentment"), ("VAT / Tax", "shown_tax_presentment"), ("Net", "shown_net_presentment")]:
                if data.get(label) is None:
                    raise ValueError(f"Missing published {label} for {name}")
                row[field] = money(data[label])
            rows.append(row)
        if len({r["order_name"] for r in rows}) != len(rows):
            raise ValueError("Published sales contain duplicate order names")
        summary = next(row for row in workbook["Summary"].values if row and row[0] == "GRAND TOTAL")
        if int(summary[4] or 0) != len(rows):
            raise ValueError("Published sales order count differs from Detail")
        for column, field in [(5, "shown_gross_presentment"), (6, "shown_tax_presentment"), (7, "shown_net_presentment")]:
            if money(summary[column]) != sum((r[field] for r in rows), Decimal(0)):
                raise ValueError(f"Published Summary differs from Detail: {field}")
        return rows
    finally:
        workbook.close()


def preserve_closed_sales_period(*, database_url: str, company: str, period: str, settings=None) -> None:
    if not is_sales_period_closed(period):
        return
    with psycopg.connect(database_url, row_factory=dict_row) as conn:
        if get_period_freeze(conn, company_code=company, period_yyyymm=period):
            return
    settings = settings or load_settings()
    client = GoogleDriveClient(settings.to_drive_config())
    parent = settings.drive_root_folder_id
    for part in [COMPANIES[company][0], period[:4], period, "income", "sales", "shopify"]:
        folders = client.list_folders(parent_id=parent, name=part)
        if len(folders) != 1:
            raise ValueError(f"Closed sales {company}/{period}: missing or ambiguous Drive folder {part}")
        parent = str(folders[0]["id"])
    files = client.list_files(parent_id=parent, name=f"shopify_sales_{company.lower()}_{period}.xlsx")
    if len(files) != 1:
        raise ValueError(f"Closed sales {company}/{period}: one published Excel is required; recalculation is forbidden")
    file_id = str(files[0]["id"])
    payload = client.download_file_bytes(file_id=file_id)
    rows = published_sales_detail(payload, company=company, period=period)
    canonical = json.dumps(_jsonable(rows), sort_keys=True, separators=(",", ":"))
    currency = COMPANIES[company][1]
    totals = {"orders": len(rows), "currency": currency,
              "source": f"drive:{file_id};sha256:{sha256(payload).hexdigest()}"}
    for label, field in [("gross", "shown_gross_presentment"), ("tax", "shown_tax_presentment"), ("net", "shown_net_presentment")]:
        totals[f"{label}_{currency.lower()}"] = str(sum((row[field] for row in rows), Decimal(0)))
    with psycopg.connect(database_url, row_factory=dict_row) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"sales-month-close:{company}:{period}",))
        if get_period_freeze(conn, company_code=company, period_yyyymm=period):
            return
        conn.execute(
            "INSERT INTO finance.sales_period_freezes "
            "(company_code,period_yyyymm,frozen_by,source_hash,detail_rows,totals) VALUES (%s,%s,%s,%s,%s,%s)",
            (company, period, "monthly_deadline_published_excel", sha256(canonical.encode()).hexdigest(),
             Jsonb(_jsonable(rows)), Jsonb(totals)),
        )


def preserve_closed_sales_year(*, database_url: str, company: str, year: int) -> None:
    """Recover only missing closes; existing immutable snapshots take priority."""
    with psycopg.connect(database_url, row_factory=dict_row) as conn:
        periods = conn.execute(
            "SELECT right(tablename,6) AS period FROM pg_tables "
            "WHERE schemaname='finance' AND tablename ~ %s "
            "AND NOT EXISTS (SELECT 1 FROM finance.sales_period_freezes f "
            "WHERE f.company_code=%s AND f.period_yyyymm=right(tablename,6)) ORDER BY 1",
            (f"^informe_vat_gestorias_detalle_{year}[0-9]{{2}}$", company),
        ).fetchall()
    for row in periods:
        if row["period"] >= MONTHLY_CLOSE_START_PERIOD and is_sales_period_closed(row["period"]):
            preserve_closed_sales_period(database_url=database_url, company=company, period=row["period"])
