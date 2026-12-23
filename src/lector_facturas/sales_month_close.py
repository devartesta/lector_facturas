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
from lector_facturas.period_lock import (
    get_period_freeze, is_sales_period_closed, monthly_sales_due, sales_deadline, _jsonable,
)
from lector_facturas.settings import load_settings


COMPANIES = {
    "SL": ("Artesta Store, S.L", "EUR"),
    "LTD": ("Artesta Stores (UK) Ltd", "GBP"),
    "INC": ("Artesta Inc", "USD"),
}
# Adopt the new automatic closing policy from the close under review. Older
# published freezes stay authoritative; do not reinterpret historical reports.
MONTHLY_CLOSE_START_PERIOD = "202611"
LOCKED_BOOKS_START = "202612"


def accounting_history_sql(company: str, *, snapshots_only: bool = False) -> str:
    """Accounting side of reconciliations: never mix frozen and live rows for a month."""
    currency = COMPANIES[company][1]
    live = "" if snapshots_only else f"""
        UNION ALL
        SELECT d.order_month_yyyymm, d.order_name, d.order_date::text, d.shipping_country_code,
               d.payment_currency, d.payment_gateway_names, d.is_hannun_tag, d.is_rever_tag,
               d.tax_rate, d.shown_gross_presentment, d.shown_tax_presentment, d.shown_net_presentment, d.tags
        FROM finance.informe_vat_gestorias_detalle d
        WHERE d.payment_currency='{currency}'
          AND NOT EXISTS (SELECT FROM published f WHERE f.period_yyyymm=d.order_month_yyyymm)
          AND (d.order_month_yyyymm < '{MONTHLY_CLOSE_START_PERIOD}' OR
               d.order_month_yyyymm >= to_char((CURRENT_TIMESTAMP AT TIME ZONE 'Europe/Madrid')
                                             - interval '1 day','YYYYMM'))
    """
    return f"""
        WITH published AS (
            SELECT period_yyyymm, detail_rows FROM finance.sales_period_freezes WHERE company_code='{company}'
        )
        SELECT f.period_yyyymm AS order_month_yyyymm, r.order_name, r.order_date, r.shipping_country_code,
               '{currency}'::text AS payment_currency, r.payment_gateway_names,
               coalesce(r.is_hannun_tag,0) AS is_hannun_tag, coalesce(r.is_rever_tag,0) AS is_rever_tag,
               r.tax_rate, r.shown_gross_presentment, r.shown_tax_presentment, r.shown_net_presentment, r.tags
        FROM published f CROSS JOIN LATERAL jsonb_to_recordset(f.detail_rows) r(
            order_name text, order_date text, shipping_country_code text, payment_gateway_names jsonb,
            is_hannun_tag int, is_rever_tag int, tax_rate numeric, shown_gross_presentment numeric,
            shown_tax_presentment numeric, shown_net_presentment numeric, tags text)
        {live}
    """


def published_sales_detail(payload: bytes, *, company: str, period: str, report=None) -> list[dict]:
    """Read exact published cents, checking Summary against the full Detail."""
    currency = COMPANIES[company][1]
    workbook = load_workbook(BytesIO(payload), read_only=True, data_only=True)
    money = lambda value: Decimal(str(value)).quantize(Decimal("0.01"))
    try:
        if workbook["Detail"]["B6"].value == "Order / invoice":
            from lector_facturas.monthly_sales_layout import read_monthly
            return read_monthly(workbook, company, period, currency, report)
        if report is not None and report.monthly_close:
            raise ValueError("Existing workbook is not a verified day-two publication")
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
            if company == "SL" and "Fábrica" in data:
                row["factory"] = data["Fábrica"]
                receipt = "Fecha de recepción" if "Fecha de recepción" in data else "Fecha de entrega"
                for key, label in [("delivered_on",receipt), ("cancelled_on","Fecha de cancelación")]:
                    day = data.get(label)
                    row[key] = day.strftime("%Y-%m-%d") if day else None
                parts = data.get("Valor de artículos por fábrica (pedidos mixtos)")
                row["factory_weights"] = dict(p.rsplit(": ", 1) for p in parts.split(" | ")) if parts else {}
                for weight in row["factory_weights"].values():
                    if not Decimal(weight).is_finite():
                        raise ValueError(f"Invalid factory allocation for {name}")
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


def _capture_locked_books(conn, company: str, period: str) -> None:
    """Copy the last pre-deadline ledger; PostgreSQL already prohibits period writes."""
    from lector_facturas.gestoria_workbook import _report_fees, _sl_carryovers
    from lector_facturas.pyg_sales_source import _live_rows
    from lector_facturas.sales_dispatch import enrich_closed_dispatch

    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"sales-month-close:{company}:{period}",))
    if get_period_freeze(conn, company_code=company, period_yyyymm=period):
        return
    if monthly_sales_due() != period or period < LOCKED_BOOKS_START:
        raise ValueError(f"No automatic capture outside the closing day: {company}/{period}")
    rows = _live_rows(conn, company, period, detail=True, deadline=sales_deadline(period))
    if not rows:
        raise ValueError(f"No complete verified pre-close ledger for {company}/{period}")
    carryovers = ()
    enrich_closed_dispatch(conn, rows, company, sales_deadline(period))
    if company == "SL":
        carryovers = _sl_carryovers(conn, period)
    fees, monthly_fee = _report_fees(conn, company, period, rows)
    totals = dict(orders=len(rows), currency=COMPANIES[company][1],
                  calculation_id=rows[0]["calculation_id"], fees_by_order=fees,
                  monthly_total_fee=monthly_fee, carryovers=list(carryovers))
    for label in ("gross", "tax", "net"):
        totals[f"{label}_{totals['currency'].lower()}"] = str(sum(
            r[f"shown_{label}_presentment"] for r in rows))
    detail = _jsonable(rows)
    canonical = json.dumps(detail, sort_keys=True, separators=(",", ":"))
    conn.execute(
        "INSERT INTO finance.sales_period_freezes "
        "(company_code,period_yyyymm,frozen_by,source_hash,detail_rows,totals) "
        "VALUES (%s,%s,'monthly_locked_books',%s,%s,%s)",
        (company, period, sha256(canonical.encode()).hexdigest(), Jsonb(detail), Jsonb(_jsonable(totals))),
    )


def preserve_closed_sales_period(*, database_url: str, company: str, period: str, settings=None) -> None:
    if not is_sales_period_closed(period):
        return
    with psycopg.connect(database_url, row_factory=dict_row) as conn:
        if get_period_freeze(conn, company_code=company, period_yyyymm=period):
            return
        if period >= LOCKED_BOOKS_START and period == monthly_sales_due():
            _capture_locked_books(conn, company, period)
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
    # January must pick up December even when only the new year's PYG is requested.
    # A missing work table does not mean the published month can be skipped.
    expected = [f"{year-1}12"] + [f"{year}{month:02d}" for month in range(1,13)]
    with psycopg.connect(database_url, row_factory=dict_row) as conn:
        captured = {r["period_yyyymm"] for r in conn.execute(
            "SELECT period_yyyymm FROM finance.sales_period_freezes "
            "WHERE company_code=%s AND period_yyyymm=ANY(%s)", (company, expected)
        )}
    for period in expected:
        if period >= MONTHLY_CLOSE_START_PERIOD and period not in captured and is_sales_period_closed(period):
            preserve_closed_sales_period(database_url=database_url, company=company, period=period)
