"""Validate a published sales file and regularize a linked exchange in an open month.

Dry run by default. --apply saves the published detail and the exchange policy;
the SQL views calculate all amounts on each report read.
"""
from __future__ import annotations

import argparse
from decimal import Decimal, ROUND_HALF_UP
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import psycopg
from psycopg.rows import dict_row
from openpyxl import load_workbook

from lector_facturas.google_drive import GoogleDriveClient
from lector_facturas.ltd_sales_accounting import (
    install_ltd_sales_accounting, register_ltd_exchange, save_published_ltd_period,
)
from lector_facturas.period_lock import get_period_freeze
from lector_facturas.settings import load_settings


def money(value):
    return Decimal(str(value or 0)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def published_amounts(payload: bytes) -> dict[str, tuple[Decimal, Decimal, Decimal]]:
    workbook = load_workbook(BytesIO(payload), read_only=True, data_only=True)
    try:
        values = list(workbook["Detail"].values)
        header = next(i for i, row in enumerate(values) if len(row) > 1 and row[1] == "Order #")
        columns = {value: i for i, value in enumerate(values[header]) if value is not None}
        amounts = {}
        for row in values[header + 1:]:
            if len(row) <= max(columns[field] for field in ("Order #", "Country", "Gross", "VAT / Tax", "Net")):
                continue
            name = row[columns["Order #"]]
            if not name or row[columns["Country"]] != "GB":
                continue
            if name in amounts:
                raise ValueError(f"Duplicate order in published Excel: {name}")
            amounts[str(name)] = tuple(money(row[columns[field]]) for field in ("Gross", "VAT / Tax", "Net"))
        if not amounts:
            raise ValueError("Published Excel contains no GB order detail")
        return amounts
    finally:
        workbook.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--published-file-id", required=True)
    parser.add_argument("--closed-period", required=True)
    parser.add_argument("--original-order", required=True)
    parser.add_argument("--accounting-period", required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--output", default="outputs/ltd-exchange-closure")
    args = parser.parse_args()
    settings = load_settings()
    payload = GoogleDriveClient(settings.to_drive_config()).download_file_bytes(file_id=args.published_file_id)
    published = published_amounts(payload)
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    (output / f"published_ltd_{args.closed_period}.xlsx").write_bytes(payload)
    audit = {"source_file_id": args.published_file_id, "source_file_sha256": hashlib.sha256(payload).hexdigest(),
             "closed_period": args.closed_period, "apply": args.apply}
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('ltd-sales-accounting'))")
        frozen = get_period_freeze(conn, company_code="LTD", period_yyyymm=args.closed_period)
        if frozen:
            rows = frozen["detail_rows"]
        else:
            rows = conn.execute(
                """SELECT * FROM finance.informe_vat_gestorias_detalle
                   WHERE order_month_yyyymm=%s AND shipping_country_code='GB'
                     AND payment_currency='GBP' AND coalesce(is_hannun_tag,0)=0
                     AND (coalesce(is_rever_tag,0)=0 OR coalesce(payment_gateway_names,'[]'::jsonb)
                          @> '["shopify_payments"]'::jsonb) ORDER BY order_name""", (args.closed_period,),
            ).fetchall()
        database = {str(row["order_name"]): tuple(money(row[field]) for field in
                    ("shown_gross_presentment", "shown_tax_presentment", "shown_net_presentment")) for row in rows}
        if len(rows) != len(database) or database != published:
            mismatches = sorted(name for name in set(published) | set(database)
                                if published.get(name) != database.get(name))
            raise ValueError(f"Published Excel and saved detail disagree: {mismatches[:20]}")
        audit["published_orders"] = len(rows)
        audit["before"] = conn.execute(
            """SELECT order_month_yyyymm,sum(net) AS net FROM finance.ventas_pyg
               WHERE payment_currency='GBP' AND shipping_country_code='GB' AND coalesce(is_hannun_tag,0)=0
               GROUP BY 1 ORDER BY 1"""
        ).fetchall()
        install_ltd_sales_accounting(conn)
        audit["snapshot_hash"] = save_published_ltd_period(
            conn, period=args.closed_period, detail_rows=rows,
            source=f"drive:{args.published_file_id};sha256:{audit['source_file_sha256']}",
        )
        audit["operation"] = register_ltd_exchange(
            conn, original_name=args.original_order, period=args.accounting_period, reason=args.reason,
        )
        audit["after"] = conn.execute(
            "SELECT order_month_yyyymm,net FROM finance.pyg_ltd_sales ORDER BY 1"
        ).fetchall()
        closed_net = next(row["net"] for row in audit["after"] if row["order_month_yyyymm"] == args.closed_period)
        if money(closed_net) != money(sum((row[2] for row in published.values()), Decimal(0))):
            raise ValueError("Closed period does not match the published file")
        before = {row["order_month_yyyymm"]: money(row["net"]) for row in audit["before"]}
        after = {row["order_month_yyyymm"]: money(row["net"]) for row in audit["after"]}
        allowed_periods = {args.closed_period, audit["operation"]["accounting_period"]}
        if any(before.get(month, 0) != after.get(month, 0)
               for month in set(before) | set(after) if month not in allowed_periods):
            raise ValueError("Regularization would change an unrelated month")
        if args.apply:
            conn.commit()
        else:
            conn.rollback()
    (output / ("applied.json" if args.apply else "preview.json")).write_text(
        json.dumps(audit, default=str, indent=2, ensure_ascii=True), encoding="utf-8",
    )
    print(json.dumps(audit, default=str, ensure_ascii=True))


if __name__ == "__main__":
    main()
