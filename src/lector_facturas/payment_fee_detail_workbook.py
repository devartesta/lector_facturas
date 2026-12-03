from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from io import BytesIO
from pathlib import Path
from zoneinfo import ZoneInfo

from openpyxl import Workbook
from openpyxl.formatting.rule import CellIsRule
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

from lector_facturas.fx_rates import EcbFxService
from lector_facturas.api.store import ReviewStore
from lector_facturas.payment_fees import (
    PAYPAL_PLATFORM,
    SHOPIFY_PLATFORM,
    PaymentFeeSummaryRow,
    PaymentOrderTransaction,
    parse_datetime,
)


_HEADER_FILL = PatternFill("solid", fgColor="1F4E78")
_SECTION_FILL = PatternFill("solid", fgColor="D9EAF7")
_WHITE_BOLD = Font(color="FFFFFF", bold=True)
_BOLD = Font(bold=True)
_THIN = Side(style="thin", color="D9D9D9")
_BORDER = Border(left=_THIN, right=_THIN, top=_THIN, bottom=_THIN)
_MONEY_FMT = '#,##0.00;[Red](#,##0.00);0.00'
_MADRID_TZ = ZoneInfo("Europe/Madrid")

_COMPANY_LABELS = {
    "SL": "Artesta Store, S.L",
    "LTD": "Artesta Stores (UK) Ltd",
    "INC": "Artesta Inc",
}


@dataclass(frozen=True)
class PaymentFeeDetailBundle:
    company_code: str
    period_yyyymm: str
    summaries: tuple[PaymentFeeSummaryRow, ...]
    transactions: tuple[PaymentOrderTransaction, ...]
    shopify_raw_rows: tuple[dict, ...]
    paypal_raw_rows: tuple[dict, ...]


@dataclass(frozen=True)
class PaymentFeeWorkbookMetrics:
    total_pyg_cost: Decimal
    shopify_pyg_cost: Decimal
    paypal_pyg_cost: Decimal
    chargeback_fee_total: Decimal
    chargeback_principal_total: Decimal
    detail_pyg_cost: Decimal
    tie_out_delta: Decimal


def default_output_path(root: Path, company_code: str, period_yyyymm: str) -> Path:
    return root / "output" / "spreadsheet" / f"payment_fees_{company_code.lower()}_{period_yyyymm}.xlsx"


def collect_payment_fee_detail(*, company_code: str, period_yyyymm: str, database_url: str | None) -> PaymentFeeDetailBundle:
    store = ReviewStore(database_url=database_url) if database_url else ReviewStore()
    normalized_company = company_code.upper()
    summaries = tuple(
        store.list_payment_fee_monthly_summary(
            company_code=normalized_company,
            period_yyyymm=period_yyyymm,
        )
    )
    transactions = tuple(
        store.list_payment_order_transactions(
            company_code=normalized_company,
            period_yyyymm=period_yyyymm,
            include_unpaid_shopify=True,
        )
    )
    shopify_raw_rows = tuple(
        row for row in store.list_shopify_payout_transactions()
        if str(row.get("company_code", "")).upper() == normalized_company
        and _transaction_month(str(row.get("transaction_date", "") or "")) == period_yyyymm
        and str(row.get("type", "")).lower() != "transfer"
    )
    paypal_raw_rows = tuple(
        row for row in store.list_paypal_transactions_raw()
        if str(row.get("company_code", "")).upper() == normalized_company
        and _transaction_month(str(row.get("transaction_date", "") or "")) == period_yyyymm
    )
    return PaymentFeeDetailBundle(
        company_code=normalized_company,
        period_yyyymm=period_yyyymm,
        summaries=summaries,
        transactions=transactions,
        shopify_raw_rows=shopify_raw_rows,
        paypal_raw_rows=paypal_raw_rows,
    )


def build_payment_fee_detail_workbook(bundle: PaymentFeeDetailBundle, output_path: Path | None = None) -> BytesIO:
    wb = Workbook()
    ws = wb.active
    ws.title = "Resumen"
    _build_shopify_raw_sheet(wb.create_sheet("Shopify"), bundle.shopify_raw_rows)
    _build_paypal_raw_sheet(wb.create_sheet("PayPal"), bundle.paypal_raw_rows)
    _build_summary_sheet(ws, bundle)
    for sheet in wb:
        sheet.sheet_view.showGridLines = False
        for row in sheet:
            for cell in row:
                cell.font = Font(name="Arial", size=10, bold=cell.font.bold, color=cell.font.color)
        if sheet != ws:
            sheet.freeze_panes = "D2"
            sheet.auto_filter.ref = sheet.dimensions
            technical = ("E", "I", "K", "L") if sheet.title == "Shopify" else ("I", "J")
            for col in technical:
                sheet.column_dimensions[col].hidden = True
        sheet.sheet_properties.pageSetUpPr.fitToPage = True
        sheet.page_setup.orientation = "landscape"
        sheet.page_setup.paperSize = sheet.PAPERSIZE_A4
        sheet.page_setup.fitToWidth = 1
        sheet.page_setup.fitToHeight = 0
    ws["A2"].font = Font(name="Arial", size=16, bold=True)
    ws.sheet_properties.tabColor = "1F4E78"
    wb.calculation.fullCalcOnLoad = True
    buf = BytesIO()
    wb.save(buf)
    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_bytes(buf.getvalue())
    buf.seek(0)
    return buf


def _summary_costs(bundle: PaymentFeeDetailBundle) -> dict[tuple[str, str], Decimal]:
    # Match the PYG: group markets within platform/currency before rounding FX.
    totals = defaultdict(Decimal)
    for row in bundle.summaries:
        totals[(row.platform, row.currency_code)] += row.total_cost_amount
    return {key: abs(value) for key, value in totals.items()}


def _source_costs(bundle: PaymentFeeDetailBundle) -> dict[tuple[str, str], Decimal]:
    totals = defaultdict(Decimal)
    for row in bundle.shopify_raw_rows:
        totals[(SHOPIFY_PLATFORM, str(row.get("currency", "")))] += _to_decimal(row.get("fee")) or Decimal(0)
    for row in bundle.paypal_raw_rows:
        fee = _to_decimal(row.get("tarifa")) or Decimal(0)
        extra = Decimal(0)
        if str(row.get("tipo", "")).upper() == "T0114":
            extra = abs(_to_decimal(row.get("bruto")) or Decimal(0))
        elif str(row.get("tipo", "")).upper() == "T1106":
            extra = abs(fee)
        totals[(PAYPAL_PLATFORM, str(row.get("divisa", "")))] += -fee + extra
    return dict(totals)


def _build_summary_sheet(ws, bundle: PaymentFeeDetailBundle) -> None:
    currency = {"SL": "EUR", "LTD": "GBP", "INC": "USD"}[bundle.company_code]
    fx = EcbFxService()
    costs = _summary_costs(bundle)
    source = _source_costs(bundle)
    keys = [key for key in sorted(set(costs) | set(source)) if costs.get(key, 0) or source.get(key, 0)]
    ws["A2"] = "Comisiones de cobro"
    ws["A3"] = f"{_COMPANY_LABELS[bundle.company_code]} | {bundle.period_yyyymm[4:]}/{bundle.period_yyyymm[:4]}"
    ws["A5"], ws["B5"] = "Plataforma", f"Gasto en {currency}"
    last = 16 + len(keys) - 1
    for row, platform in [(6, "SHOPIFY"), (7, "PAYPAL")]:
        ws.cell(row, 1, "Shopify" if platform == "SHOPIFY" else "PayPal")
        ws.cell(row, 2, f'=SUMIFS(E16:E{max(last,16)},A16:A{max(last,16)},"{platform}")')
    ws["A8"], ws["B8"] = "TOTAL GASTO EN PYG", "=SUM(B6:B7)"
    ws["A10"] = "Incluye las comisiones por reclamaciones."
    ws["A11"] = "Los importes de los pedidos reclamados quedan fuera de este gasto."
    ws["A12"] = "Se usa la fecha de la operación, aunque se liquide en otro mes."
    for row in ws["B6:B8"]:
        row[0].alignment = Alignment(horizontal="right")
    ws["A14"] = "Desglose y comprobación de fuentes"
    headers = ["Plataforma", "Moneda", "Gasto original", f"Cambio a {currency}", f"Gasto {currency}", "Fuente original", f"Diferencia {currency}"]
    for col, header in enumerate(headers, 1):
        ws.cell(15, col, header)
    for row, (platform, original_currency) in enumerate(keys, 16):
        amount = costs.get((platform, original_currency), Decimal(0))
        converted, _ = fx.convert(amount=amount, source_currency=original_currency, reporting_currency=currency, yyyymm=bundle.period_yyyymm)
        values = [platform.upper(), original_currency, amount, converted.fx_rate,
                  f"=ROUND(C{row}*D{row},2)"]
        if platform == SHOPIFY_PLATFORM:
            n = max(len(bundle.shopify_raw_rows) + 1, 2)
            values.append(f'=SUMIFS(Shopify!$M$2:$M${n},Shopify!$J$2:$J${n},B{row})')
        else:
            n = max(len(bundle.paypal_raw_rows) + 1, 2)
            values.append(f'=SUMIFS(PayPal!$K$2:$K${n},PayPal!$E$2:$E${n},B{row})')
        values.append(f"=ROUND(F{row}*D{row},2)-E{row}")
        for col, value in enumerate(values, 1):
            ws.cell(row, col, value)
    total_row = max(last + 1, 17)
    ws.cell(total_row, 1, "TOTAL")
    for col in ["E", "G"]:
        ws[f"{col}{total_row}"] = f"=SUM({col}16:{col}{max(last,16)})"
    ws.cell(total_row + 2, 1, "Diferencia 0,00: los movimientos coinciden con el gasto del PYG.")
    ws.cell(total_row + 3, 1, "Gasto original: importe del PYG en su moneda, antes de convertir.")
    ws.cell(total_row + 4, 1, "Fuente original: suma de comisiones de las pestañas Shopify y PayPal.")
    ws.cell(total_row + 6, 1, "Fuente: resumen mensual del PYG y movimientos originales de las plataformas.")
    ws.cell(total_row + 7, 1, "Cambio: mismo tipo mensual del PYG, Banco Central Europeo.")
    _set_widths(ws, [30, 18, 19, 19, 18, 20, 20])
    for row in ws.iter_rows():
        ws.row_dimensions[row[0].row].height = 22
        for cell in row:
            cell.alignment = Alignment(vertical="center", horizontal="right" if cell.column > 2 or cell.coordinate in {"B6", "B7", "B8"} else "left")
            if cell.row >= 16 and cell.column >= 3 or cell.coordinate in {"B6", "B7", "B8"}:
                cell.number_format = _MONEY_FMT
    for row in range(16, last + 1):
        ws.cell(row, 4).number_format = "0.00000000"
    for address in ["A5:B5", "A15:G15"]:
        for row in ws[address]:
            for cell in row:
                cell.fill, cell.font = _HEADER_FILL, _WHITE_BOLD
                cell.alignment = Alignment(horizontal="center", vertical="center")
    for address in ["A8:B8", f"A{total_row}:G{total_row}"]:
        for row in ws[address]:
            for cell in row:
                cell.fill, cell.font = _SECTION_FILL, _BOLD
    if keys:
        ws.conditional_formatting.add(f"G16:G{last}", CellIsRule(operator="notEqual", formula=["0"], fill=PatternFill("solid", fgColor="FCE4D6"), font=Font(color="9C0006")))
    ws.print_options.horizontalCentered = True
    ws.print_area = f"A1:G{total_row+7}"


def _build_shopify_raw_sheet(ws, rows: tuple[dict, ...]) -> None:
    headers = [
        "Fecha operación",
        "Tipo",
        "Pedido",
        "Fecha liquidación",
        "ID liquidación",
        "Importe",
        "Comisión original",
        "Neto",
        "Método",
        "Moneda",
        "Importe cliente",
        "Moneda cliente",
        "Coste original",
    ]
    _write_headers(ws, headers)
    for row_idx, row in enumerate(rows, start=2):
        values = [
            _excel_date(row.get("transaction_date", "")),
            str(row.get("type", "")),
            row.get("order_name", ""),
            _excel_date(row.get("payout_date", "")),
            row.get("payout_id", ""),
            _to_decimal(row.get("amount")),
            _to_decimal(row.get("fee")),
            _to_decimal(row.get("net")),
            row.get("payment_method_name", ""),
            row.get("currency", ""),
            _to_decimal(row.get("presentment_amount")) if row.get("presentment_amount") not in ("", None) else None,
            row.get("presentment_currency", ""),
            f"=G{row_idx}",
        ]
        _write_row(ws, row_idx, values, money_cols={6, 7, 8, 11, 13})
    _set_widths(ws, [24, 22, 18, 24, 22, 16, 16, 16, 18, 12, 20, 20, 20])


def _build_paypal_raw_sheet(ws, rows: tuple[dict, ...]) -> None:
    headers = [
        "Fecha operación",
        "Pedido",
        "Tipo",
        "Estado",
        "Moneda",
        "Bruto",
        "Comisión original",
        "Neto",
        "ID transacción",
        "ID referencia",
        "Coste original",
    ]
    _write_headers(ws, headers)
    for row_idx, row in enumerate(rows, start=2):
        values = [
            _excel_date(row.get("transaction_date", "")),
            row.get("shopify_order_name") or row.get("order_number") or row.get("invoice_number", ""),
            row.get("tipo", ""),
            row.get("estado", ""),
            row.get("divisa", ""),
            _to_decimal(row.get("bruto")),
            _to_decimal(row.get("tarifa")),
            _to_decimal(row.get("neto")),
            row.get("transaction_id", ""),
            row.get("reference_transaction_id", ""),
            f'=-G{row_idx}+IF(C{row_idx}="T0114",ABS(F{row_idx}),IF(C{row_idx}="T1106",ABS(G{row_idx}),0))',
        ]
        _write_row(ws, row_idx, values, money_cols={6, 7, 8, 11})
    _set_widths(ws, [24, 20, 22, 18, 12, 16, 16, 16, 26, 26, 20])


def _write_headers(ws, headers: list[str]) -> None:
    for col, header in enumerate(headers, start=1):
        cell = ws.cell(row=1, column=col, value=header)
        cell.fill = _HEADER_FILL
        cell.font = _WHITE_BOLD
        cell.border = _BORDER
        cell.alignment = Alignment(horizontal="center")


def _write_row(ws, row_idx: int, values: list, *, money_cols: set[int]) -> None:
    for col, value in enumerate(values, start=1):
        cell = ws.cell(row=row_idx, column=col, value=value)
        cell.border = _BORDER
        if isinstance(value, datetime):
            cell.number_format = "dd/mm/yyyy hh:mm"
        if col in money_cols and value is not None:
            cell.number_format = _MONEY_FMT


def _set_widths(ws, widths: list[int]) -> None:
    for idx, width in enumerate(widths, start=1):
        ws.column_dimensions[get_column_letter(idx)].width = width


def _excel_date(value):
    if not value:
        return None
    return parse_datetime(str(value)).astimezone(_MADRID_TZ).replace(tzinfo=None)


def _transaction_month(value: str) -> str:
    value = value.strip()
    if not value:
        return ""
    return parse_datetime(value).astimezone(_MADRID_TZ).strftime("%Y%m")


def _to_decimal(value) -> Decimal | None:
    if value in ("", None):
        return None
    return Decimal(str(value))


def calculate_payment_fee_metrics(bundle: PaymentFeeDetailBundle) -> PaymentFeeWorkbookMetrics:
    currency = {"SL": "EUR", "LTD": "GBP", "INC": "USD"}[bundle.company_code]
    fx = EcbFxService()
    def convert(amount, original):
        return fx.convert(amount=amount, source_currency=original, reporting_currency=currency, yyyymm=bundle.period_yyyymm)[0].amount_reporting
    totals = defaultdict(Decimal)
    for (platform, original), amount in _summary_costs(bundle).items():
        totals[platform] += convert(amount, original)
    total = sum(totals.values(), Decimal(0))
    detail = sum((convert(amount, original) for (_, original), amount in _source_costs(bundle).items()), Decimal(0))
    fees = sum((convert(abs(s.chargeback_fee_amount), s.currency_code) for s in bundle.summaries), Decimal(0))
    principal = sum((convert(s.chargeback_amount, s.currency_code) for s in bundle.summaries), Decimal(0))
    return PaymentFeeWorkbookMetrics(total, totals[SHOPIFY_PLATFORM], totals[PAYPAL_PLATFORM], fees, principal, detail, detail-total)
