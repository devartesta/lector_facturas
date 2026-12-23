"""English day-two reports. Money is the frozen ledger, never a live lookup."""
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from itertools import groupby, takewhile

from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from .gestoria_workbook import MONEY_FMT, MONTH_NAMES_EN
from .sales_dispatch import allocations

ORIGINS = {"DCT": "Germany", "Apphoto": "Spain", "Apphoto Canarias": "Spain",
           "Pressing": "Spain", "Proco": "United Kingdom", "Jondo UK": "United Kingdom",
           "TG Inc": "United States", "Jondo US": "United States", "Cancelled": "N/A"}
COUNTRIES = {
    "AT":"Austria", "BE":"Belgium", "BG":"Bulgaria", "CY":"Cyprus", "CZ":"Czechia",
    "DE":"Germany", "DK":"Denmark", "EE":"Estonia", "ES":"Spain", "FI":"Finland",
    "FR":"France", "GB":"United Kingdom", "GR":"Greece", "HR":"Croatia", "HU":"Hungary",
    "IE":"Ireland", "IT":"Italy", "LT":"Lithuania", "LU":"Luxembourg", "LV":"Latvia",
    "MT":"Malta", "NL":"Netherlands", "PL":"Poland", "PT":"Portugal", "RO":"Romania",
    "SE":"Sweden", "SI":"Slovenia", "SK":"Slovakia", "US":"United States", "CH":"Switzerland",
    "NO":"Norway", "CA":"Canada", "AU":"Australia",
}
STATES = dict(entry.split(" ", 1) for entry in (
    "AL Alabama|AK Alaska|AZ Arizona|AR Arkansas|CA California|CO Colorado|CT Connecticut|"
    "DC District of Columbia|DE Delaware|FL Florida|GA Georgia|HI Hawaii|ID Idaho|IL Illinois|"
    "IN Indiana|IA Iowa|KS Kansas|KY Kentucky|LA Louisiana|ME Maine|MD Maryland|MA Massachusetts|"
    "MI Michigan|MN Minnesota|MS Mississippi|MO Missouri|MT Montana|NE Nebraska|NV Nevada|"
    "NH New Hampshire|NJ New Jersey|NM New Mexico|NY New York|NC North Carolina|ND North Dakota|"
    "OH Ohio|OK Oklahoma|OR Oregon|PA Pennsylvania|RI Rhode Island|SC South Carolina|SD South Dakota|"
    "TN Tennessee|TX Texas|UT Utah|VT Vermont|VA Virginia|WA Washington|WV West Virginia|"
    "WI Wisconsin|WY Wyoming|PR Puerto Rico"
).split("|"))
PAYMENTS = {"shopify_payments":"Shopify Payments", "paypal":"PayPal", "manual":"Manual",
            "gift_card":"Gift card", "shop_cash":"Shop Cash"}
FIELDS = ("shown_gross_presentment", "shown_tax_presentment", "shown_net_presentment")
BALANCES = ("Positive", "Negative", "Zero")
MONEY = MONEY_FMT.rsplit(";", 1)[0] + ";0.00"
RATE = "0.00%"


def _headers(company):
    tax = "Sales tax" if company == "INC" else "VAT"
    summary = ["Origin country", "Factory", "Destination country", "Recorded rate", "Orders", "Gross", tax, "Net"]
    detail = ["Order / invoice", "Order date", "Destination country", "State / region", "Balance",
              "Gross", tax, "Net", "Recorded rate", "Standard rate", "Effective rate", "Difference",
              "Payment method", "REVER", "Factory", "Origin country", "Cancellation date",
              "Cancellation timing", "Allocation", "Order count"]
    if company == "INC":
        summary = ["Destination state", "Code", *summary, "State net"]
        detail.append("Shopify fee")
    elif company == "SL":
        detail.append("Delivery date")
    return summary, detail


def _number(value):
    return Decimal(str(value))


def _date(value):
    if not value:
        return None
    return datetime.strptime(str(value), "%d/%m/%Y") if "/" in str(value) else datetime.fromisoformat(str(value))


def _lines(report):
    company = report.company_code
    seen = set()
    for row in report.detalle_rows:
        name = row["order_name"]
        if not name or name in seen:
            raise ValueError(f"Missing or duplicate frozen order: {name}")
        seen.add(name)
        code = row["shipping_country_code"]
        day, cancelled = _date(row.get("order_date")), _date(row.get("cancelled_on"))
        timing = None
        if cancelled and day:
            gap = (cancelled.year - day.year) * 12 + cancelled.month - day.month
            timing = {0:"Same month", 1:"Next month"}.get(gap, "Later month")
        gateways = ", ".join(PAYMENTS.get(g, g) for g in row.get("payment_gateway_names") or [])
        parts = list(allocations(row))
        primary = max(range(len(parts)), key=lambda i: (abs(parts[i][1]), i))
        for index, (factory, gross, tax, net) in enumerate(parts):
            if factory == "Sin asignar":
                factory = "Cancelled" if cancelled else "Unassigned"
            counted = index == primary
            split = "Single" if len(parts) == 1 else ("Primary" if counted else "Secondary")
            line = [name, day, COUNTRIES.get(code, code), row.get("shipping_state_code") or None,
                    BALANCES[0 if gross > 0 else 1 if gross < 0 else 2], gross, tax, net,
                    _number(row["tax_rate"]), _number(row["standard_rate"]) if row.get("standard_rate") is not None else None,
                    tax / net if net else "n.a.", gross-tax-net, gateways or None,
                    "Yes" if int(row.get("is_rever_tag") or 0) else None,
                    factory, ORIGINS.get(factory, "Unknown"), cancelled, timing, split, int(counted)]
            if company == "SL":
                line.append(_date(row.get("delivered_on")))
            if company == "INC":
                line.append(report.fees_by_order.get(name) if counted else None)
            yield line


def _summary(lines, us):
    groups = defaultdict(lambda: [0, Decimal(0), Decimal(0), Decimal(0)])
    states = defaultdict(Decimal)
    for line in lines:
        country, state, rate = line[2], line[3], line[8]
        key = (line[15], line[14], country, rate)
        if us:
            key = (STATES.get(state, state or "Unassigned"), state, *key)
            states[state] += _number(line[7])
        amounts = groups[key]
        amounts[0] += line[19]
        for j in range(1, 4):
            amounts[j] += _number(line[4+j])
    for key in sorted(groups, key=lambda k: (k[0] in ("Unknown","N/A"), *k[:-1], -k[-1])):
        yield [*key, *groups[key], *([states.pop(key[1], None)] if us else [])]


def _totals(lines):
    return [sum(line[19] for line in lines),
            *(sum((_number(line[i]) for line in lines), Decimal(0)) for i in (5,6,7))]


def _footer(report, lines):
    us = report.company_code == "INC"
    yield ["Monthly balances by order"]
    yield ["Balance", "Currency", "Orders", "Gross", "Sales tax" if us else "VAT", "Net",
           "Effective rate", "Shopify fee" if us else "Difference"]
    for label in (*BALANCES, "All orders"):
        subset = lines if label == "All orders" else [r for r in lines if r[4] == label]
        n, g, t, net = _totals(subset)
        extra = sum((_number(r[20] or 0) for r in subset), Decimal(0)) if us else g-t-net
        yield [label, report.currency, n, g, t, net, t/net if net else "n.a.", extra]
    if us:
        yield ["P&L fees", *([None]*6), report.monthly_total_fee]
        yield ["Fee difference", *([None]*6), extra-report.monthly_total_fee]
    if report.carryovers:
        yield ["Net sales recognised in a different P&L period"]
        yield ["Order", "Destination", "Sales month", "P&L month", "Currency", "Net"]
        for item in report.carryovers:
            code = item["shipping_country_code"]
            yield [item["order_name"], COUNTRIES.get(code, code), item["source_period"],
                   item["booking_period"], report.currency, item["amount_net"]]
        carry = sum(item["amount_net"] for item in report.carryovers)
        yield ["Net carryover", None, None, None, None, carry]
        yield ["Shopify net in P&L", None, None, None, None, net+carry]


_FILLS = {key: PatternFill("solid", fgColor=color) for key, color in
          {"header":"1D506E", "total":"D9EFE8", "band":"DBE9F1", "stripe":"F0F6FA"}.items()}
_FONTS = {style: Font(name="Calibri", size=14 if style=="title" else 10,
                      bold=style in ("title","header","total","band"),
                      color="FFFFFF" if style=="header" else "162F48")
          for style in ("", "title", *_FILLS)}


def _write(ws, index, values, *, style="", formats=None):
    for col, value in enumerate(values, 2):
        cell = ws.cell(index, col, value)
        if isinstance(value, str):
            cell.data_type = "s"
        cell.font = _FONTS[style]
        if style in _FILLS:
            cell.fill = _FILLS[style]
        if style == "header":
            cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
            ws.row_dimensions[index].height = 32
        if isinstance(value, datetime):
            cell.number_format = "dd/mm/yyyy"
        elif formats and col in formats:
            cell.number_format = formats[col]


def write_monthly(wb, report, month_label):
    """Render a fixed accounting publication. Store exact values for offline recovery."""
    company = report.company_code
    us = company == "INC"
    lines = sorted(_lines(report), key=lambda r: (r[2], r[1] or datetime.min, r[0], -r[19]))
    summary = list(_summary(lines, us))
    headers = _headers(company)
    widths = ([25,11,20,19,23,17,13,16,16,16,17] if us else [23,27,24,19,14,19,17,19],
              [22,18,24,17,15,16,16,16,17,17,17,16,38,12,24,21,19,20,18,14,18])
    title = f"Artesta {company}   /   {month_label} sales   /   {report.currency}"
    s, d = wb.create_sheet("Summary"), wb.create_sheet("Detail")
    for ws, cols, sizes, length in zip((s,d), headers, widths, (len(summary),len(lines))):
        ws.sheet_view.showGridLines = False
        ws.column_dimensions["A"].width = 2
        for i, size in enumerate(sizes, 2):
            ws.column_dimensions[get_column_letter(i)].width = size
        _write(ws, 2, [title], style="title")
        ws.row_dimensions[2].height = 24
        _write(ws, 3, [ws.title, f"Closed month: {month_label}"])
        _write(ws, 6, cols, style="header")
        ws.freeze_panes = "C7" if ws == d else "A7"
        ws.auto_filter.ref = f"B6:{get_column_letter(len(cols)+1)}{6+length}"
    offset = 2 if us else 0
    summary_formats = {5+offset:RATE, 6+offset:"#,##0", 7+offset:MONEY, 8+offset:MONEY, 9+offset:MONEY}
    if us:
        summary_formats[12] = MONEY
    amounts = _totals(lines)
    _write(s, 5, [month_label.split()[0]+" total", *([None]*(3+offset)), *amounts,
                  *([amounts[3]] if us else [])], style="total", formats=summary_formats)
    for i, values in enumerate(summary, 7):
        _write(s, i, values, style="stripe" if i%2==0 else "", formats=summary_formats)
        if us and values[-1] is not None:
            s.cell(i, 12).fill = PatternFill("solid", fgColor="D9EFE8")
        if values[offset] == "Unknown":
            s.cell(i, 2+offset).fill = PatternFill("solid", fgColor="FFF0D4")
    note = "Split orders count once at the factory with the largest share. Amounts follow item value."
    if company == "SL":
        note += " Delivery date is the first confirmed delivery for the order."
    _write(d, 5, [note])
    d["J3"] = f"Balances and reconciliation start on row {len(lines)+8}."
    formats = {7:MONEY,8:MONEY,9:MONEY,10:RATE,11:RATE,12:RATE,13:MONEY}
    if us:
        formats[22] = MONEY
    for i, values in enumerate(lines, 7):
        _write(d, i, values, style="stripe" if i%2==0 else "", formats=formats)
        if values[11]:
            d.cell(i, 13).fill = PatternFill("solid", fgColor="FFF0D4")
        if values[16] and values[5]>0:
            d.cell(i, 18).fill = PatternFill("solid", fgColor="FFF0D4")
    for i, values in enumerate(_footer(report, lines), len(lines)+8):
        style = "band" if len(values)==1 else ""
        if values[0] in ("Balance", "Order"):
            style = "header"
        elif values[0] in ("All orders", "Net carryover", "Shopify net in P&L"):
            style = "total"
        _write(d, i, values, style=style, formats={5:MONEY,6:MONEY,7:MONEY,8:RATE,9:MONEY})


def _same(actual, expected):
    def equivalent(a, b):
        if isinstance(b, Decimal):
            return a is not None and abs(_number(a)-b) < Decimal("0.00000001")
        return a == b
    return (len(actual) >= len(expected) and all(equivalent(a,b) for a,b in zip(actual,expected))
            and not any(x is not None for x in actual[len(expected):]))


def read_monthly(wb, company, period, currency, report=None):
    """Verify all groupings and recover one accounting row per order after a split."""
    month_label = MONTH_NAMES_EN[int(period[4:])-1]+" "+period[:4]
    title = f"Artesta {company}   /   {month_label} sales   /   {currency}"
    us = company == "INC"
    sh, dh = _headers(company)
    if wb.sheetnames != ["Summary", "Detail"] or any(ws["B2"].value!=title for ws in wb):
        raise ValueError("Unexpected sales period, company or report layout")
    summary = iter(wb["Summary"].iter_rows(min_row=5, min_col=2, values_only=True))
    total = next(summary)
    detail = iter(wb["Detail"].iter_rows(min_row=6, min_col=2, values_only=True))
    if not _same(next(summary),sh) or not _same(next(detail),dh):
        raise ValueError("Invalid closed sales headers")
    lines = list(takewhile(lambda r: any(v is not None for v in r), detail))
    if not lines:
        raise ValueError("Missing closed sales lines")
    expected = list(_summary(lines, us))
    saved = list(summary)
    if len(saved)!=len(expected) or not all(_same(a,b) for a,b in zip(saved,expected)):
        raise ValueError("Published Summary differs from Detail")
    amounts = _totals(lines)
    if not _same(total[6 if us else 4:], amounts+([amounts[3]] if us else [])):
        raise ValueError("Published Summary total differs from Detail")
    if report is not None:
        canonical = sorted(_lines(report), key=lambda r: (r[0],-r[19],r[14]))
        actual = sorted(lines, key=lambda r: (r[0],-r[19],r[14]))
        extras, footer = list(detail), list(_footer(report, lines))
        if (len(actual)!=len(canonical) or not all(_same(a,b) for a,b in zip(actual,canonical))
                or len(extras)!=len(footer) or not all(_same(a,b) for a,b in zip(extras,footer))):
            raise ValueError("Published factory lines or reconciliation differ from the frozen report")
    countries = {v:k for k,v in COUNTRIES.items()}
    payments = {v:k for k,v in PAYMENTS.items()}
    rows = []
    for name, group in groupby(sorted(lines, key=lambda r:r[0]), key=lambda r:r[0]):
        parts = list(group)
        first = parts[0]
        if (not name or sum(r[19] for r in parts)!=1 or len({r[14] for r in parts})!=len(parts)
                or len({(r[1],r[2],r[3],r[8]) for r in parts})!=1):
            raise ValueError(f"Invalid order split: {name}")
        country = countries.get(first[2],first[2])
        if {"US":"INC","GB":"LTD"}.get(country,"SL")!=company:
            raise ValueError(f"Published {company}/{period} has foreign-scope order {name}")
        labels = sorted("Sin asignar" if r[14] in ("Unassigned","Cancelled") else r[14] for r in parts)
        _,g,t,n = _totals(parts)
        row = dict(order_month_yyyymm=period, order_name=name, shipping_country_code=country,
                   shipping_state_code=first[3], payment_currency=currency,
                   order_date=first[1].strftime("%d/%m/%Y") if first[1] else None,
                   payment_gateway_names=[payments.get(gw,gw) for gw in (first[12] or "").split(", ") if gw],
                   tax_rate=_number(first[8]), standard_rate=_number(first[9] or 0),
                   is_rever_tag=int(first[13]=="Yes"), is_hannun_tag=0, is_mirakl_tag=0, tags=None,
                   factory=" + ".join(labels) if labels!=["Sin asignar"] else None,
                   cancelled_on=first[16].date().isoformat() if first[16] else None,
                   delivered_on=first[20].date().isoformat() if company=="SL" and first[20] else None,
                   descuadre=g-t-n, **dict(zip(FIELDS,(g,t,n))))
        if len(parts) > 1:
            row["factory_allocations"] = [
                ["Sin asignar" if r[14] == "Unassigned" else r[14], *map(str, r[5:8])]
                for r in parts
            ]
        rows.append(row)
    if report is not None:
        report.export_counts = (len(saved), len(lines))
    return rows
