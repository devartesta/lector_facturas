"""Read the statement exports used by SL, LTD and INC. No sales or payout logic."""
import csv
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
from io import BytesIO, StringIO
from pathlib import Path
import re
from zipfile import ZipFile


@dataclass(frozen=True)
class Movement:
    line: int
    booked: date
    currency: str
    amount: Decimal
    balance: Decimal | None
    description: str
    reference: str = ""
    value_date: date | None = None
    fee: Decimal | None = None
    page: int = 0


def money(raw, es=False):
    if isinstance(raw, float) and abs(raw - round(raw, 2)) < 1e-8:
        raw = round(raw, 2)
    s = str(raw).replace(" ", "").replace("\xa0", "")
    if es:
        s = s.replace(".", "").replace(",", ".")
    result = Decimal(s.replace(",", ""))
    if not result.is_finite() or result != result.quantize(Decimal(".01")):
        raise ValueError("precision")
    return result.quantize(Decimal(".01"))


def day(raw):
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, date):
        return raw
    for fmt in ("%d/%m/%Y", "%Y-%m-%d", "%m-%d-%Y"):
        try:
            return datetime.strptime(str(raw).split()[0], fmt).date()
        except ValueError:
            pass
    raise ValueError("date")


def check_balances(rows):
    if len(rows) < 2:
        return
    for ordered in (rows, rows[::-1], sorted(rows, key=lambda x: x.booked),
                    sorted(rows[::-1], key=lambda x: x.booked)):
        if all(a.balance + b.amount == b.balance for a, b in zip(ordered, ordered[1:])):
            return
    raise ValueError("balance")


def grid(data, suffix):
    if suffix == ".csv":
        text = data.decode("utf-8-sig")
        sep = ";" if text.splitlines()[0].count(";") > text.splitlines()[0].count(",") else ","
        return list(csv.reader(StringIO(text), delimiter=sep))
    if suffix == ".xls":
        import xlrd
        book = xlrd.open_workbook(file_contents=data)
        sheet = book.sheet_by_index(0)
        return [[xlrd.xldate_as_datetime(c.value, book.datemode) if c.ctype == xlrd.XL_CELL_DATE
                 else c.value for c in sheet.row(i)] for i in range(sheet.nrows)]
    from openpyxl import load_workbook
    if sum(f.file_size for f in ZipFile(BytesIO(data)).infolist()) > 40_000_000:
        raise ValueError("size")
    wb = load_workbook(BytesIO(data), read_only=True, data_only=True)
    try:
        ws = wb.worksheets[0]
        # Some bank exports claim A1:A1 despite containing a full statement.
        if ws.max_row == 1 and ws.max_column == 1:
            ws.reset_dimensions()
        return list(ws.values)
    finally:
        wb.close()


def tabular(data, suffix, company):
    table = grid(data, suffix)
    rows = []
    headers = table[0]
    if "Running Balance" in headers or "Saldo corriente" in headers:
        if company != "LTD":
            raise ValueError("wise_company")
        spanish = "Saldo corriente" in headers
        for i, raw in enumerate(table[1:], 2):
            if not any(raw):
                continue
            d = dict(zip(headers, raw))
            dt = d["Fecha" if spanish else "Date"]
            if isinstance(dt, str) and re.match(r"\d\d-\d\d-\d{4}", dt):
                dt = dt.replace("-", "/")
            rows.append(Movement(i, day(dt), d["Divisa" if spanish else "Currency"],
                                 money(d["Cantidad" if spanish else "Amount"]),
                                 money(d["Saldo corriente" if spanish else "Running Balance"]),
                                 str(d["Descripción" if spanish else "Description"]), str(raw[0])))
        if len({r.currency for r in rows}) != 1:
            raise ValueError("wise_currency")
        check_balances(rows)
        return "Wise", rows[0].currency, rows
    if "Date completed (UTC)" in headers and "Payment currency" in headers:
        for i, raw in enumerate(table[1:], 2):
            if not any(raw):
                continue
            d = dict(zip(headers, raw))
            if d["State"] != "COMPLETED" or not d["ID"]:
                raise ValueError("state")
            ccy = d["Payment currency"]
            if d["Account"] not in ("Main", f"{ccy} Main") or d["Fee currency"] != ccy:
                raise ValueError("account")
            rows.append(Movement(i, day(d["Date completed (UTC)"]), ccy, money(d["Total amount"]),
                                 money(d["Balance"]), str(d["Description"]), str(d["ID"]),
                                 fee=abs(money(d["Fee"]))))
        for ccy in {r.currency for r in rows}:
            check_balances([r for r in rows if r.currency == ccy])
        return "Revolut", "Main", rows

    text = " ".join(str(x) for line in table[:10] for x in line if x)
    code = re.search(r"ES(?: *\d){22}", text)
    if not code or company != "SL":
        raise ValueError("account")
    acct = sha256(code[0].replace(" ", "").encode()).hexdigest()[:20]
    if "Movimientos de la cuenta" in text and "euros" in text.lower():
        bank = "CaixaBank"
        # Older exports have no heading and put the description first.
        for i, raw in enumerate(table[3:], 4):
            if not any(raw):
                continue
            a, b, c, detail, amount, balance = raw[:6]
            if isinstance(a, str) and not re.match(r"\d{2}/\d{2}/\d{4}", a):
                a, b, c = b, c, a
            rows.append(Movement(i, day(a), "EUR", money(amount), money(balance),
                                 f"{c} {detail or ''}".strip(), value_date=day(b)))
    else:
        bank = "BBVA"
        start = next(i for i, raw in enumerate(table[:30]) if "F. CONTABLE" in raw)
        for i, raw in enumerate(table[start+1:], start+2):
            if not any(raw):
                continue
            d = dict(zip(table[start], raw))
            desc = " ".join(str(x) for x in raw[5:8] if x)
            rows.append(Movement(i, day(d["F. CONTABLE"]), d["DIVISA"], money(d["IMPORTE"]),
                                 money(d["SALDO"]), desc, str(d.get("REMESA") or ""),
                                 day(d["F. VALOR"])))
    check_balances(rows)
    return bank, acct, rows


MONTHS = {label: n for names in (
    "jan feb mar apr may jun jul aug sep oct nov dec",
    "ene feb mar abr may jun jul ago sep oct nov dic",
) for n, label in enumerate(names.split(), 1)}


def pdf_day(raw):
    d, m, y = raw.lower().replace(" de ", " ").split()
    if m.endswith(","):
        d, m = m[:-1], d
    return date(int(y), MONTHS[m[:3]], int(d))


def wise(lines, text):
    ccy = re.search(r"(?m)^\s*(?:Extracto en )?(GBP|USD|EUR)(?: statement)?\s*$", text)[1]
    spanish = "Extracto en " in text
    number = r"-?[\d.,]+[.,]\d\d"
    closing = re.search(rf"{ccy} (?:account |balance )?(?:on|el) .+?\]\s+({number})\s+{ccy}", text)
    pending = None
    rows = []
    for page, i, line in lines:
        if line.strip() in ("Download attachments", "Descargar archivos adjuntos"):
            break
        m = re.search(rf"\s+({number})(?: {ccy})?\s+({number})(?: {ccy})?\s*$", line)
        if m:
            if pending:
                raise ValueError("missing_reference")
            pending = (page, i, line[:m.start()].strip(), money(m[1], spanish), money(m[2], spanish))
        ref = re.search(r"(?:Transaction|Transacción):\s*(\S+)", line)
        if ref and pending:
            p, row, desc, amount, balance = pending
            date_part = re.match(r"\s*((?:\d{1,2} .+?|\w+ \d{1,2},) \d{4})\b", line)[1]
            rows.append(Movement(row, pdf_day(date_part), ccy, amount, balance, desc, ref[1], page=p))
            pending = None
    if pending or not rows or not closing or money(closing[1], spanish) != rows[0].balance:
        raise ValueError("closing")
    check_balances(rows)
    return "Wise", ccy, rows


def revolut(lines, text):
    rows = []
    signs = {"MOA": 1, "MOR": 1, "EXI": 1, "CAR": -1, "MOS": -1,
             "FEE": -1, "ATM": -1, "EXO": -1}
    symbols = {"$": "USD", "€": "EUR", "£": "GBP"}
    value = r"([$€£])\s*([\d, ]+\.\d\d)"
    has_balance = bool(re.search("Opening balance|Saldo de apertura", text))
    for j, (page, i, line) in enumerate(lines):
        match = re.match(r"\s*(\d+ \w{3,4})\.?\s+(?:(\d{4})\s+)?([A-Z]{3})\s+(.*)", line)
        if not match:
            continue
        dt, year, kind, body = match.groups()
        following = lines[j+1][2].strip() if j+1 < len(lines) else ""
        if not year:
            year = following[:4]
            if re.search(r"[$€£]\d+\s*$", body):
                body += " " + following.split()[-1]
        numbers = list(re.finditer(value, body))
        if len(numbers) != (2 if has_balance else 1):
            raise ValueError("amount_columns")
        ccy = symbols[numbers[0][1]]
        desc = body[:numbers[0].start()].strip()
        if not has_balance:
            if not re.search(r"(Completed|Completado)\s+Main", desc):
                raise ValueError("state")
            desc = re.split(r"\s+(Completed|Completado)\s+", desc)[0]
        amount = signs[kind] * money(numbers[0][2])
        fee = re.search(r"(?:Comisión|Fee):\s*" + value, following)
        rows.append(Movement(i, pdf_day(dt+" "+year), ccy, amount,
                             money(numbers[1][2]) if has_balance else None,
                             kind+" "+desc, fee=money(fee[2]) if fee else None, page=page))
    if has_balance:
        for symbol, ccy in symbols.items():
            group = [r for r in rows if r.currency == ccy]
            def summary(label):
                m = re.search(rf"(?:{label})\s+(-?\s*){re.escape(symbol)}([\d, ]+\.\d\d)", text)
                return money(m[1]+m[2]) if m else None
            opening = summary("Opening balance|Saldo de apertura")
            closing = summary("Closing balance|Saldo de cierre")
            if group or opening != closing:
                check_balances(group)
                if (not group or opening is None or group[0].balance != closing
                        or opening + sum(r.amount for r in group) != closing):
                    raise ValueError("closing")
    return "Revolut", "Main", rows


def parse(name, data, company):
    suffix = Path(name).suffix.lower()
    if suffix == ".pdf":
        from pypdf import PdfReader
        pdf = PdfReader(BytesIO(data))
        lines = [(page, i, line.rstrip()) for page, obj in enumerate(pdf.pages, 1)
                 for i, line in enumerate(obj.extract_text(extraction_mode="layout").splitlines(), 1)
                 if line.strip()]
        text = "\n".join(l for _, _, l in lines)
        if company == "LTD" and "Wise" in text:
            bank, account, rows = wise(lines, text)
        elif company in ("INC", "SL") and "Revolut" in text:
            bank, account, rows = revolut(lines, text)
        else:
            raise ValueError("pdf_layout")
    elif suffix in (".xlsx", ".xls", ".csv"):
        bank, account, rows = tabular(data, suffix, company)
    else:
        raise ValueError("format")
    if not rows or any(not re.fullmatch("[A-Z]{3}", r.currency) for r in rows):
        raise ValueError("empty_or_currency")
    return bank, account, rows
