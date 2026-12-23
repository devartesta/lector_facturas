"""Read-only local backfill for the pre-Drive archives. Run with a Finance root."""
from collections import Counter
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import re
from zipfile import ZipFile

import psycopg
from psycopg.rows import dict_row

from lector_facturas.bank_feed import save
from lector_facturas.bank_formats import Movement, check_balances, day, grid, money, parse
from lector_facturas.pyg_sync import _COMPANY_ENTITY


def archive_files(root):
    for company, entity in _COMPANY_ENTITY.items():
        for year in range(2022, 2027):
            folder = root/entity/str(year)
            if not folder.exists():
                continue
            for file in sorted(folder.rglob("*")):
                if file.suffix.lower() not in (".pdf",".csv",".xls",".xlsx",".zip") or not file.is_file():
                    continue
                path = file.relative_to(root).as_posix()
                if re.search(r"/mock/|paypal|remesa|renting|comis|confirm|stripe|tarjet|justificant|transfer|swift|fee|commission|/ventas|/gastos|klarna|suppliers|sales|amazon|ExtractionReport_|ddbb|balance[s-]|validacion|reconciliation|Financial statement|details|nomina|/700 |artista",path,re.I):
                    continue
                if not re.search(r"/(?:[^/]*extractos?[^/]*|(?:\d+\. )?statements?[^/]*|banks?|audit[^/]*)/|/[^/]*(?:wise statement|caixabank|bancos.{0,2}facturas|wise\.pdf)",path,re.I):
                    continue
                if not re.search("caixa|caixab|bbva|wise|statement|revolut|bancos|extracto|movimientos",file.name,re.I):
                    continue
                if file.name.startswith("~$"):
                    continue
                data = file.read_bytes()
                if file.suffix.lower() == ".zip":
                    with ZipFile(BytesIO(data)) as archive:
                        for item in archive.infolist():
                            if (not item.is_dir() and item.file_size<12_000_000 and
                                    re.search(r"^(?:statement_|extracto_(?:caixa|revolut))",item.filename,re.I)):
                                yield company, path+"!/"+item.filename, archive.read(item)
                else:
                    yield company, path, data


def period(path):
    year = path.split("/")[1]
    for part in path.split("/")[2:-1]:
        m = re.match(year+r"(0[1-9]|1[0-2])", part) or re.match(r"(0[1-9]|1[0-2])"+year,part)
        if m:
            return year+m[1]
        m = re.match(r"^(0?[1-9]|1[0-2])(?:\.| )",part)
        if m:
            return year+m[1].zfill(2)
        if part.lower() in ("april", "may"):
            return year+("04" if part.lower()=="april" else "05")


def fix_wise_dates(table):
    # The 2022 export auto-formatted decimal strings as dates. Require both
    # the date encoding AND agreement with the neighbouring running balances.
    lines = []
    prior = None
    for i, raw in enumerate(table[1:], 2):
        if not any(raw):
            continue
        ref, dt, amt, curr, description, _, bal = raw[:7]
        def decoded(x):
            if not isinstance(x, datetime):
                return money(x)
            base = x.year if x.year > 3000 else x.day
            return Decimal(base)+Decimal(x.month)/100
        value, balance = decoded(amt), decoded(bal)
        if prior is not None and prior != balance:
            raise ValueError("wise_recovery")
        lines.append(Movement(i, day(dt), curr, value, balance, description, ref))
        prior = balance-value
    check_balances(lines)
    return "Wise","GBP",lines


def legacy(company, path, data, caixa):
    f = Path(path)
    if f.suffix.lower()==".pdf":
        return (*parse(f.name,data,company),None)
    t = grid(data,f.suffix.lower())
    header = t[0]
    if len(t)>3 and "Número de cuenta" in t[3]:
        out = []
        for i,r in enumerate(t[4:],5):
            if not any(r):
                continue
            if re.sub(r"\D","",r[1]) != caixa[0]:
                raise ValueError("account")
            out.append(Movement(i,day(r[4]),r[3],money(r[6] or 0)-money(r[7] or 0),
                                money(r[8] or 0)-money(r[9] or 0),
                                " ".join(str(x) for x in r[14:] if x),str(r[12] or ""),day(r[5])))
        check_balances(out)
        return "CaixaBank",caixa[1],out,None
    if "Fecha valor" in header and company=="SL":
        rows = []
        note = None
        for i,r in enumerate(t[1:],2):
            if not any(r[:6]):
                continue
            if "Bancos_facturas_0126" in path and i==84 and r==t[82] and money(r[4])==money("-2370.83") and money(r[5])==money("34936.42"):
                note = "row 84 duplicates 83; both -2370.83 balance 34936.42; 108 linked movements"
                continue
            a,b,c,d,amt,bal = r[:6]
            if str(header[0]).strip()=="Entidad":
                a,b,c = b,c,a
            rows.append(Movement(i,day(a),"EUR",money(amt),money(bal),
                                 f"{c} {d or ''}".strip(),value_date=day(b)))
        if note:
            links = {r.balance:r for r in rows}
            ordered = []
            end = money("16856.17")  # opening balance in the next original CaixaBank file
            while end in links:
                r = links.pop(end)
                ordered.append(r)
                end -= r.amount
            if len(ordered)!=len(rows):
                raise ValueError("chain")
            check_balances(ordered)
        else:
            check_balances(rows)
        return "CaixaBank",caixa[1],rows,note
    if "Date & Time Completed (UTC)" in header:
        rows = [Movement(i,day(x[1]),x[8],money(x[9]),money(x[14]),str(x[4]),str(x[21]),
                         fee=abs(money(x[12])+money(x[13])))
                for i,x in enumerate(t[1:],2) if any(x) and x[2]=="COMPLETED"]
        check_balances(rows)
        return "Revolut","Merchant",rows,None
    if "TransferWise ID" in header and "/2022/1Q/" in path:
        return (*fix_wise_dates(t),"Excel dates decoded from decimal cells; verified against running balance")
    if "Date completed (UTC)" in header and "ID" not in header and "August" in path:
        rows = []
        for i,x in enumerate(t[1:],2):
            stamp = x[1]
            dt = date(stamp.year, stamp.day, stamp.month) if isinstance(stamp,datetime) else day(stamp)
            if dt.strftime("%Y%m")!="202508" or x[3]!="COMPLETED":
                raise ValueError("date")
            rows.append(Movement(i,dt,x[9],money(x[11]),money(x[12]),str(x[4])))
        check_balances(rows)
        return "Revolut","Main",rows,"US dates in August 2025 export"
    if company=="SL" and "TransferWise ID" in header and "/2022/" in path:
        bank,ccy,rows=parse(f.name,data,"LTD")
        return bank,ccy,rows,"SL Wise GBP; separate account from LTD"
    return (*parse(f.name,data,company),None)


def extract(root):
    # The full CaixaBank identifier is used only to compare the archived exports.
    feb = next((root/_COMPANY_ENTITY["SL"]/"2026").rglob("Movimientos_cuenta_202602_caixa.xls"))
    data = feb.read_bytes()
    iban = re.search(r"ES(?: *\d){22}", str(grid(data,".xls")[0]))[0].replace(" ","")
    caixa = (iban[4:],sha256(iban.encode()).hexdigest()[:20])
    for company,path,data in archive_files(root):
        reason = None
        rows = []
        bank = account = None
        status = "loaded"
        if path.endswith("/Auditoría 2024/Wise 2024.xlsx"):
            company = "LTD"
        try:
            bank, account, rows, reason = legacy(company,path,data,caixa)
            if not rows:
                raise ValueError("no_rows")
            if path.endswith("/Auditoría 2024/Wise 2024.xlsx"):
                reason = "LTD account: 529 exact ID, date and amount matches in monthly UK statements"
        except Exception as exc:
            status = "review"
            reason = type(exc).__name__
            if Path(path).name.lower().startswith("shopify_statement_"):
                status,reason = "auxiliary","payment_platform"
            if "wise" in path.lower() and company=="LTD" and (
                    "Report wise" in path or "/2025/" in path and re.search(r"/(March|April|May|[23]\. (February|March))/",path)):
                status,reason = "auxiliary","wise_transfer_list"
        yield (company,period(path),path,"onedrive:"+sha256(path.encode()).hexdigest(),
               sha256(data).hexdigest(),"",sha256(data).hexdigest(),bank,account,rows,status,reason)


def backfill(db, root):
    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(hashtext('bank_feed.scan'))")
        run = db.execute("INSERT INTO bank_feed.scans DEFAULT VALUES RETURNING id").fetchone()["id"]
        previous = {r["file_id"]:r["revision"] for r in db.execute(
            "SELECT file_id,revision FROM bank_feed.current_files WHERE file_id LIKE 'onedrive:%'")}
        count = added = issues = 0
        for record in extract(root):
            count += 1
            issues += int(record[-2]=="review")
            if previous.get(record[3]) == record[4]:
                continue
            save(db,run,*record)
            added += 1
        issues += db.execute("SELECT count(*) n FROM bank_feed.daily_sources WHERE NOT consistent").fetchone()["n"]
        return db.execute("""UPDATE bank_feed.scans SET finished_at=now(),status=%s,files=%s,imported=%s,
                             issues=%s WHERE id=%s RETURNING id,status,files,imported,issues""",
                          ("review" if issues else "ok",count,added,issues,run)).fetchone()


if __name__=="__main__":
    import argparse
    import os
    parser = argparse.ArgumentParser()
    parser.add_argument("root",type=Path)
    parser.add_argument("--apply",action="store_true")
    args = parser.parse_args()
    if args.apply:
        with psycopg.connect(os.environ["DATABASE_URL"],sslmode="require",row_factory=dict_row) as db:
            print(backfill(db,args.root))
    else:
        print(Counter((r[0],r[7],r[-2]) for r in extract(args.root)))
