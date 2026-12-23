from datetime import datetime
from hashlib import sha256
import os
from pathlib import Path
from unittest.mock import Mock

import pytest

from lector_facturas.bank_feed import ingest
from lector_facturas.bank_formats import Movement, check_balances, money, wise, revolut


def test_repeated_amounts_on_same_day():
    rows = [Movement(i, datetime(2026,1,1).date(), "EUR", money(10), money(10*i), "test")
            for i in [3,2,1]]
    check_balances(rows)
    with pytest.raises(ValueError):
        check_balances(rows[::2])
    assert money(0.1+0.2) == money("0.30")
    with pytest.raises(ValueError):
        money("10.004")


def test_wise_references_and_balance():
    lines = [(1, 1, "Received  20.00  35.00"), (1, 2, "3 November 2026 | Transaction: A"),
             (1, 3, "Card  -5.00  15.00"), (1, 4, "1 November 2026   Transaction: B")]
    text = "GBP statement\nGBP on 30 November 2026 [GMT]  35.00 GBP"
    assert [r.reference for r in wise(lines, text)[2]] == ["A", "B"]
    with pytest.raises(ValueError):
        wise(lines[:-1], text)


def test_revolut_date_is_not_folder_month():
    rows = revolut([(1, 1, "1 dic 2026 MOA Shopify  Completado   Main · USD  $1 001.00"),
                    (1, 2, "Comisión: $0.20")], "")[2]
    assert rows[0].booked.month == 12 and rows[0].amount == 1001 and rows[0].fee == money(".20")


def test_scan_uses_background_only_for_current_month(monkeypatch):
    from importlib import import_module
    from fastapi import BackgroundTasks
    api = import_module("lector_facturas.api.app")
    monkeypatch.setattr(api, "sync_payment_reconciliation_to_drive", Mock())
    monkeypatch.setattr("lector_facturas.period_lock.monthly_sales_due", lambda now: None)
    job = next(r.endpoint for r in api.app.routes if r.path == "/jobs/sales-reports/run")
    tasks = BackgroundTasks()
    job(period_yyyymm="202001", settings=None, background_tasks=tasks)
    assert not tasks.tasks
    job(period_yyyymm=None, settings=None, background_tasks=tasks)
    assert [t.func.__name__ for t in tasks.tasks] == ["daily_scan"]


def test_postgres_repeat_overlap_revision_and_conflict():
    import psycopg
    from psycopg.rows import dict_row
    url = os.getenv("MONTHLY_TEST_DATABASE_URL")
    if not url:
        pytest.skip("local PostgreSQL required")
    with psycopg.connect(url, row_factory=dict_row) as db:
        try:
            import uuid
            schema = "bank_test_" + uuid.uuid4().hex
            db.execute((Path(__file__).parents[1]/"scripts/bank_feed.sql").read_text().replace("bank_feed", schema))
            class Scoped:
                def execute(self, q, *args):
                    return db.execute(q.replace("bank_feed",schema), *args)
                def transaction(self):
                    return db.transaction()
                def cursor(self):
                    class Copy:
                        def copy(self, q):
                            return db.cursor().copy(q.replace("bank_feed",schema))
                    return Copy()
            client = Mock()
            conn = Scoped()
            scan = conn.execute("INSERT INTO bank_feed.scans DEFAULT VALUES RETURNING id").fetchone()["id"]
            def add(name, version, values):
                data = ("Date completed (UTC),Payment currency,Account,State,ID,Description,Fee currency,Total amount,Balance,Fee\n"
                        + "".join(f"2026-01-01,EUR,EUR Main,COMPLETED,{i},test,EUR,{v},{b},0\n"
                                  for i,v,b in values)).encode()
                client.download_file_bytes.return_value = data
                return ingest(conn,client,scan,"SL","202601",name,dict(name=name,id=name,version=version,
                              size=len(data),mimeType="text/csv",sha256Checksum=sha256(data).hexdigest()))
            def count():
                return conn.execute("SELECT count(*) n FROM bank_feed.movements").fetchone()["n"]
            a = [(1,5,5),(2,5,10)]
            assert add("a.csv", 1, a) == (True,False)
            assert add("a.csv", 1, a) == (False,False)
            assert client.download_file_bytes.call_count == 1
            add("b.csv", 1, a[:1])
            assert count()==2
            add("b.csv", 2, [(2,9,10)])
            assert count()==0
            add("b.csv", 3, a)
            assert count()==2
            assert conn.execute("SELECT count(*) n FROM bank_feed.statements").fetchone()["n"]==4
            from lector_facturas.bank_feed import save
            def wise_day(name, rows, day=5, period="202207"):
                data = [Movement(i,datetime(2022,7,day).date(),"GBP",money(v),money(b),"test",ref)
                        for i,(ref,v,b) in enumerate(rows)]
                save(conn,scan,"LTD",period,name,name,"1","url","hash","Wise","GBP",
                     data,"loaded",None)
            wise_day("full.csv", [("TRANSFER-1",-100,200)])
            wise_day("split.csv", [("FEE-TRANSFER-1",-2,298),("TRANSFER-1",-98,200)])
            assert count()==4
            wise_day("annual.csv", [("TRANSFER-1",-100,200)], day=6, period=None)
            assert count()==4
            wise_day("other.csv", [("TRANSFER-2",-100,200)])
            assert count()==2
        finally:
            db.rollback()
