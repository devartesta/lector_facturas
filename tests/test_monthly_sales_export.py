from datetime import datetime, timezone
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lector_facturas import period_lock, pyg_sync, sales_month_close


@pytest.mark.parametrize("instant, expected", [
    ("2027-01-01T22:59:59", None), ("2027-01-01T23:00:00", "202612"),
    ("2027-01-02T22:59:59", "202612"), ("2027-01-02T23:00:00", None),
    ("2027-07-01T21:59:59", None), ("2027-07-01T22:00:00", "202706"),
    ("2028-03-02T10:00:00", "202802"),
])
def test_day_two_madrid(instant, expected):
    now = datetime.fromisoformat(instant).replace(tzinfo=timezone.utc)
    assert period_lock.monthly_sales_due(now) == expected


def test_hourly_job_only_calls_pending_sales_on_day_two(monkeypatch):
    api = import_module("lector_facturas.api.app")
    job = next(r.endpoint for r in api.app.routes if r.path == "/jobs/sales-reports/run")
    sales, payments = Mock(), Mock()
    sales.return_value.drive_file_name = payments.return_value.drive_file_name = "file.xlsx"
    monkeypatch.setattr(api, "sync_gestoria_to_drive", sales)
    monkeypatch.setattr(api, "sync_payment_reconciliation_to_drive", payments)
    clock = Mock()
    monkeypatch.setattr(api, "datetime", clock)
    pending = Mock(side_effect=[["SL", "LTD", "INC"], []])
    monkeypatch.setattr(pyg_sync, "pending_sales_exports", pending)
    for day in (1, 2, 2, 3, 25):
        clock.now.return_value = datetime(2027, 1, day, 1, tzinfo=timezone.utc)
        job(period_yyyymm="202701", settings=None)
    assert payments.call_count == 15
    assert pending.call_count == 2
    assert [(c.kwargs["company_code"], c.kwargs["period_yyyymm"]) for c in sales.call_args_list] == [
        ("SL", "202612"), ("LTD", "202612"), ("INC", "202612")]


def test_direct_sales_export_cannot_bypass_date(monkeypatch):
    monkeypatch.setattr(period_lock, "monthly_sales_due", lambda: "202612")
    for period in ("202611", "202701"):
        with pytest.raises(ValueError, match="day 2"):
            pyg_sync.sync_gestoria_to_drive(settings=None, company_code="SL", period_yyyymm=period)


def test_no_stale_fallback_on_close(monkeypatch):
    from lector_facturas import pyg_sales_source
    monkeypatch.setattr(sales_month_close, "monthly_sales_due", lambda: "202612")
    monkeypatch.setattr(sales_month_close, "get_period_freeze", lambda *a, **k: None)
    monkeypatch.setattr(pyg_sales_source, "_live_rows", lambda *a, **k: [])
    db = Mock()
    with pytest.raises(ValueError, match="verified pre-close"):
        sales_month_close._capture_locked_books(db, "SL", "202612")
    assert all("INSERT" not in c.args[0] for c in db.execute.call_args_list)


def test_real_receipt_prevents_duplicate_upload(monkeypatch):
    """Isolate all writes in a throwaway schema. Drive never receives a call."""
    import os
    import psycopg
    import uuid
    from decimal import Decimal
    from pathlib import Path
    from lector_facturas import pyg_sales_source, sales_dispatch, gestoria_workbook

    url = os.getenv("MONTHLY_TEST_DATABASE_URL")
    if not url:
        pytest.skip("local PostgreSQL required")
    schema = "test_reports_" + uuid.uuid4().hex
    connect = psycopg.connect
    sql = Path(__file__).parents[1] / "scripts" / "sales_export_receipts.sql"
    with connect(url, autocommit=True) as db:
        db.execute(f"CREATE SCHEMA {schema}")
        db.execute(f"CREATE TABLE {schema}.sales_period_freezes (LIKE finance.sales_period_freezes INCLUDING ALL)")
        db.execute(sql.read_text().replace("finance.", schema + "."))

    class Scoped(psycopg.Connection):
        def execute(self, query, *args, **kwargs):
            return super().execute(query.replace("finance.", schema + "."), *args, **kwargs)

    monkeypatch.setattr(psycopg, "connect", Scoped.connect)
    monkeypatch.setenv("DATABASE_URL", url)
    monkeypatch.setattr(period_lock, "monthly_sales_due", lambda: "202612")
    monkeypatch.setattr(sales_month_close, "monthly_sales_due", lambda: "202612")
    monkeypatch.setattr(sales_month_close, "is_sales_period_closed", lambda p: True)
    sale = dict(order_name="AS-42", shipping_country_code="DE", calculation_id=2,
                shown_gross_presentment=Decimal("119"), shown_tax_presentment=Decimal("19"),
                shown_net_presentment=Decimal("100"), tax_rate=Decimal(".19"))
    ledger = Mock(return_value=[sale])
    monkeypatch.setattr(pyg_sales_source, "_live_rows", ledger)
    monkeypatch.setattr(sales_dispatch, "enrich_dispatch",
                        lambda conn, rows, live: rows[0].update(factory="DCT", delivered_on="2026-12-21"))
    monkeypatch.setattr(gestoria_workbook, "_sl_carryovers", lambda *a: ())
    drive = Mock()
    drive.list_files.return_value = []
    drive.upload_file.return_value = {"id": "test", "webViewLink": "link"}
    monkeypatch.setattr(pyg_sync, "GoogleDriveClient", lambda config: drive)
    settings = SimpleNamespace(google_oauth_ready=True, drive_root_folder_id="root", to_drive_config=lambda: None)
    try:
        def run():
            return pyg_sync.sync_gestoria_to_drive(settings=settings, company_code="SL",
                                                   period_yyyymm="202612", drive_folder_id="test")
        first = run()
        assert first.drive_file_name == "shopify_sales_sl_202612_cierre.xlsx"
        assert run() == first
        assert pyg_sync.pending_sales_exports("202612") == ["LTD", "INC"]
        assert ledger.call_count == drive.upload_file.call_count == 1
        drive.update_workbook.assert_not_called()
        drive.trash_file.assert_not_called()
    finally:
        with connect(url) as db:
            db.execute(f"DROP SCHEMA {schema} CASCADE")
