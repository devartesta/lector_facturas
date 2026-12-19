from io import BytesIO
from decimal import Decimal
from unittest.mock import Mock

import pytest
from openpyxl import Workbook

from lector_facturas.sales_month_close import published_sales_detail


def publication(*, inconsistent=False):
    wb = Workbook()
    detail = wb.active
    detail.title = 'Detail'
    detail.append(['Date','Order #','Country','State','Gross','VAT / Tax','Net','Payment gateways'])
    detail.append(['01/11/2026','AS-1','GB',None,34.75,5.79,28.96,'shopify_payments'])
    detail.append(['02/11/2026','AS-2','GB',None,-49.47,-8.25,-41.23,'shopify_payments'])
    summary = wb.create_sheet('Summary')
    summary.append(['GRAND TOTAL',None,None,None,2,-14.72,-2.46,0 if inconsistent else -12.27])
    buf = BytesIO()
    wb.save(buf)
    return buf.getvalue()


def test_published_cents_preserved_even_if_rounding_identity_differs():
    rows = published_sales_detail(publication(),company='LTD',period='202611')
    assert sum(r['shown_net_presentment'] for r in rows) == Decimal('-12.27')
    assert rows[1]['shown_net_presentment'] == Decimal('-41.23')
    with pytest.raises(ValueError,match='Summary differs'):
        published_sales_detail(publication(inconsistent=True),company='LTD',period='202611')
    with pytest.raises(ValueError,match='foreign-scope'):
        published_sales_detail(publication(),company='INC',period='202611')


def test_closed_month_mutations_stop_before_any_database_call(monkeypatch):
    from lector_facturas.ltd_sales_accounting import refresh_ltd_sales_period
    from lector_facturas.inc_sales_accounting import refresh_inc_sales_period, restore_paid_rever_orders
    from lector_facturas.sales_period_repair import normalize_sl_sales_period_in_database
    conn = Mock()
    for fn in [refresh_ltd_sales_period,refresh_inc_sales_period]:
        with pytest.raises(ValueError,match='closed'):
            fn(conn,'200001')
    with pytest.raises(ValueError,match='closed'):
        restore_paid_rever_orders(conn,'200001','SL')
    conn.execute.assert_not_called()
    assert normalize_sl_sales_period_in_database(database_url='unused',period_yyyymm='200001')['status']=='closed'


def test_snapshot_recovery_is_idempotent_in_isolated_database(monkeypatch):
    import os
    import uuid
    import psycopg
    from psycopg.rows import dict_row
    import lector_facturas.sales_month_close as close
    from types import SimpleNamespace
    url = os.environ.get('DATABASE_URL')
    if not url:
        pytest.skip('DATABASE_URL required for isolated snapshot check')
    schema = 'test_sales_close_' + uuid.uuid4().hex
    with psycopg.connect(url,row_factory=dict_row) as conn:
        try:
            conn.execute(f'CREATE SCHEMA {schema}')
            conn.execute(f'CREATE TABLE {schema}.sales_period_freezes (LIKE finance.sales_period_freezes INCLUDING DEFAULTS)')
            class Scoped:
                def __enter__(self): return self
                def __exit__(self,*args): pass
                def execute(self,query,params=None):
                    return conn.execute(query.replace('finance.sales_period_freezes',schema+'.sales_period_freezes'),params)
            drive = Mock()
            drive.list_folders.return_value = [{'id':'folder'}]
            drive.list_files.return_value = [{'id':'source'}]
            drive.download_file_bytes.return_value = publication()
            monkeypatch.setattr(close.psycopg,'connect',lambda *a,**kw: Scoped())
            monkeypatch.setattr(close,'GoogleDriveClient',lambda cfg:drive)
            settings = SimpleNamespace(drive_root_folder_id='root',to_drive_config=lambda:None)
            for _ in range(2):
                close.preserve_closed_sales_period(database_url=url,company='LTD',period='202611',settings=settings)
            result = conn.execute(f'SELECT * FROM {schema}.sales_period_freezes').fetchall()
            assert len(result)==1
            assert result[0]['totals']['net_gbp']=='-12.27'
            assert result[0]['detail_rows'][1]['shown_net_presentment']=='-41.23'
            drive.download_file_bytes.assert_called_once_with(file_id='source')
            drive.upload_file.assert_not_called()
            drive.trash_file.assert_not_called()
        finally:
            conn.rollback()


def test_deadline_crossed_while_generating_never_publishes(monkeypatch):
    import lector_facturas.pyg_sync as sync
    client = Mock()
    client.get_file.return_value = {"id":"existing"}
    monkeypatch.setattr(sync, "_is_sales_period_frozen", lambda **kw: True)
    for existing in [[], [{"id":"existing"}]]:
        with pytest.raises(ValueError, match="closed"):
            sync._publish_open_report(client, "unused", "SL", "202612", "folder", "sales.xlsx", existing, b"")
    client.trash_file.assert_not_called()
    client.update_workbook.assert_not_called()
    client.upload_file.assert_not_called()


def test_new_year_captures_december_without_live_partition(monkeypatch):
    import lector_facturas.sales_month_close as close
    from unittest.mock import MagicMock
    conn = MagicMock()
    conn.__enter__.return_value.execute.return_value = []
    monkeypatch.setattr(close.psycopg, "connect", lambda *a, **k: conn)
    monkeypatch.setattr(close, "is_sales_period_closed", lambda period: period <= "202612")
    preserve = Mock()
    monkeypatch.setattr(close, "preserve_closed_sales_period", preserve)
    close.preserve_closed_sales_year(database_url="unused", company="SL", year=2027)
    preserve.assert_called_once_with(database_url="unused", company="SL", period="202612")


def test_inc_closed_snapshot_overrides_mutable_import_totals(monkeypatch):
    import lector_facturas.inc_sales_accounting as inc
    monkeypatch.setattr(inc,'frozen_periods',lambda *a,**kw:{'202611'})
    monkeypatch.setattr(inc,'get_period_freeze',lambda *a,**kw:{'detail_rows':[{'shown_net_presentment':'50904.36'}]})
    conn = Mock()
    conn.execute.return_value.fetchall.return_value = []
    assert inc.collect_inc_sales_totals(conn,2026)==[{
        'order_month_yyyymm':'202611','shipping_country_code':'US',
        'payment_currency':'USD','amount_net':Decimal('50904.36')}]
    assert all('SUM(net)' not in str(call) for call in conn.execute.call_args_list)
