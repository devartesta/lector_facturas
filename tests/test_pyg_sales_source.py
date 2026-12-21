from contextlib import nullcontext
from decimal import Decimal as D
from unittest.mock import Mock
import pytest
from lector_facturas import pyg_sales_source as guard


def sale(ref='AS-1',currency='EUR',country='DE'):
    return dict(order_name=ref,payment_currency=currency,shipping_country_code=country,
                shown_gross_presentment=D('119'),shown_tax_presentment=D('19'),
                shown_net_presentment=D('100'))


@pytest.fixture
def conn(monkeypatch):
    monkeypatch.setattr(guard,'enabled',lambda p:p=='202612')
    db=Mock()
    db.transaction.side_effect=nullcontext
    return db


def test_identical_sl_preserves_other_period(conn):
    closed=dict(sale(),order_month_yyyymm='202611')
    current=dict(sale(),order_month_yyyymm='202612')
    conn.execute.return_value.fetchall.return_value=[sale()]
    rows=guard.sl_detail(conn,[closed,current])
    assert rows==[closed,current] and rows[0] is closed and rows[1] is not current
    assert conn.execute.call_count==1


@pytest.mark.parametrize('bad',[[],[sale(),sale()],[sale('AS-2')],[sale(country='FR')],
    [sale(currency='GBP')],[dict(sale(),shown_tax_presentment=D('18.99'))]])
def test_never_substitute_on_partial_or_changed_data(conn,bad):
    current=dict(sale(),order_month_yyyymm='202612')
    conn.execute.return_value.fetchall.return_value=bad
    assert guard.sl_detail(conn,[current])[0] is current


def test_cancelling_cents_do_not_pass(conn):
    old=[dict(sale(ref),order_month_yyyymm='202612') for ref in ('1','2')]
    conn.execute.return_value.fetchall.return_value=[
        dict(sale('1'),shown_net_presentment=D('99.99')),
        dict(sale('2'),shown_net_presentment=D('100.01'))]
    assert guard.sl_detail(conn,old)==old


@pytest.mark.parametrize('company,currency,country',[('INC','USD','US'),('LTD','GBP','GB')])
def test_native_no_fx_and_fallback(conn,monkeypatch,company,currency,country):
    row=dict(amount_net=D('100'),order_month_yyyymm='202612',payment_currency=currency)
    detail=[sale(currency=currency,country=country)]
    monkeypatch.setattr(guard,'_reference',lambda *args:detail)
    conn.execute.return_value.fetchall.return_value=detail
    result=guard.native_totals(conn,company,[row])
    assert result==[row] and result[0] is not row
    conn.execute.side_effect=RuntimeError()
    assert guard.native_totals(conn,company,[row])[0] is row


def test_switch_off_and_automatic_close(monkeypatch):
    monkeypatch.delenv('PYG_ARTESTA_SALES',raising=False)
    assert not guard.enabled('202612')
    monkeypatch.setenv('PYG_ARTESTA_SALES','1')
    assert not guard.enabled('202201') and not guard.enabled('209901')


def test_live_sl_uses_verified_ledger_not_stale_catalog(conn):
    rows = [dict(country='ES',amount_net=D('150'),n=2,expected=3),
            dict(country='DE',amount_net=D('-20'),n=1,expected=3)]
    conn.execute.return_value.fetchall.return_value=rows
    result=guard.live_sl_totals(conn,'202612')
    assert sum(r['amount_net'] for r in result)==D('130')
    assert result[1]==dict(order_month_yyyymm='202612',payment_currency='EUR',
                           shipping_country_code='DE',amount_net=D('-20'))
    assert not guard.live_sl_totals(conn,'202611')
    assert conn.execute.call_count==1


def test_live_sl_rejects_missing_or_foreign_rows(conn):
    partial=dict(country='ES',amount_net=D('10'),n=1,expected=2)
    for rows in ([],[partial],[dict(partial,country='GB',expected=1)]):
        conn.execute.return_value.fetchall.return_value=rows
        assert not guard.live_sl_totals(conn,'202612')
    conn.execute.side_effect=RuntimeError()
    assert not guard.live_sl_totals(conn,'202612')


@pytest.mark.parametrize('company,currency,country',[('SL','EUR','ES'),('INC','USD','US'),('LTD','GBP','GB')])
def test_monthly_report_and_pyg_same_native_cut(conn,company,currency,country):
    conn.execute.return_value.fetchone.return_value=None
    data = dict(sale(currency=currency,country=country),country=country,n=1,expected=1,calculation_id=41)
    conn.execute.return_value.fetchall.return_value=[data.copy()]
    rows = guard.live_report_detail(conn,company,'202612')
    assert rows[0]['calculation_id']==41 and rows[0]['shipping_country_code']==country
    conn.execute.return_value.fetchall.return_value=[dict(country=country,n=1,expected=1,amount_net=D('100'))]
    stale = dict(order_month_yyyymm='202612',amount_net=D('90'),payment_currency=currency)
    totals = (guard.live_sl_totals(conn,'202612') if company=='SL'
              else guard.native_totals(conn,company,[stale]))
    assert totals[0]['amount_net']==rows[0]['shown_net_presentment']
    assert totals[0]['payment_currency']==currency
    assert guard.live_report_detail(conn,company,'202611') is None


def test_monthly_report_blocks_partial_or_missing_metadata(conn):
    for data in ([],[dict(sale(),country='DE',n=1,expected=2)]):
        conn.execute.return_value.fetchall.return_value=data
        with pytest.raises(RuntimeError,match='publication blocked'):
            guard.live_report_detail(conn,'SL','202612')


def test_uk_reviewed_exchange_does_not_get_overwritten(conn,monkeypatch):
    from lector_facturas import ltd_sales_accounting
    conn.execute.return_value.fetchone.return_value={'managed':1}
    reviewed = [sale(currency='GBP',country='GB')]
    monkeypatch.setattr(ltd_sales_accounting,'collect_ltd_accounting_detail',lambda *args,**kw:reviewed)
    assert guard.live_report_detail(conn,'LTD','202612')==reviewed
