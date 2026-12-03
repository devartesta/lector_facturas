from dataclasses import replace
from datetime import datetime
from decimal import Decimal

from openpyxl import load_workbook

import lector_facturas.fx_rates as fx_rates
from lector_facturas.pyg_cell_detail import _matches_sl_expense_row, _supports_detail
from lector_facturas.pyg_sl_workbook import ExpenseRow, ProviderCatalogRow, PygSlDataBundle, build_pyg_sl_workbook
from lector_facturas.pyg_snapshot import _build_sl_snapshot
import lector_facturas.pyg_sl_workbook as sl
import lector_facturas.sales_month_close as close


class _FakeResponse:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return b'<Envelope xmlns="http://www.ecb.int/vocabulary/2002-08-01/eurofxref"><Cube><Cube time="2026-01-01"><Cube currency="USD" rate="1.2"/><Cube currency="GBP" rate="0.8"/></Cube></Cube></Envelope>'


def _find_row(sheet, label, column='C'):
    return next(row for row in range(1, sheet.max_row+1) if sheet[f'{column}{row}'].value == label)


def test_office_acquisition_invoice_is_not_expensed_while_schedule_pending(monkeypatch):
    supplier = dict(supplier_code='MEDIAMARKT', supplier_name='MediaMarkt', current_folder='MediaMarkt',
                    destination_path='expenses/opex/amortization', notes='Schedule pending')
    acquisition = dict(period_yyyymm='202612', supplier_code='MEDIAMARKT', billed_company_name='ARTESTA STORE, S.L.',
        division_invoice='', document_type='invoice', currency_code='EUR', amount_net=Decimal('302.41'),
        invoice_number='E601-B001260000114242', drive_url='https://drive.google.com/file/d/original/view',
        billing_period_end=None, invoice_date=None, parser_name='manual', extracted_raw={})

    class Connection(_FakeResponse):
        def execute(self, query, *args):
            self.rows = ([supplier] if 'FROM invoices.suppliers' in query else
                         [acquisition] if 'SELECT period_yyyymm, supplier_code, billed_company_name' in query else [])
            return self

        def fetchall(self):
            return self.rows

    monkeypatch.setattr(sl.psycopg, 'connect', lambda *a, **kw: Connection())
    monkeypatch.setattr(sl, '_collect_sl_shopify_sales_rows', lambda **kw: [])
    monkeypatch.setattr(close, 'preserve_closed_sales_year', lambda **kw: None)
    bundle = sl.collect_pyg_sl_data(year=2026, database_url='unused')
    assert not bundle.expense_rows
    assert bundle.provider_catalog_rows[0].supplier_code == 'MEDIAMARKT'


def test_amortization_pending_and_approved_charge_reach_pyg(tmp_path, monkeypatch):
    bundle = PygSlDataBundle(
        year=2026, generated_at=datetime(2026, 12, 3), shopify_rows=(), marketplace_rows=(),
        rappel_rows=(), supplies_rows=(), service_rows=(), expense_rows=(), payment_fee_rows=(),
        shopify_markets=('ES',), provider_catalog_rows=tuple(
            ProviderCatalogRow(code, code, code, path, '') for code, path in [
                ('APPHOTOES', 'expenses/cogs/manufacturing'),
                ('GLS', 'expenses/cogs/logistics'),
                ('CLARIS', 'expenses/opex/administration'),
                ('ADOBE', 'expenses/opex/technology'),
                ('MEDIAMARKT', 'expenses/opex/amortization'),
                ('TUTROCITO', 'expenses/opex/amortization'),
            ]),
    )
    monkeypatch.setattr(fx_rates, 'urlopen', lambda *a, **kw: _FakeResponse())
    fx_rates.EcbFxService._daily_rates.cache_clear()
    for amount in (Decimal('0'), Decimal('12.34')):
        charged = replace(bundle, expense_rows=(() if not amount else (
            ExpenseRow('202612', 'SL', 'opex', 'amortization', 'MEDIAMARKT', '',
                       amount, 'EUR', 'approved_amortization'),)))
        rows = {r.code: r for r in _build_sl_snapshot(months=['202612'], database_url='',
                    settings=None, preloaded_bundles=[charged]).rows}
        assert rows['amortization'].parent_code == 'opex'
        assert rows['amortization_mediamarkt'].values_base == (amount,)
        assert rows['amortization_tutrocito'].values_base == (Decimal('0'),)
        assert rows['opex'].values_base == (amount,)
        assert rows['profit'].values_base == (-amount,)
        book = load_workbook(build_pyg_sl_workbook(charged, tmp_path / f'amortization-{amount}.xlsx'))
        main = book['P&G-SL']
        section = _find_row(main, 'Amortization')
        supplier = _find_row(main, 'MEDIAMARKT')
        opex = _find_row(main, 'Opex', column='B')
        assert '"amortization"' in main[f'O{supplier}'].value
        assert f'O{section}' in main[f'O{opex}'].value
        counts = book['Nº Facturas-SL']
        assert counts[f'O{_find_row(counts,"MEDIAMARKT")}'].value == bool(amount)
        assert counts[f'O{_find_row(counts,"Amortization")}'].value == bool(amount)
        assert counts[f'O{_find_row(counts,"Opex",column="B")}'].value == bool(amount)
        book.close()
    assert _supports_detail(company='sl', row_code='amortization_mediamarkt')
    assert _matches_sl_expense_row(row_code='amortization_mediamarkt', subcategory='amortization',
                              supplier_code='MEDIAMARKT', detail='')
    fx_rates.EcbFxService._daily_rates.cache_clear()
