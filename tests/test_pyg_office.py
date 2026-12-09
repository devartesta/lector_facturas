from dataclasses import replace
from datetime import datetime
from decimal import Decimal

from openpyxl import load_workbook

import lector_facturas.fx_rates as fx_rates
from lector_facturas.pyg_cell_detail import _matches_sl_expense_row, _supports_detail
from lector_facturas.pyg_sl_workbook import ExpenseRow, ProviderCatalogRow, PygSlDataBundle, build_pyg_sl_workbook
from lector_facturas.pyg_snapshot import _build_sl_snapshot
from lector_facturas.pyg_consolidated_workbook import ConsolidatedPygBundle, _aggregate_all, build_pyg_consolidated_workbook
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


def test_office_expense_and_pending_landlord_reach_pyg(tmp_path, monkeypatch):
    bundle = PygSlDataBundle(
        year=2026, generated_at=datetime(2026, 12, 3), shopify_rows=(), marketplace_rows=(),
        rappel_rows=(), supplies_rows=(), service_rows=(), expense_rows=(), payment_fee_rows=(),
        shopify_markets=('ES',), provider_catalog_rows=tuple(
            ProviderCatalogRow(code, code, code, path, '') for code, path in [
                ('APPHOTOES', 'expenses/cogs/manufacturing'),
                ('GLS', 'expenses/cogs/logistics'),
                ('CLARIS', 'expenses/opex/administration'),
                ('ADOBE', 'expenses/opex/technology'),
                ('MEDIAMARKT', 'expenses/opex/office'),
                ('TUTROCITO', 'expenses/opex/office'),
                ('JOSEL', 'expenses/opex/office'),
            ]),
    )
    monkeypatch.setattr(fx_rates, 'urlopen', lambda *a, **kw: _FakeResponse())
    fx_rates.EcbFxService._daily_rates.cache_clear()
    for amount in (Decimal('0'), Decimal('173.62')):
        charged = replace(bundle, expense_rows=(() if not amount else (
            ExpenseRow('202612', 'SL', 'opex', 'office', 'TUTROCITO', '',
                       amount, 'EUR', 'approved_office'),)))
        rows = {r.code: r for r in _build_sl_snapshot(months=['202612'], database_url='',
                    settings=None, preloaded_bundles=[charged]).rows}
        assert rows['office'].parent_code == 'opex'
        assert rows['office_tutrocito'].values_base == (amount,)
        assert rows['office_mediamarkt'].values_base == (Decimal('0'),)
        assert rows['office_josel'].values_base == (Decimal('0'),)
        assert rows['opex'].values_base == (amount,)
        assert rows['profit'].values_base == (-amount,)
        book = load_workbook(build_pyg_sl_workbook(charged, tmp_path / f'office-{amount}.xlsx'))
        main = book['P&G-SL']
        section = _find_row(main, 'Office')
        supplier = _find_row(main, 'TUTROCITO')
        opex = _find_row(main, 'Opex', column='B')
        assert '"office"' in main[f'O{supplier}'].value
        assert f'O{section}' in main[f'O{opex}'].value
        counts = book['Nº Facturas-SL']
        assert counts[f'O{_find_row(counts,"TUTROCITO")}'].value == bool(amount)
        assert counts[f'O{_find_row(counts,"Office")}'].value == bool(amount)
        assert counts[f'O{_find_row(counts,"Opex",column="B")}'].value == bool(amount)
        book.close()
        consolidated = ConsolidatedPygBundle(year=2026, generated_at=bundle.generated_at, sl_bundle=charged)
        aggregated = _aggregate_all(consolidated, fx_rates.EcbFxService())[0]
        assert sum(Decimal(str(r[2])) for r in aggregated if r[1] == 'office') == amount
        consolidated_book = load_workbook(build_pyg_consolidated_workbook(consolidated, tmp_path / f'consolidated-{amount}.xlsx'))
        main_consolidated = consolidated_book.worksheets[0]
        office_row = _find_row(main_consolidated, 'Office', column='A')
        opex_row = _find_row(main_consolidated, 'OPEX', column='A')
        assert f'O{office_row}' in main_consolidated[f'O{opex_row}'].value
        consolidated_book.close()
    assert _supports_detail(company='sl', row_code='office_tutrocito')
    assert _matches_sl_expense_row(row_code='office_tutrocito', subcategory='office',
                              supplier_code='TUTROCITO', detail='')
    fx_rates.EcbFxService._daily_rates.cache_clear()
